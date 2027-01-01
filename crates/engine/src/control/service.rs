//! The engine's side of the old `StatusSource` (plan 31 C5): the status
//! report and the 37 original operations, moved here from the daemon's
//! `DaemonStatus` with their semantics unchanged. Each is synchronous —
//! it parks on the engine's runtime (`block_in_place` + `block_on`)
//! exactly as it did behind the old line-JSON socket — and the router in
//! [`super`] runs it on a blocking thread.

use super::{
    fuse_requests_status, normalize_control_path, peer_addr_strings, the_view_meant, EngineControl,
};
use crate::control_ack::{ControlAck, OutcomeUnknown};
use crate::{
    backend, doctor, fsck, gc, held, leave, paths, snapshot, snapshot_batch, sync, writeback,
};
use constellation_authority::HOLDER_LOST;
use constellation_control::proto::types as api;
use constellation_control::proto::{ControlError, ErrorKind};
use constellation_fs_core::cache::DiskCache;
use constellation_fs_core::manifest::{decode_chunk_list, ChunkInfo, Manifest};
use constellation_meta::{MetaError, StoredChange};
use constellation_store_s3::ChunkStore;
use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Where an operator sees whether a command on a delegation took effect.
const DELEGATIONS: &str = "constellation delegations <name>";

/// The longest a `node.logs.flush` waits (plan 44).
const MAX_LOG_FLUSH_MS: u64 = 10_000;

/// The log writer's counters as `status` reports them.
pub(crate) fn log_status(stats: &crate::log_buffer::LogStats) -> api::LogStatus {
    api::LogStatus {
        mode: if stats.queued_mode { "queue" } else { "sync" }.into(),
        limit_bytes: stats.limit_bytes,
        queued_bytes: stats.queued_bytes,
        queued_bytes_max: stats.queued_bytes_max,
        queued_lines: stats.queued_lines,
        written_lines: stats.written_lines,
        dropped_lines: stats.dropped_lines,
        dropped_bytes: stats.dropped_bytes,
        drop_episodes: stats.drop_episodes,
        longest_write_ms: stats.longest_write_ms,
        writing_for_ms: stats.writing_for_ms,
        sink_errors: stats.sink_errors,
        carried_at_previous_exec: stats.carried_at_previous_exec,
        lost_at_previous_exec: stats.lost_at_previous_exec,
    }
}

/// A replicated snapshot row as the control protocol reports it. Plan 32
/// §0.4's `origin` is a small integer in the row and a word on the wire,
/// so a reader never has to know that 1 means "a policy's own".
/// The listing path's counters in the protocol's shape (plan 40 §4.11).
pub(crate) fn readdir_status(s: &crate::view::ListingStats) -> api::ReaddirStatus {
    api::ReaddirStatus {
        hint_hits: s.hint_hits,
        cold_scans: s.cold_scans,
        cold_scan_entries: s.cold_scan_entries,
        lost_cookies: s.lost_cookies,
        cookie_collisions: s.cookie_collisions,
        hint_bytes: s.hint_bytes,
        open_streams: s.open_streams,
        pinned_dirs: s.pinned_dirs,
        pinned_bytes: s.pinned_bytes,
        exempt_bytes: s.exempt_bytes,
        pin_overflows: s.pin_overflows,
    }
}

pub(crate) fn snapshot_status(row: constellation_meta::SnapshotRow) -> api::SnapshotStatus {
    let seq = snapshot::SnapshotRoot::parse(&row.root_hash)
        .ok()
        .map(|root| root.seq);
    api::SnapshotStatus {
        seq,
        id: row.id,
        path: row.path,
        name: row.name,
        root_hash: row.root_hash,
        created_unix_ms: row.created_unix_ms,
        origin: match row.origin {
            0 => "manual".to_string(),
            1 => "auto".to_string(),
            other => format!("unknown({other})"),
        },
        policy_ino: row.policy_ino,
        held: row.held,
        held_by: row.held_by.filter(|by| !by.is_empty()),
        creator: row.creator,
        refer_bytes: row.refer_bytes,
        ..Default::default()
    }
}

/// How long a `check` of `view.unmount` is answered after at most: the CSI driver
/// gives a call 30 s, and learns the files' names only from an answer.
const LOOK_ANSWER: Duration = Duration::from_secs(20);

/// The views that a `check` looks at now, each on a thread of its own.
#[derive(Default)]
pub(crate) struct Looks(Arc<Mutex<BTreeSet<u64>>>);

/// `view`'s entry in [`Looks`].
struct Look(Arc<Mutex<BTreeSet<u64>>>, u64);

impl Drop for Look {
    fn drop(&mut self) {
        self.0.lock().unwrap().remove(&self.1);
    }
}

impl Looks {
    /// What `publish` leaves, if it is done within `wait`; `None` if not. It goes
    /// on then, and until it is done `view` gets no second one.
    fn look(
        &self,
        view: u64,
        wait: Duration,
        publish: impl FnOnce() -> Vec<String> + Send + 'static,
    ) -> Option<Vec<String>> {
        if !self.0.lock().unwrap().insert(view) {
            return None;
        }
        let look = Look(self.0.clone(), view);
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let left = publish();
            drop(look);
            let _ = tx.send(left);
        });
        rx.recv_timeout(wait).ok()
    }
}

/// How long one listing asks the bucket for the contents of kept changes.
const KEPT_CONTENTS_WITHIN: Duration = Duration::from_secs(10);

/// [`api::KeptAsideEntry::contents`] of a change that writes `manifests`.
pub(super) async fn kept_contents(
    store: &ChunkStore,
    cache: &DiskCache,
    manifests: &[&[u8]],
    deadline: tokio::time::Instant,
) -> &'static str {
    if manifests.is_empty() {
        return "";
    }
    match tokio::time::timeout_at(deadline, where_are(store, cache, manifests)).await {
        Ok(Ok(Contents::InBucket)) => "in S3",
        Ok(Ok(Contents::Here)) => "not in S3, on this node's disk",
        Ok(Ok(Contents::Elsewhere)) => {
            "not in S3 (the node that wrote them may still have them on its disk)"
        }
        Ok(Err(error)) => {
            tracing::warn!(%error, "the contents of a kept change could not be looked for");
            "not checked"
        }
        Err(_) => "not checked",
    }
}

/// Where the chunks of a kept change were found, the worst of them.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Contents {
    InBucket,
    Here,
    Elsewhere,
}

async fn where_are(
    store: &ChunkStore,
    cache: &DiskCache,
    manifests: &[&[u8]],
) -> anyhow::Result<Contents> {
    let mut worst = Contents::InBucket;
    for bytes in manifests {
        let hashes = match Manifest::decode(bytes)?.chunks {
            ChunkInfo::Inline(hashes) => hashes,
            ChunkInfo::Spilled(list) => {
                if store.has_chunk(&list).await? {
                    decode_chunk_list(&store.get_chunk(&list).await?)?
                } else if let Some(data) = cache.get(&list)? {
                    worst = worst.max(Contents::Here);
                    decode_chunk_list(&data)?
                } else {
                    return Ok(Contents::Elsewhere);
                }
            }
        };
        for hash in hashes.into_values() {
            if !store.has_chunk(&hash).await? {
                worst = worst.max(if cache.contains(&hash) {
                    Contents::Here
                } else {
                    Contents::Elsewhere
                });
            }
        }
    }
    Ok(worst)
}

impl EngineControl {
    /// `view.unmount`. The look at what cannot be published comes before the
    /// mount goes, while its user can still read the files. (Writes made after
    /// it are not covered: the view's end tries them, and says what it loses.)
    /// Forced, the unmount waits for no such look; a `check` is the look alone.
    pub(crate) fn unmount_view(&self, p: &api::ViewUnmountParams) -> Result<String, ControlError> {
        if p.check || !p.force {
            let (views, closing) = (self.host.views(), self.host.closing());
            let there = views.iter().map(|v| (v.id, &*v.mountpoint));
            // (The mount of a closing one is gone already.)
            let view = the_view_meant(p, there, &closing).filter(|id| !closing.contains(id));
            // (A handover takes the views out of here; they go on.)
            if p.check && self.host.handover_status().upgrading {
                return Err(ControlError::unavailable("the engine is being upgraded"));
            }
            if p.check && view.is_none() {
                return Err(ControlError::not_found(format!(
                    "no view mounted at {}",
                    p.mountpoint.display()
                )));
            }
            // (Who asked gives up on a daemon that is silent for the limit.)
            let stall = crate::shutdown_stall_limit() / 2;
            let left = match view {
                None => Vec::new(),
                Some(id) if p.check => {
                    let engine = self.engine.clone();
                    let publish = move || engine.publish_left(Some(id), stall, false);
                    let left = self.looks.look(id, LOOK_ANSWER, publish);
                    left.ok_or_else(|| {
                        let view = views.iter().find(|v| v.id == id);
                        let view = view.and_then(|v| v.view.as_ref());
                        let files = view.map_or_else(Vec::new, |v| v.unpublished_files());
                        ControlError::unavailable(format!(
                            "still trying to publish the writes of {}",
                            crate::node::some_files(&files)
                        ))
                    })?
                }
                Some(id) => self.engine.publish_left(Some(id), stall, false),
            };
            if !left.is_empty() {
                return Err(ControlError::new(
                    ErrorKind::Conflict,
                    format!(
                        "{} stays mounted: the writes of {} could not be published and would be \
                         lost. Copy out what you need and rewrite, empty or delete the files, or \
                         unmount with --force",
                        p.mountpoint.display(),
                        crate::node::some_files(&left)
                    ),
                ));
            }
        }
        if p.check {
            return Ok("no writes wait to be published".into());
        }
        self.host.unmount(p)
    }

    /// `ino` for a person: its path, if it has one, and its number.
    fn name_of(&self, ino: constellation_fs_core::Ino) -> String {
        match self.meta.path_of(ino) {
            // `/` is what an unlinked file's path is, too.
            Ok(path) if path != "/" => format!("{path} (inode {ino})"),
            _ => format!("inode {ino}"),
        }
    }

    /// Force the subtree's pending data and journal through before a clone
    /// reads its source, under the root write lease that the caller has
    /// taken. (`quota.set` takes only the lease.)
    /// Snapshot rows do *not* come through here — they execute at
    /// whichever node holds the lease ([`Self::snapshot_batch`], plan 32
    /// Step 0.1), so taking, deleting or holding a snapshot never moves
    /// it.
    pub(crate) fn namespace_barrier(&self, path: &str) -> std::result::Result<(), String> {
        let ino = self
            .meta
            .resolve_path(path)
            .map_err(|error| error.to_string())?
            .unwrap_or(constellation_fs_core::types::ROOT_INO);
        let (reply, receive) = tokio::sync::oneshot::channel();
        self.sync_tx
            .send(sync::SyncRequest::Barrier {
                ino,
                forwarded: false,
                reply,
            })
            .map_err(|_| "sync task is not running".to_string())?;
        tokio::task::block_in_place(|| self.rt.block_on(receive))
            .map_err(|_| "snapshot barrier stopped".to_string())?
            .map_err(String::from)
    }

    /// What the answer of a call that journals its rows here waits with.
    fn control_ack(&self) -> ControlAck {
        ControlAck {
            meta: self.meta.clone(),
            tx: self.sync_tx.clone(),
            lease: self.lease.clone(),
        }
    }

    /// Have the authority core run a command on a delegation, and answer once
    /// every row journaled so far, the command's own among them, is on this
    /// node's disk and as safe as an acknowledged mutation's. An operator acts
    /// on this answer (repairs, or deletes, the node that was given up): a
    /// power loss here must not bring the ended stream back afterwards. A
    /// refusal waits as well: it may say what was done before it.
    fn run_on_delegation(
        &self,
        request: impl FnOnce(
            tokio::sync::oneshot::Sender<std::result::Result<String, String>>,
        ) -> sync::SyncRequest,
    ) -> std::result::Result<String, String> {
        let ack = self.control_ack();
        let begun = ack.begin();
        let (reply, receive) = tokio::sync::oneshot::channel();
        self.sync_tx
            .send(request(reply))
            .map_err(|_| "sync task is not running".to_string())?;
        tokio::task::block_in_place(|| {
            // The core stopped with the command: it may have run.
            let result = self.rt.block_on(receive).map_err(|_| {
                let check = DELEGATIONS;
                OutcomeUnknown { check }.to_string()
            })?;
            let safe = ack
                .persist(DELEGATIONS)
                .and_then(|()| ack.wait(ack.since(&begun), DELEGATIONS));
            match safe {
                Ok(()) => result,
                Err(unknown) => {
                    let (Ok(said) | Err(said)) = result;
                    Err(format!("{unknown}. The command said: {said}"))
                }
            }
        })
    }

    /// Plan 32 Step 0.1: run snapshot row operations as one batch at the
    /// root-lease holder (here, forwarded to it, or here after taking a
    /// free lease) and return the per-item results in item order. The
    /// same API the scheduler reaches through
    /// [`crate::Engine::snapshot_batches`] without a control round trip.
    pub fn snapshot_batch(
        &self,
        items: Vec<snapshot_batch::SnapshotItem>,
    ) -> std::result::Result<Vec<snapshot_batch::ItemResult>, String> {
        let batches = self.engine.snapshot_batches().clone();
        // One control request is one batch and one attempt: the caller
        // (a person, or the CLI) retries with a new request.
        let rid = batches.next_rid();
        tokio::task::block_in_place(|| self.rt.block_on(batches.submit(rid, items)))
            .map_err(|error| format!("{error:#}"))
    }

    /// A batch of one, whose single result the caller interprets.
    fn snapshot_item(
        &self,
        item: snapshot_batch::SnapshotItem,
    ) -> std::result::Result<snapshot_batch::ItemResult, String> {
        self.snapshot_batch(vec![item])?
            .pop()
            .ok_or_else(|| "the snapshot batch returned no result".to_string())
    }

    /// Assemble the pruner's dependency bundle from the daemon's shared
    /// handles (plan 22). `replica_lag` is derived from the sync task's
    /// heartbeat.
    pub(crate) fn prune_deps(&self) -> crate::prune::PruneDeps {
        use std::sync::atomic::Ordering;
        let lag = std::time::Duration::from_millis(
            crate::prune::wait_ms().saturating_sub(self.last_sync_ms.load(Ordering::Relaxed)),
        );
        crate::prune::PruneDeps {
            store: self.store.clone(),
            meta: self.meta.clone(),
            sync_tx: self.sync_tx.clone(),
            lease: self.lease.clone(),
            forward: self.forward.clone(),
            node_id: self.node_id,
            lease_mode: self.lease_mode,
            read_only_member: self.read_only_member,
            departed: self.departed.clone(),
            epoch_frozen: Some(self.epochs.writes_refused.clone()),
            stats: self.prune_stats.clone(),
            replica_lag: lag,
        }
    }

    /// What `status` shows of the [`constellation_meta::GivenAgainNote`]. A read that fails
    /// says so: never "nothing".
    fn old_contents_status(&self) -> Option<api::OldContentsStatus> {
        match self.meta.given_again_note() {
            Ok(note) => note.map(|n| api::OldContentsStatus {
                warning: api::OLD_CONTENTS_WARNING.into(),
                epoch: n.epoch,
                first_number: n.from,
                found_unix_ms: n.found_unix_ms,
                times: n.times,
                kept_changes: n.kept,
                error: None,
            }),
            Err(e) => Some(api::OldContentsStatus {
                warning: "could not read whether this node may show OLD file contents; keep its \
                          state folder"
                    .into(),
                error: Some(e.to_string()),
                ..Default::default()
            }),
        }
    }

    /// What `status` shows of the kept changes. A read that fails says
    /// so: never "nothing".
    fn kept_aside_status(&self, numbers_given_again: u64) -> Option<api::KeptAsideStatus> {
        const SHOWN: usize = 50;
        let list = self.kept_aside();
        let (rows, bytes) = self.meta.kept_aside_size();
        // (With the changes of the queue that were set aside, which take no row there.)
        let count = (list.as_ref()).map_or(rows, |list| rows.max(list.entries.len() as u64));
        let mut error = None;
        let changes: Vec<String> = match list {
            Ok(list) => (list.entries.iter().take(SHOWN))
                .map(|e| {
                    let what = e.changes.join(", ");
                    // (A change of the queue has no place in a journal.)
                    if e.epoch == 0 {
                        return format!("{}:{} {what}", e.kept_on, e.id);
                    }
                    format!("{}:{}:{}-{} {what}", e.kept_on, e.epoch, e.first, e.last)
                })
                .collect(),
            Err(e) => {
                error = Some(e.to_string());
                Vec::new()
            }
        };
        let (not_yet_judged, not_yet_judged_bytes) =
            self.meta.kept_aside_waiting_size().unwrap_or_else(|e| {
                error = Some(e.to_string());
                (0, 0)
            });
        let any = count > 0 || not_yet_judged > 0 || numbers_given_again > 0 || error.is_some();
        any.then_some(api::KeptAsideStatus {
            count,
            not_yet_judged,
            not_yet_judged_bytes,
            bytes,
            numbers_given_again,
            changes,
            error,
        })
    }

    /// What a node that has just left says of the changes it keeps: the
    /// daemon ends now, and nothing can list them until the next version.
    fn kept_after_leave(&self) -> String {
        let folder = "do not delete its state directory (listing and exporting them without a \
                      running node comes with the next version)";
        match self.kept_aside() {
            Ok(list) if list.entries.is_empty() && list.not_yet_judged == 0 => String::new(),
            Ok(list) => {
                let mut out = format!(
                    "\n{} kept change(s) stay on this node and are not in the shared log: {folder}",
                    list.entries.len()
                );
                if list.not_yet_judged > 0 {
                    out.push_str(&format!(
                        "\n{} more were not judged: the log was not read far enough",
                        list.not_yet_judged
                    ));
                }
                for e in &list.entries {
                    out.push_str(&format!("\n  {}", e.changes.join(", ")));
                }
                out
            }
            Err(e) => {
                format!("\nwhether changes are kept on this node cannot be read ({e}): {folder}")
            }
        }
    }

    /// `node.kept_aside`.
    pub(crate) fn kept_aside(&self) -> Result<api::KeptAsideList, ControlError> {
        let unreadable =
            |e: MetaError| ControlError::failed(format!("reading the kept changes: {e}"));
        let deadline = tokio::time::Instant::now() + KEPT_CONTENTS_WITHIN;
        let contents = |change: &StoredChange| {
            let manifests: Vec<_> = (change.manifests().iter()).map(|c| c.manifest).collect();
            let store = ChunkStore::new(self.store.clone());
            let found = kept_contents(&store, &self.cache, &manifests, deadline);
            self.rt.block_on(found).to_owned()
        };
        let mut entries = Vec::new();
        for e in self.meta.kept_aside().map_err(unreadable)? {
            // (One that the log has shown since is gone.)
            let Some(change) = self.meta.stored_change(&e.id).map_err(unreadable)? else {
                continue;
            };
            entries.push(api::KeptAsideEntry {
                contents: contents(&change),
                fingerprint: change.fingerprint(),
                id: e.id,
                kept_on: self.node_id,
                origin: e.origin,
                size: e.size,
                epoch: e.epoch,
                first: e.first,
                last: e.last,
                at_ms: e.at_ms,
                refused: e.refused,
                changes: e.changes,
            });
        }
        // A change of this node's queue that must not run any more: the operation alone.
        for change in self.meta.stored_set_aside().map_err(unreadable)? {
            entries.push(api::KeptAsideEntry {
                contents: contents(&change),
                fingerprint: change.fingerprint(),
                kept_on: self.node_id,
                origin: change.origin(),
                at_ms: change.since().saturating_mul(1_000),
                refused: true,
                changes: change.reasons(),
                id: change.id,
                ..api::KeptAsideEntry::default()
            });
        }
        let not_yet_judged = self.meta.kept_aside_waiting().map_err(unreadable)?;
        Ok(api::KeptAsideList {
            not_yet_judged,
            entries,
        })
    }

    /// The manifest of the file (`ino`, where there is more than one) that the
    /// change `id` wrote: the last, where it wrote it more than once.
    pub(crate) fn kept_aside_manifest(
        &self,
        id: &str,
        ino: Option<u64>,
    ) -> Result<Vec<u8>, ControlError> {
        let change = self
            .meta
            .stored_change(id)
            .map_err(|e| ControlError::failed(format!("reading the kept changes: {e}")))?
            .ok_or_else(|| ControlError::not_found(format!("no kept change {id}")))?;
        let mut files = std::collections::BTreeMap::new();
        for content in change.manifests() {
            files.insert(content.ino, content.manifest.to_vec());
        }
        if let Some(ino) = ino {
            return files.remove(&ino).ok_or_else(|| {
                ControlError::not_found(format!("change {id} wrote no content to inode {ino}"))
            });
        }
        if files.len() > 1 {
            let inos: Vec<_> = files.keys().collect();
            return Err(ControlError::invalid(format!(
                "change {id} wrote more than one file: name the inode, one of {inos:?}"
            )));
        }
        files.into_values().next().ok_or_else(|| {
            ControlError::not_found(format!(
                "change {id} wrote no file content: it is what `kept-aside` lists"
            ))
        })
    }

    /// `node.unshipped`. A read that fails is an error, never "nothing".
    pub(crate) fn unshipped(&self) -> Result<api::UnshippedReport, ControlError> {
        let held = self
            .meta
            .unshipped()
            .map_err(|e| ControlError::failed(format!("reading what is not shipped: {e}")))?;
        Ok(api::UnshippedReport {
            journal: held.journal,
            uploads: held.uploads,
            replays: held.replays,
            held_for_others: held.held_for_others,
            kept: held.kept,
            set_aside: held.set_aside,
            awaiting_log: held.awaiting_log,
            unpublished: self.engine.failed_count(),
            not_yet_judged: held.not_yet_judged,
        })
    }

    /// `node.status`: with what [`Self::unshipped`] says. That scans the copies
    /// held for other nodes, so the samples of the stats stream go without.
    pub(crate) fn node_status(&self) -> api::StatusReport {
        let unshipped = self
            .unshipped()
            .inspect_err(|error| tracing::warn!(%error, "status: what is pending is unknown"))
            .ok();
        let held = self.meta.held_for_others();
        let status = self.status();
        let mut pending = api::pending_line(unshipped.as_ref(), &status.held.not_read);
        // A node that cannot follow the log must not read as settled.
        if status.cannot_follow_log.is_some() && pending == api::NOTHING_PENDING {
            pending = "what is pending: unknown while this node cannot follow the log".into();
        }
        api::StatusReport {
            pending,
            unshipped,
            unpublished: self.engine.failed_files(100),
            held_epochs: held.ok().map(|held| held.epochs),
            ..status
        }
    }

    /// The journal rows that wait for the recovery after this node lost its lease.
    fn stranded_records(&self) -> Result<u64, constellation_meta::MetaError> {
        if self.meta.kv_get("lease_lost")?.as_deref() != Some("1") {
            return Ok(0);
        }
        self.meta.unmarked_journal_len()
    }

    pub(crate) fn status(&self) -> api::StatusReport {
        let (mounts, fuse) = self.mounts_and_fuse();
        let core = self.core.lock().unwrap().clone();
        let stats = core.stats;
        let speculation = (
            stats.speculation_rolled_back,
            stats.stranded_replayed,
            stats.replay_conflicts,
        );
        let gate_pending = self.lease.gate_pending();
        let usage = self.cache.usage();
        let memory = self.cache.memory_stats().unwrap_or_default();
        let mut p0_lease = self.lease.status();
        p0_lease.waiting_for_group =
            core.ack
                .last_group_wait
                .as_ref()
                .map(|w| api::WaitingForGroupStatus {
                    epoch: w.epoch,
                    waited_ms: w.waited_ms,
                    sources: w.sources.clone(),
                    refused_by: w.refused_by.clone(),
                    advice: w.advice.clone(),
                    asking: w.asking,
                    asked_ms_ago: w.asked_ms_ago,
                });
        let designations = self.list_designations();
        let mut epoch = self.epochs.status();
        epoch.writes_stopped = core.ack.writes_stopped.map(str::to_owned);
        if let Some(waits) = core.ack.close_waits.filter(|w| !w.hold_ended_here) {
            epoch.close_waits_for = Some(waits.carrier);
        }
        epoch.promise_puts = stats.promise_puts;
        epoch.promise_requests_answered = stats.promise_requests_answered;
        epoch.promise_requests_refused = stats.promise_requests_refused;
        epoch.promise_checks = stats.promise_checks;
        epoch.takeovers_refused_promises = stats.takeovers_refused_promises;
        epoch.promise_flush_exempt = stats.promise_flush_exempt;
        epoch.stale_claims = stats.epoch_stale_claims;
        epoch.streamed_ahead = stats.epoch_streamed_ahead;
        epoch.streamed_installed = stats.epoch_streamed_installed;
        epoch.forwards_streamed = stats.epoch_forwards_streamed;
        epoch.handoffs_behind = stats.epoch_handoffs_behind;
        let coop = self.coop.report();
        let s3_coop = coop.per_source.iter().find(|s| s.id == "s3").cloned();
        let peer_snap = self.peers.snapshot();
        let connected_to: std::collections::BTreeSet<u64> = peer_snap
            .iter()
            .filter(|p| p.connected)
            .map(|p| p.node_id)
            .collect();
        let mut peers: Vec<api::PeerStatus> = Vec::with_capacity(1 + peer_snap.len());
        // S3 is always first so operators can compare the durable path
        // against peer lat/BW/hit% in the same table.
        peers.push(api::PeerStatus {
            node_id: 0,
            connected: true,
            hostname: Some("S3".into()),
            coop: s3_coop,
            s3: true,
            path: String::new(),
            ..Default::default()
        });
        peers.extend(peer_snap.into_iter().map(|p| {
            let addrs = peer_addr_strings(&p.addr);
            let designations: Vec<String> = designations
                .iter()
                .filter(|d| d.designee == p.node_id)
                .map(|d| d.path.clone())
                .collect();
            let coop = coop
                .per_source
                .iter()
                .find(|s| s.id == format!("peer-{}", p.node_id))
                .cloned();
            let path = match p.path {
                constellation_net::PathKind::Unknown => coop
                    .as_ref()
                    .map(|c| c.path.clone())
                    .filter(|s| !s.is_empty() && s != "unknown")
                    .unwrap_or_else(|| "unknown".into()),
                other => other.as_str().into(),
            };
            api::PeerStatus {
                node_id: p.node_id,
                connected: p.connected,
                rtt_ms: p.rtt_ms,
                last_seen_ms: p.last_seen.map(|t| t.elapsed().as_millis() as u64),
                hostname: (!p.hostname.is_empty()).then_some(p.hostname.clone()),
                version: (!p.version.is_empty()).then_some(p.version.clone()),
                pubkey: Some(p.pubkey_hex.clone()),
                endpoint_id: Some(p.addr.id.to_string()),
                addrs,
                created_unix: (p.created_unix > 0).then_some(p.created_unix),
                p2p_updated_unix: p.p2p_updated_unix,
                ro: p.ro,
                epoch_member: epoch.members.contains(&p.node_id),
                designations,
                coop,
                s3: false,
                path,
                paths: paths::status(self.peers.path_summary(p.node_id)),
                core_connected: core.connected_links.contains(&p.node_id),
                heard_unanswering: core.heard_unanswering.contains(&p.node_id),
            }
        }));
        let p2p = api::P2pStatus {
            enabled: self.peers.is_enabled(),
            node_addr: self
                .peers
                .node_addr()
                .and_then(|a| serde_json::to_string(&a).ok()),
            relay: self.peers.relay_label(),
            dial_stalled: self.peers.dial_stalled(),
            peers,
        };
        let mut not_read = Vec::new();
        let enrolled = if self.departed.load(std::sync::atomic::Ordering::Relaxed) {
            Some(false)
        } else {
            let left = self.meta.kv_get("left");
            held::read_or_none("enrolled", left, &mut not_read)
                .map(|left| left.as_deref() != Some("1"))
        };
        let stranded = self.stranded_records();
        let stranded = held::read_or_none("stranded_records", stranded, &mut not_read);
        let backlog = constellation_meta::MetaStore::journal_len(&*self.meta);
        let backlog = held::read_or_none("journal_backlog", backlog, &mut not_read);
        let uploads = self.meta.pending_upload_count();
        let uploads = held::read_or_none("pending_uploads", uploads, &mut not_read);
        let counts = self.meta.speculation_counts();
        let counts = held::read_or_none("speculation", counts, &mut not_read);
        let quota = constellation_meta::MetaStore::quota(&*self.meta);
        let quota = held::read_or_none("quota", quota, &mut not_read);
        let damaged = self.staging_budget.damaged_files();
        let staging_damaged_latest = damaged.latest.iter().map(|ino| self.name_of(*ino));
        api::StatusReport {
            kept_aside: self.kept_aside_status(stats.numbers_given_again),
            old_contents: self.old_contents_status(),
            cannot_follow_log: core.cannot_follow.map(|seq| {
                format!(
                    "{} (log segment {seq})",
                    constellation_authority::core::CANNOT_FOLLOW_WARNING
                )
            }),
            gc: self.gc_status(),
            handover: self.host.handover_status(),
            fs_uuid: self.fs_uuid.clone(),
            backend: self.backend.clone(),
            mounts,
            node_id: self.node_id,
            version: self.version.clone(),
            enrolled,
            leave: match (
                self.lease.leave_gate.state(),
                &core.delegation.leave_waits_on,
            ) {
                (Some(state), _) => Some(state.to_owned()),
                (None, Some(what)) => Some(format!("leaving, waits for {what}")),
                (None, None) => None,
            },
            // (Of an engine that doesn't say so, a controller pod is kept.)
            leave_waits_for_held: true,
            uptime_s: self.started.elapsed().as_secs(),
            pending: api::pending_line(None, &[]),
            unshipped: None,
            unpublished: Vec::new(),
            held_epochs: None,
            spool: api::SpoolStatus {
                journal_backlog: backlog,
                head_seq: core.ship.as_ref().map(|s| s.head_seq).unwrap_or(0),
                conflicts: stats.conflicts,
                last_ship_error: core.last_error.clone(),
                ship_rounds_completed: stats.rounds_completed,
                // Plan 30 M5: a round is never cancelled by a request any
                // more (requests are events the round interleaves with).
                ship_rounds_cancelled: 0,
            },
            cache: api::CacheStatus {
                used_bytes: usage.used,
                budget_bytes: usage.budget,
                chunks: usage.entries as u64,
                pinned_bytes: usage.pinned,
                staging_bytes: self.staging_budget.used(),
                staging_budget_bytes: self.staging_budget.budget(),
                staging_damaged_files: damaged.count,
                staging_damaged_latest: staging_damaged_latest.collect(),
                staging_warning: (damaged.count > 0).then(|| {
                    "The local disk lost bytes that applications had written: the disk of the \
                     state directory is probably failing. Check it (kernel log, SMART) and \
                     replace it. A file whose writes were lost answered EIO at fsync or \
                     close and keeps its last committed content; nothing damaged was \
                     uploaded. If one still answers EIO, close it in every program that \
                     has it open, or write it again."
                        .to_string()
                }),
                memory_budget_bytes: memory.budget_bytes,
                memory_used_bytes: memory.used_bytes,
                memory_chunks: memory.entries,
                memory_protected_bytes: memory.protected_bytes,
                memory_hits: memory.hits,
                memory_misses: memory.misses,
                memory_coalesced: memory.coalesced,
                memory_evictions: memory.evictions,
                cache_verify: self.cache.verify_mode().as_str().to_string(),
                open_pins: self.cache.open_pin_total(),
            },
            lease: p0_lease,
            p2p,
            pins: self.list_pins(),
            designations,
            damaged_designations: self.designations.damaged(),
            unsent_nodes: self.unsent_nodes.lock().unwrap().clone(),
            epoch,
            reintegration: self.reintegration.snapshot(stranded, speculation.2),
            reship: api::ReshipStatus {
                superseded: stats.committed_superseded,
                tail_applied: stats.backup_tail_applied,
                tail_rid_done: stats.tail_done_skipped,
                appends_moved: stats.own_appends_moved,
                appends_returned: stats.own_appends_returned,
                stream_other_content: stats.stream_other_content,
                rows_left_ahead: stats.own_rows_left_ahead,
                tails_read_again: stats.tails_read_again,
                tail_diverged: stats.tail_diverged,
                gate_shut: core.gate_shut.clone(),
                duration_ms_max: stats.reship_duration_ms_max,
                sync_failed: stats.reship_sync_failed,
            },
            conflict_copies: {
                let copies = self.forward.copies();
                api::ConflictCopiesStatus {
                    made: copies.made,
                    last: (copies.last.into_iter())
                        .map(|path| api::ConflictCopy { path })
                        .collect(),
                }
            },
            speculation: {
                api::SpeculationStatus {
                    outstanding: counts.map(|c| c.outstanding),
                    pending_replay: counts.map(|c| c.pending_replay),
                    rolled_back: speculation.0,
                    stranded_replayed: speculation.1,
                    replay_conflicts: speculation.2,
                    local: counts.map(|c| c.local),
                    local_rolled_back: stats.local_rolled_back,
                    depositions: stats.depositions,
                    epoch_markers: stats.epoch_markers,
                    gate_pending,
                    copies_pending: core.copies.0,
                    copies_stalled: core.copies.1,
                    refused_settles_pending: core.settles.0,
                    refused_settles_stalled: core.settles.1,
                    committed_rolled_back: stats.committed_rolled_back,
                    member_copied: stats.rows_member_copied,
                    committed_superseded: stats.committed_superseded,
                    deleg_dropped: stats.deleg_dropped,
                    archive_dropped: stats.archive_dropped,
                    answered_lost: stats.answered_lost,
                }
            },
            held: {
                let mut status = held::status(&self.meta);
                let (ops, oldest_ms) = (stats.deps_cap_open, stats.deps_cap_oldest_ms);
                not_read.append(&mut status.not_read);
                status.waiting = held::waiting(&self.meta, ops, oldest_ms, &mut not_read);
                not_read.sort();
                not_read.dedup();
                status.not_read = not_read;
                status.drop_sessions_deferred = self.engine.drop_sessions_deferred();
                status.unread_lists = held::unread_lists(&self.meta, &self.upload);
                status
            },
            session: {
                let s = self.meta.session().stats();
                api::SessionStatus {
                    budget_ms: self.meta.session().budget().as_millis() as u64,
                    reads: s.reads,
                    fast: s.fast,
                    covered: s.covered,
                    waited: s.waited,
                    timeouts: s.timeouts,
                    degraded_held: s.degraded_held,
                    replay_blocked: s.replay_blocked,
                    waits_ms: s.waits_ms.to_vec(),
                    wait_ms_total: s.wait_ms_total,
                    raised: s.raised,
                    watermark_ttl_ms: self.meta.session().watermark_ttl().as_millis() as u64,
                    abandoned: s.abandoned,
                    voided_ended: s.voided_ended,
                }
            },
            roster: {
                let r = &core.roster;
                api::RosterStatus {
                    seq: r.seq,
                    complete: r.complete,
                    write_eligible: r.write_eligible.clone(),
                    heard: r.heard.clone(),
                    singleton: r.singleton,
                }
            },
            ack: {
                let a = &core.ack;
                let s = self.meta.session().stats();
                let gate = constellation_meta::gate_totals();
                let holds = self.meta.read_hold_stats();
                api::AckStatus {
                    removal_waits: a.removal_waits.as_ref().map(|w| api::RemovalWaitStatus {
                        backups: w.backups.clone(),
                        through: w.through,
                        waited_ms: w.waited_ms,
                    }),
                    ack_s3: core.ack_s3,
                    policy: a.policy.to_string(),
                    backups: a.backups.clone(),
                    candidate: a.candidate,
                    config_version: a.config_version,
                    durable: a.durable,
                    parked_acks: a.parked_acks as u64,
                    gated: self.lease.ack_gated(),
                    backing_holder: a.backing_holder,
                    backing_epoch: a.backing_epoch,
                    backing_acked: a.backing_acked,
                    sealed_epoch: a.sealed_epoch,
                    member_copies: a.member_copies as u64,
                    sealed_unread: a.sealed_unread,
                    role_unread: a.role_unread,
                    lone: a.lone,
                    ungated_shadows: a.ungated_shadows,
                    ungated_shadows_non_stealable: a.ungated_shadows_non_stealable,
                    ungated_unexpected: s.ungated_unexpected,
                    unjustified_ships: self.meta.unjustified_ships(),
                    tail_answer_gaps: stats.tail_answer_gaps,
                    read_holds: holds.holds,
                    read_holds_oldest_ms: holds.oldest_ms,
                    read_holds_refused: holds.refused,
                    read_holds_abandoned: holds.abandoned,
                    settled_eio: s.settled_eio,
                    settles_sent: a.settles_sent,
                    settled_abandoned: a.settled_abandoned,
                    settled_late_success: a.settled_late_success,
                    settled_local: a.settled_local,
                    client_unsettled_eio: a.client_unsettled_eio,
                    await_retry_settled: a.await_retry_settled,
                    inbox_halted: a.inbox_halted,
                    floor_lag: stats.floor_lag,
                    floor_pins: stats.floor_pins,
                    longest_step_ms: core.longest_step_ms,
                    longest_step_kind: core.longest_step_kind.to_string(),
                    recent_longest_step_ms: core.recent_longest_step_ms,
                    last_seal: a.last_seal.map(|r| api::SealStatus {
                        holder: r.holder,
                        epoch: r.epoch,
                        silent_ms: r.silent_ms,
                        attentive_ms: r.attentive_ms,
                        window_ms: r.window_ms,
                        at_unix_ms: r.at.0,
                    }),
                    backups_added: stats.backups_added,
                    backups_removed: stats.backups_removed,
                    reconfig_cas: stats.reconfig_cas,
                    singleton_bumps: stats.singleton_bumps,
                    backup_roster_rereads: stats.backup_roster_rereads,
                    lapse_rereads: stats.lapse_rereads,
                    backup_appends: stats.backup_appends,
                    backup_acks: stats.backup_acks,
                    backup_ack_timeouts: stats.backup_ack_timeouts,
                    acks_waited: stats.acks_waited,
                    ack_wait_ms_total: stats.ack_wait_ms_total,
                    hold_acks: stats.hold_acks,
                    hold_ack_wait_ms: stats.hold_ack_wait_ms,
                    acks_aborted: stats.acks_aborted,
                    streamed_ahead: stats.streamed_ahead,
                    streamed_installed: stats.streamed_installed,
                    streamed_dropped: stats.streamed_dropped,
                    awaited_log: stats.awaited_log,
                    awaited_log_streamed: stats.awaited_log_streamed,
                    awaited_log_streamed_deleg: stats.awaited_log_streamed_deleg,
                    own_record_uploads: stats.own_record_uploads,
                    own_rows_excused: stats.own_rows_excused,
                    held_for_upload: stats.held_for_upload,
                    backup_persisted: stats.backup_persisted,
                    seals: stats.seals,
                    backup_takeovers: stats.backup_takeovers,
                    backup_tail_applied: stats.backup_tail_applied,
                    s3_fast_takeovers: stats.s3_fast_takeovers,
                    dead_root_acquires: stats.dead_root_acquires,
                    ack_floor_waits: stats.ack_floor_waits,
                    ack_floor_capped: stats.ack_floor_capped,
                    ack_floor_capped_out: stats.ack_floor_capped_out,
                    ack_floor_cap_saved_ms: stats.ack_floor_cap_saved_ms,
                    stale_liveness_refusals: stats.stale_liveness_refusals,
                    epoch_carry_refused: stats.epoch_carry_refused,
                    refusals_journaled: stats.refusals_journaled,
                    unacked_replays_refused: stats.unacked_replays_refused,
                    reads_durability_blocked: s.durability_blocked,
                    classes: a
                        .classes
                        .iter()
                        .map(|(name, n)| (name.to_string(), *n))
                        .collect(),
                    store_priority_lock_waits: gate.priority_lock_waits,
                    store_priority_lock_wait_us: gate.priority_lock_wait_us,
                    store_priority_lock_wait_max_us: gate.priority_lock_wait_max_us,
                    store_priority_syncs: gate.priority_syncs,
                    store_priority_sync_us: gate.priority_sync_us,
                    store_writer_lock_waits: gate.writer_lock_waits,
                    store_writer_lock_wait_us: gate.writer_lock_wait_us,
                    store_writer_lock_wait_max_us: gate.writer_lock_wait_max_us,
                }
            },
            delegation: {
                let v = &core.delegation;
                // (One read, and no wait: this is a diagnostic.)
                let (table, table_error) = match self.delegation_rows() {
                    Ok(table) => (table, None),
                    Err(error) => (Default::default(), Some(error)),
                };
                let reads = self.meta.read_fault_stats();
                api::DelegationReport {
                    enabled: core.delegation_enabled,
                    table: self.table_status(&table),
                    streams: self.stream_status(&table),
                    reads: api::OwnershipReadStatus {
                        errors: reads.errors,
                        waiting_ms: reads
                            .waiting
                            .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX)),
                        last_error: reads.last,
                        store_faults: reads.store_fault.as_ref().map_or(0, |f| f.count),
                        last_store_fault: reads.store_fault.as_ref().map(|f| f.what.clone()),
                        last_store_fault_ms: reads.store_fault.as_ref().map(|f| f.at_ms),
                        table_error,
                    },
                    mine: v.mine.clone(),
                    gens: v.gens.clone(),
                    install_waiting: v
                        .install_waiting
                        .iter()
                        .map(|(dirs, gen, waited_ms, ended)| api::InstallWaitingStatus {
                            dirs: dirs.clone(),
                            gen: *gen,
                            waited_ms: *waited_ms,
                            ended: ended.clone(),
                        })
                        .collect(),
                    standing: self.standing_streams(&v.standing),
                    grants_waiting: self.grants_waiting(&v.grants_waiting),
                    install_waits: stats.deleg_install_waits_end,
                    install_wait_ms: stats.deleg_install_wait_ms,
                    install_wait_max_ms: stats.deleg_install_wait_max_ms,
                    release_waiting: v.release_waiting.clone(),
                    root_own: api::RootOwnStatus {
                        granted: stats.place_root_own_granted,
                        released_by_dwell: stats.place_root_own_released,
                        released_for_cross_own: stats.root_own_released_for_cross_own,
                        released_for_cross_forwarded: stats.root_own_released_for_cross_forwarded,
                        archive_waits_elsewhere: stats.root_own_archive_waits_elsewhere,
                        answers: stats.root_own_answers,
                        holds: stats.root_own_holds,
                        skipped: stats.place_skipped_root_own,
                        skipped_no_peer: stats.place_skipped_root_own_no_peer,
                        released_singleton: stats.place_root_own_released_singleton,
                        skipped_backup: stats.place_skipped_root_own_backup,
                        released_backup: stats.root_own_released_backup,
                        commit_waits: stats.root_own_commit_waits,
                        commit_wait_ms_max: stats.root_own_commit_wait_ms_max,
                        resumed_rows: stats.root_own_resumed,
                        self_sends: stats.self_sends,
                        inbox_refusals: stats.holder_inbox_refusals_own_root,
                    },
                    sticky: sticky_status(v, &stats.sticky_ended, |dir| {
                        self.meta.path_of(dir).unwrap_or_default()
                    }),
                    handovers: api::StickyHandoverStatus {
                        requested: stats.deleg_handovers_requested,
                        granted: stats.place_handover_granted,
                        expired: stats.place_handover_expired,
                        grant_dropped: stats.place_handover_grant_dropped,
                        held_by_tenure: stats.place_handover_tenure,
                        ineligible: stats.place_handover_ineligible,
                        root_keys: stats.place_handover_root_keys,
                        holder_waits: stats.deleg_handover_waits,
                        holder_released: stats.deleg_handover_released,
                        holder_ignored: stats.deleg_handover_ignored,
                        holder_expired: stats.deleg_handover_expired,
                        holder_given_up: stats.deleg_handover_given_up,
                    },
                    waiting: v
                        .waiting
                        .iter()
                        .map(|w| api::WaitingGenerationStatus {
                            gen: w.gen,
                            dirs: w.dirs.clone(),
                            delegate: w.delegate,
                            waited_ms: w.waited_ms,
                            delegate_heard_ms: w.delegate_heard_ms,
                            tail: w.tail.map(|(from, cursor, end)| api::TailInHandStatus {
                                from,
                                cursor,
                                end,
                            }),
                            members: w
                                .members
                                .iter()
                                .map(|m| api::WaitingMemberStatus {
                                    node: m.node,
                                    strict: m.strict,
                                    previous_root: m.previous_root,
                                    asked_ms: m.asked_ms,
                                    failed_ms: m.failed_ms,
                                    answered_ms: m.answered_ms,
                                    heard_ms: m.heard_ms,
                                })
                                .collect(),
                        })
                        .collect(),
                    executed: stats.deleg_executed,
                    fast_path_executed: core.delegation_fast_path_executed,
                    fast_path_routed: core.delegation_fast_path_routed,
                    fast_path_fenced: core.delegation_fast_path_fenced,
                    forwarded_to_delegate: stats.deleg_forwarded,
                    deps_waits: stats.deleg_deps_waits,
                    parked_expired: stats.deleg_parked_expired,
                    lapsed: stats.deleg_lapsed,
                    not_owner: stats.deleg_not_owner,
                    installed: stats.deleg_installed,
                    streamed_txs: stats.deleg_streamed_txs,
                    stream_refused: stats.deleg_stream_refused,
                    renewals: stats.deleg_renewals,
                    renewals_refused: stats.deleg_renewals_refused,
                    renewals_off_core: stats.deleg_renewals_off_core,
                    lapses_during_freeze: stats.deleg_lapses_frozen,
                    last_freeze_ms: stats.deleg_last_freeze_ms,
                    last_freeze_gen: stats.deleg_last_freeze_gen,
                    lapses_root_silent: stats.deleg_lapses_root_silent,
                    last_silent_gen: stats.deleg_last_silent_gen,
                    grants_lost: stats.deleg_grants_lost,
                    recalls_received: stats.deleg_recalls_received,
                    delegated: stats.deleg_delegated,
                    appended_txs: stats.deleg_appended_txs,
                    stream_refusals: stats.deleg_stream_refusals,
                    deps_refused: stats.deleg_deps_refused,
                    cross_subtree: stats.deleg_cross_subtree,
                    recalls_sent: stats.deleg_recalls_sent,
                    recalls_drained: stats.deleg_recalls_drained,
                    recalls_expired: stats.deleg_recalls_expired,
                    reclaimed: stats.deleg_reclaimed,
                    ended: stats.deleg_ended,
                    deps_overflow_holds: stats.deps_overflow_holds,
                    floor_truncated: self.meta.session().stats().floor_truncated,
                    floor_join_truncated: constellation_meta::locks::floor_join_truncated(),
                    exec_parked: stats.deleg_exec_parked,
                    stranded: stats.local_rolled_back,
                    kinds: v.kinds.clone(),
                    backups: v.backups.clone(),
                    placement: core.placement_top.clone(),
                    inherited: stats.deleg_inherited,
                    released_no_row: stats.deleg_released_no_row,
                    refused_designated: stats.deleg_refused_designated,
                    designated: stats.deleg_designated,
                    redelegated: stats.deleg_redelegated,
                    seals_sent: stats.deleg_seals_sent,
                    sealed_drained: stats.deleg_sealed_drained,
                    restreams: stats.deleg_restreams,
                    backup_appends: stats.deleg_backup_appends,
                    backup_acks: stats.deleg_backup_acks,
                    backups_sealed: stats.deleg_backups_sealed,
                    seal_holds_lifted: stats.deleg_seal_holds_lifted,
                    sealed_backups_replaced: stats.deleg_sealed_backups_replaced,
                    acks_parked: stats.deleg_acks_parked,
                    lost_deps_stopped: stats.deleg_lost_deps_stopped,
                    append_deps_lost: stats.deleg_append_deps_lost,
                    append_skipped: stats.deleg_append_skipped,
                    append_uncompleted: stats.deleg_append_uncompleted,
                    append_over_refusal: stats.deleg_append_over_refusal,
                    drain_deps_waits: stats.deleg_drain_deps_waits,
                    designee_syncs: stats.deleg_designee_syncs,
                    designee_sync_failures: stats.deleg_designee_sync_failures,
                    backup_persisted: stats.deleg_backup_persisted,
                    backup_seals: stats.deleg_backup_seals,
                    place_evaluations: stats.place_evaluations,
                    place_delegated: stats.place_delegated,
                    place_recalled: stats.place_recalled,
                    place_skipped_cooldown: stats.place_skipped_cooldown,
                    place_skipped_unreachable: stats.place_skipped_unreachable,
                    place_skipped_designated: stats.place_skipped_designated,
                    read_index_served: stats.deleg_read_index_served,
                    read_grants: stats.deleg_read_grants,
                    root_answers_off_core: core.delegation_root_answers_off_core,
                    root_answers_deferred: core.delegation_root_answers_deferred.clone(),
                    off_core_answers_applied: stats.deleg_off_core_answers_applied,
                    root_probes: core.delegation_root_probes[0],
                    root_probes_live: core.delegation_root_probes[1],
                    root_probes_deposed: core.delegation_root_probes[2],
                    root_probes_withheld: core.delegation_root_probes[3],
                }
            },
            cto: {
                let d = self.meta.read_delegations();
                let c = d.stats();
                api::CtoStatus {
                    strict: self.engine.cto_strict(),
                    grants_enabled: core.read_delegations,
                    strict_reads: c.strict_reads,
                    holder_local: c.holder_local,
                    delegation_local: c.delegation_local,
                    read_index: c.read_index,
                    s3_tail: c.s3_tail,
                    degraded: c.degraded,
                    unserved: c.unserved,
                    read_index_ms_total: c.read_index_ms_total,
                    read_index_ms: c.read_index_ms.to_vec(),
                    renewals: c.renewals,
                    delegations_installed: c.delegations_installed,
                    delegations_raced: c.delegations_raced,
                    delegations_held: d.held_count() as u64,
                    recalled: c.recalled,
                    read_index_served: stats.read_index_served,
                    read_index_refused: stats.read_index_refused,
                    grants: c.grants,
                    live_grants: d.live_grants(),
                    recalls_sent: stats.recalls_sent,
                    recalls_acked: stats.recalls_acked,
                    recalls_expired: stats.recalls_expired,
                    recall_waits: stats.recall_waits,
                    recall_wait_ms_total: stats.recall_wait_ms_total,
                    held_replies: stats.held_replies,
                    held_retries: stats.held_retries,
                    fuse_writes_recalled: c.fuse_writes_recalled,
                    fuse_recall_wait_ms_total: c.fuse_recall_wait_ms_total,
                    parked_acks: core.read.parked_acks as u64,
                    recalls_in_flight: core.read.recalls_in_flight as u64,
                }
            },
            locks: {
                let t = self.meta.locks();
                let l = t.stats();
                api::LockStatus {
                    mode: if core.locks_cluster {
                        "cluster"
                    } else {
                        "local"
                    }
                    .to_string(),
                    grants_held: t.held_count() as u64,
                    requests: stats.lock_requests,
                    local_hits: l.local_hits,
                    local_conflicts: l.local_conflicts,
                    predecessor_waits: l.predecessor_waits,
                    horizon_held: stats.lock_horizon_held,
                    horizon_writes: stats.lock_horizon_writes,
                    granted: l.granted,
                    would_block: stats.lock_would_block,
                    unavailable: stats.lock_unavailable,
                    grant_ms_total: stats.lock_grant_ms_total,
                    grant_ms: stats.lock_grant_ms.to_vec(),
                    renewals: stats.lock_renewals,
                    lost: stats.lock_lost,
                    recalled: l.recalled,
                    recalled_busy: l.recalled_busy,
                    released: stats.lock_released,
                    fenced_io: l.fenced_io,
                    owners_fenced: l.owners_fenced,
                    owner_fenced_ops: l.owner_fenced_ops,
                    first_use_abandoned: l.first_use_abandoned,
                    fenced_owners: {
                        // Status is wall-clock time: the honour reading an
                        // owner was fenced at, mapped through one reading.
                        let now = crate::locks::now();
                        t.fenced_owners_snapshot(now)
                            .into_iter()
                            .map(|f| api::FencedOwnerStatus {
                                owner: f.owner,
                                pid: f.pid,
                                since_ms: now.wall_of_honour(f.since).0,
                                grant: f.grant.map(|g| (g.node, g.seq)),
                            })
                            .collect()
                    },
                    margin_ms: crate::lease::expiry_margin_ms().max(0) as u64,
                    held_grants: t.held_ids().into_iter().map(|g| (g.node, g.seq)).collect(),
                    tagged_ops: l.tagged_ops,
                    release_waits: l.release_waits,
                    grants_waited: l.grants_waited,
                    grant_wait_ms_total: l.grant_wait_ms_total,
                    grants_degraded: l.grants_degraded,
                    grants_not_ready: l.grants_not_ready,
                    awaited_holders: self
                        .meta
                        .awaited_holders(&t.refused_at())
                        .into_iter()
                        .map(|(node, dirs)| api::AwaitedHolder {
                            node,
                            connected: connected_to.contains(&node),
                            dirs,
                        })
                        .collect(),
                    grace_waits: l.grace_waits,
                    grace_wait_ms_total: l.grace_wait_ms_total,
                    grace_wait_gave_up: l.grace_wait_gave_up,
                    grace_wait_refused_ring: l.grace_wait_refused_ring,
                    grace_wait_refused_pool: l.grace_wait_refused_pool,
                    grants_table: t.grants_len() as u64,
                    grants_made: stats.lock_grants,
                    recalls_sent: stats.lock_recalls_sent,
                    recalls_released: stats.lock_recalls_released,
                    recalls_expired: stats.lock_recalls_expired,
                    reclaimed: stats.lock_reclaimed,
                    waiters_parked: stats.lock_waiters_parked,
                    waiting_replies: stats.lock_waiting_replies,
                    grace_refusals: stats.lock_grace_refusals,
                    grace_wait_answers: stats.lock_grace_waits,
                    not_yet_answers: stats.lock_not_yet_waits,
                    stale_owner_answers: stats.lock_stale_owner_waits,
                    unreachable_owner_waits: stats.lock_unreachable_waits,
                    holder_reads: stats.lock_holder_reads,
                    holder_reads_shared: stats.lock_holder_read_shared,
                    holder_reads_cached: stats.lock_holder_read_cached,
                    recall_answer_duplicates: stats.lock_returned_duplicates,
                    answers_order_bypassed: stats.lock_order_bypassed,
                    answers_order_held: stats.lock_order_holds,
                    grace_end_serves: stats.lock_grace_end_serves,
                    asked_again: stats.lock_asked_again,
                    ask_again_passed_over: stats.lock_ask_again_passed_over,
                    reserved_waits: stats.lock_reserved_waits,
                    asks_answered: stats.lock_asks_answered,
                    covered_woken: stats.lock_covered_woken,
                    cancels_sent: stats.lock_cancels_sent,
                    cancelled: stats.lock_cancelled,
                    token_rejections: l.token_rejections,
                    token_rejections_at_write: l.token_rejections_at_write,
                    settle_waits: l.settle_waits,
                    doubt_lapses: l.doubt_lapses,
                    kernel_launders: l.kernel_launders,
                    kernel_launder_failed: l.kernel_launder_failed,
                    kq_set: l.kq_set,
                    kq_cleared: l.kq_cleared,
                    writeback_refused: l.writeback_refused,
                    kq_holder_refusals: l.kq_holder_refusals,
                    kq_race_discards: l.kq_race_discards,
                    release_relaunders: l.release_relaunders,
                    release_unlaundered: l.release_unlaundered,
                    lapse_parks: l.lapse_parks,
                    lapse_parks_resumed: l.lapse_parks_resumed,
                    lapse_parks_refused: l.lapse_parks_refused,
                    lapse_park_gave_up: l.lapse_park_gave_up,
                    lapse_park_ms_max: l.lapse_park_ms_max,
                    lapse_parked_ops: l.lapse_parked_ops,
                    lapse_park_interrupted: l.lapse_park_interrupted,
                    lapse_park_refused_ring: l.lapse_park_refused_ring,
                    lapse_park_refused_pool: l.lapse_park_refused_pool,
                    lapse_late_parks: l.lapse_late_parks,
                    lapse_inline_waits: l.lapse_inline_waits,
                    lapse_inline_wait_ms_total: l.lapse_inline_wait_ms_total,
                    lapse_inline_interrupted: l.lapse_inline_interrupted,
                    lapse_inline_refused_thread: l.lapse_inline_refused_thread,
                    late_admitted: l.late_admitted,
                    late_refused: l.late_refused,
                    mirror_final_sent: stats.lock_mirror_final_sent,
                    mirror_final_installed: stats.lock_mirror_final_installed,
                    mirror_final_mismatch: stats.lock_mirror_final_mismatch,
                    requeued_in_place: stats.lock_requeued_in_place,
                    released_superseded: stats.lock_released_superseded,
                    peers_unreachable: stats.lock_peers_unreachable,
                    unreachable_passed_over: stats.lock_unreachable_passed_over,
                    incarnation_waiters_dropped: stats.lock_incarnation_waiters_dropped,
                    stale_incarnation_requests: stats.lock_stale_incarnation_requests,
                    requests_in_flight: core.lock_requests_in_flight as u64,
                    waiters: core.lock_waiters as u64,
                    recalls_in_flight: core.lock_recalls_in_flight as u64,
                    moved_carried: stats.lock_moved_carried,
                    lane: api::LockLaneStatus {
                        enabled: core.lock_lane_enabled,
                        own_renewals: core.lock_lane.own_renewals,
                        remote_sent: core.lock_lane.remote_sent,
                        remote_ok: core.lock_lane.remote_ok,
                        late_ok: core.lock_lane.late_ok,
                        deferred: core.lock_lane.deferred,
                        stall_stops: core.lock_lane.stall_stops,
                        ticks: core.lock_lane.ticks,
                        stuck_ticks: core.lock_lane.stuck_ticks,
                        uncovered: core.lock_lane.uncovered,
                        max_stuck_ms: core.lock_lane.max_stuck_ms,
                        in_flight: core.lock_lane_in_flight as u64,
                        probes: core.lock_lane.probes,
                        owner_busy: core.lock_lane.owner_busy,
                        wakes: core.lock_lane.wakes,
                    },
                }
            },
            coop,
            prefetch: self.prefetch_stats.snapshot(),
            fsync: {
                let f = self.engine.fsync_waits().status();
                api::FsyncStatus {
                    mode: f.mode.into(),
                    timeout_ms: f.timeout_ms,
                    kernel_cap_ms: f.kernel_cap_ms,
                    waiting: f.waiting,
                    longest_wait_ms: f.longest_wait_ms,
                    max_wait_ms: f.max_wait_ms,
                    waited: f.waited,
                    retries: f.retries,
                    timeouts: f.timeouts,
                    permanent_errors: f.permanent_errors,
                    interrupted: f.interrupted,
                }
            },
            writeback: {
                // (`held.not_read` has the error.)
                let remote = self.meta.remote_chunks().ok();
                let probe = self.upload.probe.lock().unwrap();
                let existence = self.upload.existence.report();
                api::WritebackStatus {
                    mode: self.write_mode.get().as_str().into(),
                    dirty_bytes: self
                        .cache
                        .dirty_bytes()
                        .saturating_add(self.staging_budget.active()),
                    pending_uploads: uploads,
                    upload_concurrency: self.upload.gate.target() as u32,
                    remote_probe_enabled: probe.enabled(),
                    remote_probe_hit_rate: probe.hit_rate(),
                    existence_bloom_hits: existence.bloom_hits,
                    existence_chunk_ref_hits: existence.chunk_ref_hits,
                    existence_misses: existence.misses,
                    existence_peer_hints: existence.peer_hints,
                    remote_chunks_awaited: remote.as_ref().map(|chunks| chunks.len() as u64),
                    remote_chunks_oldest_s: remote.map(|chunks| {
                        let oldest = chunks.iter().map(|r| r.enrolled_ms).min();
                        oldest.map_or(0, |oldest| {
                            (replicix_objcas::lease::now_unix_ms() - oldest).max(0) as u64 / 1000
                        })
                    }),
                    handoffs_sent: self
                        .upload
                        .handoff
                        .sent
                        .load(std::sync::atomic::Ordering::Relaxed),
                    handoffs_ok: self
                        .upload
                        .handoff
                        .ok
                        .load(std::sync::atomic::Ordering::Relaxed),
                    handoff_chunks: self
                        .upload
                        .handoff
                        .chunks
                        .load(std::sync::atomic::Ordering::Relaxed),
                    handoff_chunks_accepted: self
                        .upload
                        .handoff
                        .accepted
                        .load(std::sync::atomic::Ordering::Relaxed),
                }
            },
            forwarded_ok: self.forward.ok.load(std::sync::atomic::Ordering::Relaxed),
            forwarded_err: self.forward.err.load(std::sync::atomic::Ordering::Relaxed),
            forward_p50_ms: self.forward.p50_ms(),
            log_stream: {
                let v = core.stream;
                api::LogStreamStatus {
                    enabled: core.stream_enabled,
                    upstream: v.upstream,
                    live: v.live,
                    buffered: v.buffered,
                    applied: stats.stream_applied,
                    tail_skips: stats.stream_tail_skips,
                    subscribes: stats.stream_subscribes,
                    refused: stats.stream_refused,
                    ended: stats.stream_ended,
                    gaps: stats.stream_gaps,
                    lost: stats.stream_lost,
                    timeouts: stats.stream_timeouts,
                    overflows: stats.stream_overflows,
                    duplicates: stats.stream_duplicates,
                    serving: v.serving,
                    served: stats.stream_served,
                    declined: stats.stream_declined,
                    frames_sent: stats.stream_frames_sent,
                    subscribers_dropped: stats.stream_subscribers_dropped,
                    stamps_from_frames: stats.echo_stamps_from_frames,
                    stamps_from_carriers: stats.echo_stamps_from_carriers,
                    stamps_relayed_in: stats.echo_stamps_relayed_in,
                    stamps_relayed_out: stats.echo_stamps_relayed_out,
                }
            },
            forward_dedup_hits: stats.forward_dedup_hits,
            forward_retries: stats.forward_retries,
            forward_indoubt_resolved: stats.forward_indoubt_resolved,
            deps_lost_holds: stats.deps_lost_holds,
            replays_waiting_on_client: stats.replays_waiting_on_client,
            own_s3: api::OwnS3Status {
                stalled: core.own_s3.stalled,
                peers_reach_s3: core.own_s3.peers_reach_s3,
                stalled_for_ms: core.own_s3.since.map(|since| {
                    constellation_platform::clock::protocol()
                        .wait()
                        .since(since)
                        .max(0) as u64
                }),
                retries: stats.s3_less_retries,
                forwards: stats.s3_less_forwards,
                deadlines: stats.s3_less_deadlines,
                readopted_for_forward: stats.readopt_for_forward,
                late_ticks: crate::authority_driver::own_s3_late_ticks(),
            },
            inbox: crate::inbox::status(
                crate::inbox::inbox_enabled(),
                &stats,
                &core.inbox,
                self.lease.touches(),
            ),
            placement_reason: self.placement.last_reason.lock().unwrap().clone(),
            atime: {
                use std::sync::atomic::Ordering::Relaxed;
                let s = &self.atime.stats;
                api::AtimeStatus {
                    mode: self.atime.mode().as_str().to_string(),
                    queued: s.queued.load(Relaxed),
                    coalesced: s.coalesced.load(Relaxed),
                    applied: s.applied.load(Relaxed),
                    dropped_cap: s.dropped_cap.load(Relaxed),
                    forward_ok: s.forward_ok.load(Relaxed),
                    forward_err: s.forward_err.load(Relaxed),
                    local_only: s.local_only.load(Relaxed),
                    skew_clamped: s.skew_clamped.load(Relaxed),
                }
            },
            quota: quota.map(|max_bytes| api::QuotaStatus {
                max_bytes,
                used_bytes: constellation_meta::MetaStore::usage(&*self.meta).0,
            }),
            prune: {
                use std::sync::atomic::Ordering::Relaxed;
                let s = &self.prune_stats;
                api::PruneStatus {
                    runs: s.runs.load(Relaxed),
                    roots: s.roots.load(Relaxed),
                    armed_roots: s.armed_roots.load(Relaxed),
                    unparseable_roots: s.unparseable_roots.load(Relaxed),
                    inert_roots: s.inert_roots.load(Relaxed),
                    entries_examined: s.entries_examined.load(Relaxed),
                    selected: s.selected.load(Relaxed),
                    deleted: s.deleted.load(Relaxed),
                    bytes_deleted: s.bytes_deleted.load(Relaxed),
                    bytes_freed: s.bytes_freed.load(Relaxed),
                    skipped_reverify: s.skipped_reverify.load(Relaxed),
                    skipped_forward_err: s.skipped_forward_err.load(Relaxed),
                    skipped_hardlink: s.skipped_hardlink.load(Relaxed),
                    skipped_repartition: s.skipped_repartition.load(Relaxed),
                    leases_acquired: s.leases_acquired.load(Relaxed),
                    refused_lag: s.refused_lag.load(Relaxed),
                    last_run_unix_ms: s.last_run_unix_ms.load(Relaxed),
                    last_parse_error: s.last_parse_error.lock().ok().and_then(|g| g.clone()),
                }
            },
            snapsched: self.snapsched_stats.status(),
            snapacct: {
                use std::sync::atomic::Ordering::Relaxed;
                let snapacct = self.engine.snapacct();
                let s = snapacct.stats();
                api::SnapAcctStatus {
                    mode: snapacct.mode().as_str().to_string(),
                    maintaining: snapacct.maintaining(),
                    building: s.building.load(Relaxed),
                    build_progress_pct: s.build_progress_pct.load(Relaxed),
                    indexed_chunks: s.indexed_chunks.load(Relaxed),
                    index_bytes: s.index_bytes.load(Relaxed),
                    as_of_seq: s.as_of_seq.load(Relaxed),
                    refresh_ms_last: s.refresh_ms_last.load(Relaxed),
                    verify_mismatches: s.verify_mismatches.load(Relaxed),
                    stalled_chains: s.stalled_chains.load(Relaxed),
                    refreshes_deferred: s.refreshes_deferred.load(Relaxed),
                    live_rechecks: s.live_rechecks.load(Relaxed),
                    live_recheck_full: s.live_recheck_full.load(Relaxed),
                    passes: s.passes.load(Relaxed),
                    errors: s.errors.load(Relaxed),
                    last_error: s.last_error.lock().ok().and_then(|g| g.clone()),
                }
            },
            fuse_requests: fuse_requests_status(&self.engine.op_watch().snapshot()),
            lifecycle: self.engine.lifecycle().status(),
            s3: backend::s3_request_counts(),
            vfs_ops: super::ops::vfs_ops_status(),
            fuse,
            clock: {
                let now = constellation_platform::clock::protocol().now();
                let steps = constellation_platform::clock::protocol().step_stats();
                api::ClockStatus {
                    hlc_last_ns: constellation_meta::hlc::last_ns(),
                    skew_tolerance_s: constellation_meta::hlc::skew_tolerance_ns() / 1_000_000_000,
                    rejected_stamps: constellation_meta::hlc::rejected_stamps(),
                    steps_forward: steps.steps_forward,
                    steps_backward: steps.steps_backward,
                    stepped_ms_total: steps.stepped_ms_total,
                    last_step_ms: steps.last_step.map_or(0, |(_, delta)| delta),
                    suspends: steps.suspends,
                    honour_ahead_ms: now.honour.0 - now.wall.0,
                    wait_behind_ms: now.wall.0 - now.wait.0,
                    rate_budget_ppm: constellation_platform::clock::protocol().rate_budget_ppm(),
                }
            },
            log: log_status(&self.log_buffer.stats()),
            readdir: readdir_status(&self.engine.listing_stats()),
            kernel_inval: {
                let (sent, deferred, dropped) = self.engine.kernel_inval_counts();
                api::KernelInvalStatus {
                    sent,
                    deferred,
                    dropped,
                }
            },
        }
    }

    /// `node.logs.flush`: wait (bounded) until every line logged before the
    /// call is in the log's sink. Runs on a blocking thread, never on a
    /// worker; at most two wait at once (the rest are told at once that the
    /// log is not flushed), since each holds a thread of the shared pool.
    pub(crate) fn logs_flush(&self, within_ms: u64) -> api::LogFlushReport {
        let within = Duration::from_millis(within_ms.min(MAX_LOG_FLUSH_MS));
        let flush = self.log_buffer.viewer_flush(within);
        api::LogFlushReport {
            complete: flush.complete,
            unwritten_lines: flush.unwritten_lines,
            dropped_lines: self.log_buffer.stats().dropped_lines,
        }
    }

    pub(crate) fn pin(&self, path: &str) -> std::result::Result<String, String> {
        let pins = self.pins.clone();
        let path = path.to_string();
        // The API handler runs on the runtime already, so block_in_place
        // keeps the fetch off the async executor without a nested runtime.
        tokio::task::block_in_place(|| {
            self.rt
                .block_on(async move { pins.pin(&path).await })
                .map_err(|e| format!("{e:#}"))
        })
    }

    pub(crate) fn unpin(&self, path: &str) -> std::result::Result<String, String> {
        let pins = self.pins.clone();
        let path = path.to_string();
        tokio::task::block_in_place(|| {
            self.rt
                .block_on(async move { pins.unpin(&path).await })
                .map_err(|e| format!("{e:#}"))
        })
    }

    pub(crate) fn list_pins(&self) -> Vec<api::PinStatus> {
        let pins = self.pins.clone();
        tokio::task::block_in_place(|| self.rt.block_on(async move { pins.status().await }))
    }

    pub(crate) fn offline(
        &self,
        path: &str,
        read_only: bool,
    ) -> std::result::Result<String, String> {
        let designations = self.designations.clone();
        let path = path.to_string();
        tokio::task::block_in_place(|| {
            self.rt
                .block_on(async move { designations.offline(&path, read_only).await })
                .map_err(|e| format!("{e:#}"))
        })
    }

    pub(crate) fn online(&self, path: &str) -> std::result::Result<String, String> {
        let designations = self.designations.clone();
        let path = path.to_string();
        tokio::task::block_in_place(|| {
            self.rt
                .block_on(async move { designations.online(&path).await })
                .map_err(|e| format!("{e:#}"))
        })
    }

    pub(crate) fn list_designations(&self) -> Vec<api::DesignationStatus> {
        self.designations
            .snapshot()
            .into_iter()
            .map(|d| api::DesignationStatus {
                path: d.path,
                designee: d.designee,
                read_only: d.read_only,
            })
            .collect()
    }

    pub(crate) fn delegate(
        &self,
        path: &str,
        node: u64,
        sticky: bool,
    ) -> std::result::Result<String, String> {
        let dir = self
            .meta
            .resolve_path(path)
            .map_err(|e| format!("{e:#}"))?
            .ok_or_else(|| format!("no such directory: {path}"))?;
        let (reply, receive) = tokio::sync::oneshot::channel();
        self.sync_tx
            .send(sync::SyncRequest::Delegate {
                dir,
                node,
                sticky,
                reply,
            })
            .map_err(|_| "sync task is not running".to_string())?;
        tokio::task::block_in_place(|| {
            self.rt
                .block_on(receive)
                .map_err(|_| "sync task stopped".to_string())?
        })
    }

    pub(crate) fn undelegate(&self, path: &str) -> std::result::Result<String, String> {
        let dir = self
            .meta
            .resolve_path(path)
            .map_err(|e| format!("{e:#}"))?
            .ok_or_else(|| format!("no such directory: {path}"))?;
        self.run_on_delegation(|reply| sync::SyncRequest::Undelegate { dir, reply })
    }

    /// `sticky.release` (plan 46 M1.3 step 6): this node's sticky grants
    /// under `paths` (empty: all of them) are released by its own decision.
    /// The core answers within `Deadlines::leave_wait`.
    pub(crate) fn sticky_release(
        &self,
        paths: &[String],
        wait: bool,
    ) -> std::result::Result<String, String> {
        let dirs = paths
            .iter()
            .map(|path| {
                self.meta
                    .resolve_path(path)
                    .map_err(|e| format!("{e:#}"))?
                    .ok_or_else(|| format!("no such directory: {path}"))
            })
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let (reply, receive) = tokio::sync::oneshot::channel();
        self.sync_tx
            .send(sync::SyncRequest::StickyRelease {
                dirs,
                wait,
                why: constellation_authority::StickyReleaseWhy::Command,
                reply,
            })
            .map_err(|_| "sync task is not running".to_string())?;
        tokio::task::block_in_place(|| {
            self.rt
                .block_on(receive)
                .map_err(|_| "sync task stopped".to_string())?
        })
    }

    /// The table, read once: an unreadable one is an error, never a wait.
    fn delegation_rows(
        &self,
    ) -> std::result::Result<constellation_meta::delegation::DelegationTable, String> {
        self.meta
            .ownership_read(|rows| rows.table())
            .map_err(|e| e.to_string())
    }

    pub(crate) fn list_delegations(
        &self,
    ) -> std::result::Result<Vec<api::DelegationStatus>, String> {
        Ok(self.table_status(&self.delegation_rows()?))
    }

    /// The streams that stand still, each with the file that its next change waits for.
    fn standing_streams(
        &self,
        standing: &[constellation_authority::core::StandingView],
    ) -> Vec<api::StreamStandingStatus> {
        (standing.iter())
            .map(|s| {
                let file = self.meta.stream_row_waits_for(s.gen, s.row).ok().flatten();
                api::StreamStandingStatus {
                    gen: s.gen,
                    row: s.row,
                    behind: s.behind,
                    for_ms: s.for_ms,
                    file: file.map(|(ino, _)| ino),
                    path: file.and_then(|(ino, _)| self.meta.path_of(ino).ok()),
                    node: file.map(|(_, node)| node.unwrap_or(self.node_id)),
                }
            })
            .collect()
    }

    /// The grants the core refused for now (`refused`: directory, node, waited
    /// ms) and the journaled ones that the last ship plan kept back.
    fn grants_waiting(&self, refused: &[(u64, u64, u64)]) -> Vec<api::GrantWaitingStatus> {
        let row = |dir: u64, node, waited_ms| api::GrantWaitingStatus {
            dir,
            path: self.meta.path_of(dir).ok(),
            node,
            waited_ms,
            reason: "an earlier change under the directory is held back from the log until \
                     its content is confirmed in the bucket"
                .into(),
        };
        let journaled = self.meta.held_summary().grants;
        refused
            .iter()
            .map(|&(dir, node, waited_ms)| row(dir, node, Some(waited_ms)))
            .chain(journaled.iter().map(|&(dir, node)| row(dir, node, None)))
            .collect()
    }

    fn table_status(
        &self,
        table: &constellation_meta::delegation::DelegationTable,
    ) -> Vec<api::DelegationStatus> {
        table
            .iter()
            .map(|d| self.delegation_row(d.dir, d.node, d.gen, d.kind))
            .collect()
    }

    fn delegation_row(
        &self,
        dir: u64,
        node: u64,
        gen: u64,
        kind: constellation_meta::SubtreeKind,
    ) -> api::DelegationStatus {
        api::DelegationStatus {
            dir,
            path: self.meta.path_of(dir).unwrap_or_default(),
            node,
            gen,
            kind: kind_name(kind).to_string(),
        }
    }

    /// The table per node: one entry per stream with its subtrees.
    fn stream_status(
        &self,
        table: &constellation_meta::delegation::DelegationTable,
    ) -> Vec<api::DelegationStreamStatus> {
        table
            .streams()
            .map(|st| api::DelegationStreamStatus {
                node: st.node,
                gen: st.gen,
                dirs: st
                    .subtrees
                    .iter()
                    .map(|(dir, kind)| self.delegation_row(*dir, st.node, st.gen, *kind))
                    .collect(),
            })
            .collect()
    }

    pub(crate) fn reintegrate(&self) -> std::result::Result<String, String> {
        let (reply, receive) = tokio::sync::oneshot::channel();
        self.sync_tx
            .send(sync::SyncRequest::Reintegrate(reply))
            .map_err(|_| "sync task is not running".to_string())?;
        tokio::task::block_in_place(|| {
            self.rt
                .block_on(receive)
                .map_err(|_| "reintegration task stopped".to_string())?
        })
    }

    /// `repair.abandon` (plan 43 C1-3, plan 46 M1.3 step 13): let the lease
    /// claim waiting for an epoch's tail go on without it, or end the streams
    /// of a generation or a node at the root's cursor. The text or the core's
    /// refusal.
    pub(crate) fn abandon(&self, p: api::AbandonParams) -> std::result::Result<String, String> {
        let (target, force) = abandon_target(&p)?;
        let request = |reply| sync::SyncRequest::Abandon {
            target,
            force,
            reply,
        };
        if p.epoch.is_none() {
            return self.run_on_delegation(request);
        }
        // An epoch's tail is given up by the claim that waits for it, after
        // this answer: there is no row to wait for yet.
        let (reply, receive) = tokio::sync::oneshot::channel();
        self.sync_tx
            .send(request(reply))
            .map_err(|_| "sync task is not running".to_string())?;
        tokio::task::block_in_place(|| {
            self.rt
                .block_on(receive)
                .map_err(|_| "sync task stopped".to_string())?
        })
    }

    pub(crate) fn leave(
        &self,
        node_id: Option<u64>,
        force: bool,
    ) -> std::result::Result<String, String> {
        match node_id {
            Some(target) => {
                // (Its own id is refused below.)
                let gone = async {
                    let (reply, receive) = tokio::sync::oneshot::channel();
                    self.sync_tx
                        .send(sync::SyncRequest::NodeGone {
                            node: target,
                            reply,
                        })
                        .map_err(|_| "sync task is not running".to_string())?;
                    receive
                        .await
                        .map_err(|_| "sync task stopped".to_string())?
                        .map(|_| ())
                };
                let (store, epochs) = (self.store.clone(), &self.epochs);
                let nodes = (self.node_id, target);
                tokio::task::block_in_place(|| {
                    self.rt
                        .block_on(leave::before_the_root(store, epochs, nodes, force, gone))
                })
                .map_err(|e| e.to_string())?;
                // Leave ends grants first (plan 46 M1.2 step 11): the root
                // ends every delegation of the node, by its release if it
                // is alive, else at the expiry, before its registry entry
                // goes (the roster-only singleton test must never see a
                // live grant held off the roster).
                // Nothing is designated to the node meanwhile: a refusal
                // (a live designation, no `--force`) comes before anything
                // is ended, and `--force` drops its designations first.
                let designations = self.designations.clone();
                tokio::task::block_in_place(|| {
                    self.rt.block_on(async {
                        leave::prepare_admin_leave(&designations, target, force)
                            .await
                            .map_err(|e| e.to_string())
                    })
                })?;
                let (reply, receive) = tokio::sync::oneshot::channel();
                self.sync_tx
                    .send(sync::SyncRequest::EndGrantsOf {
                        node: target,
                        reply,
                    })
                    .map_err(|_| "sync task is not running".to_string())?;
                tokio::task::block_in_place(|| {
                    self.rt
                        .block_on(receive)
                        .map_err(|_| "sync task stopped".to_string())?
                })?;
                let store = self.store.clone();
                let designations = self.designations.clone();
                let self_id = self.node_id;
                tokio::task::block_in_place(|| {
                    self.rt.block_on(async move {
                        leave::admin_leave(store, &designations, self_id, target, force)
                            .await
                            .map(|()| leave::retired_text(target))
                            .map_err(|e| e.to_string())
                    })
                })
            }
            None => {
                leave::refuse_open_epoch(&self.epochs).map_err(|e| e.to_string())?;
                // The views close after the node has left, and can publish
                // nothing then.
                let left = tokio::task::block_in_place(|| {
                    self.engine
                        .publish_left(None, crate::shutdown_stall_limit(), true)
                });
                if !left.is_empty() && !force {
                    return Err(format!(
                        "the writes of {} could not be published and would be lost. Rewrite, \
                         empty or delete the files, or leave with --force",
                        crate::node::some_files(&left)
                    ));
                }
                let (reply, receive) = tokio::sync::oneshot::channel();
                self.sync_tx
                    .send(sync::SyncRequest::Leave { force, reply })
                    .map_err(|_| "sync task is not running".to_string())?;
                let detail = tokio::task::block_in_place(|| {
                    self.rt
                        .block_on(receive)
                        .map_err(|_| "leave task stopped".to_string())?
                })?;
                let detail = detail + &self.kept_after_leave();
                self.departed
                    .store(true, std::sync::atomic::Ordering::Relaxed);
                // Unmount after the response is on the wire: the control
                // handler answers, then every view is detached (plan 21,
                // step 1 — `leave` is node-level, not scoped to whichever
                // view happened to answer the call).
                let host = self.host.clone();
                std::thread::spawn(move || {
                    std::thread::sleep(std::time::Duration::from_millis(100));
                    host.detach_all();
                });
                Ok(detail)
            }
        }
    }

    pub(crate) fn set_write_mode(&self, mode: &str) -> std::result::Result<String, String> {
        let requested: writeback::WriteMode = mode.parse().map_err(str::to_string)?;
        if self.write_mode.get() == requested {
            return Ok(format!("write mode already {}", requested.as_str()));
        }
        if requested == writeback::WriteMode::Through {
            let (reply, receive) = tokio::sync::oneshot::channel();
            self.sync_tx
                .send(sync::SyncRequest::DrainInode {
                    ino: 0,
                    fsync: false,
                    reply,
                })
                .map_err(|_| "sync task is not running".to_string())?;
            tokio::task::block_in_place(|| {
                self.rt
                    .block_on(receive)
                    .map_err(|_| "upload drain stopped".to_string())?
                    .map_err(String::from)
            })?;
        }
        self.write_mode.set(requested);
        Ok(format!("write mode set to {}", requested.as_str()))
    }

    /// `snapshot.create`: a batch of one, `origin` as given (manual from
    /// the control protocol). A name already taken is today's error,
    /// whether the object came from an earlier create or from this one's
    /// own retry on another holder (the scheduler, not this, counts the
    /// latter as success).
    pub(crate) fn snapshot_create(
        &self,
        selector: &str,
        options: &snapshot::SnapshotOptions,
    ) -> std::result::Result<(String, api::SnapshotStatus), String> {
        let (path, name) = snapshot::split_selector(selector).map_err(|error| error.to_string())?;
        if let Some(by) = options.owner() {
            snapshot::validate_owner(by).map_err(|error| format!("{error:#}"))?;
        }
        let item = snapshot_batch::SnapshotItem::Create {
            path: path.clone(),
            name: name.clone(),
            origin: options.origin,
            policy_ino: options.policy_ino,
            creator: self.node_id,
            held: options.held,
            held_by: options.owner().map(str::to_string),
            skip_if_unchanged_since: None,
        };
        match self.snapshot_item(item)? {
            snapshot_batch::ItemResult::Created { seq, row, .. } => {
                let row = snapshot_batch::row_from_wire(row);
                Ok((snapshot::created_detail(&row, seq), snapshot_status(row)))
            }
            snapshot_batch::ItemResult::AlreadyExists { .. } => {
                Err(format!("snapshot {path}@{name} already exists"))
            }
            snapshot_batch::ItemResult::Refused { reason } => Err(reason),
            other => Err(format!("unexpected snapshot create result {other:?}")),
        }
    }

    /// Plan 32 §0.4: set or release a retention hold. `target` is a
    /// snapshot id or a `path@name` selector.
    ///
    /// A hold is a journaled metadata mutation like create and delete, and
    /// it is only worth anything if it reaches the whole cluster: a hold
    /// written on a node that may not write would be invisible to the
    /// holder, whose `snapshot.delete` (and plan 32 Step 4's expiry)
    /// reads `held` from its own replica. So it is a batch item: the
    /// holder writes it (plan 32 Step 0.1), under the owner rule its
    /// replica's transaction checks.
    pub(crate) fn snapshot_hold(
        &self,
        target: &str,
        held: bool,
        by: Option<&str>,
        force: bool,
    ) -> std::result::Result<(String, api::SnapshotStatus), String> {
        let by = by.filter(|by| !by.is_empty());
        if let Some(by) = by {
            snapshot::validate_owner(by).map_err(|error| format!("{error:#}"))?;
        }
        let id = snapshot::snapshot_id_of(target).map_err(|error| format!("{error:#}"))?;
        let item = snapshot_batch::SnapshotItem::Hold {
            id,
            held,
            by: by.map(str::to_string),
            force,
        };
        match self.snapshot_item(item)? {
            snapshot_batch::ItemResult::HoldSet { row } => {
                let row = snapshot_batch::row_from_wire(row);
                Ok((snapshot::hold_detail(&row), snapshot_status(row)))
            }
            snapshot_batch::ItemResult::NotFound => Err(format!("no such snapshot: {target}")),
            snapshot_batch::ItemResult::Refused { reason } => Err(reason),
            other => Err(format!("unexpected snapshot hold result {other:?}")),
        }
    }

    /// `snapshot.list`, with each row's sizes when `sizes` asks for them
    /// or the accounting index has them ready ([`Self::fill_sizes`]).
    pub(crate) fn snapshot_list(
        &self,
        path: Option<&str>,
        sizes: bool,
    ) -> std::result::Result<Vec<api::SnapshotStatus>, ControlError> {
        let mut rows: Vec<api::SnapshotStatus> = self
            .snapshots
            .list(path)
            .map_err(|error| ControlError::failed(format!("{error:#}")))?
            .into_iter()
            .map(snapshot_status)
            .collect();
        self.fill_sizes(&mut rows, sizes)?;
        self.fill_retention(&mut rows);
        Ok(rows)
    }

    /// Plan 32 Step 5's `KEPT BY` / `EXPIRES` for the auto snapshots of
    /// armed policy roots (`Scheduler::listing`: this replica's rows, the
    /// policy text, and the grace state as last read). Best effort: a
    /// listing never fails for it, the columns just stay empty.
    fn fill_retention(&self, rows: &mut [api::SnapshotStatus]) {
        if !rows.iter().any(|r| r.origin == "auto") {
            return;
        }
        let sched = self.engine.snapsched().clone();
        let listing =
            tokio::task::block_in_place(|| self.rt.block_on(async move { sched.listing().await }));
        let listing = match listing {
            Ok(listing) => listing,
            Err(error) => {
                tracing::debug!(error = %format!("{error:#}"), "snapshot.list: no retention verdicts");
                return;
            }
        };
        for row in rows.iter_mut() {
            if let Some(cell) = listing.get(&row.id) {
                row.kept_by = Some(cell.kept_by.clone());
                row.expires_unix_ms = cell.expires_unix_ms;
            }
        }
    }

    /// `snapshot.resolve`: plan 32 Step 5's selectors over this replica's
    /// rows ([`snapshot::resolve_selectors`]).
    ///
    /// A snapshot taken, held or deleted through another node is in this
    /// replica only once it has tailed that node's records. So a selector
    /// that fails to resolve is retried once after a best-effort tail to
    /// the log head (bounded like the batch's own catch-up): taking a
    /// snapshot on one node and naming it on another a moment later works
    /// as it did when every selector was hashed to an id, and the common
    /// case costs no tail.
    pub(crate) fn snapshot_resolve_rows(
        &self,
        selectors: &[String],
    ) -> std::result::Result<Vec<constellation_meta::SnapshotRow>, String> {
        if let Ok(rows) = self.snapshots.resolve(selectors) {
            return Ok(rows);
        }
        let (reply, receive) = tokio::sync::oneshot::channel();
        if self
            .sync_tx
            .send(sync::SyncRequest::TailToHead { reply })
            .is_ok()
        {
            let _ = tokio::task::block_in_place(|| {
                self.rt.block_on(tokio::time::timeout(
                    std::time::Duration::from_secs(5),
                    receive,
                ))
            });
        }
        self.snapshots
            .resolve(selectors)
            .map_err(|error| format!("{error:#}"))
    }

    pub(crate) fn snapshot_resolve(
        &self,
        selectors: &[String],
    ) -> std::result::Result<Vec<api::SnapshotStatus>, String> {
        self.snapshot_resolve_rows(selectors)
            .map(|rows| rows.into_iter().map(snapshot_status).collect())
    }

    /// `snapshot.delete_many`: resolve here, then delete the snapshots
    /// at the lease holder in batches (plan 32 Step 0.1), so a range of a
    /// hundred snapshots costs one round trip and never moves the lease.
    /// A batch carries at most [`constellation_net::MAX_SNAPSHOT_DELETES_PER_BATCH`]
    /// deletes, each under its own rid, run one after another: thousands
    /// of `auto-*` snapshots would not fit one peer frame.
    ///
    /// Whether a snapshot is held is the holder's call, made inside its
    /// delete (its replica is the one every hold was written to), and its
    /// refusal names the owner. A dry run has no holder to ask: it reports
    /// the holds this replica knows of, with the same message, and
    /// deletes nothing. A delete whose row went but whose `snaps/` object
    /// did not counts as deleted: the snapshot is gone from every listing,
    /// and GC's reconciliation (plan 32 §0.3) removes the orphan object.
    ///
    /// Bare ids that no longer resolve (the CLI deletes the ids it had
    /// confirmed, and one may have been deleted elsewhere since) are
    /// refused one by one instead of failing the call; a missing
    /// `path@name`, range end or glob still fails it, before anything is
    /// deleted.
    ///
    /// A batch that fails (or answers with the wrong number of results)
    /// does not fail the call: the batches before it did their work, so
    /// the result is partial. That batch's snapshots are refused as
    /// "not confirmed" (a forwarded batch may have run at the holder
    /// before its reply was lost), the ones after it as "not attempted".
    pub(crate) fn snapshot_delete_many(
        &self,
        selectors: &[String],
        dry_run: bool,
        force: bool,
    ) -> std::result::Result<api::SnapshotsDeleted, String> {
        let mut refused = Vec::new();
        let rows = match self.snapshot_resolve_rows(selectors) {
            Ok(rows) => rows,
            Err(error) if selectors.iter().any(|s| s.contains('@')) => return Err(error),
            Err(_) => {
                let all = self
                    .snapshots
                    .list(None)
                    .map_err(|error| format!("{error:#}"))?;
                let (found, missing): (Vec<String>, Vec<String>) = selectors
                    .iter()
                    .cloned()
                    .partition(|id| all.iter().any(|row| row.id == *id));
                refused.extend(missing.into_iter().map(|id| api::SnapshotRefusal {
                    reason: format!("no such snapshot: {id} (deleted meanwhile?)"),
                    id,
                }));
                snapshot::resolve_selectors(&all, &found).map_err(|error| format!("{error:#}"))?
            }
        };
        let mut deleted = Vec::new();
        if dry_run {
            refused.extend(rows.iter().filter(|row| row.held && !force).map(|row| {
                api::SnapshotRefusal {
                    id: row.id.clone(),
                    reason: snapshot::held_refusal(row),
                }
            }));
        } else {
            let mut failed: Option<String> = None;
            for batch in rows.chunks(constellation_net::MAX_SNAPSHOT_DELETES_PER_BATCH) {
                if let Some(error) = &failed {
                    refused.extend(batch.iter().map(|row| api::SnapshotRefusal {
                        id: row.id.clone(),
                        reason: format!("not attempted: an earlier delete batch failed: {error}"),
                    }));
                    continue;
                }
                let items = batch
                    .iter()
                    .map(|row| snapshot_batch::SnapshotItem::Delete {
                        id: row.id.clone(),
                        force,
                    })
                    .collect();
                let results = match self.snapshot_batch(items) {
                    Ok(results) if results.len() == batch.len() => Ok(results),
                    Ok(results) => Err(format!(
                        "the snapshot batch returned {} results for {} deletes",
                        results.len(),
                        batch.len()
                    )),
                    Err(error) => Err(error),
                };
                let results = match results {
                    Ok(results) => results,
                    Err(error) => {
                        refused.extend(batch.iter().map(|row| api::SnapshotRefusal {
                            id: row.id.clone(),
                            reason: format!(
                                "not confirmed: its delete batch failed ({error}); it may \
                                 have been deleted — check `snapshot ls`"
                            ),
                        }));
                        failed = Some(error);
                        continue;
                    }
                };
                for (row, result) in batch.iter().zip(results) {
                    let id = row.id.clone();
                    match result {
                        snapshot_batch::ItemResult::Deleted => deleted.push(id),
                        snapshot_batch::ItemResult::DeletedObjectRemains { reason } => {
                            tracing::warn!(
                                id,
                                reason,
                                "snapshot deleted; its snaps/ object is left for GC's reconciliation"
                            );
                            deleted.push(id);
                        }
                        snapshot_batch::ItemResult::NotFound => {
                            refused.push(api::SnapshotRefusal {
                                id,
                                reason: format!(
                                    "snapshot {}@{} does not exist (deleted meanwhile)",
                                    row.path, row.name
                                ),
                            })
                        }
                        snapshot_batch::ItemResult::Refused { reason }
                        | snapshot_batch::ItemResult::Held { reason } => {
                            refused.push(api::SnapshotRefusal { id, reason })
                        }
                        other => refused.push(api::SnapshotRefusal {
                            id,
                            reason: format!("unexpected snapshot delete result {other:?}"),
                        }),
                    }
                }
            }
        }
        // A dry run is the preview of a delete (the CLI's confirmation
        // prompt shows it), so it says what the delete would give back:
        // `reclaim` of exactly the snapshots it would delete.
        let reclaim = if dry_run {
            let ids: Vec<String> = rows
                .iter()
                .filter(|row| !refused.iter().any(|r| r.id == row.id))
                .map(|row| row.id.clone())
                .collect();
            // An estimate that fails is left out, not the dry run.
            self.reclaim_of(&ids).unwrap_or_else(|error| {
                tracing::warn!(%error, "snapshot delete dry run: no reclaim estimate");
                None
            })
        } else {
            None
        };
        Ok(api::SnapshotsDeleted {
            resolved: rows.into_iter().map(snapshot_status).collect(),
            deleted,
            refused,
            reclaim,
        })
    }

    pub(crate) fn snapshot_delete(
        &self,
        selector: &str,
        force: bool,
    ) -> std::result::Result<String, String> {
        let (path, name) = snapshot::split_selector(selector).map_err(|error| error.to_string())?;
        let item = snapshot_batch::SnapshotItem::Delete {
            id: constellation_store_s3::snapshot_id(&path, &name),
            force,
        };
        match self.snapshot_item(item)? {
            snapshot_batch::ItemResult::Deleted => Ok(format!("deleted snapshot {path}@{name}")),
            snapshot_batch::ItemResult::DeletedObjectRemains { reason } => Err(format!(
                "snapshot {path}@{name}: its row was deleted, but deleting its snaps/ object \
                 failed (left as an orphan): {reason}"
            )),
            snapshot_batch::ItemResult::NotFound => {
                Err(format!("snapshot {path}@{name} does not exist"))
            }
            snapshot_batch::ItemResult::Refused { reason }
            | snapshot_batch::ItemResult::Held { reason } => Err(reason),
            other => Err(format!("unexpected snapshot delete result {other:?}")),
        }
    }

    pub(crate) fn clone_snapshot(
        &self,
        selector: &str,
        destination: &str,
    ) -> std::result::Result<String, String> {
        let (path, name) = snapshot::split_selector(selector).map_err(|error| error.to_string())?;
        let (ack, wait) = (self.control_ack(), self.engine.clone_lease_wait());
        let source = (path.as_str(), name.as_str());
        tokio::task::block_in_place(|| {
            drop(ack.lease_for_clone(&self.rt, source, &wait)?);
            self.namespace_barrier(&path)?;
            ack.clone_snapshot(&self.rt, &self.snapshots, source, destination, &wait)
        })
    }

    pub(crate) fn snap_refs(&self, id: &str) -> std::result::Result<Vec<String>, String> {
        let snapshots = self.snapshots.clone();
        let id = id.to_string();
        tokio::task::block_in_place(|| self.rt.block_on(snapshots.refs(&id)))
            .map_err(|error| format!("{error:#}"))
    }

    pub(crate) fn read_dir(
        &self,
        path: &str,
    ) -> std::result::Result<Vec<api::DirectoryEntry>, ControlError> {
        use constellation_meta::MetaStore;
        let normalized = normalize_control_path(path);
        // A missing directory is `NotFound` (its errno), not a bare
        // `Failed`: callers (the CSI purge worker) tell it from a failure.
        let ino = self
            .meta
            .resolve_path(&normalized)
            .map_err(|error| ControlError::failed(error.to_string()))?
            .ok_or_else(|| ControlError::not_found(format!("{normalized}: not found")))?;
        let entries = self
            .meta
            .readdir(ino)
            .map_err(|error| ControlError::failed(error.to_string()))?;
        Ok(entries
            .into_iter()
            .map(|entry| api::DirectoryEntry {
                path: if normalized == "/" {
                    format!("/{}", entry.name)
                } else {
                    format!("{normalized}/{}", entry.name)
                },
                name: entry.name,
                ino: entry.ino,
                kind: format!("{:?}", entry.kind).to_lowercase(),
            })
            .collect())
    }

    pub(crate) fn inspect(&self, path: &str) -> std::result::Result<api::InspectStatus, String> {
        use constellation_meta::MetaStore;
        let normalized = normalize_control_path(path);
        let ino = self
            .meta
            .resolve_path(&normalized)
            .map_err(|error| error.to_string())?
            .ok_or_else(|| format!("{normalized}: not found"))?;
        let attr = self
            .meta
            .getattr(ino)
            .map_err(|error| error.to_string())?
            .ok_or_else(|| format!("{normalized}: stale inode"))?;
        let manifest = self
            .meta
            .manifest(ino)
            .map_err(|error| error.to_string())?
            .map(|bytes| {
                constellation_fs_core::manifest::Manifest::decode(&bytes)
                    .map(|manifest| {
                        use constellation_fs_core::manifest::ChunkInfo;
                        let chunks = match &manifest.chunks {
                            ChunkInfo::Inline(map) => map
                                .iter()
                                .take(8)
                                .map(|(index, hash)| format!("{index}:{}", hash.to_hex()))
                                .collect(),
                            ChunkInfo::Spilled(hash) => vec![format!("spilled:{}", hash.to_hex())],
                        };
                        api::ManifestStatus {
                            chunk_size: manifest.layout.chunk_size,
                            chunk_count: manifest.layout.chunk_count(manifest.file_len),
                            spilled: manifest.is_spilled(),
                            file_len: manifest.file_len,
                            digest: blake3::hash(&bytes).to_hex().to_string(),
                            chunks,
                        }
                    })
                    .map_err(|error| error.to_string())
            })
            .transpose()?;
        Ok(api::InspectStatus {
            path: normalized,
            ino: attr.ino,
            kind: format!("{:?}", attr.kind).to_lowercase(),
            size: attr.size,
            mode: attr.mode,
            uid: attr.uid,
            gid: attr.gid,
            nlink: attr.nlink,
            atime_ns: attr.atime_ns,
            mtime_ns: attr.mtime_ns,
            ctime_ns: attr.ctime_ns,
            rdev: attr.rdev,
            manifest,
        })
    }

    pub(crate) fn force_release(&self, part: &str) -> std::result::Result<String, String> {
        let (reply, receive) = tokio::sync::oneshot::channel();
        // A cooperative release asked for by the operator: the core's
        // handoff job, addressed as if this node itself asked.
        self.sync_tx
            .send(sync::SyncRequest::HandOff {
                requester: self.node_id,
                // The S3 handoff job (declined inside an active epoch).
                epoch_applied: None,
                reply,
            })
            .map_err(|_| "sync task is not running".to_string())?;
        let handed = tokio::task::block_in_place(|| self.rt.block_on(receive))
            .map_err(|_| "lease release task stopped".to_string())?;
        match handed {
            constellation_authority::HandoffAnswer::Released { epoch, .. } => Ok(format!(
                "voluntarily released {part} at epoch {epoch}; this was cooperative, not fencing"
            )),
            _ => Err(format!(
                "{part} was not held locally or could not be flushed; no fencing was attempted"
            )),
        }
    }

    /// The copies a drop would make now, and why it would be refused.
    pub(crate) fn drop_held_preview(
        &self,
        p: &api::DropHeldParams,
    ) -> std::result::Result<api::DropHeldPreview, String> {
        self.look_before_drop(p).map(|(shown, _)| shown)
    }

    fn look_before_drop(
        &self,
        p: &api::DropHeldParams,
    ) -> std::result::Result<(api::DropHeldPreview, constellation_meta::DropPreview), String> {
        let at_unix = p
            .at_unix
            .unwrap_or_else(|| replicix_objcas::lease::now_unix_ms() / 1000);
        let peers = self.peers.snapshot().into_iter().map(|p| held::PeerSeen {
            node: p.node_id,
            connected: p.connected,
            last_seen_unix: p.last_seen.map(|at| {
                let ago = at.elapsed().as_millis() as i64;
                (replicix_objcas::lease::now_unix_ms() - ago) / 1000
            }),
        });
        let around = {
            let core = self.core.lock().unwrap().clone();
            let epoch = self.epochs.status();
            held::Around {
                power_cut: self.meta.power_cut(),
                epoch_without_s3: epoch.active,
                own_s3_outage: epoch.own_s3_outage,
                last_ship_error: core.last_error.clone(),
                backups: self.lease.status().held.then(|| core.ack.backups.clone()),
            }
        };
        let look = held::DropLook {
            around,
            meta: &self.meta,
            cache: &self.cache,
            store: self.engine.store(),
            objects: self.store.as_ref(),
            node_id: self.node_id,
            peers: peers.collect(),
        };
        tokio::task::block_in_place(|| {
            self.rt
                .block_on(look.preview(p.ino, p.remote, at_unix, &p.writers_gone))
        })
        .map_err(|error| format!("nothing was dropped: {error:#}"))
    }

    pub(crate) fn drop_held(&self, p: api::DropHeldParams) -> std::result::Result<String, String> {
        // (Asked here too, whatever the caller was shown before.)
        let (preview, seen) = self.look_before_drop(&p)?;
        held::may_drop(&p, &preview)?;
        let (ino, remote) = (p.ino, p.remote);
        let (reply, receive) = tokio::sync::oneshot::channel();
        // The open write sessions of the inode: the core cannot see them.
        // A lost chunk one has sealed keeps its pending row (the drop's
        // "A lost chunk an op still names keeps its row").
        let sessions = self.engine.live_write_sessions(ino);
        let in_flight_at_start = sessions.in_flight;
        self.sync_tx
            .send(sync::SyncRequest::DropHeld {
                ino,
                remote,
                at_unix: preview.at_unix,
                seen,
                sessions,
                reply,
            })
            .map_err(|_| "sync task is not running".to_string())?;
        let dropped = tokio::task::block_in_place(|| {
            self.rt.block_on(receive).map_err(|_| {
                "the daemon stops: the drop may go out after its next start".to_string()
            })?
        })?;
        // A session that sealed a chunk the drop gave up on would publish a
        // manifest naming it on its next close: it fails instead (`EIO`
        // once at the next close or `fsync` of each open description).
        let (failed, busy) = self
            .engine
            .fail_write_sessions_naming(ino, &dropped.missing);
        // A flush in flight had its session detached: the drop kept every
        // lost chunk for it, and could not discard what it will commit.
        let in_flight = usize::from(in_flight_at_start);
        self.engine.note_drop_sessions_deferred(in_flight as u64);
        let mut text = dropped.describe();
        if failed > 0 {
            text.push_str(&format!(
                "; {failed} open write session(s) naming a lost chunk discarded (EIO at their next close); run drop-held again to release their chunks"
            ));
        }
        if busy + in_flight > 0 {
            text.push_str(&format!(
                "; {} write session(s) naming a lost chunk could not be discarded now ({} busy, {} in a flush): their chunks stay held, and the manifest they commit will be held as a seed; run drop-held again",
                busy + in_flight,
                busy,
                in_flight
            ));
        }
        Ok(text)
    }

    fn gc_status(&self) -> api::GcStatus {
        crate::gc::refresh_deletion_status(&self.rt, &self.store, &self.meta);
        let (lost, unchecked) = self.cache.watch_counts();
        api::GcStatus {
            condemned_pointer_lost: self.engine.store().pointer_is_lost(),
            unpublished_chunks_lost: lost,
            unpublished_chunks_unchecked: unchecked,
            ..crate::gc::deletion_status(&self.meta)
        }
    }

    pub(crate) fn doctor(&self) -> std::result::Result<api::DoctorStatus, String> {
        let store = ChunkStore::new(self.store.clone());
        tokio::task::block_in_place(|| {
            self.rt.block_on(async {
                let caps = store.probe_conditional_writes().await?;
                let report = replicix_objcas::probe_cas_semantics(store.inner()).await?;
                let pointer = store.learn_gc_grace().await;
                Ok::<_, constellation_store_s3::StoreError>((caps, report, pointer))
            })
        })
        .map(|(caps, report, pointer)| api::DoctorStatus {
            create_if_absent: caps.create_if_absent,
            etag_cas: caps.etag_cas,
            cas_probes: doctor::api_probes(&report),
            versioning: report.versioning.as_str().to_string(),
            gc_pointer_error: pointer.err().map(|error| error.to_string()),
        })
        .map_err(|error| error.to_string())
    }

    pub(crate) fn cache_list(&self) -> Vec<api::CacheEntryStatus> {
        self.cache
            .entries()
            .into_iter()
            .map(|(hash, size, state)| api::CacheEntryStatus {
                hash: hash.to_hex(),
                size,
                state: format!("{state:?}").to_lowercase(),
            })
            .collect()
    }

    pub(crate) fn set_quota(&self, max_bytes: Option<u64>) -> std::result::Result<String, String> {
        use constellation_meta::MetaStore;
        // The lease, not a barrier. This used to run `snapshot_barrier("/")`
        // (since renamed `namespace_barrier`) first, which then
        // waited for the node's *whole* journal backlog to reach zero
        // within one sync round and failed the call ("journal not
        // shipped: no lease") whenever concurrent writes kept it nonzero —
        // plan 37 K0 Track B measured that as most `quota.set`s failing at
        // 64 concurrent CSI `CreateVolume`s. (A barrier now waits only for
        // the rows journaled before it — fix snap-drain-busy — but a quota
        // still has no use for one.) A snapshot needs that drain because
        // it publishes an immutable root that must contain every write
        // acknowledged before it (plan 32); a quota observes and publishes
        // nothing: it writes one journaled value, enforced locally and
        // best-effort (`View::quota_check`), and replicates when the
        // record ships — the drain *before* the write never made the
        // quota itself durable any sooner.
        //
        // And the lease is asked for only where it is not held: the core
        // takes it up after the round it is in, which an S3 that does not
        // answer keeps open for good.
        let admitted = tokio::task::block_in_place(|| {
            self.rt.block_on(self.lease.admit_command(&self.sync_tx))
        })
        .map_err(|why| why.to_string())?;
        let ack = self.control_ack();
        let (set, waits) = ack.journal(Some(admitted), || self.meta.set_quota(max_bytes));
        set.map_err(|e| format!("{e:#}"))?;
        // Node-level cap, but each mounted view caches its own read of it
        // (`View`'s `QUOTA_CACHE_TTL`) — invalidate every view, not just
        // whichever one happened to build this DaemonStatus.
        self.engine.invalidate_quota_caches();
        let _ = self.sync_tx.send(sync::SyncRequest::Nudge);
        tokio::task::block_in_place(|| ack.wait(waits, "constellation quota get <name>"))
            .map_err(|unknown| unknown.to_string())?;
        Ok(match max_bytes {
            Some(cap) => format!("quota set to {cap} bytes"),
            None => "quota cleared (unlimited)".into(),
        })
    }

    pub(crate) fn get_quota(&self) -> std::result::Result<(Option<u64>, u64), String> {
        use constellation_meta::MetaStore;
        let max = self.meta.quota().map_err(|e| format!("{e:#}"))?;
        let (used, _) = self.meta.usage();
        Ok((max, used))
    }

    pub(crate) fn prune_run(
        &self,
        path: Option<&str>,
        dry_run: bool,
    ) -> std::result::Result<String, String> {
        // Restrict to the marked root governing `path`, if one was given.
        let only = match path {
            Some(p) => {
                let ino = self
                    .meta
                    .resolve_path(p)
                    .map_err(|e| format!("{e:#}"))?
                    .ok_or_else(|| format!("no such path: {p}"))?;
                match self
                    .meta
                    .effective_prune_policy(ino)
                    .map_err(|e| format!("{e:#}"))?
                {
                    Some((root, _)) => Some(vec![root]),
                    None => return Err(format!("no prune policy governs {p}")),
                }
            }
            None => None,
        };
        let deps = self.prune_deps();
        let ack = self.control_ack();
        let begun = ack.begin();
        let report = tokio::task::block_in_place(|| {
            self.rt
                .block_on(async { crate::prune::run(&deps, only, dry_run).await })
        })
        .map_err(|e| format!("{e:#}"))?;
        if let Some(why) = report.refused {
            return Err(format!("prune refused: {why}"));
        }
        let (mut sel, mut del) = (0u64, 0u64);
        for r in &report.roots {
            sel += r.selected;
            del += r.deleted;
        }
        // One wait for all the deletes this node journaled itself.
        if del > 0 {
            tokio::task::block_in_place(|| {
                ack.wait(
                    ack.since(&begun),
                    "constellation prune run <name> --dry-run",
                )
            })
            .map_err(|unknown| unknown.to_string())?;
        }
        Ok(format!(
            "prune {}: {} roots, {} selected, {} deleted",
            if report.dry_run { "dry-run" } else { "run" },
            report.roots.len(),
            sel,
            del
        ))
    }

    pub(crate) fn prune_ls(&self) -> std::result::Result<Vec<api::PruneRootStatus>, String> {
        let roots = self.meta.prune_roots().map_err(|e| format!("{e:#}"))?;
        let mut out = Vec::new();
        for (ino, expr) in roots {
            let path = self.meta.path_of(ino).unwrap_or_else(|_| "?".into());
            match constellation_meta::prune::Policy::parse(&expr) {
                Ok(policy) => {
                    let note = if let Some((
                        constellation_meta::prune::Watermark::Percent(_),
                        _,
                        constellation_meta::prune::Of::Fs,
                    )) = policy.lru_watermarks()
                    {
                        use constellation_meta::MetaStore;
                        let quota = self.meta.quota();
                        let quota = quota.map_err(|e| format!("reading the quota: {e}"))?;
                        if quota.unwrap_or(0) == 0 {
                            Some("inert: lru percentage needs a quota".to_string())
                        } else {
                            None
                        }
                    } else {
                        None
                    };
                    out.push(api::PruneRootStatus {
                        path,
                        policy: policy.to_string(),
                        armed: policy.armed,
                        valid: !policy.off,
                        note,
                    });
                }
                Err(e) => out.push(api::PruneRootStatus {
                    path,
                    policy: expr,
                    armed: false,
                    valid: false,
                    note: Some(format!("unparseable: {}", e.msg)),
                }),
            }
        }
        Ok(out)
    }

    pub(crate) fn gc_run(
        &self,
        verify_only: bool,
    ) -> std::result::Result<serde_json::Value, String> {
        let store = self.store.clone();
        let chunks = self.pins.chunks();
        let meta = self.meta.clone();
        let lease_mode = self.lease_mode;
        let peers = self.peers.clone();
        let tail = gc::GcTail::Daemon {
            sync: self.sync_tx.clone(),
            stalled_after: None,
        };
        let report = tokio::task::block_in_place(|| {
            self.rt.block_on(gc::run(
                store,
                chunks,
                meta,
                lease_mode,
                verify_only,
                Some(&peers),
                &tail,
            ))
        })
        .map_err(|e| format!("{e:#}"))?;
        serde_json::to_value(&report).map_err(|e| format!("{e:#}"))
    }

    pub(crate) fn fsck_run(&self, repair: bool) -> std::result::Result<serde_json::Value, String> {
        let store = self.store.clone();
        let chunks = self.pins.chunks();
        let meta = self.meta.clone();
        let lease_mode = self.lease_mode;
        let state_dir = self.state_dir.clone();
        let compression = self.compression;
        let tail = gc::GcTail::Daemon {
            sync: self.sync_tx.clone(),
            stalled_after: Some(gc::FSCK_STALLED_AFTER),
        };
        let report = tokio::task::block_in_place(|| {
            self.rt.block_on(async move {
                let logs = match chunks.e2e_keys() {
                    Some(keys) => {
                        constellation_store_s3::LogStore::new_e2e(store.clone(), keys.clone())
                    }
                    None => constellation_store_s3::LogStore::new(store.clone()),
                };
                fsck::run(
                    store,
                    chunks,
                    &logs,
                    meta,
                    Some(&state_dir),
                    compression,
                    lease_mode,
                    repair,
                    &tail,
                )
                .await
            })
        })
        .map_err(|e| format!("{e:#}"))?;
        serde_json::to_value(&report).map_err(|e| format!("{e:#}"))
    }
}

#[cfg(test)]
mod looks_tests {
    use super::*;
    use std::time::Instant;

    /// A look that takes too long is not waited for, goes on alone, and makes room
    /// for the next one when it ends, also by a panic. Other views have their own.
    #[test]
    fn a_view_is_looked_at_once_at_a_time() {
        const NOW: Duration = Duration::ZERO;
        const SOON: Duration = Duration::from_secs(30);
        let looks = Looks::default();
        for panics in [false, true] {
            let (end, ended) = std::sync::mpsc::channel::<()>();
            let slow = move || {
                let _ = ended.recv();
                assert!(!panics, "(as the test wants)");
                vec!["/f".to_string()]
            };
            assert_eq!(looks.look(1, NOW, slow), None);
            assert_eq!(
                looks.look(1, SOON, || vec!["a second look".to_string()]),
                None
            );
            assert_eq!(looks.look(2, SOON, Vec::new), Some(vec![]));
            end.send(()).unwrap();
            let by = Instant::now() + SOON;
            while !looks.0.lock().unwrap().is_empty() {
                assert!(Instant::now() < by, "it never made room");
                std::thread::sleep(Duration::from_millis(1));
            }
            let left = looks.look(1, SOON, || vec!["/g".to_string()]);
            assert_eq!(left, Some(vec!["/g".to_string()]));
        }
    }
}

#[cfg(test)]
mod view_meant_tests {
    use super::*;
    use std::path::Path;

    /// Of two views at one place, whatever the order they are found in: the one
    /// that was asked for, else the last that is still mounted. One elsewhere
    /// never.
    #[test]
    fn a_view_is_named_by_its_id_or_as_the_one_mounted_there() {
        let (m, n) = (Path::new("/m"), Path::new("/n"));
        let view = |id| (id, m);
        let elsewhere = (9, n);
        let meant = |id, closing: &[u64], mut views: Vec<(u64, &Path)>| {
            let mountpoint = "/m".into();
            let asked = api::ViewUnmountParams {
                mountpoint,
                id,
                ..Default::default()
            };
            let closing = closing.iter().copied().collect();
            let found = the_view_meant(&asked, views.iter().copied(), &closing);
            views.reverse();
            assert_eq!(
                found,
                the_view_meant(&asked, views.iter().copied(), &closing)
            );
            found
        };
        let two = || vec![view(1), elsewhere, view(2)];
        assert_eq!(meant(None, &[], two()), Some(2));
        assert_eq!(meant(None, &[1], two()), Some(2));
        assert_eq!(meant(None, &[2], two()), Some(1));
        // (Whoever asks again wants to know whether it has ended.)
        assert_eq!(meant(None, &[1, 2], two()), Some(2));
        assert_eq!(meant(Some(1), &[1], two()), Some(1));
        assert_eq!(meant(Some(2), &[2], two()), Some(2));
        assert_eq!(meant(Some(9), &[], two()), None);
        assert_eq!(meant(None, &[], vec![elsewhere]), None);
    }
}

#[cfg(test)]
mod tests {
    use super::snapshot_status;
    use constellation_meta::SnapshotRow;

    /// Plan 32 §0.4 on the wire: `snapshot.list` reports the hold, its
    /// owner, the origin as a word, and REFER — and an empty owner is no
    /// owner, never an empty string a UI would print.
    #[test]
    fn a_row_becomes_the_status_the_protocol_documents() {
        let mut row = SnapshotRow::new("id", "/vol", "pvc-1", "mtree:1:ab:9", 42);
        row.held = true;
        row.held_by = Some("csi:content-uid".into());
        row.creator = 7;
        row.refer_bytes = Some(4096);
        let status = snapshot_status(row.clone());
        assert_eq!(status.origin, "manual");
        assert!(status.held);
        assert_eq!(status.held_by.as_deref(), Some("csi:content-uid"));
        assert_eq!(status.creator, 7);
        assert_eq!(status.refer_bytes, Some(4096));

        row.origin = 1;
        row.policy_ino = 4096;
        row.held_by = Some(String::new());
        let status = snapshot_status(row.clone());
        assert_eq!(status.origin, "auto");
        assert_eq!(status.policy_ino, 4096);
        assert_eq!(status.held_by, None);

        // An origin from a future plan 32 step still reports as itself
        // rather than being silently read as "manual".
        row.origin = 9;
        assert_eq!(snapshot_status(row).origin, "unknown(9)");
    }
}

#[cfg(test)]
mod readdir_status_tests {
    use super::*;

    /// Every counter of the listing path reaches `node.status` as itself:
    /// eleven different values, so a field wired to another shows.
    #[test]
    fn each_listing_counter_is_reported_as_itself() {
        let stats = crate::view::ListingStats {
            hint_hits: 1,
            cold_scans: 2,
            cold_scan_entries: 3,
            lost_cookies: 4,
            cookie_collisions: 5,
            hint_bytes: 6,
            open_streams: 7,
            pinned_dirs: 8,
            pinned_bytes: 9,
            exempt_bytes: 10,
            pin_overflows: 11,
        };
        let r = readdir_status(&stats);
        assert_eq!(
            [
                r.hint_hits,
                r.cold_scans,
                r.cold_scan_entries,
                r.lost_cookies,
                r.cookie_collisions,
                r.hint_bytes,
                r.open_streams,
                r.pinned_dirs,
                r.pinned_bytes,
                r.exempt_bytes,
                r.pin_overflows
            ],
            [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11]
        );
    }
}

/// Map `repair.abandon`'s params to the core's target: exactly one of `epoch`,
/// `gen`, `node` (`node` may come with `gen`); `force` does not go with `epoch`.
pub(crate) fn abandon_target(
    p: &api::AbandonParams,
) -> std::result::Result<(constellation_authority::AbandonTarget, bool), String> {
    use constellation_authority::AbandonTarget;
    let target = match (p.epoch, p.gen, p.node) {
        (Some(e), None, None) => {
            if p.force {
                return Err("--force does not go with --epoch".to_string());
            }
            AbandonTarget::Epoch(e)
        }
        (None, Some(g), None) => AbandonTarget::Gen(g),
        (None, gen, Some(node)) => AbandonTarget::Node { node, gen },
        _ => return Err("name exactly one of --epoch, --gen, --node [--gen]".to_string()),
    };
    Ok((target, p.force))
}

#[cfg(test)]
mod abandon_target_tests {
    use super::*;
    use constellation_authority::AbandonTarget;

    fn p(
        epoch: Option<u64>,
        gen: Option<u64>,
        node: Option<u64>,
        force: bool,
    ) -> api::AbandonParams {
        api::AbandonParams {
            epoch,
            gen,
            node,
            force,
        }
    }

    #[test]
    fn repair_abandon_params_map_to_targets_and_the_rest_is_refused() {
        assert_eq!(
            abandon_target(&p(Some(7), None, None, false)),
            Ok((AbandonTarget::Epoch(7), false))
        );
        assert_eq!(
            abandon_target(&p(None, Some(2), None, true)),
            Ok((AbandonTarget::Gen(2), true))
        );
        assert_eq!(
            abandon_target(&p(None, None, Some(3), false)),
            Ok((AbandonTarget::Node { node: 3, gen: None }, false))
        );
        assert_eq!(
            abandon_target(&p(None, Some(2), Some(3), true)),
            Ok((
                AbandonTarget::Node {
                    node: 3,
                    gen: Some(2)
                },
                true
            ))
        );
        assert!(abandon_target(&p(None, None, None, false)).is_err());
        assert!(abandon_target(&p(Some(7), Some(2), None, false)).is_err());
        assert!(abandon_target(&p(Some(7), None, Some(3), false)).is_err());
        assert!(abandon_target(&p(Some(7), None, None, true)).is_err());
    }
}

/// The grant kind `status` shows (plan 46 M1.3 step 17).
fn kind_name(kind: constellation_meta::SubtreeKind) -> &'static str {
    match kind {
        constellation_meta::SubtreeKind::Placed => "placed",
        constellation_meta::SubtreeKind::Sticky => "sticky",
        constellation_meta::SubtreeKind::Designated => "designated",
    }
}

/// `status.delegation.sticky` (plan 46 M1.3 step 17): the core's view and
/// counters as the control types, `path_of` naming each subtree.
fn sticky_status(
    v: &constellation_authority::core::DelegView,
    ended: &[u64; constellation_authority::StickyEnd::COUNT],
    path_of: impl Fn(u64) -> String,
) -> api::StickyStatus {
    api::StickyStatus {
        streams: v
            .sticky
            .iter()
            .map(|s| api::StickyStreamStatus {
                node: s.node,
                gen: s.gen,
                dirs: s.dirs.clone(),
                paths: s.dirs.iter().map(|d| path_of(*d)).collect(),
                kind: s.kind.to_string(),
                age_ms: s.age_ms,
                mine: s.mine,
                lost_row: s.lost_row,
                sealed_backups: s.sealed_backups.clone(),
                awaits_root: s.awaits_root,
                disk_only: s.disk_only,
                blocked: s.blocked.as_ref().map(|b| api::BlockedSubtreeStatus {
                    unreachable_ms: b.unreachable_ms,
                    waiting_requests: b.waiting,
                    todo: format!(
                        "node {} holds this folder. If it isn't running, start it with its data \
                         folder; if it is, check the network between the nodes. {HOLDER_LOST}",
                        s.node
                    ),
                }),
            })
            .collect(),
        ended: constellation_authority::StickyEnd::ALL
            .iter()
            .map(|e| (e.name().to_string(), ended[e.index()]))
            .collect(),
        last_end: v
            .last_sticky_end
            .as_ref()
            .map(|(reason, gen, dirs, ago_ms)| api::StickyEndStatus {
                reason: reason.clone(),
                gen: *gen,
                dirs: dirs.clone(),
                ago_ms: *ago_ms,
            }),
    }
}

#[cfg(test)]
mod sticky_status_tests {
    use super::*;
    use constellation_authority::core::{BlockedStream, DelegView, StickyStreamView};
    use constellation_authority::StickyEnd;
    use constellation_meta::SubtreeKind;

    /// Plan 46 M1.3 step 17: the grant kinds `status` names.
    #[test]
    fn the_table_names_the_grant_kind() {
        assert_eq!(kind_name(SubtreeKind::Placed), "placed");
        assert_eq!(kind_name(SubtreeKind::Sticky), "sticky");
        assert_eq!(kind_name(SubtreeKind::Designated), "designated");
    }

    /// A view with one sticky stream and a last end: the stream row with its
    /// age and paths, every reason listed (zeros included, in enum order),
    /// and the last end.
    #[test]
    fn the_sticky_status_lists_streams_every_reason_and_the_last_end() {
        let v = DelegView {
            sticky: vec![StickyStreamView {
                node: 2,
                gen: 7,
                dirs: vec![5, 6],
                kind: "sticky",
                age_ms: 12_000,
                mine: false,
                lost_row: Some(3),
                sealed_backups: vec![4],
                awaits_root: true,
                disk_only: true,
                blocked: Some(BlockedStream {
                    unreachable_ms: 5_000,
                    waiting: 1,
                }),
            }],
            last_sticky_end: Some(("command".to_string(), 6, vec![4], 3_000)),
            ..DelegView::default()
        };
        let mut ended = [0u64; StickyEnd::COUNT];
        ended[StickyEnd::Command.index()] = 2;
        let st = sticky_status(&v, &ended, |d| format!("/d{d}"));
        assert_eq!(st.streams.len(), 1);
        let s = &st.streams[0];
        let blocked = s.blocked.as_ref().expect("blocked is passed on");
        assert_eq!(
            (blocked.unreachable_ms, blocked.waiting_requests),
            (5_000, 1)
        );
        assert!(
            blocked
                .todo
                .starts_with("node 2 holds this folder. If it isn't running, start it"),
            "{}",
            blocked.todo
        );
        assert!(
            blocked.todo.contains("read \"Lost nodes\""),
            "{}",
            blocked.todo
        );
        assert!(!blocked.todo.contains("abandon"), "{}", blocked.todo);
        assert!(!blocked.todo.contains("stuck-changes"), "{}", blocked.todo);
        assert_eq!(
            (s.node, s.gen, s.kind.as_str(), s.age_ms),
            (2, 7, "sticky", 12_000)
        );
        assert_eq!(s.paths, ["/d5", "/d6"]);
        assert!(!s.mine);
        assert_eq!(s.lost_row, Some(3));
        assert_eq!((s.sealed_backups.clone(), s.awaits_root), (vec![4], true));
        assert!(s.disk_only);
        let names: Vec<&str> = st.ended.iter().map(|(n, _)| n.as_str()).collect();
        let want: Vec<&str> = StickyEnd::ALL.iter().map(|e| e.name()).collect();
        assert_eq!(names, want);
        assert_eq!(st.ended.len(), StickyEnd::COUNT);
        assert!(st.ended.iter().any(|(n, c)| n == "command" && *c == 2));
        assert!(st
            .ended
            .iter()
            .any(|(n, c)| n == "leave-operator" && *c == 0));
        let end = st.last_end.expect("last end");
        assert_eq!(
            (end.reason.as_str(), end.gen, end.ago_ms),
            ("command", 6, 3_000)
        );
        assert_eq!(end.dirs, [4]);
    }
}
