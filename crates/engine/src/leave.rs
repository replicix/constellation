//! Permanent roster leave (phase 4c).
//!
//! Unmount is a *temporary* departure: the registry record stays, so the
//! node still counts as write-eligible and can block continuation epochs.
//! [`self_leave`] / [`admin_leave`] are the *permanent* departure: a
//! tombstone (`retired: true`) so the numeric id is never recycled, the
//! roster shrinks, and survivors can form epochs without waiting forever.

use crate::designation::DesignationManager;
use crate::epoch::EpochManager;
use constellation_meta::Meta;
use constellation_store_s3::Retirement;
use object_store::ObjectStore;
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

/// The kind of a live grant that refuses a leave.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GrantKind {
    /// An offline designation (`designate`): `online` releases it.
    Designation,
}

impl GrantKind {
    fn noun(self) -> &'static str {
        match self {
            Self::Designation => "an offline designation",
        }
    }

    fn way_out(self) -> &'static str {
        match self {
            Self::Designation => "run `online` first (or pass --force)",
        }
    }
}

/// Guard failures shared by self-leave and admin leave. Mapped to
/// control-API error strings by the daemon.
#[derive(Debug)]
pub enum LeaveError {
    OpenEpoch,
    /// A grant of a non-stealable kind the node holds, which only its own
    /// release (or `online` for a designation) ends. The core's own refusal
    /// of a sticky grant (the root's table is the witness:
    /// `Core::on_control_end_grants_of`) reaches the operator as
    /// [`Self::Other`], unparsed.
    LiveGrant {
        node_id: u64,
        kind: GrantKind,
        dirs: Vec<String>,
    },
    StrandedJournal,
    SelfViaAdminForm,
    LiveLease {
        node_id: u64,
        partition: String,
    },
    /// `leave --node-id` on a member of a frozen epoch the target carries
    /// (ADR-22, ADR-61): the target's leases are fenced and this node left
    /// the epoch, but the target is not retired. Reported as an error
    /// because the retirement the operator asked for has not happened.
    CarrierFenced {
        node_id: u64,
        partitions: Vec<String>,
    },
    /// `leave --node-id` on a member that waits for the target's word on an
    /// epoch (ADR-99): the target's leases are fenced and this node waits for
    /// it no more, but it is not retired. An error for the same reason.
    AwaitedFenced {
        node_id: u64,
        partitions: Vec<String>,
    },
    /// The lease names the target as a member of the group whose rows a
    /// claimant has to collect.
    InGroup {
        node_id: u64,
        holder: u64,
        epoch: u64,
    },
    /// The target's leases were fenced, but this node's epoch was no longer
    /// frozen with the target as carrier when the fence landed, so it did
    /// not leave the epoch. Run the leave again.
    FencedEpochKept {
        node_id: u64,
        partitions: Vec<String>,
    },
    Other(String),
}

impl fmt::Display for LeaveError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::OpenEpoch => write!(
                f,
                "cannot leave while a continuation epoch is open; wait for S3 to return and the epoch to drain (if the node that carries its lease, or one whose answer this node waits for according to `status`, is off, start it again with its own state directory; only if its disk is really lost is `leave --node-id` for it here the way out: read \"A node whose disk is lost\" in docs/how-to-guides/operations/stuck-changes.md first, then run this again)"
            ),
            Self::LiveGrant {
                node_id,
                kind,
                dirs,
            } => write!(
                f,
                "node {node_id} still holds {} for {}; {}",
                kind.noun(),
                dirs.join(", "),
                kind.way_out()
            ),
            Self::StrandedJournal => write!(
                f,
                "this node was deposed and its deposition recovery has not run yet; run `reintegrate` (or wait for the next sync round) before leaving"
            ),
            Self::SelfViaAdminForm => write!(
                f,
                "refuse leave --node-id for this daemon's own id; omit --node-id for self-leave"
            ),
            Self::LiveLease { node_id, partition } => write!(
                f,
                "node {node_id} still holds a live lease on partition {partition}; wait for release/expiry (or pass --force)"
            ),
            Self::CarrierFenced {
                node_id,
                partitions,
            } => write!(
                f,
                "node {node_id} carried this node's frozen continuation epoch: its leases are fenced ({}) and this node left the epoch, so a node can take the lease over now; node {node_id} is not retired yet: once one has, run `leave --node-id {node_id}` on that root",
                if partitions.is_empty() {
                    "none were held".to_string()
                } else {
                    partitions.join(", ")
                }
            ),
            Self::AwaitedFenced {
                node_id,
                partitions,
            } => write!(
                f,
                "this node waited for node {node_id}'s word on a continuation epoch and no longer does; node {node_id}'s leases are fenced ({}): writes that only node {node_id} holds and that never reached S3 are given up, also ones it had acknowledged; it is not retired yet: once a node has taken the lease over, run `leave --node-id {node_id}` on that root",
                if partitions.is_empty() {
                    "none were held".to_string()
                } else {
                    partitions.join(", ")
                }
            ),
            Self::InGroup {
                node_id,
                holder,
                epoch,
            } => write!(
                f,
                "the lease of node {holder} names node {node_id} as a backup: it may have the only copy of rows that were acknowledged and are not in the log; it was not retired. If node {node_id} can come back, start it and run `leave` there. While node {holder} runs, it drops node {node_id} once the log has them: run this again then. If node {holder} is gone, a write on this node has it take over; if `status` then shows it waiting for the group of epoch {epoch}, start those nodes, and report it before you give anything up"
            ),
            Self::FencedEpochKept {
                node_id,
                partitions,
            } => write!(
                f,
                "node {node_id}'s leases are fenced ({}), but this node's epoch changed meanwhile and it did not leave it; run the leave again",
                partitions.join(", ")
            ),
            Self::Other(msg) => write!(f, "{msg}"),
        }
    }
}

impl LeaveError {
    /// The node holds an offline designation of `path`.
    fn designation(node_id: u64, path: String) -> Self {
        Self::LiveGrant {
            node_id,
            kind: GrantKind::Designation,
            dirs: vec![path],
        }
    }
}

impl std::error::Error for LeaveError {}

/// Refuse a leave of `node_id` for a live designation it owns, and while that
/// is not known.
fn refuse_designated(mgr: &DesignationManager, node_id: u64) -> Result<(), LeaveError> {
    let live = mgr.held_by(node_id).map_err(LeaveError::Other)?;
    match live.into_iter().next() {
        Some(d) => Err(LeaveError::designation(node_id, d.path)),
        None => Ok(()),
    }
}

/// Admin form, before its grants are ended: without `force` a live
/// designation of `target` refuses the leave; with it the designations are
/// released, so none is journaled to the node between the end of its grants
/// and its retirement.
pub async fn prepare_admin_leave(
    designations: &DesignationManager,
    target: u64,
    force: bool,
) -> Result<(), LeaveError> {
    if force {
        designations
            .release_of(target)
            .await
            .map_err(|e| LeaveError::Other(format!("releasing designations of {target}: {e}")))?;
        return Ok(());
    }
    designations.refresh().await;
    refuse_designated(designations, target)
}

/// Without `--force`, a lease `target` still holds live refuses the leave.
async fn refuse_live_lease(store: Arc<dyn ObjectStore>, target: u64) -> Result<(), LeaveError> {
    let held = replicix_objcas::live_leases_held_by(store, target)
        .await
        .map_err(|e| LeaveError::Other(format!("listing leases: {e}")))?;
    if let Some(partition) = held.into_iter().next() {
        return Err(LeaveError::LiveLease {
            node_id: target,
            partition,
        });
    }
    Ok(())
}

/// Admin form on a member that waits for `target`'s word on an epoch it only
/// promised (ADR-99): it takes no lease, so there may be no root to retire
/// the target. Fence its leases and stop waiting for it.
pub async fn fence_awaited(
    store: Arc<dyn ObjectStore>,
    epochs: &EpochManager,
    target: u64,
    force: bool,
) -> Result<LeaveError, LeaveError> {
    if !force {
        refuse_live_lease(store.clone(), target).await?;
    }
    let partitions = replicix_objcas::fence_retired(store, target)
        .await
        .map_err(|e| LeaveError::Other(format!("fencing node {target}'s leases: {e}")))?;
    let node_id = target;
    Ok(if epochs.give_up(target) {
        tracing::warn!(node = target, ?partitions, "no longer waiting for the node");
        LeaveError::AwaitedFenced {
            node_id,
            partitions,
        }
    } else {
        LeaveError::FencedEpochKept {
            node_id,
            partitions,
        }
    })
}

/// A lease that names `target` as a member refuses the leave, forced or not:
/// whoever takes over from the holder waits for `target`'s copy, and would no
/// longer ask a retired node. (The lease in S3, not one this node has read:
/// only the root knows its own.)
async fn refuse_member(store: Arc<dyn ObjectStore>, target: u64) -> Result<(), LeaveError> {
    use constellation_store_s3::log::PARTITION;
    let leases =
        replicix_objcas::LeaseStore::new(store, PARTITION, replicix_objcas::LeaseMode::Cas);
    let lease = leases
        .get()
        .await
        .map_err(|e| LeaveError::Other(format!("cannot read the lease: {e}")))?;
    match lease {
        Some((lease, _)) if lease_has_member(&lease, target) => Err(LeaveError::InGroup {
            node_id: target,
            holder: lease.holder,
            epoch: lease.epoch,
        }),
        _ => Ok(()),
    }
}

/// Whether the root lease in S3 still names `target` and was not given back: it did
/// not stop cleanly, and no node has taken over from it. Only that takeover, or a start
/// of the node itself, shows which grants and rows end with it.
pub(crate) async fn is_root(store: Arc<dyn ObjectStore>, target: u64) -> Result<bool, LeaveError> {
    use constellation_store_s3::log::PARTITION;
    let leases =
        replicix_objcas::LeaseStore::new(store, PARTITION, replicix_objcas::LeaseMode::Cas);
    let lease = leases
        .get()
        .await
        .map_err(|e| LeaveError::Other(format!("cannot read the lease: {e}")))?;
    Ok(lease.is_some_and(|(lease, _)| lease.holder == target && !lease.released))
}

/// Admin form on a member of a frozen epoch that `target` carries
/// (ADR-22, ADR-61): no node can take over, so no root can retire it.
/// Fence its leases and leave the epoch; the retirement is the new
/// root's. Returns the fenced partitions.
pub async fn fence_frozen_carrier(
    store: Arc<dyn ObjectStore>,
    epochs: &EpochManager,
    self_id: u64,
    target: u64,
    force: bool,
) -> Result<Vec<String>, LeaveError> {
    if target == self_id {
        return Err(LeaveError::SelfViaAdminForm);
    }
    if !force {
        refuse_live_lease(store.clone(), target).await?;
    }
    let fenced = replicix_objcas::fence_retired(store, target)
        .await
        .map_err(|e| LeaveError::Other(format!("fencing node {target}'s leases: {e}")))?;
    if !fenced.is_empty() {
        tracing::warn!(node = target, ?fenced, "fenced the epoch carrier's leases");
    }
    if !epochs.abandon_for_fenced_carrier(target) {
        return Err(LeaveError::FencedEpochKept {
            node_id: target,
            partitions: fenced,
        });
    }
    Ok(fenced)
}

/// Admin form, before the root is asked. A node that may be alive leaves by
/// itself: only it can tell what it still has, so without `force` it must be
/// `gone` before anything is fenced. A fence cannot be taken back, and a live
/// node's answer ends what the two fences below are for. `Err` also says what
/// was fenced: the leave is then run again on the root there will be.
pub async fn before_the_root<G>(
    store: Arc<dyn ObjectStore>,
    epochs: &EpochManager,
    (self_id, target): (u64, u64),
    force: bool,
    gone: G,
) -> Result<(), LeaveError>
where
    G: std::future::Future<Output = Result<(), String>>,
{
    if !force && target != self_id {
        gone.await.map_err(LeaveError::Other)?;
        refuse_unhearable(store.clone(), target).await?;
    }
    // A member of a frozen epoch the target carries: no node can take over
    // while the epoch is open, so no root can retire the target (ADR-22,
    // ADR-61). Fence it and leave the epoch; the root that then takes over
    // retires it.
    if epochs.frozen_carrier() == Some(target) {
        let partitions = fence_frozen_carrier(store, epochs, self_id, target, force).await?;
        return Err(LeaveError::CarrierFenced {
            node_id: target,
            partitions,
        });
    }
    // Nor may there be a root while members wait for its word on an epoch they
    // only promised (ADR-99).
    if epochs.awaits(target) {
        return Err(fence_awaited(store, epochs, target, force).await?);
    }
    Ok(())
}

/// Without `--force`: this node takes `target` for gone because it hears
/// nothing from it. That says nothing of a node that publishes no P2P address.
pub async fn refuse_unhearable(store: Arc<dyn ObjectStore>, target: u64) -> Result<(), LeaveError> {
    let record = constellation_store_s3::get_node(store, target)
        .await
        .map_err(|e| LeaveError::Other(format!("reading node {target}'s record: {e}")))?;
    match record {
        Some(r) if !r.retired && r.p2p_addr.is_none() => Err(LeaveError::Other(format!(
            "node {target} has no P2P address, so no node can tell whether it is alive: run \
             `leave` on that node, which makes sure that nothing only it has is lost (or pass \
             --force to give that up)"
        ))),
        _ => Ok(()),
    }
}

/// What the operator who retired `target` from here is told: what nobody but
/// that node can know.
pub fn retired_text(target: u64) -> String {
    format!(
        "retired node {target} in the registry; changes that only node {target} had can't be \
         recovered through constellation any more, the copies it held for another node that is \
         gone too included (a node that can come back should be started and leave by itself \
         instead)"
    )
}

/// Admin form: retire a *different* node via a still-mounted peer.
pub async fn admin_leave(
    store: Arc<dyn ObjectStore>,
    designations: &DesignationManager,
    self_id: u64,
    target: u64,
    force: bool,
) -> Result<(), LeaveError> {
    if target == self_id {
        return Err(LeaveError::SelfViaAdminForm);
    }
    if !force {
        designations.refresh().await;
        refuse_designated(designations, target)?;
        refuse_live_lease(store.clone(), target).await?;
    }
    if force {
        // A designation the node made after `prepare_admin_leave` (before
        // the root marked it leaving) would outlive its retirement: dropped
        // again, from a fresh read, now that its grants are ended.
        designations
            .release_of(target)
            .await
            .map_err(|e| LeaveError::Other(format!("releasing designations of {target}: {e}")))?;
    }
    // (Last, for a root may list a target that runs at any time. One that does
    // so from here on is not seen; only `--force` retires a node that runs.)
    refuse_member(store.clone(), target).await?;
    constellation_store_s3::leave_node(store.clone(), target)
        .await
        .map_err(|e| LeaveError::Other(format!("retiring node {target}: {e}")))?;
    // Plan 30 §M10: fence every lease that still names the retired node
    // (epoch bump, expired, its id in `retired`), so it can never renew,
    // flush-re-claim or re-acquire one again — even before it sees its
    // tombstone — and a continuation epoch it carried is abandoned by
    // its members (the flush they wait for will never come).
    let fenced = replicix_objcas::fence_retired(store, target)
        .await
        .map_err(|e| LeaveError::Other(format!("fencing node {target}'s leases: {e}")))?;
    if !fenced.is_empty() {
        tracing::warn!(node = target, ?fenced, "fenced the retired node's leases");
    }
    Ok(())
}

/// Self-leave, first half: the guards. Callers must already have refused
/// an open epoch. `--force` skips only the designation courtesy check —
/// an open epoch and a stranded journal still refuse. The flush and the
/// release run in the authority core (`Control::Flush`); [`finish_leave`]
/// then retires the record.
pub fn pre_leave_checks(
    meta: &Meta,
    designations: &DesignationManager,
    node_id: u64,
    force: bool,
) -> Result<(), LeaveError> {
    // (A mark that cannot be read may be set: the journal is checked.)
    let lost = meta
        .kv_get("lease_lost")
        .map_or(true, |v| v.as_deref() == Some("1"));
    if lost {
        let stranded = meta.unmarked_journal_len().map(|n| n > 0).unwrap_or(true);
        if stranded {
            return Err(LeaveError::StrandedJournal);
        }
    }
    if !force {
        refuse_designated(designations, node_id)?;
    }
    Ok(())
}

/// What a leaving node still has that would be gone with it: a self-leave
/// succeeds only when this is empty.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Owed {
    /// Mutations of this node's mounts still running.
    pub running: u64,
    pub journal: u64,
    pub uploads: u64,
    pub replays: u64,
    /// Operations another node answered that the log does not show yet.
    pub awaiting_log: u64,
    /// Rows other nodes answered clients on because this node has a copy, that
    /// the log does not have yet: as their backup, or streamed to it as a
    /// member of a continuation epoch.
    pub held_for_others: u64,
    /// Copies of changes that `repair drop-held` took out, and which the log does not show as
    /// run again yet: this one may be the last.
    pub taken_out: u64,
    /// The lease epochs whose holders' rows are among those.
    pub held_epochs: Vec<u64>,
    /// The lease as last read ([`LeaveGate::set_named`]) is this node's or
    /// names it as a member: whoever claims it waits for this node's answer.
    pub named: u64,
}

impl Owed {
    /// Read from the store. An error is not "nothing": the leave fails.
    /// `streamed`: what the node held of other nodes' streams when it had
    /// acknowledged the last of them.
    pub fn read(
        meta: &Meta,
        view: &crate::lease::LeaseView,
        streamed: &constellation_meta::StreamedExtent,
    ) -> Result<Self, String> {
        // (Before the store: an operation that ends after this reading has
        // its rows counted below or is counted here.)
        let running = view.running();
        let failed = |e| format!("cannot read what this node still holds: {e}");
        // (In this order, each from a snapshot of its own: a takeover makes
        // streamed copies part of a tail, and a tail part of this node's
        // journal. Read the other way round, rows on their way from one to the
        // next are in neither count; this way they are in one or in both.)
        let streamed = meta.streamed_left(streamed).map_err(failed)?;
        let others = meta.held_for_others().map_err(failed)?;
        let held = meta.unshipped().map_err(failed)?;
        Ok(Self {
            held_for_others: others.total() - others.taken_out_total()
                + streamed.values().sum::<u64>(),
            taken_out: others.taken_out_total(),
            held_epochs: others.epochs.into_keys().collect(),
            named: view.leave_gate.named.load(Ordering::SeqCst).into(),
            running,
            journal: held.journal,
            uploads: held.uploads,
            replays: held.replays,
            awaiting_log: held.awaiting_log,
        })
    }

    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }
}

impl fmt::Display for Owed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut sep = "";
        for (n, what) in [
            (self.running, "writes still running"),
            (self.journal, "changes not in the log"),
            (
                self.uploads,
                "chunks not uploaded (`constellation status` lists the held ones and why)",
            ),
            (self.replays, "answered operations waiting to run again"),
            (
                self.awaiting_log,
                "operations another node answered that the log does not show yet",
            ),
            (
                self.held_for_others,
                "rows held for other nodes that are not in the log",
            ),
            (
                self.taken_out,
                "changes that `repair drop-held` took out and that have not run again yet",
            ),
            (self.named, "lease that still names this node"),
        ] {
            if n > 0 {
                write!(f, "{sep}{n} {what}")?;
                sep = ", ";
            }
        }
        if !self.held_epochs.is_empty() {
            let epochs: Vec<String> = self.held_epochs.iter().map(u64::to_string).collect();
            let epochs = epochs.join(", ");
            write!(
                f,
                " (rows of the holders of lease epochs {epochs} among them)"
            )?;
        }
        Ok(())
    }
}

/// Holds the mounts' mutations back (and admits no commit of this node as
/// the lease holder, `LeaseView::admit`) while a self-leave makes sure that
/// nothing is left behind: what is answered after that check would be lost
/// with the node. A held mutation has not run: it goes on when the leave
/// fails, and is refused when the node has left.
#[derive(Debug, Default)]
pub struct LeaveGate {
    /// Mutations past the gate and still running.
    running: AtomicU64,
    /// Read without the lock by every mutation; changed under it.
    shut: AtomicBool,
    left: Mutex<bool>,
    moved: Condvar,
    /// Whether the node was retired is not known: S3 did not answer.
    unknown: AtomicBool,
    /// The local store could not say, at a leave's end, whether the node left.
    unreadable: AtomicBool,
    /// A leave of this node runs, from before it gives a grant back until it
    /// is over ([`Leaving`]).
    busy: AtomicBool,
    /// The lease, as the leave last read it, names this node.
    named: AtomicBool,
    /// Keep a leave that has answered from going on.
    #[cfg(test)]
    pub(crate) hold_after_answer: AtomicBool,
}

/// Whether a claimant of `lease` would wait for `node`: it holds the lease, or
/// is a member of the group whose tail the claimant asks for.
pub fn lease_names(lease: &replicix_objcas::Lease, node: u64) -> bool {
    !lease.released && (lease.holder == node || lease_has_member(lease, node))
}

fn lease_has_member(lease: &replicix_objcas::Lease, node: u64) -> bool {
    let tail = lease.inherited_tail.iter().flat_map(|t| &t.members);
    !lease.released && lease.backups.iter().chain(tail).any(|n| *n == node)
}

/// The one leave of this node that runs. Only its owner shuts the gate
/// ([`Shut::new`]), so only it retires the node or takes the leave back: a
/// second one that failed would give the grants back under the first. Dropped
/// (the leave is over, failed, or its task is gone), the next may start.
#[derive(Debug)]
pub struct Leaving(Arc<crate::lease::LeaseView>);

impl Leaving {
    /// `Err`: what the leave there is does (or what it left behind).
    pub fn begin(view: &Arc<crate::lease::LeaseView>) -> Result<Self, &'static str> {
        let gate = &view.leave_gate;
        if gate.busy.swap(true, Ordering::SeqCst) {
            return Err(gate.state().unwrap_or(UNDER_WAY));
        }
        let leaving = Self(view.clone());
        gate.shut_state().map_or(Ok(leaving), Err)
    }
}

impl Drop for Leaving {
    fn drop(&mut self) {
        self.0.leave_gate.busy.store(false, Ordering::SeqCst);
    }
}

const UNDER_WAY: &str = "leave: under way";

impl LeaveGate {
    #[cfg(test)]
    pub(crate) async fn held_after_answer(&self) {
        while self.hold_after_answer.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// What a leave's fresh read of the lease said.
    pub fn set_named(&self, named: bool) {
        self.named.store(named, Ordering::SeqCst);
    }

    /// What `status` says about a leave that is under way.
    pub fn state(&self) -> Option<&'static str> {
        let busy = self.busy.load(Ordering::SeqCst);
        self.shut_state().or(busy.then_some(UNDER_WAY))
    }

    fn shut_state(&self) -> Option<&'static str> {
        if !self.is_shut() {
            None
        } else if self.unreadable.load(Ordering::SeqCst) {
            Some(
                "leave: the local store could not be read at its end, so writes are refused: \
                 restart this node, which finds out whether it has left",
            )
        } else if self.unknown.load(Ordering::SeqCst) {
            Some("leave: outcome unknown, waiting for S3")
        } else {
            Some(UNDER_WAY)
        }
    }

    /// Pass the gate, or wait at it. `None`: the node has left, or nobody
    /// knew whether it has once this waited for `patience`.
    pub fn enter(&self, patience: Duration) -> Option<Entered<'_>> {
        let since = std::time::Instant::now();
        loop {
            // Counted before `shut` is read, as `shut` is set before the
            // count is read: one of the two sees the other.
            self.running.fetch_add(1, Ordering::SeqCst);
            let entered = Entered(self);
            if !self.shut.load(Ordering::SeqCst) {
                return Some(entered);
            }
            drop(entered);
            constellation_vfs::watch::stage("leave gate");
            let mut left = self.lock();
            // (A leave is bounded and wakes this when it ends, however it
            // ends: `Shut`'s drop.)
            while self.shut.load(Ordering::SeqCst) && !*left {
                let rest = patience.saturating_sub(since.elapsed());
                if self.unknown.load(Ordering::SeqCst) && rest.is_zero() {
                    return None;
                }
                let nap = rest.max(Duration::from_millis(100));
                (left, _) = self
                    .moved
                    .wait_timeout(left, nap)
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
            }
            if *left {
                return None;
            }
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, bool> {
        self.left
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(crate) fn running(&self) -> u64 {
        self.running.load(Ordering::SeqCst)
    }

    pub(crate) fn is_shut(&self) -> bool {
        self.shut.load(Ordering::SeqCst)
    }
}

/// A mutation past the [`LeaveGate`].
#[derive(Debug)]
pub struct Entered<'a>(&'a LeaveGate);

impl Drop for Entered<'_> {
    fn drop(&mut self) {
        self.0.running.fetch_sub(1, Ordering::SeqCst);
    }
}

/// The gate shut by a leave. Dropped, it opens again only if the store says
/// that the node has not left and that no retirement of it is unsettled.
pub struct Shut {
    leaving: Arc<Leaving>,
    meta: Arc<Meta>,
}

impl Shut {
    pub fn new(leaving: Arc<Leaving>, meta: Arc<Meta>) -> Self {
        let gate = &leaving.0.leave_gate;
        let left = gate.lock();
        gate.shut.store(true, Ordering::SeqCst);
        drop(left);
        Self { leaving, meta }
    }

    /// The retirement's outcome is unknown: whoever has waited long enough
    /// is refused now.
    pub fn outcome_unknown(&self) {
        // (Wakes nobody: a waiter looks when its patience ends, and every
        // 100 ms after that.)
        let gate = &self.leaving.0.leave_gate;
        gate.unknown.store(true, Ordering::SeqCst);
    }
}

impl Drop for Shut {
    fn drop(&mut self) {
        let gate = &self.leaving.0.leave_gate;
        let read = (self.meta.kv_get("left"), self.meta.kv_get(UNSETTLED));
        let member = matches!(&read, (Ok(v), Ok(None)) if v.as_deref() != Some("1"));
        if let (Err(error), _) | (_, Err(error)) = &read {
            // (Refused, not guessed; a start reads the same two marks again.)
            tracing::error!(
                %error,
                "cannot read whether this node has left: its writes are refused; restart it"
            );
            gate.unreadable.store(true, Ordering::SeqCst);
        }
        let mut left = gate.lock();
        *left = !member;
        if member {
            gate.unknown.store(false, Ordering::SeqCst);
            gate.shut.store(false, Ordering::SeqCst);
        }
        drop(left);
        gate.moved.notify_all();
    }
}

/// With the gate shut: `drain` (uploads and the journal flush) and look again
/// at what is `owed`, until nothing is. What is left after `bound` fails the
/// leave, by name. A round is not cut off in the middle, only not waited for.
pub async fn settle<D, F, O>(bound: Duration, mut drain: D, mut owed: O) -> Result<(), String>
where
    D: FnMut() -> F,
    F: std::future::Future<Output = Result<(), String>> + Send + 'static,
    O: FnMut() -> Result<Owed, String>,
{
    let until = tokio::time::Instant::now() + bound;
    let pause = Duration::from_millis(50);
    loop {
        let round = tokio::time::timeout_at(until, tokio::spawn(drain())).await;
        let failed = match round {
            Ok(Ok(Ok(()))) => None,
            Ok(Ok(Err(e))) => Some(e),
            Ok(Err(e)) => Some(e.to_string()),
            Err(_) => Some(format!("no end within {} s", bound.as_secs())),
        };
        let left = owed()?;
        match failed {
            None if left.is_empty() => return Ok(()),
            // (No round that could not end any more: what is left is named.)
            None if tokio::time::Instant::now() + pause < until => {
                tokio::time::sleep(pause).await;
            }
            failed => {
                let why = failed.map(|e| format!(" ({e})")).unwrap_or_default();
                return Err(format!(
                    "this node still has what would be lost with it: {left}{why}; writes go on, \
                     and it stays a member; run the leave again once `status` shows it settled"
                ));
            }
        }
    }
}

/// `lost`: the pending chunks that a full upload pass did not find in the
/// cache. The records that need them never ship, so no flush would end: the
/// leave is refused at once, before a grant is given back.
pub fn refuse_lost_chunks(
    lost: &[(replicix_chunkfmt::ChunkHash, constellation_fs_core::Ino)],
) -> Result<(), String> {
    if lost.is_empty() {
        return Ok(());
    }
    let files: std::collections::BTreeSet<_> = lost.iter().map(|(_, ino)| *ino).collect();
    Err(format!(
        "this node still has what would be lost with it: {} chunks not uploaded that are gone \
         from its cache, of {} files; it stays a member. `constellation status` lists them as \
         held. If the node that wrote them is away, start it with its data folder. If it does not \
         come back, or has not got them: {}. Then run the leave again",
        lost.len(),
        files.len(),
        constellation_fs_core::KEEP_AND_REPORT
    ))
}

/// The same for files whose chunk lists cannot be read: what else is missing in
/// S3 is not known.
pub(crate) fn refuse_unread_lists(lists: &[crate::upload::UnreadList]) -> Result<(), String> {
    if lists.is_empty() {
        return Ok(());
    }
    let lists: Vec<String> = lists.iter().map(ToString::to_string).collect();
    Err(format!(
        "this node still has what would be lost with it, and stays a member; run the leave again \
         once this is settled: {}",
        lists.join("; ")
    ))
}

/// The end of a self-leave's flush: once `first` (the bulk, with the mounts
/// writing) is through, shut the gate and [`settle`] the rest. The gate is
/// left in `shut`, still shut: the caller drops it when the leave is over.
pub async fn settle_shut<D, F>(
    first: tokio::sync::oneshot::Receiver<Result<(), String>>,
    shut: &std::sync::OnceLock<Shut>,
    (leaving, meta, epochs): (Arc<Leaving>, Arc<Meta>, Arc<EpochManager>),
    bound: Duration,
    drain: D,
) -> Result<(), String>
where
    D: FnMut() -> F,
    F: std::future::Future<Output = Result<(), String>> + Send + 'static,
{
    match first.await {
        Ok(Ok(())) => {}
        Ok(Err(e)) => return Err(format!("is S3 reachable? {e}")),
        Err(_) => return Err("the flush was dropped; run the leave again".into()),
    }
    let _ = shut.set(Shut::new(leaving.clone(), meta.clone()));
    // (The core has acknowledged no row of another node since the leave began.)
    let streamed = meta
        .streamed_extent()
        .map_err(|e| format!("cannot read what this node still holds: {e}"))?;
    settle(bound, drain, || {
        // (A member of an epoch entered in spite of the leave is asked for its
        // rows by whoever takes over.)
        refuse_open_epoch(&epochs).map_err(|e| e.to_string())?;
        Owed::read(&meta, &leaving.0, &streamed)
    })
    .await
}

/// The store's key for the claim that made this node's registry record
/// (`NodeInfo::claim`), noted by a mount whose directory the bucket's mount
/// record is of.
pub(crate) const CLAIM: &str = "registry_claim";

/// What the user is told while nothing says that the node has left.
pub(crate) const KEEP_DIR: &str =
    "Do not delete its state directory: it may hold changes that are nowhere else";

fn known_claim(meta: &Meta) -> Result<Option<String>, LeaveError> {
    meta.kv_get(CLAIM).map_err(persisting)
}

/// The note of [`finish_leave`].
const UNSETTLED: &str = constellation_meta::LEAVE_UNSETTLED;

fn persisting(e: constellation_meta::MetaError) -> LeaveError {
    LeaveError::Other(format!("persisting the leave: {e}"))
}

/// Self-leave, second half (after the core flushed and released):
/// tombstone the registry record and mark the state dir spent.
pub async fn finish_leave(
    store: Arc<dyn ObjectStore>,
    meta: &Meta,
    node_id: u64,
) -> Result<(), LeaveError> {
    let claim = known_claim(meta)?;
    // The retired record keeps a note of changes that only this node has
    // (`NodeInfo::unsent`): not one that is over.
    let left = meta.unshipped().map_err(persisting)?;
    let kept = meta.kept_changes_count().map_err(persisting)?;
    if left.own_file_changes() == 0 && kept == 0 {
        let any = u32::MAX;
        constellation_store_s3::take_back_unsent(store.clone(), node_id, claim.as_deref(), any)
            .await
            .map_err(|e| LeaveError::Other(format!("retiring node {node_id}: {e}")))?;
    }
    let retirement =
        constellation_store_s3::leave_node_noting(store, node_id, claim.as_deref(), &|| {
            meta.kv_set_durable(UNSETTLED, "1").map_err(|e| {
                constellation_store_s3::StoreError::Registry(format!("noting the retirement: {e}"))
            })
        })
        .await
        .map_err(|e| LeaveError::Other(format!("retiring node {node_id}: {e}")))?;
    match retirement {
        Retirement::Landed => mark_left(meta),
        Retirement::NoRecord | Retirement::Never => Err(LeaveError::Other(format!(
            "node {node_id} has no registry record any more, so there is nothing to retire and \
             nothing tells whether it left. {}",
            KEEP_DIR
        ))),
    }
}

fn mark_left(meta: &Meta) -> Result<(), LeaveError> {
    meta.note_left().map_err(persisting)
}

/// Whether a self-leave whose [`finish_leave`] failed, timed out or was cut
/// off by a crash has retired the node after all. `Never` is final: no write
/// of that leave can land any more. An error settles nothing. `NoRecord` is no
/// member's answer either, and leaves the question open in the store: only a
/// record that says `retired` ends the use of it.
pub async fn settle_leave(
    store: Arc<dyn ObjectStore>,
    meta: &Meta,
    node_id: u64,
) -> Result<Retirement, LeaveError> {
    if meta.kv_get(UNSETTLED).map_err(persisting)?.is_none() {
        // (No retirement was sent, or it is settled.)
        let left = meta.kv_get("left").map_err(persisting)?;
        return Ok(match left.as_deref() {
            Some("1") => Retirement::Landed,
            _ => Retirement::Never,
        });
    }
    let claim = known_claim(meta)?;
    let retirement = constellation_store_s3::settle_retirement(store, node_id, claim.as_deref())
        .await
        .map_err(|e| LeaveError::Other(format!("reading node {node_id}'s record: {e}")))?;
    match retirement {
        Retirement::Landed => mark_left(meta)?,
        Retirement::Never => meta.kv_del(UNSETTLED).map_err(persisting)?,
        Retirement::NoRecord => {}
    }
    Ok(retirement)
}

/// [`settle_leave`] for the leave that runs: whether the node has left. That it
/// has no record says neither, and is an error, like every answer that settles
/// nothing.
pub async fn has_left(
    store: Arc<dyn ObjectStore>,
    meta: &Meta,
    node_id: u64,
) -> Result<bool, String> {
    match settle_leave(store, meta, node_id).await {
        Ok(Retirement::Landed) => Ok(true),
        Ok(Retirement::Never) => Ok(false),
        Ok(Retirement::NoRecord) => Err(format!(
            "node {node_id} has no registry record any more, so nothing tells whether it left. \
             {KEEP_DIR}"
        )),
        Err(e) => Err(e.to_string()),
    }
}

/// The retirement of the leave that runs, and what became of it.
#[derive(Clone)]
pub struct Retiring {
    pub store: Arc<dyn ObjectStore>,
    pub meta: Arc<Meta>,
    pub node_id: u64,
    /// Held while the retirement runs, on a store that writes in place.
    running: Option<Arc<tokio::sync::Mutex<()>>>,
}

impl Retiring {
    /// `in_place`: the store has no conditional update (a local directory).
    pub fn new(
        (store, meta, node_id): (Arc<dyn ObjectStore>, Arc<Meta>, u64),
        in_place: bool,
    ) -> Self {
        let running = in_place.then(Arc::default);
        Self {
            store,
            meta,
            node_id,
            running,
        }
    }

    /// [`finish_leave`]. A caller that stops waiting ends it, but not a write
    /// that is on its way. S3 refuses that one once [`Self::settle`] has
    /// written the record anew. A local directory takes it whenever it comes,
    /// so there it goes on, and `settle` waits for its end.
    pub async fn send(self) -> Result<(), String> {
        let Some(running) = &self.running else {
            let sent = finish_leave(self.store, &self.meta, self.node_id).await;
            return sent.map_err(|e| e.to_string());
        };
        let running = running.clone().lock_owned().await;
        let sent = tokio::spawn(async move {
            let _running = running;
            finish_leave(self.store, &self.meta, self.node_id).await
        });
        let sent = sent.await.map_err(|e| format!("the retirement: {e}"))?;
        sent.map_err(|e| e.to_string())
    }

    /// [`has_left`], once no retirement of this leave can land any more.
    pub async fn settle(&self) -> Result<bool, String> {
        if let Some(running) = &self.running {
            drop(running.lock().await);
        }
        has_left(self.store.clone(), &self.meta, self.node_id).await
    }
}

/// The retirement was sent and nobody knows whether it landed: with the gate
/// in `shut` still shut, say so, and find out. The caller opens (or keeps) the
/// gate by dropping it afterwards.
pub async fn settle_unknown<F, A>(shut: &std::sync::OnceLock<Shut>, bound: Duration, ask: A) -> bool
where
    A: FnMut() -> F,
    F: std::future::Future<Output = Result<bool, String>>,
{
    if let Some(gate) = shut.get() {
        gate.outcome_unknown();
    }
    settle_until_known(bound, ask).await
}

/// [`settle_leave`] until it knows, however long S3 is away: `ask` once per
/// round, each bounded, with a growing pause.
pub async fn settle_until_known<F, A>(bound: Duration, mut ask: A) -> bool
where
    A: FnMut() -> F,
    F: std::future::Future<Output = Result<bool, String>>,
{
    let mut pause = Duration::from_secs(1);
    loop {
        match tokio::time::timeout(bound, ask()).await {
            Ok(Ok(retired)) => return retired,
            Ok(Err(e)) => tracing::warn!(error = %e, "a leave's outcome is still unknown"),
            Err(_) => tracing::warn!("a leave's outcome is still unknown: S3 does not answer"),
        }
        tokio::time::sleep(pause).await;
        pause = (pause * 2).min(bound);
    }
}

/// Refuse self-leave while S3 does not answer (not forceable).
pub async fn refuse_without_s3(
    store: Arc<dyn ObjectStore>,
    node_id: u64,
    bound: Duration,
) -> Result<(), String> {
    let why =
        match tokio::time::timeout(bound, constellation_store_s3::get_node(store, node_id)).await {
            Ok(Ok(_)) => return Ok(()),
            Ok(Err(e)) => e.to_string(),
            Err(_) => format!("no answer within {} s", bound.as_secs()),
        };
    Err(format!(
        "cannot leave while S3 does not answer ({why}); nothing was changed, run the leave again \
         once it does"
    ))
}

/// Ends once S3 has not answered for `bound`: a leave that waits for a flush
/// is given up then, with the owners of the rows this node holds still able to
/// use it as their backup.
pub async fn s3_dark(store: Arc<dyn ObjectStore>, node_id: u64, bound: Duration) -> String {
    let mut heard = tokio::time::Instant::now();
    loop {
        let ask = constellation_store_s3::get_node(store.clone(), node_id);
        if let Ok(Ok(_)) = tokio::time::timeout_at(heard + bound, ask).await {
            heard = tokio::time::Instant::now();
        }
        if heard.elapsed() >= bound {
            return format!("S3 did not answer for {} s", bound.as_secs());
        }
        tokio::time::sleep((bound / 30).min(heard + bound - tokio::time::Instant::now())).await;
    }
}

/// Refuse self-leave while an epoch promise is open (not forceable).
pub fn refuse_open_epoch(epochs: &EpochManager) -> Result<(), LeaveError> {
    if epochs.is_open() {
        Err(LeaveError::OpenEpoch)
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use constellation_authority::Now;
    use constellation_meta::MetaStore;
    use constellation_net::Peers;
    use constellation_store_s3::designation::{DesignationMode, DesignationStore};
    use constellation_store_s3::{claim_node_id, get_node, write_eligible_roster};
    use object_store::memory::InMemory;
    use replicix_objcas::{Lease, LeaseMode, LeaseStore};

    /// Whether a write without patience passes the gate (it is told at once).
    fn passes(view: &Arc<crate::lease::LeaseView>) -> bool {
        let (tx, rx) = std::sync::mpsc::channel();
        let view = view.clone();
        std::thread::spawn(move || tx.send(view.leave_gate.enter(Duration::ZERO).is_some()));
        rx.recv_timeout(Duration::from_secs(20))
            .expect("still waiting at the gate")
    }

    fn leaving(view: &Arc<crate::lease::LeaseView>) -> Arc<Leaving> {
        Arc::new(Leaving::begin(view).expect("another leave runs"))
    }

    /// A leave is refused from the moment another starts, also while that one
    /// flushes with the gate open: the second one's failure would take the
    /// first back (grants given out again) while it still retires the node.
    /// However the first ends (its flush fails, its task is cut off, it is
    /// dropped unstarted), the next can start.
    #[tokio::test]
    async fn one_leave_at_a_time_and_every_end_lets_the_next_start() {
        let view = Arc::new(crate::lease::LeaseView::default());
        let (meta, bound) = (open_meta(), Duration::from_secs(20));
        let under_way = Some("leave: under way");
        for end in ["failed", "cut off", "unstarted"] {
            let first = leaving(&view);
            assert!(!view.leave_gate.is_shut() && passes(&view), "{end}");
            assert_eq!(view.leave_gate.state(), under_way, "{end}");
            assert_eq!(Leaving::begin(&view).unwrap_err(), "leave: under way");
            // (The refused one took nothing away from the first.)
            assert_eq!(Leaving::begin(&view).unwrap_err(), "leave: under way");
            let (tx, rx) = tokio::sync::oneshot::channel::<Result<(), String>>();
            let shut = std::sync::OnceLock::new();
            let own = (first.clone(), meta.clone(), no_epoch());
            let tail = settle_shut(rx, &shut, own, bound, || async { Ok(()) });
            match end {
                "failed" => {
                    tx.send(Err("s3 down".into())).unwrap();
                    tail.await.unwrap_err();
                }
                "cut off" => {
                    let cut = tokio::time::timeout(Duration::from_millis(50), tail).await;
                    assert!(cut.is_err(), "ended without its flush");
                }
                _ => drop(tail),
            }
            assert!(Leaving::begin(&view).is_err(), "{end}: free too early");
            drop(first);
            assert_eq!(view.leave_gate.state(), None, "{end}");
        }
        // With the gate shut too, and after a leave that took place no more.
        let shut = Shut::new(leaving(&view), meta.clone());
        assert!(Leaving::begin(&view).is_err());
        meta.kv_set("left", "1").unwrap();
        drop(shut);
        assert!(Leaving::begin(&view).is_err(), "left, and leaves again");
    }

    /// The local store cannot say at a leave's end whether the node has left:
    /// nothing is written, no leave starts, and `status` says that a restart
    /// finds out.
    #[tokio::test]
    async fn a_leave_whose_end_cannot_be_read_says_that_a_restart_helps() {
        for skip in [0, 1] {
            let view = Arc::new(crate::lease::LeaseView::default());
            let shut = Shut::new(leaving(&view), open_meta());
            constellation_meta::fail_reads_on_this_thread_for_tests("kv_get", skip, 1);
            drop(shut);
            let state = view.leave_gate.state().expect("opened unread");
            assert!(state.contains("restart this node"), "{state}");
            assert_eq!(Leaving::begin(&view).err(), Some(state));
            assert!(!passes(&view));
        }
    }

    /// Only this node's silence says that another is gone, and a node without
    /// a P2P address is always silent.
    #[tokio::test]
    async fn a_node_no_peer_can_hear_is_not_retired_without_force() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let id = claim_node_id(store.clone()).await.unwrap();
        let e = refuse_unhearable(store.clone(), id).await.unwrap_err();
        assert!(e.to_string().contains("no P2P address"), "{e}");
        let addr = serde_json::json!({"id": "x"});
        constellation_store_s3::publish_p2p(store.clone(), id, "00", addr, "v")
            .await
            .unwrap();
        refuse_unhearable(store.clone(), id).await.unwrap();
        // One that is retired already, or was never there, is no question.
        let epochs = EpochManager::new(id + 7, open_meta(), Peers::disabled());
        let nodes = |target| (id + 7, target);
        let other = claim_node_id(store.clone()).await.unwrap();
        constellation_store_s3::leave_node(store.clone(), other)
            .await
            .unwrap();
        refuse_unhearable(store.clone(), other).await.unwrap();
        refuse_unhearable(store.clone(), other + 1).await.unwrap();
        // It is asked before anything is fenced, and `--force` does not ask.
        let mute = claim_node_id(store.clone()).await.unwrap();
        for (force, refused) in [(false, true), (true, false)] {
            let gone = async { Ok(()) };
            let r = before_the_root(store.clone(), &epochs, nodes(mute), force, gone).await;
            assert_eq!(r.is_err(), refused, "force {force}: {r:?}");
        }
    }

    fn open_meta() -> Arc<Meta> {
        Arc::new(Meta::open_in_memory().unwrap())
    }

    #[tokio::test]
    async fn self_leave_tombstones_and_shrinks_roster() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let a = claim_node_id(store.clone()).await.unwrap();
        let b = claim_node_id(store.clone()).await.unwrap();
        assert_eq!(write_eligible_roster(store.clone()).await.unwrap(), [a, b]);

        let meta = open_meta();
        meta.set_node_prefix(b).unwrap();
        let designations = DesignationManager::new(
            DesignationStore::new(store.clone(), DesignationMode::Cas),
            meta.clone(),
            Peers::disabled(),
            b,
        );
        // (Not read yet: this node may hold one.)
        let e = pre_leave_checks(&meta, &designations, b, false).unwrap_err();
        assert!(
            e.to_string().contains("cannot read the designations"),
            "{e}"
        );
        designations.refresh().await;
        pre_leave_checks(&meta, &designations, b, false).unwrap();
        // (Streamed while it left: nobody was answered on it.)
        meta.note_stream_acked(1).unwrap();
        let rid = constellation_meta::Rid {
            node: a,
            incarnation: 1,
            seq: 1,
        };
        let records = [constellation_meta::LogRecord::Completed { rid }];
        meta.install_streamed_committed(1, a, 1, 1, &records, true, (0, 0))
            .unwrap();
        finish_leave(store.clone(), &meta, b).await.unwrap();

        assert!(meta.unshipped().unwrap().is_empty());
        assert_eq!(write_eligible_roster(store.clone()).await.unwrap(), [a]);
        assert!(get_node(store, b).await.unwrap().unwrap().retired);
        assert_eq!(meta.kv_get("left").unwrap().as_deref(), Some("1"));
    }

    /// The note of what only a node's disk has stays in its retired record while
    /// that is so, and is taken back by a leave with nothing left. A change kept
    /// aside is left too.
    #[tokio::test]
    async fn a_leave_keeps_the_note_of_unsent_changes_while_there_are_any() {
        use constellation_store_s3::{note_unsent, registry_scan, Unsent};
        for (sent, kept) in [(false, false), (true, false), (true, true)] {
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let id = claim_node_id(store.clone()).await.unwrap();
            let meta = open_meta();
            meta.set_node_prefix(id).unwrap();
            let root = constellation_fs_core::types::ROOT_INO;
            meta.mkdir(root, "d", 0o755, 0, 0).unwrap();
            let note = Unsent {
                incarnation: 1,
                stopped_unix: 1,
                changes: 1,
                kept: 0,
            };
            note_unsent(store.clone(), id, None, note).await.unwrap();
            if sent {
                meta.ack_journal(u64::MAX).unwrap();
            }
            if kept {
                let made = constellation_meta::LogRecord::Rmdir {
                    parent: root,
                    name: "gone".into(),
                    time_ns: 1,
                };
                let rid = constellation_meta::Rid {
                    node: 99,
                    incarnation: 1,
                    seq: 1,
                };
                let row = constellation_meta::BackupTx {
                    first: 1,
                    last: 2,
                    records: vec![made, constellation_meta::LogRecord::Completed { rid }],
                    origin: (0, 0),
                };
                meta.keep_aside_for_tests(1, row).unwrap();
                assert_eq!(meta.kept_aside_count().unwrap(), 1);
            }
            finish_leave(store.clone(), &meta, id).await.unwrap();
            let scan = registry_scan(store.as_ref()).await.unwrap();
            assert_eq!(scan.has_unsent(id), !sent || kept);
        }
    }

    /// A node without a copy lists the request of a change that a drop took out. Only that is
    /// no change of this node's: the note goes.
    #[tokio::test]
    async fn a_request_alone_is_no_reason_to_keep_the_note() {
        use constellation_store_s3::{note_unsent, registry_scan, Unsent};
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let id = claim_node_id(store.clone()).await.unwrap();
        let meta = open_meta();
        let note = Unsent {
            incarnation: 1,
            stopped_unix: 1,
            changes: 1,
            kept: 0,
        };
        note_unsent(store.clone(), id, None, note).await.unwrap();
        let rid = constellation_meta::Rid {
            node: 99,
            incarnation: 1,
            seq: 1,
        };
        drop_in_the_log(&meta, rid);
        let end = constellation_meta::LogRecord::NodeLeaving {
            node: 98,
            req: 1,
            leaving: false,
        };
        meta.apply_segment(2, 2, &[end], &Default::default())
            .unwrap();
        assert_eq!(meta.kept_aside_count().unwrap(), 1);
        finish_leave(store.clone(), &meta, id).await.unwrap();
        let scan = registry_scan(store.as_ref()).await.unwrap();
        assert!(!scan.has_unsent(id));
    }

    /// The retirement's answer is lost. Whether it landed or not, the leave
    /// has noted durably that it may have; nothing is settled while S3 does
    /// not answer, and the gate, its leave gone, stays shut. A write that has
    /// waited its time is refused. Once S3 answers the node has left, or is a
    /// member again and writes.
    #[tokio::test]
    async fn a_retirement_without_an_answer_keeps_the_node_silent_until_s3_tells() {
        use crate::upload::pending_upload_tests::{FailingStore, PutFailure};
        for landed in [true, false] {
            let dark = FailingStore::new();
            let store: Arc<dyn ObjectStore> = dark.clone();
            let id = claim_node_id(store.clone()).await.unwrap();
            let meta = open_meta();
            let view = Arc::new(crate::lease::LeaseView::default());
            let shut = Shut::new(leaving(&view), meta.clone());
            assert_eq!(view.leave_gate.state(), Some("leave: under way"));

            dark.set_fail_puts(true);
            finish_leave(store.clone(), &meta, id).await.unwrap_err();
            assert_eq!(meta.kv_get(UNSETTLED).unwrap().as_deref(), Some("1"));
            assert_eq!(meta.kv_get("left").unwrap(), None);
            dark.set_get_failure(PutFailure::Unreachable);
            settle_leave(store.clone(), &meta, id).await.unwrap_err();

            shut.outcome_unknown();
            let state = Some("leave: outcome unknown, waiting for S3");
            assert_eq!(view.leave_gate.state(), state);
            assert!(!passes(&view));
            drop(shut);
            assert_eq!(view.leave_gate.state(), state, "opened without knowing");
            assert!(view.admit().is_none());
            // (Its leave is gone, and no other may start meanwhile.)
            assert_eq!(Leaving::begin(&view).err(), state);

            dark.set_get_failure(PutFailure::None);
            dark.set_fail_puts(false);
            if landed {
                constellation_store_s3::leave_node(store.clone(), id)
                    .await
                    .unwrap();
            }
            let shut = Shut {
                leaving: Arc::new(Leaving(view.clone())),
                meta: meta.clone(),
            };
            let shut = std::sync::OnceLock::from(shut);
            let bound = Duration::from_secs(30);
            view.leave_gate.unknown.store(false, Ordering::SeqCst);
            let ask = || async {
                assert_eq!(view.leave_gate.state(), state, "asked without saying so");
                has_left(store.clone(), &meta, id).await
            };
            assert_eq!(settle_unknown(&shut, bound, ask).await, landed);
            assert_eq!(meta.kv_get(UNSETTLED).unwrap(), None);
            let left = meta.kv_get("left").unwrap();
            assert_eq!(left.as_deref() == Some("1"), landed);
            drop(shut);
            assert_eq!(passes(&view), !landed);
            // Settled, and asked again without a question open.
            let again = settle_leave(store.clone(), &meta, id).await.unwrap();
            assert_eq!(again == Retirement::Landed, landed);
        }
    }

    /// The record is gone when the leave retires the node, or asks how that
    /// ended. No proof, no answer; with it the node is no member, but its store
    /// is not marked as left, for nobody retired it.
    #[tokio::test]
    async fn a_leave_without_a_record_marks_no_store_as_left() {
        use object_store::ObjectStoreExt;
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let id = claim_node_id(store.clone()).await.unwrap();
        let key = object_store::path::Path::from(format!("nodes/{id:08x}.json"));
        store.delete(&key).await.unwrap();
        let meta = open_meta();
        for others in [false, true] {
            if others {
                let key = object_store::path::Path::from("nodes/00000063.json");
                let record =
                    r#"{"node_id":99,"hostname":"h","created_unix":1,"ro":false,"retired":false}"#;
                store.put(&key, record.into()).await.unwrap();
            }
            finish_leave(store.clone(), &meta, id).await.unwrap_err();
            assert_eq!(meta.kv_get("left").unwrap(), None);
            meta.kv_set_durable(UNSETTLED, "1").unwrap();
            let said = has_left(store.clone(), &meta, id).await.unwrap_err();
            assert_eq!(said.contains("Do not delete"), others, "{said}");
            let settled = settle_leave(store.clone(), &meta, id).await;
            let expected = others.then_some(Retirement::NoRecord);
            assert_eq!(settled.ok(), expected);
            assert_eq!(meta.kv_get("left").unwrap(), None);
            assert_eq!(meta.kv_get(UNSETTLED).unwrap().as_deref(), Some("1"));
            meta.kv_del(UNSETTLED).unwrap();
        }
    }

    /// Another file system's bucket answers, and its node of our number is
    /// retired or live: our leave writes nothing there and settles nothing.
    #[tokio::test]
    async fn a_leave_takes_no_other_claims_record_for_its_own() {
        for retired in [false, true] {
            let (ours, other): (Arc<dyn ObjectStore>, Arc<dyn ObjectStore>) =
                (Arc::new(InMemory::new()), Arc::new(InMemory::new()));
            let id = claim_node_id(ours.clone()).await.unwrap();
            assert_eq!(claim_node_id(other.clone()).await.unwrap(), id);
            if retired {
                constellation_store_s3::leave_node(other.clone(), id)
                    .await
                    .unwrap();
            }
            let record = |store| async move {
                let info = constellation_store_s3::get_node(store, id).await;
                info.unwrap().unwrap()
            };
            let meta = open_meta();
            let claim = record(ours.clone()).await.claim.unwrap();
            meta.kv_set(CLAIM, &claim).unwrap();
            let before = record(other.clone()).await;
            finish_leave(other.clone(), &meta, id).await.unwrap_err();
            meta.kv_set_durable(UNSETTLED, "1").unwrap();
            settle_leave(other.clone(), &meta, id).await.unwrap_err();
            has_left(other.clone(), &meta, id).await.unwrap_err();
            let after = record(other.clone()).await;
            assert_eq!((after.retired, after.settled), (retired, before.settled));
            assert_eq!(meta.kv_get("left").unwrap(), None);
            // The right one settles it.
            assert!(!has_left(ours.clone(), &meta, id).await.unwrap());
            finish_leave(ours, &meta, id).await.unwrap();
            assert_eq!(meta.kv_get("left").unwrap().as_deref(), Some("1"));
        }
    }

    fn read_owed(meta: &Meta, view: &crate::lease::LeaseView) -> Owed {
        Owed::read(meta, view, &meta.streamed_extent().unwrap()).unwrap()
    }

    fn no_epoch() -> Arc<EpochManager> {
        Arc::new(EpochManager::new(2, open_meta(), Peers::disabled()))
    }

    /// A lost chunk refuses the leave, with the count of the files to settle.
    #[test]
    fn a_leave_is_refused_for_the_chunks_the_upload_pass_lost() {
        assert_eq!(refuse_lost_chunks(&[]), Ok(()));
        let lost: Vec<_> = [(1, 5), (2, 5), (3, 6)]
            .iter()
            .map(|(byte, ino)| (replicix_chunkfmt::ChunkHash([*byte; 32]), *ino))
            .collect();
        let e = refuse_lost_chunks(&lost).unwrap_err();
        assert!(e.contains("3 chunks not uploaded"), "{e}");
        assert!(e.contains("of 2 files"), "{e}");
    }

    /// Asking goes on for as long as S3 is away, however long that is.
    #[tokio::test(start_paused = true)]
    async fn an_unknown_outcome_is_asked_for_until_it_is_known() {
        let bound = Duration::from_secs(30);
        for retired in [true, false] {
            let asked = AtomicU64::new(0);
            let started = tokio::time::Instant::now();
            let known = settle_until_known(bound, || async {
                match asked.fetch_add(1, Ordering::SeqCst) {
                    n if n >= 100 => Ok(retired),
                    n if n % 2 == 0 => Err("s3 down".to_string()),
                    _ => std::future::pending().await,
                }
            })
            .await;
            assert_eq!(known, retired);
            assert!(started.elapsed() > bound * 100, "asked in a tight loop");
        }
    }

    /// Whether the lease was lost cannot be read: the unshipped journal is
    /// looked at as if it had been. Fails before: the leave went on, and the
    /// rows a lost holder had acknowledged went with the store.
    #[tokio::test]
    async fn a_leave_does_not_take_an_unreadable_mark_for_none() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let meta = open_meta();
        meta.create(1, "f", 0o644, 0, 0).unwrap();
        let designations = DesignationManager::new(
            DesignationStore::new(store, DesignationMode::Cas),
            meta.clone(),
            Peers::disabled(),
            2,
        );
        designations.refresh().await;
        let check = || pre_leave_checks(&meta, &designations, 2, false);
        check().unwrap();
        constellation_meta::fail_reads_on_this_thread_for_tests("kv_get", 0, 1);
        assert!(check().is_err());
        meta.kv_set("lease_lost", "1").unwrap();
        assert!(check().is_err(), "as when the mark is read");
    }

    #[tokio::test]
    async fn admin_leave_refuses_self() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let id = claim_node_id(store.clone()).await.unwrap();
        let meta = open_meta();
        let designations = DesignationManager::new(
            DesignationStore::new(store.clone(), DesignationMode::Cas),
            meta,
            Peers::disabled(),
            id,
        );
        let err = admin_leave(store, &designations, id, id, false)
            .await
            .unwrap_err();
        assert!(matches!(err, LeaveError::SelfViaAdminForm));
    }

    #[tokio::test]
    async fn admin_leave_refuses_live_lease_without_force() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let a = claim_node_id(store.clone()).await.unwrap();
        let b = claim_node_id(store.clone()).await.unwrap();
        let ls = LeaseStore::new(store.clone(), "p0", LeaseMode::Cas);
        ls.try_create(&Lease::granted("p0", b, 1, 60_000))
            .await
            .unwrap();
        let meta = open_meta();
        let designations = DesignationManager::new(
            DesignationStore::new(store.clone(), DesignationMode::Cas),
            meta,
            Peers::disabled(),
            a,
        );
        let err = admin_leave(store.clone(), &designations, a, b, false)
            .await
            .unwrap_err();
        assert!(matches!(err, LeaveError::LiveLease { .. }), "{err}");
        admin_leave(store.clone(), &designations, a, b, true)
            .await
            .unwrap();
        assert!(get_node(store, b).await.unwrap().unwrap().retired);
    }

    /// A member fences a frozen epoch's dead carrier without retiring it
    /// (ADR-61): the lease is fenced, the registry record stays, and the
    /// root's later `admin_leave` tombstones it and leaves the lease as
    /// it is. Without `--force` a live lease refuses.
    #[tokio::test]
    async fn fence_frozen_carrier_fences_without_retiring() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let a = claim_node_id(store.clone()).await.unwrap();
        let b = claim_node_id(store.clone()).await.unwrap();
        let ls = LeaseStore::new(store.clone(), "p0", LeaseMode::Cas);
        ls.try_create(&Lease::granted("p0", b, 3, 60_000))
            .await
            .unwrap();
        let meta = open_meta();
        let epochs = EpochManager::new(a, meta.clone(), Peers::disabled());
        assert!(matches!(
            fence_frozen_carrier(store.clone(), &epochs, a, a, true).await,
            Err(LeaveError::SelfViaAdminForm)
        ));
        assert!(matches!(
            fence_frozen_carrier(store.clone(), &epochs, a, b, false).await,
            Err(LeaveError::LiveLease { .. })
        ));
        assert_eq!(ls.get().await.unwrap().unwrap().0.epoch, 3, "untouched");
        // This node's epoch is not frozen with `b` as carrier (here: no
        // epoch): the fence lands, but the node did not leave an epoch.
        let kept = fence_frozen_carrier(store.clone(), &epochs, a, b, true).await;
        match kept {
            Err(LeaveError::FencedEpochKept {
                node_id,
                partitions,
            }) => {
                assert_eq!(node_id, b);
                assert_eq!(partitions, ["p0"]);
            }
            other => panic!("{other:?}"),
        }
        let msg = LeaveError::FencedEpochKept {
            node_id: b,
            partitions: vec!["p0".into()],
        }
        .to_string();
        assert!(msg.contains("did not leave"), "{msg}");
        assert_eq!(ls.get().await.unwrap().unwrap().0.epoch, 4, "fenced");
        // A second call finds the lease already fenced.
        let fenced = fence_frozen_carrier(store.clone(), &epochs, a, b, true)
            .await
            .unwrap_err();
        assert!(matches!(fenced, LeaveError::FencedEpochKept { .. }));
        let fenced: Vec<String> = vec!["p0".into()];
        let (lease, _) = ls.get().await.unwrap().unwrap();
        assert_eq!(lease.epoch, 4);
        assert!(lease.is_expired(replicix_objcas::lease::now_unix_ms()));
        assert_eq!(lease.retired, vec![b]);
        assert!(
            !get_node(store.clone(), b).await.unwrap().unwrap().retired,
            "fenced, not retired"
        );
        let msg = LeaveError::CarrierFenced {
            node_id: b,
            partitions: fenced,
        }
        .to_string();
        assert!(
            msg.contains("fenced") && msg.contains("not retired"),
            "{msg}"
        );
        // The root's later leave tombstones it; the lease stays as fenced.
        let designations = DesignationManager::new(
            DesignationStore::new(store.clone(), DesignationMode::Cas),
            meta,
            Peers::disabled(),
            a,
        );
        admin_leave(store.clone(), &designations, a, b, false)
            .await
            .unwrap();
        assert!(get_node(store, b).await.unwrap().unwrap().retired);
        assert_eq!(ls.get().await.unwrap().unwrap().0.epoch, 4);
    }

    /// On a member that waits for the target's word on an epoch: its leases
    /// are fenced, the member waits for it no more, and the message says what
    /// is given up and that it is not retired. A node nobody waits for is not
    /// given up.
    #[tokio::test]
    async fn fence_awaited_gives_up_the_node_the_member_waits_for() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let ls = LeaseStore::new(store.clone(), "p0", LeaseMode::Cas);
        ls.try_create(&Lease::granted("p0", 2, 3, 60_000))
            .await
            .unwrap();
        let epochs = EpochManager::new(1, open_meta(), Peers::disabled());
        epochs.set_roster(vec![1, 2]);
        let ack = epochs.handle_propose("2-1".into(), vec![1, 2], vec![], 2, 0);
        assert!(matches!(
            ack,
            constellation_net::Payload::EpochAck { accepted: true, .. }
        ));
        let early = fence_awaited(store.clone(), &epochs, 2, true)
            .await
            .unwrap();
        assert!(
            matches!(early, LeaveError::FencedEpochKept { .. }),
            "{early}"
        );
        assert_eq!(ls.get().await.unwrap().unwrap().0.epoch, 4, "fenced");
        epochs.check_liveness().await;
        assert!(epochs.awaits(2));
        let done = fence_awaited(store, &epochs, 2, true).await.unwrap();
        assert!(matches!(done, LeaveError::AwaitedFenced { .. }), "{done}");
        let msg = done.to_string();
        assert!(
            msg.contains("given up") && msg.contains("not retired"),
            "{msg}"
        );
        epochs.check_liveness().await;
        assert!(!epochs.is_open(), "nobody else is in it");
    }

    /// On a member of a frozen epoch the target carries, the fence lands and
    /// this node leaves the epoch: the error says "fenced, not retired".
    #[tokio::test]
    async fn fence_frozen_carrier_leaves_the_frozen_epoch() {
        use constellation_authority::EpochClaimView;
        use constellation_net::{EpochActivation, EpochCarrier};
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let a = claim_node_id(store.clone()).await.unwrap();
        let b = claim_node_id(store.clone()).await.unwrap();
        let ls = LeaseStore::new(store.clone(), "p0", LeaseMode::Cas);
        ls.try_create(&Lease::granted("p0", b, 3, 60_000))
            .await
            .unwrap();
        let epochs = EpochManager::new(a, open_meta(), Peers::disabled());
        epochs.set_roster(vec![a, b, 3]);
        epochs.set_slack(1);
        epochs.set_claim_view(EpochClaimView {
            advertised_slack: Some(1),
            known: 1,
            ..Default::default()
        });
        let id = format!("{b}-1");
        epochs.handle_propose(id.clone(), vec![a, b], vec![], b, 1);
        epochs.handle_activate(EpochActivation {
            epoch_id: id,
            members: vec![a, b],
            base: vec![],
            carrier: Some(EpochCarrier {
                node: b,
                epoch: 3,
                expires_unix_ms: 5,
            }),
            stale_below: 1,
        });
        epochs.check_liveness().await;
        assert_eq!(epochs.frozen_carrier(), Some(b));
        let fenced = fence_frozen_carrier(store.clone(), &epochs, a, b, true)
            .await
            .unwrap();
        assert_eq!(fenced, ["p0"]);
        assert!(!epochs.is_open(), "left the epoch");
        assert!(!get_node(store, b).await.unwrap().unwrap().retired);
    }

    /// Whatever this node waits for `b` with (an epoch it only promised, a
    /// frozen one `b` carries): `b` is fenced and given up only once it is
    /// gone, or by `--force`, which asks nobody. Alive, it keeps its lease and
    /// this node its epoch. Fails with a fence before the question.
    #[tokio::test]
    async fn a_node_that_may_be_alive_is_fenced_only_by_force() {
        use constellation_authority::EpochClaimView;
        use constellation_net::{EpochActivation, EpochCarrier};
        for (promised, alive, force) in [
            (true, true, false),
            (true, false, false),
            (true, true, true),
            (false, true, false),
            (false, false, false),
            (false, true, true),
        ] {
            let case = format!("promised {promised}, alive {alive}, force {force}");
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let ls = LeaseStore::new(store.clone(), "p0", LeaseMode::Cas);
            // (Run out: only `gone` stands between a live node and the fence.)
            ls.try_create(&Lease::granted("p0", 2, 3, 0)).await.unwrap();
            tokio::time::sleep(Duration::from_millis(5)).await;
            let epochs = EpochManager::new(1, open_meta(), Peers::disabled());
            epochs.set_roster(vec![1, 2, 3]);
            epochs.set_slack(1);
            epochs.set_claim_view(EpochClaimView {
                advertised_slack: Some(1),
                known: 1,
                ..Default::default()
            });
            epochs.handle_propose("2-1".into(), vec![1, 2], vec![], 2, 1);
            if !promised {
                epochs.handle_activate(EpochActivation {
                    epoch_id: "2-1".into(),
                    members: vec![1, 2],
                    base: vec![],
                    carrier: Some(EpochCarrier {
                        node: 2,
                        epoch: 3,
                        expires_unix_ms: 5,
                    }),
                    stale_below: 1,
                });
            }
            epochs.check_liveness().await;
            let waits = || (epochs.awaits(2), epochs.frozen_carrier());
            let before = waits();
            assert_eq!(before, (promised, (!promised).then_some(2)), "{case}");
            let gone = async {
                assert!(!force, "{case}: asked");
                (!alive)
                    .then_some(())
                    .ok_or_else(|| "node 2 is alive".into())
            };
            let e = before_the_root(store.clone(), &epochs, (1, 2), force, gone)
                .await
                .unwrap_err();
            let epoch = ls.get().await.unwrap().unwrap().0.epoch;
            if alive && !force {
                assert!(e.to_string().contains("is alive"), "{case}: {e}");
                assert_eq!((epoch, waits()), (3, before), "{case}: fenced");
                continue;
            }
            match e {
                LeaveError::AwaitedFenced { .. } => assert!(promised, "{case}"),
                LeaveError::CarrierFenced { .. } => assert!(!promised, "{case}"),
                e => panic!("{case}: {e}"),
            }
            assert_eq!(epoch, 4, "{case}: not fenced");
            epochs.check_liveness().await;
            assert_eq!(waits(), (false, None), "{case}: still waits");
        }
        // Nothing to wait for: the root is asked, unless the node is alive.
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let epochs = EpochManager::new(1, open_meta(), Peers::disabled());
        let gone = async { Ok(()) };
        before_the_root(store.clone(), &epochs, (1, 2), false, gone)
            .await
            .unwrap();
        let alive = async { Err("node 2 is alive".into()) };
        before_the_root(store.clone(), &epochs, (1, 2), false, alive)
            .await
            .unwrap_err();
        // This node's own id is no question for its peers.
        let alive = async { Err("node 1 is alive".into()) };
        before_the_root(store, &epochs, (1, 1), false, alive)
            .await
            .unwrap();
    }

    /// Plan 30 §M10: an admin leave fences the retired node's lease — the
    /// epoch bumps, it expires, the node joins `retired` — so the retired
    /// node's own renewal (a CAS on the old tag) loses, and its claim of
    /// the fenced object is refused however it reads it; another node's
    /// claim is an ordinary takeover with an epoch marker.
    #[tokio::test]
    async fn admin_leave_fences_the_retired_nodes_lease() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let a = claim_node_id(store.clone()).await.unwrap();
        let b = claim_node_id(store.clone()).await.unwrap();
        let ls = LeaseStore::new(store.clone(), "p0", LeaseMode::Cas);
        let tag_b = ls
            .try_create(&Lease::granted("p0", b, 3, 60_000))
            .await
            .unwrap();
        let meta = open_meta();
        let designations = DesignationManager::new(
            DesignationStore::new(store.clone(), DesignationMode::Cas),
            meta,
            Peers::disabled(),
            a,
        );
        admin_leave(store.clone(), &designations, a, b, true)
            .await
            .unwrap();
        let (fenced, tag) = ls.get().await.unwrap().unwrap();
        assert_eq!(fenced.holder, b);
        assert_eq!(fenced.epoch, 4, "the epoch bumps");
        assert!(
            !fenced.released,
            "not released: the next taker ships a marker"
        );
        assert!(fenced.is_expired(replicix_objcas::lease::now_unix_ms()));
        assert_eq!(fenced.retired, vec![b]);
        // The retired node's renewal on its old tag loses.
        let renewed = Lease::granted("p0", b, 3, 60_000);
        assert!(ls.try_swap(&renewed, &tag_b).await.is_err());
        // Its core refuses the fenced object; another node's classifies
        // it as a takeover with a marker.
        let now = constellation_authority::Ms(replicix_objcas::lease::now_unix_ms());
        let as_b = constellation_authority::Config::defaults(b, 1);
        let plan = constellation_authority::core::LeaseState::default().classify(
            Now::same(now.0),
            &as_b,
            Some((fenced.clone(), tag.clone())),
            0,
        );
        assert!(
            matches!(plan, constellation_authority::core::Plan::Refused(_)),
            "{plan:?}"
        );
        let as_a = constellation_authority::Config::defaults(a, 1);
        let plan = constellation_authority::core::LeaseState::default().classify(
            Now::same(now.0),
            &as_a,
            Some((fenced, tag)),
            0,
        );
        assert!(
            matches!(
                plan,
                constellation_authority::core::Plan::Claim {
                    takeover: true,
                    marker: true,
                    ..
                }
            ),
            "{plan:?}"
        );
        // A second leave is a no-op on the lease.
        admin_leave(store.clone(), &designations, a, b, true)
            .await
            .unwrap();
        assert_eq!(ls.get().await.unwrap().unwrap().0.epoch, 4);
    }

    #[tokio::test]
    async fn self_leave_refuses_stranded_deposition() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let id = claim_node_id(store.clone()).await.unwrap();
        let meta = open_meta();
        meta.set_node_prefix(id).unwrap();
        meta.kv_set("lease_lost", "1").unwrap();
        MetaStore::mkdir(
            &*meta,
            constellation_fs_core::types::ROOT_INO,
            "pending",
            0o755,
            0,
            0,
        )
        .unwrap();
        let designations = DesignationManager::new(
            DesignationStore::new(store.clone(), DesignationMode::Cas),
            meta.clone(),
            Peers::disabled(),
            id,
        );
        let err = pre_leave_checks(&meta, &designations, id, true).unwrap_err();
        assert!(matches!(err, LeaveError::StrandedJournal), "{err}");
    }

    /// Review MUST-2: an admin leave drops the designations of the node
    /// before its grants are ended (`--force`), or refuses before anything is
    /// ended (without it), so none is journaled to the node meanwhile.
    #[tokio::test]
    async fn admin_leave_drops_or_refuses_the_nodes_designations_before_ending_its_grants() {
        use constellation_store_s3::designation::Designation;
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let a = claim_node_id(store.clone()).await.unwrap();
        let b = claim_node_id(store.clone()).await.unwrap();
        let ds = DesignationStore::new(store.clone(), DesignationMode::Cas);
        ds.create(&Designation::new("/x", b, false)).await.unwrap();
        let designations = DesignationManager::new(ds, open_meta(), Peers::disabled(), a);
        designations.refresh().await;
        assert_eq!(designations.held_by(b).unwrap()[0].path, "/x");
        let err = prepare_admin_leave(&designations, b, false)
            .await
            .unwrap_err();
        assert!(matches!(err, LeaveError::LiveGrant { .. }), "{err}");
        assert_eq!(designations.held_by(b).unwrap().len(), 1);
        prepare_admin_leave(&designations, b, true).await.unwrap();
        assert!(designations.held_by(b).unwrap().is_empty());
    }

    /// A designation the node makes between `prepare_admin_leave` and the
    /// retirement is dropped by the forced leave too (it would outlive the
    /// registry entry).
    #[tokio::test]
    async fn a_designation_made_after_the_prepare_does_not_outlive_a_forced_leave() {
        use constellation_store_s3::designation::Designation;
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let a = claim_node_id(store.clone()).await.unwrap();
        let b = claim_node_id(store.clone()).await.unwrap();
        let ds = DesignationStore::new(store.clone(), DesignationMode::Cas);
        let designations = DesignationManager::new(ds, open_meta(), Peers::disabled(), a);
        designations.refresh().await;
        prepare_admin_leave(&designations, b, true).await.unwrap();
        // The node designates a path after that, through the store.
        let ds = DesignationStore::new(store.clone(), DesignationMode::Cas);
        ds.create(&Designation::new("/late", b, false))
            .await
            .unwrap();
        admin_leave(store.clone(), &designations, a, b, true)
            .await
            .unwrap();
        designations.refresh().await;
        assert!(
            designations.held_by(b).unwrap().is_empty(),
            "a designation outlived the retirement"
        );
    }

    #[test]
    fn open_epoch_is_not_forceable() {
        let meta = open_meta();
        let epochs = EpochManager::new(1, meta, Peers::disabled());
        refuse_open_epoch(&epochs).unwrap();
    }

    /// The log's first segment: a drop of the change `rid`, number 1 of epoch 1.
    fn drop_in_the_log(meta: &Meta, rid: constellation_meta::Rid) {
        let drop = constellation_meta::LogRecord::DropHeld {
            ino: 9,
            chunks: Vec::new(),
            rolled_back: vec![((1, 1), Some(rid))],
            fills: Vec::new(),
            queued: Vec::new(),
        };
        meta.apply_segment_rows(1, 1, 0, &[1_000], &[], &[drop], &Default::default())
            .unwrap();
    }

    fn owed_now(meta: &Meta) -> Owed {
        read_owed(meta, &crate::lease::LeaseView::default())
    }

    /// Each kind of thing that would be gone with the node is counted under
    /// its own name, and a store with none of them owes nothing.
    #[test]
    fn what_a_leaving_node_owes_is_counted_by_kind() {
        use constellation_fs_core::types::ROOT_INO;
        use constellation_meta::MutateOp;
        let rid = |seq| constellation_meta::Rid {
            node: 1,
            incarnation: 1,
            seq,
        };
        let mkdir = |name: &str, ino| MutateOp::Mkdir {
            parent: ROOT_INO,
            name: name.into(),
            ino,
            mode: 0o755,
            uid: 0,
            gid: 0,
        };
        let meta = open_meta();
        assert!(owed_now(&meta).is_empty());

        meta.mkdir(ROOT_INO, "own", 0o755, 0, 0).unwrap();
        assert_eq!(
            owed_now(&meta),
            Owed {
                journal: 2, // the change and its outcome
                ..Owed::default()
            }
        );

        // A chunk owed to the bucket, until it is there or given up.
        let meta = open_meta();
        let hash = replicix_chunkfmt::ChunkHash([7; 32]);
        meta.add_pending_upload(&hash, 9).unwrap();
        assert_eq!(
            owed_now(&meta),
            Owed {
                uploads: 1,
                ..Owed::default()
            }
        );
        meta.cancel_pending_upload(&hash, 9).unwrap();
        assert!(owed_now(&meta).is_empty());

        // An operation another node answered, until the log shows it.
        let meta = open_meta();
        let op = mkdir("theirs", (2 << 40) | 5);
        let records = [constellation_meta::LogRecord::Mkdir {
            parent: ROOT_INO,
            name: "theirs".into(),
            ino: (2 << 40) | 5,
            mode: 0o755,
            uid: 0,
            gid: 0,
            time_ns: 1,
        }];
        let installed = meta.install_shadow(rid(1), 1, &op, &records).unwrap();
        assert_eq!(installed, constellation_meta::ShadowInstall::Installed);
        assert_eq!(
            owed_now(&meta),
            Owed {
                awaiting_log: 1,
                ..Owed::default()
            }
        );

        // The entry behind a refusal: the refused operation changed nothing.
        let meta = open_meta();
        let at = constellation_meta::Position {
            seq: 5,
            ..Default::default()
        };
        let hint = meta.install_hint_from(Some(rid(3)), &records, at, 1, 0);
        assert!(hint.unwrap().installed());
        assert_eq!(
            meta.forwarded_awaiting_log().unwrap(),
            [(rid(3), constellation_meta::FwdKind::Hint)]
        );
        assert!(owed_now(&meta).is_empty());

        // A copy of a change that a drop took out, until the log shows that it ran again.
        let meta = open_meta();
        let done = constellation_meta::LogRecord::Completed { rid: rid(4) };
        let change = [records[0].clone(), done];
        let copy = constellation_meta::BackupTx {
            first: 1,
            last: 2,
            records: change.to_vec(),
            origin: (0, 0),
        };
        meta.backup_append(1, &[copy]).unwrap();
        drop_in_the_log(&meta, rid(4));
        let owed = owed_now(&meta);
        assert_eq!(
            owed,
            Owed {
                taken_out: 1,
                ..Owed::default()
            }
        );
        assert!(owed.to_string().contains("drop-held"), "{owed}");
        meta.apply_segment(2, 1, &change, &Default::default())
            .unwrap();
        assert!(owed_now(&meta).is_empty());

        // One to run again counts once, as that.
        let meta = open_meta();
        meta.queue_replay(rid(2), &op, &Default::default()).unwrap();
        assert_eq!(
            owed_now(&meta),
            Owed {
                replays: 1,
                ..Owed::default()
            }
        );

        let view = crate::lease::LeaseView::default();
        let entered = view.leave_gate.enter(Duration::ZERO);
        assert_eq!(read_owed(&open_meta(), &view).running, 1);
        drop(entered);
        assert!(read_owed(&open_meta(), &view).is_empty());
    }

    /// The leave goes on only once a look after a drain finds nothing: what
    /// the first round leaves behind (a chunk that came late, a row held
    /// back) gets another.
    #[tokio::test(start_paused = true)]
    async fn the_last_drain_repeats_until_nothing_is_owed() {
        let rounds = Arc::new(AtomicU64::new(0));
        let ran = rounds.clone();
        settle(
            Duration::from_secs(20),
            || {
                let ran = ran.clone();
                async move {
                    ran.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                }
            },
            || {
                Ok(Owed {
                    uploads: 3 - rounds.load(Ordering::SeqCst),
                    ..Owed::default()
                })
            },
        )
        .await
        .unwrap();
        assert_eq!(rounds.load(Ordering::SeqCst), 3);
    }

    /// What does not go away fails the leave within the bound, by name and
    /// number; so do a drain that fails, one that never ends, and a store
    /// that can't be read, even with nothing else owed.
    #[tokio::test(start_paused = true)]
    async fn a_leave_that_cannot_settle_fails_and_says_what_is_left() {
        let bound = Duration::from_secs(20);
        let started = tokio::time::Instant::now();
        let stuck = Owed {
            uploads: 2,
            replays: 5,
            ..Owed::default()
        };
        let e = settle(bound, || async { Ok(()) }, || Ok(stuck.clone()))
            .await
            .unwrap_err();
        assert!(e.contains("2 chunks"), "{e}");
        assert!(e.contains("5 answered operations"), "{e}");
        assert!(!e.contains(" 0 "), "names what is not there: {e}");
        assert!(!e.contains("no end"), "blames the drain: {e}");
        assert!(started.elapsed() < bound * 2);

        let nothing = || Ok(Owed::default());
        let e = settle(bound, || async { Err("s3 down".to_string()) }, nothing)
            .await
            .unwrap_err();
        assert!(e.contains("s3 down"), "{e}");

        let e = settle(bound, std::future::pending, nothing)
            .await
            .unwrap_err();
        assert!(e.contains("no end within 20 s"), "{e}");

        let e = settle(bound, || async { Ok(()) }, || Err("unreadable".into()))
            .await
            .unwrap_err();
        assert!(e.contains("unreadable"), "{e}");
    }

    /// The mounts write while the bulk goes out; from then on until the
    /// caller drops the gate nothing gets past it, a passed check included.
    /// A bulk flush that failed never shuts it.
    #[tokio::test]
    async fn the_gate_shuts_after_the_bulk_and_stays_shut_past_the_check() {
        let bound = Duration::from_secs(20);
        let view = Arc::new(crate::lease::LeaseView::default());
        let meta = open_meta();
        let is_shut = |view: &crate::lease::LeaseView| view.leave_gate.is_shut();
        let shut = std::sync::OnceLock::new();
        let (tx, rx) = tokio::sync::oneshot::channel();
        tx.send(Err("s3 down".to_string())).unwrap();
        let both = || (leaving(&view), meta.clone(), no_epoch());
        let e = settle_shut(rx, &shut, both(), bound, || async { Ok(()) })
            .await
            .unwrap_err();
        assert!(e.contains("s3 down"), "{e}");
        assert!(shut.get().is_none() && !is_shut(&view));

        let (tx, rx) = tokio::sync::oneshot::channel();
        let seen = view.clone();
        let settled = settle_shut(rx, &shut, both(), bound, || {
            let seen = seen.clone();
            async move {
                assert!(is_shut(&seen), "drained with the gate open");
                Ok(())
            }
        });
        let bulk = async {
            assert!(!is_shut(&view), "shut before the bulk was out");
            tx.send(Ok(())).unwrap();
        };
        let (result, ()) = tokio::join!(settled, bulk);
        result.unwrap();
        assert!(is_shut(&view), "open between the check and the end");
        drop(shut);
        assert!(!is_shut(&view) && passes(&view));
    }

    /// The end of a leave wakes whoever waits at the gate, long before their
    /// patience ends, and an outcome that was unknown is forgotten with it:
    /// the next leave is only under way.
    #[test]
    fn the_end_of_a_leave_wakes_the_waiters_and_forgets_what_was_unknown() {
        let view = Arc::new(crate::lease::LeaseView::default());
        let meta = open_meta();
        let patience = Duration::from_secs(30);
        for left in [false, true] {
            let shut = Shut::new(leaving(&view), meta.clone());
            assert_eq!(view.leave_gate.state(), Some("leave: under way"));
            shut.outcome_unknown();
            let started = std::time::Instant::now();
            let passed = std::thread::scope(|scope| {
                let waits = scope.spawn(|| view.leave_gate.enter(patience).is_some());
                std::thread::sleep(Duration::from_millis(300));
                assert!(!waits.is_finished(), "passed a shut gate");
                if left {
                    meta.kv_set("left", "1").unwrap();
                }
                drop(shut);
                waits.join().unwrap()
            });
            assert_eq!(passed, !left);
            assert!(started.elapsed() < patience / 2, "nobody woke the waiter");
        }
    }

    /// Only an unknown outcome refuses a write that has waited long enough: a
    /// leave under way will say how it ended.
    #[test]
    fn a_write_out_of_patience_is_refused_only_when_the_outcome_is_unknown() {
        let view = Arc::new(crate::lease::LeaseView::default());
        let shut = Shut::new(leaving(&view), open_meta());
        std::thread::scope(|scope| {
            let waits = scope.spawn(|| view.leave_gate.enter(Duration::ZERO).is_some());
            std::thread::sleep(Duration::from_millis(400));
            let early = waits.is_finished();
            shut.outcome_unknown();
            let until = std::time::Instant::now() + Duration::from_secs(10);
            while !waits.is_finished() && std::time::Instant::now() < until {
                std::thread::sleep(Duration::from_millis(20));
            }
            let refused = waits.is_finished();
            drop(shut);
            assert!(!early, "refused while the leave was under way");
            assert!(refused, "not refused with the outcome unknown");
            assert!(!waits.join().unwrap(), "passed a shut gate");
        });
    }

    /// A store that does not answer refuses the leave within the bound.
    #[tokio::test(start_paused = true)]
    async fn a_leave_without_s3_is_refused() {
        use object_store::throttle::{ThrottleConfig, ThrottledStore};
        let bound = Duration::from_secs(30);
        let live: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        refuse_without_s3(live, 1, bound).await.unwrap();
        let dark: Arc<dyn ObjectStore> = Arc::new(ThrottledStore::new(
            InMemory::new(),
            ThrottleConfig {
                wait_get_per_call: Duration::from_secs(3600),
                ..ThrottleConfig::default()
            },
        ));
        let e = refuse_without_s3(dark, 1, bound).await.unwrap_err();
        assert!(e.contains("S3 does not answer"), "{e}");
    }

    /// A leave under way hears that S3 is away, `bound` after its last answer
    /// and not before.
    #[tokio::test(start_paused = true)]
    async fn a_store_that_stops_answering_ends_the_wait() {
        use object_store::throttle::{ThrottleConfig, ThrottledStore};
        let bound = Duration::from_secs(30);
        let store = Arc::new(ThrottledStore::new(
            InMemory::new(),
            ThrottleConfig::default(),
        ));
        let mut dark = tokio::spawn(s3_dark(store.clone(), 1, bound));
        let hour = Duration::from_secs(3600);
        assert!(tokio::time::timeout(hour, &mut dark).await.is_err());
        store.config_mut(|c| c.wait_get_per_call = hour);
        let cut = tokio::time::Instant::now();
        let why = dark.await.unwrap();
        assert!(why.contains("30 s"), "{why}");
        assert!(cut.elapsed() + Duration::from_secs(2) >= bound);
        assert!(cut.elapsed() <= bound);
    }

    /// The only other copy of a row another node answered is on this node, or
    /// the lease names it: the leave does not go on.
    #[tokio::test(start_paused = true)]
    async fn a_leave_waits_for_the_rows_it_holds_for_other_nodes() {
        let bound = Duration::from_secs(20);
        let settled = |view: Arc<crate::lease::LeaseView>, meta: Arc<Meta>| async move {
            let epochs = no_epoch();
            let shut = std::sync::OnceLock::new();
            let (tx, rx) = tokio::sync::oneshot::channel();
            tx.send(Ok(())).unwrap();
            settle_shut(rx, &shut, (leaving(&view), meta, epochs), bound, || async {
                Ok(())
            })
            .await
        };
        let view = Arc::new(crate::lease::LeaseView::default());
        let meta = open_meta();
        let row = constellation_meta::BackupTx {
            first: 1,
            last: 1,
            records: vec![constellation_meta::LogRecord::Completed {
                rid: constellation_meta::Rid {
                    node: 2,
                    incarnation: 1,
                    seq: 1,
                },
            }],
            origin: (0, 0),
        };
        meta.backup_append(1, std::slice::from_ref(&row)).unwrap();
        let why = settled(view.clone(), meta).await.unwrap_err();
        assert!(why.contains("1 rows held for other nodes"), "{why}");
        assert!(!why.contains("lease epochs"), "{why}");

        // A copy that a member keeps names the epoch.
        let meta = open_meta();
        meta.member_copy_put(3, 1, std::slice::from_ref(&row))
            .unwrap();
        let why = settled(view.clone(), meta).await.unwrap_err();
        assert!(why.contains("holders of lease epochs 3 among"), "{why}");

        view.leave_gate.set_named(true);
        let why = settled(view.clone(), open_meta()).await.unwrap_err();
        assert!(why.contains("lease that still names this node"), "{why}");
        view.leave_gate.set_named(false);
        settled(view, open_meta()).await.unwrap();
    }

    /// So are the rows a hold's owner streamed to this node before the gate was
    /// shut, not the ones it streams on; and a member of an epoch stays.
    #[tokio::test(start_paused = true)]
    async fn a_leave_waits_for_the_rows_streamed_to_it() {
        let bound = Duration::from_secs(20);
        let view = Arc::new(crate::lease::LeaseView::default());
        let meta = open_meta();
        let stream = |jseq: u64, committed: bool| {
            let rid = constellation_meta::Rid {
                node: 2,
                incarnation: 1,
                seq: jseq,
            };
            let records = [constellation_meta::LogRecord::Completed { rid }];
            meta.install_streamed_committed(1, 2, jseq, jseq, &records, committed, (0, 0))
                .unwrap();
        };
        let run = |epochs: Arc<EpochManager>| {
            let (view, meta) = (view.clone(), meta.clone());
            async move {
                let shut = std::sync::OnceLock::new();
                let (tx, rx) = tokio::sync::oneshot::channel();
                tx.send(Ok(())).unwrap();
                settle_shut(rx, &shut, (leaving(&view), meta, epochs), bound, || async {
                    Ok(())
                })
                .await
            }
        };
        let extent = meta.streamed_extent().unwrap();
        stream(1, true);
        stream(2, false);
        assert_eq!(meta.streamed_extent().unwrap(), extent, "not acknowledged");
        meta.note_stream_acked(1).unwrap();
        let held = |extent: &_| Owed::read(&meta, &view, extent).unwrap().held_for_others;
        assert_eq!(held(&extent), 0, "streamed since");
        assert_eq!(held(&meta.streamed_extent().unwrap()), 1);
        let why = run(no_epoch()).await.unwrap_err();
        assert!(why.contains("1 rows held for other nodes"), "{why}");

        let epochs = no_epoch();
        epochs.set_roster(vec![2]);
        epochs.handle_propose("2-1".into(), vec![2], vec![], 2, 0);
        assert!(epochs.is_open());
        let why = run(epochs).await.unwrap_err();
        assert!(why.contains("a continuation epoch is open"), "{why}");
    }

    /// The operator's leave of a node the lease in S3 names as a member: its
    /// copy may be the only one, and no claimant asks a retired node. Any node
    /// refuses, forced or not, and does not retire it. Fails before: only a root
    /// looked, at its own lease.
    #[tokio::test]
    async fn an_operators_leave_of_a_member_of_the_lease_is_refused() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let mut ids = Vec::new();
        for _ in 0..4 {
            ids.push(claim_node_id(store.clone()).await.unwrap());
        }
        let [a, holder, backup, older] = ids[..] else {
            unreachable!()
        };
        let ls = LeaseStore::new(store.clone(), "p0", LeaseMode::Cas);
        // (Over by its time: the holder is gone.)
        let mut lease = Lease::granted("p0", holder, 3, 0);
        lease.backups = vec![backup];
        lease.inherited_tail = Some(Box::new(replicix_objcas::lease::InheritedTail {
            epoch: 2,
            config_version: 1,
            members: vec![older],
            through: 1,
            kept: false,
            holder: older,
        }));
        ls.try_create(&lease).await.unwrap();
        let designations = DesignationManager::new(
            DesignationStore::new(store.clone(), DesignationMode::Cas),
            open_meta(),
            Peers::disabled(),
            a,
        );
        for (node, force) in [(backup, false), (backup, true), (older, false)] {
            let e = admin_leave(store.clone(), &designations, a, node, force)
                .await
                .unwrap_err();
            assert!(matches!(e, LeaveError::InGroup { epoch: 3, .. }), "{e}");
            assert!(e.to_string().contains("group of epoch 3"), "{e}");
            assert!(!e.to_string().contains("abandon"), "{e}");
            assert!(!e.to_string().contains("stuck-changes"), "{e}");
            assert!(
                !get_node(store.clone(), node)
                    .await
                    .unwrap()
                    .unwrap()
                    .retired
            );
        }
        let (now, tag) = ls.get().await.unwrap().unwrap();
        assert!(now.retired.is_empty());
        lease.backups.clear();
        ls.try_swap(&lease, &tag).await.unwrap();
        admin_leave(store.clone(), &designations, a, backup, false)
            .await
            .unwrap();
    }

    /// Whoever would be waited for by a claimant of the lease.
    #[test]
    fn a_lease_names_its_holder_and_its_members() {
        let mut lease = replicix_objcas::Lease::granted("p0", 1, 1, 1_000);
        lease.backups.push(2);
        assert_eq!(
            [1, 2, 3].map(|n| lease_names(&lease, n)),
            [true, true, false]
        );
        lease.released = true;
        assert_eq!([1, 2, 3].map(|n| lease_names(&lease, n)), [false; 3]);
    }
}
