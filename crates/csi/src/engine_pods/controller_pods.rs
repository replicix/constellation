//! The controller-owned engine pods' lifecycle across controller replicas
//! (37-k6b): holds and retiring marks, the pool records, and the purge
//! worker's backend ([`crate::purge::PurgeBackend`]).
//!
//! **Retiring a controller-owned pod.** A pod is deleted on purpose in
//! three cases: the purge worker reaps it (its pool is empty), rolls it
//! (its engine settings drifted), or a delete stops the pod it started
//! only for itself ([`Engines::retire`]). The controller runs `replicas: 2`
//! and the sidecars elect their leaders independently of the purge lease,
//! so the replica that retires a pod may not be the one whose RPC is in
//! the middle of using it; an in-process lock cannot see the other. So:
//!
//! - Every RPC that reaches a pod first **holds** it: its replica writes
//!   `constellation.replicix.com/held-by-<10 hex of the replica's name>` = the unix
//!   ms until which it holds the pod ([`HOLD_FOR`] ahead) with a
//!   compare-and-swap on the pod's `resourceVersion`, on the first use
//!   after none in that replica, and renews it while any RPC of the
//!   replica still uses the pod. A hold write also clears a stale
//!   retiring mark. The renewal is a compare-and-swap too, and refuses a
//!   pod another replica has marked meanwhile (this replica's hold had
//!   lapsed, say the API server was out of reach): the retire goes on,
//!   the RPCs using the pod fail, and their retries hold a fresh one.
//! - A retire first **marks** the pod: `constellation.replicix.com/retiring` =
//!   `<its replica's key> <unix ms>`, by a compare-and-swap too, and only
//!   when no other replica's hold is live (and no RPC of its own uses
//!   the pod). Only then does it look again (a reap: is the pool still
//!   empty?), renew the mark (the same swap, only while the mark is still
//!   its own and fresh by its own clock and no other hold is live), leave
//!   the registry, and delete with that `resourceVersion` as the
//!   precondition: a hold written meanwhile fails the delete.
//! - A hold that finds a fresh mark does not write: the RPC waits (bounded
//!   by the ready timeout) for the pod to go — and starts it again, or
//!   for the mark to be lifted.
//!
//! Both writes are compare-and-swaps on the same object, so they
//! serialize: either the hold landed first (the mark's own swap then fails,
//! or the retire sees the live hold and gives up), or the mark did (the
//! hold's swap fails, re-reads, and waits). A replica that dies leaves a
//! hold that expires ([`HOLD_FOR`], plus [`HOLD_SKEW`] for clocks), or a
//! mark that does ([`RETIRING_TTL`], plus [`HOLD_SKEW`] for the others;
//! its own replica trusts it for the TTL only).
//!
//! A retire whose engine left the registry but whose fenced delete was
//! refused (another replica held the pod after all) marks the pod
//! [`ANNOTATION_LEFT`]: a left engine must not go on serving a pool with
//! volumes, so the next hold or bring-up of any replica deletes it and
//! starts a fresh one.
//!
//! **A pod whose engine may hold what the log does not.** Its state dir is
//! an `emptyDir`, gone with the pod. A retire deletes it only when the engine
//! is confirmed to have left (`node.status` says so and `node.unshipped` then
//! reports nothing, whether or not a `node.leave` just answered), or never ran
//! (or waits for its first credentials and never served: no filesystem uuid
//! and no credentials sent); or when there is nothing left to keep: the pod
//! has terminated (the kubelet removed the `emptyDir`) or its node no longer
//! exists, which a warning event says. A refused, timed out or unanswered
//! leave keeps the pod, with an event and the annotation
//! [`ANNOTATION_BLOCKED`], and is tried again with back-off; a leave that may
//! still be running also keeps the retiring mark, renewed every
//! [`RETRY_MIN`], so no RPC is served by a leaving engine, and the engine is
//! asked how it ended. An engine that holds copies of other nodes' changes is
//! not asked to leave: the leave does not wait for them. A retiring mark this
//! replica did not just write is cleared or overwritten only once the engine
//! answered that no leave runs. [`ANNOTATION_FORCE_DELETE`], naming the pod
//! and the block it answers, deletes the pod anyway; nothing else does, however long it stays. Evictions, node drains and
//! `kubectl delete` do not pass through here.
//!
//! **Pool records** (the `constellation-csi-pools` ConfigMap): which pools
//! may have trash, so the purge worker can bring a pool's pod back after
//! it went with nobody asking for it (module docs of [`crate::purge`]).

use super::*;
use crate::purge::{PurgeBackend, PurgePool};
use constellation_control::proto::types::UnshippedReport;
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashSet};

/// A controller replica's hold on a controller-owned pod (module docs):
/// `<prefix><10 hex>` = unix ms.
pub const ANNOTATION_HELD_PREFIX: &str = "constellation.replicix.com/held-by-";
/// A retire in progress (module docs): `<holder key> <unix ms>`.
pub const ANNOTATION_RETIRING: &str = "constellation.replicix.com/retiring";
/// How far ahead a hold is written.
pub const HOLD_FOR: Duration = Duration::from_secs(120);
/// A hold with less than this left is renewed (while used).
const HOLD_RENEW_BELOW: Duration = Duration::from_secs(60);
/// The clock skew between replicas a hold's expiry tolerates.
pub const HOLD_SKEW: Duration = Duration::from_secs(30);
/// A pod whose engine left the registry but which was not deleted
/// (module docs): `<holder key> <unix ms>`.
pub const ANNOTATION_LEFT: &str = "constellation.replicix.com/left";
/// A retiring mark older than this is stale: its replica died mid-retire.
pub const RETIRING_TTL: Duration = Duration::from_secs(120);
/// Set by an operator to `discard-unshipped:<pod uid>/<block id>` (the
/// kept pod's event says which): delete the pod although what only it holds
/// is lost.
pub const ANNOTATION_FORCE_DELETE: &str = "constellation.replicix.com/force-delete";
pub const FORCE_DELETE: &str = "discard-unshipped";
/// Written before the first `fs.unlock` of a pod: from then on its engine
/// may serve, also if nobody gets to label it with its filesystem.
pub const ANNOTATION_UNLOCK_SENT: &str = "constellation.replicix.com/unlock-sent";
/// Why a delete did not happen: `<block id> <reason>`. Withdrawn by the next
/// RPC that uses the pod.
pub const ANNOTATION_BLOCKED: &str = "constellation.replicix.com/deletion-blocked";
/// Registry records of this pod's pool the controller cannot vouch for:
/// `<node id> <hostname>`, comma separated ([`PurgeBackend::report_unvouched`]).
pub const ANNOTATION_UNVOUCHED: &str = "constellation.replicix.com/unvouched-nodes";
/// The registry identity of the engine that runs in this very pod:
/// `<filesystem uuid>/<node id>`, written by the purge worker's sweep.
pub const ANNOTATION_ENGINE_NODE: &str = "constellation.replicix.com/engine-node";
/// Those of the pod's earlier engines that are confirmed to have ended
/// ([`engine_ended`]), comma separated, oldest first: what the registry sweep
/// may retire. One that is not here is only reported.
pub const ANNOTATION_ENDED: &str = "constellation.replicix.com/ended-engine-nodes";
/// How many of them are kept.
const ENDED_KEPT: usize = 100;
/// The wait before a kept pod is asked again: this, doubled each time.
const RETRY_MIN: Duration = Duration::from_secs(10);
const RETRY_MAX: Duration = Duration::from_secs(300);
/// A recorded pool no PV names is given up on after failing to come up in
/// this many purge passes in a row ...
pub const GIVE_UP_PASSES: u32 = 3;
/// ... spanning at least this long (a bucket outage is waited out).
pub const GIVE_UP_AFTER: Duration = Duration::from_secs(3600);
/// How many pools one purge pass brings up at once.
const BRINGUP_CONCURRENCY: usize = 8;

/// What the PersistentVolumes say about a recorded pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PvWord {
    /// They could not be listed: nothing is known.
    Unknown,
    /// A PV of this driver names the pool.
    Named,
    /// None does.
    Unnamed,
}

/// What becomes of a recorded pool's record after it failed to come up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GiveUp {
    Keep,
    /// Due to go: list the PVs once more, then ask again.
    Recheck,
    Drop,
}

/// Whether to give up on a recorded pool that failed to come up in
/// `passes` purge passes in a row over `failing_for`, the PVs this pass
/// listed saying `this_pass` and, listed again just before a drop,
/// `recheck` (`None`: not yet). Only a record no PV vouches for by two
/// listings that both succeeded goes, after [`GIVE_UP_PASSES`] passes
/// spanning [`GIVE_UP_AFTER`].
pub fn give_up(
    passes: u32,
    failing_for: Duration,
    this_pass: PvWord,
    recheck: Option<PvWord>,
) -> GiveUp {
    if this_pass != PvWord::Unnamed || passes < GIVE_UP_PASSES || failing_for < GIVE_UP_AFTER {
        return GiveUp::Keep;
    }
    match recheck {
        None => GiveUp::Recheck,
        Some(PvWord::Unnamed) => GiveUp::Drop,
        Some(_) => GiveUp::Keep,
    }
}

/// Count a failed bring-up of recorded pool `name` at `now` into
/// `failures` (pod name → since when, how many passes in a row): a PV
/// naming the pool starts the count over, a pass that could not list
/// the PVs does not count. The passes in a row, and since how long.
pub fn count_bringup_failure(
    failures: &mut HashMap<String, (Instant, u32)>,
    name: &str,
    now: Instant,
    this_pass: PvWord,
) -> (u32, Duration) {
    let so_far =
        |(since, passes): &(Instant, u32)| (*passes, now.saturating_duration_since(*since));
    match this_pass {
        PvWord::Named => {
            failures.remove(name);
            (0, Duration::ZERO)
        }
        PvWord::Unknown => failures.get(name).map_or((0, Duration::ZERO), so_far),
        PvWord::Unnamed => {
            let entry = failures.entry(name.to_string()).or_insert((now, 0));
            entry.1 += 1;
            so_far(entry)
        }
    }
}
/// The pool records' ConfigMap, in the driver's namespace.
pub const POOLS_CONFIGMAP: &str = "constellation-csi-pools";

/// Replica `identity`'s hold annotation.
pub fn hold_key(identity: &str) -> String {
    let hash = blake3::hash(identity.as_bytes()).to_hex();
    format!("{ANNOTATION_HELD_PREFIX}{}", &hash[..10])
}

/// The holds on `pod` of replicas other than `me` (a [`hold_key`]) still
/// live at `now_ms`; an unreadable one counts as live.
pub fn live_holds(pod: &Pod, me: &str, now_ms: u64) -> Vec<String> {
    let skew = HOLD_SKEW.as_millis() as u64;
    pod.metadata
        .annotations
        .iter()
        .flatten()
        .filter(|(k, _)| k.starts_with(ANNOTATION_HELD_PREFIX) && k.as_str() != me)
        .filter(|(_, v)| {
            v.parse::<u64>()
                .map_or(true, |until| until.saturating_add(skew) > now_ms)
        })
        .map(|(k, _)| k.clone())
        .collect()
}

/// `pod`'s retiring mark: who, and when (unix ms by its clock).
fn retiring_mark(pod: &Pod) -> Option<(String, u64)> {
    let mark = pod
        .metadata
        .annotations
        .as_ref()?
        .get(ANNOTATION_RETIRING)?;
    let (who, at) = mark.split_once(' ')?;
    Some((who.to_string(), at.parse().ok()?))
}

/// Who marked `pod` retiring, if the mark may still be fresh at `now_ms`
/// by any replica's clock ([`HOLD_SKEW`] allowance): until then nobody
/// takes the pod over from the marking replica.
pub fn retiring_by(pod: &Pod, now_ms: u64) -> Option<String> {
    let (who, at) = retiring_mark(pod)?;
    let until = at
        .saturating_add(RETIRING_TTL.as_millis() as u64)
        .saturating_add(HOLD_SKEW.as_millis() as u64);
    (now_ms < until).then_some(who)
}

/// Whether `pod` carries replica `me`'s own mark, fresh by its own clock
/// at `now_ms` (no skew allowance: within it, no other replica has seen
/// the mark go stale).
pub fn own_mark_fresh(pod: &Pod, me: &str, now_ms: u64) -> bool {
    retiring_mark(pod).is_some_and(|(who, at)| {
        who == me && now_ms < at.saturating_add(RETIRING_TTL.as_millis() as u64)
    })
}

/// Whether `pod`'s engine left the registry ([`ANNOTATION_LEFT`]).
pub fn has_left(pod: &Pod) -> bool {
    pod.metadata
        .annotations
        .as_ref()
        .is_some_and(|a| a.contains_key(ANNOTATION_LEFT))
}

/// `pod`'s annotations without any hold, retiring mark or left mark (a
/// pod made from another's spec starts unheld, with an engine that never
/// left).
pub fn without_holds(
    annotations: Option<BTreeMap<String, String>>,
) -> Option<BTreeMap<String, String>> {
    annotations.map(|mut a| {
        a.retain(|k, _| {
            !k.starts_with(ANNOTATION_HELD_PREFIX)
                && k != ANNOTATION_RETIRING
                && k != ANNOTATION_LEFT
                && k != ANNOTATION_FORCE_DELETE
                && k != ANNOTATION_BLOCKED
                && k != ANNOTATION_UNLOCK_SENT
                && k != ANNOTATION_UNVOUCHED
                && k != ANNOTATION_ENGINE_NODE
        });
        a
    })
}

/// Who may have asked for the end of a pod that the kubelet then ended. Not
/// the pod garbage collector: it sets the phase itself, for a pod on a machine
/// that nobody reaches, over container states that may be old.
const ENDED_ON_REQUEST: [&str; 4] = [
    "TerminationByKubelet",
    "EvictionByEvictionAPI",
    "PreemptionByScheduler",
    "DeletionByTaintManager",
];

/// Whether the kubelet says that `pod`'s engine ended for good: it moves the
/// pod to a final phase once its containers have stopped, also when the pod
/// was deleted or evicted, before the object goes. A forced delete takes the
/// object without that. The pod garbage collector writes a final phase too, for
/// a pod on a machine given up, and not always with a condition of its own. It
/// leaves `Ready` as it was; the kubelet gives it the reason of the phase. And
/// the kubelet wrote the phase ([`phase_by_kubelet`]): it can give the reason
/// while it holds the phase back, and be cut off then.
fn engine_ended(pod: &Pod) -> bool {
    let Some(status) = &pod.status else {
        return false;
    };
    let on_request = |c: &k8s_openapi::api::core::v1::PodCondition| {
        let reason = c.reason.as_deref().unwrap_or_default();
        c.type_ != "DisruptionTarget" || ENDED_ON_REQUEST.contains(&reason)
    };
    let said_by_kubelet = |c: &k8s_openapi::api::core::v1::PodCondition| {
        let reason = c.reason.as_deref();
        c.type_ == "Ready"
            && c.status == "False"
            && matches!(reason, Some("PodCompleted" | "PodFailed"))
    };
    matches!(pod_phase(pod), "Failed" | "Succeeded")
        && phase_by_kubelet(pod)
        && status.conditions.iter().flatten().any(said_by_kubelet)
        && status.conditions.iter().flatten().all(on_request)
        && status
            .container_statuses
            .iter()
            .flatten()
            .filter(|c| c.name == ENGINE_CONTAINER)
            .filter_map(|c| c.state.as_ref()?.terminated.as_ref())
            // (The kubelet lost sight of the container.)
            .any(|t| t.reason.as_deref() != Some("ContainerStatusUnknown"))
}

/// Whether the kubelet, and nobody else, set `pod`'s phase, by the API server's
/// record of who wrote which field. Where the kubelet is part of a program that
/// goes by another name, no pod passes: its engines are only reported.
fn phase_by_kubelet(pod: &Pod) -> bool {
    let entries = pod.metadata.managed_fields.iter().flatten();
    let mut writers = entries
        .filter(|entry| {
            let fields = entry.fields_v1.as_ref().map(|f| &f.0);
            fields.is_some_and(|f| f.pointer("/f:status/f:phase").is_some())
        })
        .map(|entry| entry.manager.as_deref())
        .peekable();
    writers.peek().is_some() && writers.all(|manager| manager == Some("kubelet"))
}

/// `pod`'s [`ANNOTATION_ENDED`].
fn ended(pod: &Pod) -> Vec<String> {
    let list = annotation(pod, ANNOTATION_ENDED).unwrap_or_default();
    let each = list.split(',').filter(|e| !e.is_empty());
    each.map(str::to_string).collect()
}

/// `engine` ended, too.
fn add_ended(list: &mut Vec<String>, engine: &str) {
    if !list.iter().any(|e| e == engine) {
        list.push(engine.to_string());
        list.drain(..list.len().saturating_sub(ENDED_KEPT));
    }
}

/// `fresh` replaces `old`: it knows `old`'s ended engines, and `old`'s own if
/// that one ended.
pub(super) fn carry_ended(old: &Pod, fresh: &mut Pod) {
    let mut list = ended(old);
    if let Some(engine) = annotation(old, ANNOTATION_ENGINE_NODE).filter(|_| engine_ended(old)) {
        add_ended(&mut list, engine);
    }
    if !list.is_empty() {
        let annotations = fresh.metadata.annotations.get_or_insert_with(BTreeMap::new);
        annotations.insert(ANNOTATION_ENDED.to_string(), list.join(","));
    }
}

/// Delete pod `name` as read (`pod`, marked [`ANNOTATION_LEFT`]), fenced by
/// its uid: a fresh incarnation under its name is not touched.
pub(super) async fn delete_left(
    pods: &Api<Pod>,
    name: &str,
    pod: &Pod,
) -> Result<(), ControlError> {
    tracing::warn!(
        pod = name,
        "the engine pod's engine left its pool's registry but the pod stayed; replacing it"
    );
    let params = DeleteParams {
        preconditions: Some(Preconditions {
            resource_version: None,
            uid: pod.metadata.uid.clone(),
        }),
        ..Default::default()
    };
    match pods.delete(name, &params).await {
        Ok(_) => Ok(()),
        Err(e) if is_status(&e, 404) || is_status(&e, 409) => Ok(()),
        Err(e) => Err(kube_err("deleting a left engine pod", e)),
    }
}

/// What an engine asked to go said about its state dir.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Answer {
    /// It left the registry: everything was shipped first.
    Left,
    /// It did not leave (or is out of the registry with something only it
    /// holds): why, and what it says it holds, possibly nothing.
    Stays { why: String, held: UnshippedReport },
    /// A leave of it is under way, or how it ended is not known.
    Leaving(String),
    /// It waits for its credentials: the store is not open.
    AwaitingUnlock,
    /// It left and exits at every start; its store holds this.
    Departed(String),
    /// It is out of the registry and holds this.
    Out { why: String, held: UnshippedReport },
    /// It did not say.
    Silent(String),
}

/// What `node.unshipped` says of an engine that does not go, for `why`.
async fn stays(client: &dyn ControlClient, why: String) -> Answer {
    match client.node_unshipped().await {
        Ok(held) => Answer::Stays { why, held },
        Err(e) if is_awaiting_unlock(&e) => Answer::AwaitingUnlock,
        Err(e) => Answer::Silent(format!("{why}; node.unshipped: {}", e.message)),
    }
}

/// An engine that `node.status` says is out of the registry: it left if it
/// also holds nothing (an admin's retirement ships nothing).
async fn gone(client: &dyn ControlClient) -> Answer {
    match stays(client, "it is retired from the registry".into()).await {
        Answer::Stays { held, .. } if held.is_empty() => Answer::Left,
        Answer::Stays { why, held } => Answer::Out { why, held },
        other => other,
    }
}

/// Ask the engine behind `client` to leave the registry. A call that fails
/// does not say how the leave ended, and one may run already (an earlier
/// call's, which timed out): `node.status` is asked, and nothing is assumed.
pub(super) async fn ask_to_go(name: &str, client: &dyn ControlClient) -> Answer {
    match client.node_membership().await {
        Ok(m) => {
            if let Some(leave) = m.leave {
                return Answer::Leaving(format!("its leave is {leave}"));
            }
            // Its report cannot say what it holds for others, and its
            // leave would not wait for that.
            if !m.leave_waits_for_held {
                let why = "its engine does not say that its leave waits for the copies it \
                           holds for other nodes: stop the workloads of this pool, check that \
                           its engines hold nothing, then delete it by force to upgrade";
                return match stays(client, why.into()).await {
                    Answer::Stays { why, held } if !m.enrolled => Answer::Out { why, held },
                    other => other,
                };
            }
            if !m.enrolled {
                return gone(client).await;
            }
        }
        Err(e) if is_awaiting_unlock(&e) => return Answer::AwaitingUnlock,
        Err(e) => return Answer::Silent(format!("node.status: {}", e.message)),
    }
    let Err(refused) = leave_before_delete(name, client).await else {
        // Rows may have arrived while it left.
        return gone(client).await;
    };
    if is_awaiting_unlock(&refused) {
        return Answer::AwaitingUnlock;
    }
    let why = format!("node.leave: {}", refused.message);
    match client.node_membership().await {
        Ok(m) => match m.leave {
            Some(leave) => Answer::Leaving(format!("{why}; the leave is {leave}")),
            None if !m.enrolled => gone(client).await,
            None => stays(client, why).await,
        },
        Err(e) => Answer::Leaving(format!("{why}; node.status: {}", e.message)),
    }
}

fn restarts(pod: &Pod) -> i32 {
    pod.status
        .iter()
        .flat_map(|s| s.container_statuses.iter().flatten())
        .map(|c| c.restart_count)
        .sum()
}

fn has_node(pod: &Pod) -> bool {
    pod.spec.as_ref().is_some_and(|s| s.node_name.is_some())
}

/// No container of `pod` has ever started, so its `emptyDir` is empty.
fn never_ran(pod: &Pod) -> bool {
    pod.status.as_ref().is_some_and(|status| {
        status.phase.as_deref() == Some("Pending")
            && status.container_statuses.iter().flatten().all(|c| {
                let started = c
                    .state
                    .as_ref()
                    .is_some_and(|s| s.running.is_some() || s.terminated.is_some())
                    || c.last_state
                        .as_ref()
                        .is_some_and(|s| s.running.is_some() || s.terminated.is_some());
                c.restart_count == 0 && !started
            })
    })
}

/// Its credentials were sent, or its engine answered with its filesystem.
fn has_served(pod: &Pod) -> bool {
    annotation(pod, ANNOTATION_UNLOCK_SENT).is_some()
        || pod
            .metadata
            .labels
            .as_ref()
            .is_some_and(|l| l.contains_key(LABEL_FS_UUID))
}

fn annotation<'a>(pod: &'a Pod, key: &str) -> Option<&'a str> {
    pod.metadata
        .annotations
        .as_ref()?
        .get(key)
        .map(String::as_str)
}

/// The id of the block `pod` carries ([`ANNOTATION_BLOCKED`]).
fn block_id(pod: &Pod) -> Option<&str> {
    annotation(pod, ANNOTATION_BLOCKED)?.split(' ').next()
}

/// What [`ANNOTATION_FORCE_DELETE`] must say to force block `id` of `pod`.
fn force_value(pod: &Pod, id: &str) -> String {
    let uid = pod.metadata.uid.as_deref().unwrap_or_default();
    format!("{FORCE_DELETE}:{uid}/{id}")
}

fn forced(pod: &Pod) -> bool {
    block_id(pod).is_some_and(|id| {
        annotation(pod, ANNOTATION_FORCE_DELETE) == Some(force_value(pod, id).as_str())
    })
}

/// What the engine of a crash-looping or ended controller pod said when it
/// found it had left: `Some(None)`, its store holds nothing the log lacks;
/// `Some(Some(holds))` otherwise. `None`: it did not say so.
pub(super) fn departed(pod: &Pod) -> Option<Option<String>> {
    // A node pod's state outlives it: not this module's to judge.
    if pod
        .metadata
        .labels
        .as_ref()
        .is_some_and(|l| l.contains_key(LABEL_NODE))
    {
        return None;
    }
    let engine = pod
        .status
        .as_ref()?
        .container_statuses
        .as_ref()?
        .iter()
        .find(|c| c.name == ENGINE_CONTAINER && !c.ready)?;
    let said = [&engine.state, &engine.last_state]
        .into_iter()
        .find_map(|s| s.as_ref()?.terminated.as_ref()?.message.as_deref())?;
    // Whole lines: this is a log tail, with names users chose in it. What
    // holds something is looked for first.
    let lines = || said.lines().map(str::trim);
    if let Some(holds) = lines().find_map(|l| l.strip_prefix(LEFT_STORE_HOLDS)) {
        return Some(Some(format!("its store still holds {holds}")));
    }
    lines().any(|l| l == LEFT_STORE_EMPTY).then_some(None)
}

/// Delete `pod` exactly as read (uid and resourceVersion): a conflict or a
/// pod gone is success for a caller that reads again.
pub(super) async fn delete_as_read(pods: &Api<Pod>, pod: &Pod) -> Result<(), ControlError> {
    let params = DeleteParams {
        preconditions: Some(Preconditions {
            resource_version: pod.metadata.resource_version.clone(),
            uid: pod.metadata.uid.clone(),
        }),
        ..Default::default()
    };
    let name = pod.metadata.name.as_deref().unwrap_or_default();
    match pods.delete(name, &params).await {
        Ok(_) => Ok(()),
        Err(e) if is_status(&e, 404) || is_status(&e, 409) => Ok(()),
        Err(e) => Err(kube_err("deleting the engine pod", e)),
    }
}

/// What an engine says of its place in the registry, for a retiring mark
/// this process did not just write.
enum Standing {
    Serving,
    Leaving,
    Left,
    Unanswered(String),
}

/// Whether a pod may be deleted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Verdict {
    Delete {
        left: bool,
        /// What goes with it that the log does not have, to be said.
        lost: Option<String>,
    },
    Keep(String),
}

pub(super) fn judge(answer: &Answer, pod: &Pod, node_gone: bool) -> Verdict {
    let nothing = |left| Verdict::Delete { left, lost: None };
    let what = match answer {
        Answer::Left => return nothing(true),
        Answer::AwaitingUnlock if restarts(pod) == 0 && !has_served(pod) => return nothing(false),
        // (An engine that answers has run, whatever its status says.)
        // A status may lag behind a start, so it is not believed of a pod
        // that was sent credentials or labelled. An engine that needs no
        // unlock serves (and may hold other nodes' copies) before anything
        // says so: its pod never ran only while it has no node.
        Answer::Silent(_) | Answer::AwaitingUnlock
            if never_ran(pod)
                && !has_served(pod)
                && (super::awaits_unlock(pod) || !has_node(pod)) =>
        {
            return nothing(false)
        }
        Answer::AwaitingUnlock => "it waits for its credentials after it has run, so what it \
                                   holds is not known"
            .to_string(),
        Answer::Departed(holds) => format!("its engine left the pool and exits: {holds}"),
        Answer::Stays { why, held } | Answer::Out { why, held } => {
            format!("its engine did not leave the pool ({why}) and reports {held}")
        }
        Answer::Leaving(why) => {
            format!("a leave of its engine may still be running ({why}); it is asked again")
        }
        Answer::Silent(why) => format!("what its engine holds is not known ({why})"),
    };
    let lost = |why: &str| Verdict::Delete {
        left: false,
        lost: Some(format!("{why}; {what}")),
    };
    if matches!(pod_phase(pod), "Failed" | "Succeeded") {
        lost("the pod has terminated: its emptyDir and whatever it had not shipped are gone")
    } else if node_gone && matches!(answer, Answer::Silent(_)) {
        lost("its node no longer exists: its emptyDir and whatever it had not shipped are lost")
    } else if forced(pod) {
        lost("deleted by force")
    } else {
        Verdict::Keep(what)
    }
}

/// A pod a retire kept.
#[derive(Debug, Clone)]
pub(super) struct Blocked {
    uid: Option<String>,
    attempts: u32,
    next: tokio::time::Instant,
    /// A task of this process retries the retire.
    retrying: bool,
    /// Its engine may be leaving: the retiring mark stays, renewed.
    leaving: bool,
    /// Its engine is out of the registry and holds something: the mark
    /// stays too, though nothing renews it.
    out: bool,
    /// The retry only follows a leave a reap, a roll or a record drop
    /// started: taken back, it retires nothing.
    followed: bool,
}

fn retry_after(attempts: u32) -> Duration {
    RETRY_MIN
        .saturating_mul(1 << attempts.saturating_sub(1).min(8))
        .min(RETRY_MAX)
}

fn now_ms() -> u64 {
    unix_ms() as u64
}

/// This replica's uses of one pod.
#[derive(Debug, Default)]
pub(super) struct HoldState {
    /// RPCs using it now.
    count: usize,
    /// Until when its hold annotation was last written (unix ms).
    until_ms: u64,
}

/// One RPC's use of a pod (module docs); released when dropped.
pub(super) struct Hold {
    manager: std::sync::Weak<EnginePodManager>,
    name: String,
}

impl Drop for Hold {
    fn drop(&mut self) {
        if let Some(m) = self.manager.upgrade() {
            if let Some(h) = m.holds.lock().unwrap().get_mut(&self.name) {
                h.count = h.count.saturating_sub(1);
            }
        }
    }
}

pub(super) enum Held {
    Yes(Hold),
    /// Marked retiring by another replica (or terminating): wait.
    Retiring,
}

/// A pool that may have trash (module docs), enough to bring its
/// controller-owned pod back: the class parameters its volume was
/// provisioned with and the provisioner secret that unlocks it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PoolRecord {
    pub fs_uuid: String,
    pub shard: u32,
    pub parameters: BTreeMap<String, String>,
    /// `(namespace, name)`.
    pub secret: Option<(String, String)>,
}

/// Where external-provisioner keeps the provisioner secret a PV's delete
/// needs, so the delete works after its class is gone.
pub const ANNOTATION_DELETION_SECRET_NAME: &str =
    "volume.kubernetes.io/provisioner-deletion-secret-name";
pub const ANNOTATION_DELETION_SECRET_NAMESPACE: &str =
    "volume.kubernetes.io/provisioner-deletion-secret-namespace";

/// `(fs uuid, shard)` of `pv` when it is a pool volume of this driver.
pub fn pool_volume_of(pv: &PersistentVolume) -> Option<(String, u32)> {
    let csi = pv.spec.as_ref()?.csi.as_ref()?;
    if csi.driver != crate::identity::DRIVER_NAME {
        return None;
    }
    match VolumeId::parse(&csi.volume_handle).ok()? {
        VolumeId::Pool { fs_uuid, shard, .. } => Some((fs_uuid, shard)),
        _ => None,
    }
}

/// The class parameters among `m` (a PV's `volumeAttributes`, a class's
/// parameters): no CO keys (`csi.storage.k8s.io/*`, external-provisioner's
/// `storage.kubernetes.io/csiProvisionerIdentity`), and not the volume's
/// own shard (the record carries it apart).
pub fn own_parameters(m: &BTreeMap<String, String>) -> BTreeMap<String, String> {
    m.iter()
        .filter(|(k, _)| !k.contains('/') && k.as_str() != replicix_csi_common::params::SHARD_KEY)
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect()
}

impl PoolRecord {
    /// The record of pool volume `pv` (see [`pool_volume_of`]), from the PV
    /// itself so a deleted class loses nothing: the parameters its
    /// `volumeAttributes` carry ([`replicix_csi_common::params::volume_context`]) and the
    /// deletion secret its annotations name. `class` (its StorageClass, if
    /// it still exists) fills in only what the PV lacks. `Err`: why no
    /// pool can be rebuilt from it.
    pub fn from_pv(
        pv: &PersistentVolume,
        class: Option<&StorageClass>,
    ) -> Result<PoolRecord, String> {
        let (fs_uuid, shard) = pool_volume_of(pv).ok_or("not a pool volume of this driver")?;
        let attributes = pv
            .spec
            .as_ref()
            .and_then(|s| s.csi.as_ref())
            .and_then(|c| c.volume_attributes.as_ref())
            .map(own_parameters)
            .unwrap_or_default();
        let class_params = class.and_then(|c| c.parameters.clone()).unwrap_or_default();
        let parameters = if !attributes.is_empty() {
            attributes
        } else if class.is_some() {
            own_parameters(&class_params)
        } else {
            return Err("its volumeAttributes are empty and its StorageClass is gone".into());
        };
        let annotations = pv.metadata.annotations.as_ref();
        let annotated = |k: &str| {
            annotations
                .and_then(|a| a.get(k))
                .filter(|v| !v.is_empty())
                .cloned()
        };
        let secret = match (
            annotated(ANNOTATION_DELETION_SECRET_NAMESPACE),
            annotated(ANNOTATION_DELETION_SECRET_NAME),
        ) {
            (Some(namespace), Some(name)) => Some((namespace, name)),
            _ => provisioner_secret_ref(&class_params, pv),
        };
        let rec = PoolRecord {
            fs_uuid,
            shard,
            parameters,
            secret,
        };
        rec.pool()?;
        Ok(rec)
    }

    /// The pool (without secrets) and its controller-owned pod's name.
    pub fn pool(&self) -> Result<(PoolRef, String), String> {
        let class = ClassParams::parse(
            &self.parameters.clone().into_iter().collect(),
            crate::params::DEFAULT_PREFIX,
        )?;
        if self.shard >= class.shards {
            return Err(format!(
                "the class has {} shard(s); the record names shard {}",
                class.shards, self.shard
            ));
        }
        let pool = PoolRef {
            class,
            shard: self.shard,
            secrets: BTreeMap::new(),
        };
        let name = pod_name(&pool);
        Ok((pool, name))
    }
}

/// `POOLS_CONFIGMAP`'s data: pod name → record. Unreadable entries are
/// logged and skipped.
pub fn parse_records(data: &BTreeMap<String, String>) -> BTreeMap<String, PoolRecord> {
    data.iter()
        .filter_map(|(pod, json)| match serde_json::from_str(json) {
            Ok(rec) => Some((pod.clone(), rec)),
            Err(e) => {
                tracing::warn!(pod, error = %e, "an unreadable pool record; skipped");
                None
            }
        })
        .collect()
}

impl EnginePodManager {
    /// How many RPCs of this process use pod `name` now.
    pub(super) fn held_here(&self, name: &str) -> usize {
        self.holds.lock().unwrap().get(name).map_or(0, |h| h.count)
    }

    /// Hold pod `name` (module docs), `pod` as last read. The caller holds
    /// its bring-up lock.
    pub(super) async fn hold(&self, name: &str, pod: &Pod) -> Result<Held, ControlError> {
        let held = || Hold {
            manager: self.this.clone(),
            name: name.to_string(),
        };
        {
            // Held by another RPC of this process: its hold is live (and
            // renewed), so no mark can have been set since — unless this
            // incarnation does not carry it (the pod was recreated under
            // the RPC), its engine left, or the hold lapsed (a renewal
            // failed or was refused): then it is looked at again below.
            let carries = pod
                .metadata
                .annotations
                .as_ref()
                .is_some_and(|a| a.contains_key(&self.hold_key));
            let now = now_ms();
            let mut holds = self.holds.lock().unwrap();
            let h = holds.entry(name.to_string()).or_default();
            if h.count > 0 && carries && !has_left(pod) && h.until_ms > now {
                h.count += 1;
                return Ok(Held::Yes(held()));
            }
        }
        let mut pod = pod.clone();
        for _ in 0..8 {
            let now = now_ms();
            if pod.metadata.deletion_timestamp.is_some() {
                return Ok(Held::Retiring);
            }
            if has_left(&pod) {
                // Gone once deleted: the caller starts a fresh one.
                delete_left(&self.pods, name, &pod).await?;
                return Ok(Held::Retiring);
            }
            // Its own mark does not stop this replica's holds.
            if self.leaving(name) {
                return Ok(Held::Retiring);
            }
            if retiring_by(&pod, now).is_some_and(|who| who != self.hold_key) {
                return Ok(Held::Retiring);
            }
            if forced(&pod) {
                self.retire_soon(name, &pod);
                return Ok(Held::Retiring);
            }
            // A mark that is stale, or left behind: its leave may run on.
            if annotation(&pod, ANNOTATION_RETIRING).is_some() {
                match self.standing(&pod).await {
                    Standing::Serving => {}
                    Standing::Left => {
                        self.retire_soon(name, &pod);
                        return Ok(Held::Retiring);
                    }
                    Standing::Leaving | Standing::Unanswered(_) => return Ok(Held::Retiring),
                }
            }
            let until = now + HOLD_FOR.as_millis() as u64;
            let mut patch = serde_json::json!({"metadata": {
                "resourceVersion": pod.metadata.resource_version,
                "annotations": {
                    self.hold_key.as_str(): until.to_string(),
                    ANNOTATION_RETIRING: null,
                },
            }});
            // It serves on: the block and what answered it are withdrawn.
            if annotation(&pod, ANNOTATION_BLOCKED).is_some() {
                patch["metadata"]["annotations"][ANNOTATION_BLOCKED] = serde_json::Value::Null;
                patch["metadata"]["annotations"][ANNOTATION_FORCE_DELETE] = serde_json::Value::Null;
            }
            match self
                .pods
                .patch(name, &PatchParams::default(), &Patch::Merge(&patch))
                .await
            {
                Ok(written) if written.metadata.deletion_timestamp.is_some() => {
                    return Ok(Held::Retiring)
                }
                Ok(_) => {
                    let mut holds = self.holds.lock().unwrap();
                    let h = holds.entry(name.to_string()).or_default();
                    h.count += 1;
                    h.until_ms = until;
                    return Ok(Held::Yes(held()));
                }
                Err(e) if is_status(&e, 409) => {
                    pod = match self.pods.get_opt(name).await {
                        Ok(Some(pod)) => pod,
                        Ok(None) => return Ok(Held::Retiring),
                        Err(e) => return Err(kube_err("reading the engine pod", e)),
                    };
                }
                Err(e) if is_status(&e, 404) => return Ok(Held::Retiring),
                Err(e) => return Err(kube_err("holding the engine pod", e)),
            }
        }
        Err(ControlError::unavailable(format!(
            "engine pod {name} keeps changing; could not hold it"
        )))
    }

    /// Renew this process's live holds that run low (module docs), every
    /// 15 s while it runs. A hold that cannot be renewed any more
    /// ([`Self::renew_hold`]) is forgotten: the next RPC looks at the pod
    /// again ([`Self::hold`]).
    pub(super) fn spawn_hold_renewal(this: std::sync::Weak<EnginePodManager>) {
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(15)).await;
                let Some(m) = this.upgrade() else { return };
                m.renew_holds().await;
            }
        });
    }

    /// One round of [`Self::spawn_hold_renewal`].
    pub(super) async fn renew_holds(&self) {
        let now = now_ms();
        let due: Vec<(String, u64)> = self
            .holds
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, h)| h.count > 0 && h.until_ms < now + HOLD_RENEW_BELOW.as_millis() as u64)
            .map(|(name, h)| (name.clone(), h.until_ms))
            .collect();
        for (name, was) in due {
            let renewed = match self.renew_hold(&name).await {
                Ok(renewed) => renewed,
                Err(e) => {
                    tracing::warn!(pod = %name, error = %e.message,
                        "renewing this replica's hold on an engine pod");
                    continue;
                }
            };
            if renewed.is_none() && was != 0 {
                tracing::info!(pod = %name,
                    "this replica's hold on the engine pod is lost (another replica retires \
                     it, or it is gone); the RPCs using it fail over to a fresh pod");
            }
            if let Some(h) = self.holds.lock().unwrap().get_mut(&name) {
                h.until_ms = renewed.unwrap_or(0);
            }
        }
    }

    /// Renew this replica's hold on `name` (a compare-and-swap): until when
    /// (unix ms), or `None` when the hold is lost — the pod is gone or
    /// terminating, does not carry this replica's hold (another
    /// incarnation), its engine left, or another replica marked it
    /// retiring (this hold had lapsed: the retire goes on).
    pub(super) async fn renew_hold(&self, name: &str) -> Result<Option<u64>, ControlError> {
        for _ in 0..4 {
            let Some(pod) = self
                .pods
                .get_opt(name)
                .await
                .map_err(|e| kube_err("reading the engine pod", e))?
            else {
                return Ok(None);
            };
            let now = now_ms();
            let carries = pod
                .metadata
                .annotations
                .as_ref()
                .is_some_and(|a| a.contains_key(&self.hold_key));
            if pod.metadata.deletion_timestamp.is_some()
                || !carries
                || has_left(&pod)
                || retiring_by(&pod, now).is_some_and(|who| who != self.hold_key)
            {
                return Ok(None);
            }
            let until = now + HOLD_FOR.as_millis() as u64;
            let patch = serde_json::json!({"metadata": {
                "resourceVersion": pod.metadata.resource_version,
                "annotations": {self.hold_key.as_str(): until.to_string()},
            }});
            match self
                .pods
                .patch(name, &PatchParams::default(), &Patch::Merge(&patch))
                .await
            {
                Ok(_) => return Ok(Some(until)),
                Err(e) if is_status(&e, 409) => continue,
                Err(e) if is_status(&e, 404) => return Ok(None),
                Err(e) => return Err(kube_err("renewing the hold on the engine pod", e)),
            }
        }
        Err(ControlError::unavailable(format!(
            "engine pod {name} keeps changing; its hold is not renewed now"
        )))
    }

    /// Mark pod `name` retiring (module docs) unless an RPC of this or
    /// any other replica holds it: the pod as marked. The caller holds its
    /// bring-up lock.
    async fn mark_retiring(&self, name: &str) -> Result<Option<Pod>, ControlError> {
        if self.held_here(name) > 0 || self.relay_in_use(name) {
            tracing::debug!(pod = name, "engine pod in use here; not retiring it");
            return Ok(None);
        }
        let Some(pod) = self
            .pods
            .get_opt(name)
            .await
            .map_err(|e| kube_err("reading the engine pod", e))?
        else {
            return Ok(None);
        };
        if pod.metadata.deletion_timestamp.is_some() {
            return Ok(None);
        }
        let now = now_ms();
        let holds = live_holds(&pod, &self.hold_key, now);
        if !holds.is_empty() {
            tracing::info!(
                pod = name,
                ?holds,
                "engine pod held by another controller replica; not retiring it now"
            );
            return Ok(None);
        }
        if retiring_by(&pod, now).is_some_and(|who| who != self.hold_key) {
            return Ok(None);
        }
        // Not overwritten before the engine answered: the mark says a leave
        // may run.
        if annotation(&pod, ANNOTATION_RETIRING).is_some()
            && !forced(&pod)
            && !matches!(pod_phase(&pod), "Failed" | "Succeeded")
        {
            match self.standing(&pod).await {
                Standing::Serving | Standing::Left => {}
                Standing::Leaving => return Ok(None),
                Standing::Unanswered(why) => {
                    if !self.node_gone(&pod).await {
                        let what = format!("what its engine holds is not known ({why})");
                        self.keep(name, &pod, &Answer::Silent(why), &what).await;
                        return Ok(None);
                    }
                }
            }
        }
        let patch = serde_json::json!({"metadata": {
            "resourceVersion": pod.metadata.resource_version,
            "annotations": {ANNOTATION_RETIRING: format!("{} {now}", self.hold_key)},
        }});
        match self
            .pods
            .patch(name, &PatchParams::default(), &Patch::Merge(&patch))
            .await
        {
            Ok(marked) => Ok(Some(marked)),
            // Somebody wrote the pod meanwhile (a hold, most likely).
            Err(e) if is_status(&e, 409) || is_status(&e, 404) => Ok(None),
            Err(e) => Err(kube_err("marking the engine pod retiring", e)),
        }
    }

    async fn standing(&self, pod: &Pod) -> Standing {
        let relay = match self.live_relay(pod) {
            Some(relay) => relay,
            None => match self.dial_relay(pod).await {
                Ok(relay) => relay,
                Err(e) => return Standing::Unanswered(format!("cannot reach it: {}", e.message)),
            },
        };
        match relay.client.node_membership().await {
            Ok(m) if m.leave.is_some() => Standing::Leaving,
            Ok(m) if !m.enrolled => Standing::Left,
            Ok(_) => Standing::Serving,
            Err(e) if is_awaiting_unlock(&e) => Standing::Serving,
            Err(e) => Standing::Unanswered(format!("node.status: {}", e.message)),
        }
    }

    /// Lift this replica's retiring mark from `name` (best effort: a mark
    /// left behind goes stale).
    async fn unmark(&self, name: &str) {
        let patch = serde_json::json!({"metadata": {"annotations": {ANNOTATION_RETIRING: null}}});
        if let Err(e) = self
            .pods
            .patch(name, &PatchParams::default(), &Patch::Merge(&patch))
            .await
        {
            if !is_status(&e, 404) {
                tracing::info!(pod = name, error = %e, "lifting a retiring mark; it goes stale");
            }
        }
    }

    /// Whether a client of this process into `name`'s relay is alive.
    fn relay_in_use(&self, name: &str) -> bool {
        self.relays
            .lock()
            .unwrap()
            .get(name)
            .is_some_and(|r| Arc::strong_count(r) > 1)
    }

    /// The relay into `name`'s incarnation, taken out of the cache, when no
    /// RPC holds a client into it (`Err`: in use). The caller holds the
    /// bring-up lock.
    fn take_idle_relay(&self, name: &str) -> Result<Option<Arc<Relay>>, ()> {
        let mut relays = self.relays.lock().unwrap();
        if let Some(relay) = relays.get(name) {
            if Arc::strong_count(relay) > 1 {
                return Err(());
            }
        }
        Ok(relays.remove(name))
    }

    /// Wait (bounded by the ready timeout) for pod `name` to be gone.
    async fn wait_deleted(&self, name: &str) -> Result<(), ControlError> {
        let deadline = Instant::now() + self.cfg.ready_timeout;
        loop {
            match self.pods.get_opt(name).await {
                Ok(None) => return Ok(()),
                Ok(Some(_)) if Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(500)).await
                }
                Ok(Some(_)) => {
                    return Err(ControlError::unavailable(format!(
                        "engine pod {name} is still being deleted"
                    )))
                }
                Err(e) => return Err(kube_err("reading the engine pod", e)),
            }
        }
    }

    /// Renew this replica's retiring mark on `name` (a compare-and-swap):
    /// the pod as renewed, or `None` when the mark is no longer this
    /// replica's fresh one or another replica holds the pod (it took the
    /// pod over once the mark went stale: the retire must not go on).
    async fn renew_mark(&self, name: &str) -> Result<Option<Pod>, ControlError> {
        for _ in 0..4 {
            let Some(pod) = self
                .pods
                .get_opt(name)
                .await
                .map_err(|e| kube_err("reading the engine pod", e))?
            else {
                return Ok(None);
            };
            let now = now_ms();
            if pod.metadata.deletion_timestamp.is_some()
                || !own_mark_fresh(&pod, &self.hold_key, now)
                || !live_holds(&pod, &self.hold_key, now).is_empty()
            {
                return Ok(None);
            }
            let patch = serde_json::json!({"metadata": {
                "resourceVersion": pod.metadata.resource_version,
                "annotations": {ANNOTATION_RETIRING: format!("{} {now}", self.hold_key)},
            }});
            match self
                .pods
                .patch(name, &PatchParams::default(), &Patch::Merge(&patch))
                .await
            {
                Ok(renewed) => return Ok(Some(renewed)),
                Err(e) if is_status(&e, 409) => continue,
                Err(e) if is_status(&e, 404) => return Ok(None),
                Err(e) => return Err(kube_err("renewing the retiring mark", e)),
            }
        }
        Ok(None)
    }

    /// Delete pod `name` only as `fenced` (read with this replica's fresh
    /// mark and no other live hold): with that `resourceVersion` as the
    /// precondition, and on a conflict only after a re-read still shows
    /// the same (a status update, say). Whether it went.
    ///
    /// Without a confirmed leave (`left`), the verdict rests on what was
    /// read: any change keeps the pod, to be judged again.
    async fn delete_fenced(
        &self,
        name: &str,
        mut fenced: Pod,
        left: bool,
    ) -> Result<bool, ControlError> {
        for _ in 0..4 {
            let params = DeleteParams {
                preconditions: Some(Preconditions {
                    resource_version: fenced.metadata.resource_version.clone(),
                    uid: fenced.metadata.uid.clone(),
                }),
                ..Default::default()
            };
            match self.pods.delete(name, &params).await {
                Ok(_) => return Ok(true),
                Err(e) if is_status(&e, 404) => return Ok(true),
                Err(e) if is_status(&e, 409) => {
                    let Some(pod) = self
                        .pods
                        .get_opt(name)
                        .await
                        .map_err(|e| kube_err("reading the engine pod", e))?
                    else {
                        return Ok(true);
                    };
                    let now = now_ms();
                    if pod.metadata.uid != fenced.metadata.uid {
                        // Another incarnation: not the one this retire is for.
                        return Ok(true);
                    }
                    if pod.metadata.deletion_timestamp.is_some() {
                        return Ok(true);
                    }
                    if !left {
                        return Ok(false);
                    }
                    if !own_mark_fresh(&pod, &self.hold_key, now)
                        || !live_holds(&pod, &self.hold_key, now).is_empty()
                    {
                        tracing::warn!(
                            pod = name,
                            "another controller replica took the engine pod over while it was \
                             being retired; kept"
                        );
                        return Ok(false);
                    }
                    fenced = pod;
                }
                Err(e) => return Err(kube_err("deleting the engine pod", e)),
            }
        }
        Err(ControlError::unavailable(format!(
            "engine pod {name} keeps changing; not deleted now"
        )))
    }

    /// Ask the engine of `name` to leave the registry, through this
    /// process's relay into it (if any, else `pod`'s, attached for it),
    /// then delete the pod if [`judge`] allows it: whether it did (`false`:
    /// kept, or a client of this process uses the relay after all, or the
    /// mark was lost to another replica's hold; the mark is lifted). The mark
    /// is renewed just before the leave and the delete is fenced by it
    /// ([`Self::delete_fenced`]), so a replica that took the pod over once
    /// the mark went stale (a slow API server, a slow look before) never
    /// loses it under its RPC. The caller holds the bring-up lock and has
    /// marked the pod.
    async fn leave_and_delete(&self, name: &str, pod: &Pod) -> Result<bool, ControlError> {
        if !forced(pod) && self.backing_off(name, pod) {
            if !self.holds_mark(name) {
                self.unmark(name).await;
            }
            return Ok(false);
        }
        let mut unreachable = None;
        let relay = match self.take_idle_relay(name) {
            Ok(Some(relay)) => Some(relay),
            Ok(None) => match self.attach(name, pod, &Secrets::default()).await {
                Ok(relay) => {
                    drop(relay);
                    self.take_idle_relay(name).ok().flatten()
                }
                Err(e) => {
                    unreachable = Some(e);
                    None
                }
            },
            Err(()) => {
                if !self.holds_mark(name) {
                    self.unmark(name).await;
                }
                return Ok(false);
            }
        };
        let Some(fenced) = self.renew_mark(name).await? else {
            tracing::info!(
                pod = name,
                "the retiring mark is no longer this replica's (another holds the pod); not retiring it"
            );
            return Ok(false);
        };
        let answer = match (relay, unreachable) {
            (Some(relay), _) => ask_to_go(name, relay.client.as_ref()).await,
            (None, Some(e)) if is_awaiting_unlock(&e) => Answer::AwaitingUnlock,
            (None, e) => Answer::Silent(format!(
                "cannot reach it: {}",
                e.map_or_else(|| "no relay".to_string(), |e| e.message)
            )),
        };
        self.delete_if_allowed(name, fenced, answer).await
    }

    /// The second half of [`Self::leave_and_delete`].
    pub(super) async fn delete_if_allowed(
        &self,
        name: &str,
        fenced: Pod,
        answer: Answer,
    ) -> Result<bool, ControlError> {
        let node_gone = matches!(answer, Answer::Silent(_)) && self.node_gone(&fenced).await;
        match judge(&answer, &fenced, node_gone) {
            Verdict::Delete { left, lost } => {
                if let Some(lost) = lost {
                    tracing::warn!(pod = name, "deleting the engine pod: {lost}");
                    self.event(&fenced, "UnshippedLost", &format!("{name}: {lost}"))
                        .await;
                }
                self.delete_after_leave(name, fenced, left).await
            }
            Verdict::Keep(what) => {
                if !self.keep(name, &fenced, &answer, &what).await.0 {
                    self.unmark(name).await;
                }
                Ok(false)
            }
        }
    }

    /// A pod whose engine says it left and exits, with a store that holds
    /// something (an empty one is replaced by the bring-up itself): kept,
    /// with the block an operator can force.
    pub(super) async fn judge_departed(&self, name: &str) -> Result<(), ControlError> {
        let Some(pod) = self
            .pods
            .get_opt(name)
            .await
            .map_err(|e| kube_err("reading the engine pod", e))?
        else {
            return Ok(());
        };
        let Some(Some(holds)) = departed(&pod) else {
            return Ok(());
        };
        let answer = Answer::Departed(holds);
        match judge(&answer, &pod, false) {
            Verdict::Delete { lost, .. } => {
                if let Some(lost) = lost {
                    tracing::warn!(pod = name, "deleting the engine pod: {lost}");
                    self.event(&pod, "UnshippedLost", &format!("{name}: {lost}"))
                        .await;
                }
                delete_as_read(&self.pods, &pod).await
            }
            Verdict::Keep(what) => {
                let message = if self.backing_off(name, &pod) {
                    let force = block_id(&pod).map(|id| force_value(&pod, id));
                    format!(
                        "engine pod {name} is kept: {what}; to delete it: \
                         {ANNOTATION_FORCE_DELETE}={}",
                        force.unwrap_or_default()
                    )
                } else {
                    self.keep(name, &pod, &answer, &what).await.1
                };
                Err(ControlError::unavailable(message))
            }
        }
    }

    /// Whether `pod`'s node is known not to exist any more.
    async fn node_gone(&self, pod: &Pod) -> bool {
        use k8s_openapi::api::core::v1::Node;
        let Some(node) = pod.spec.as_ref().and_then(|s| s.node_name.as_deref()) else {
            return false;
        };
        let nodes: Api<Node> = Api::all(self.client.clone());
        let uid = pod.metadata.uid.clone().unwrap_or_default();
        match nodes.get_opt(node).await {
            // Gone only when it stays gone: one answer may be a slip.
            Ok(None) => {
                let now = tokio::time::Instant::now();
                let mut missing = self.node_missing.lock().unwrap();
                now - *missing.entry(uid).or_insert(now) >= RETRY_MIN
            }
            Ok(Some(_)) => {
                self.node_missing.lock().unwrap().remove(&uid);
                false
            }
            Err(e) => {
                tracing::warn!(node, error = %e, "reading a node; taking it to exist");
                false
            }
        }
    }

    fn backing_off(&self, name: &str, pod: &Pod) -> bool {
        self.blocked
            .lock()
            .unwrap()
            .get(name)
            .is_some_and(|b| b.uid == pod.metadata.uid && tokio::time::Instant::now() < b.next)
    }

    /// Whether kept pod `name`'s retiring mark is not to be lifted.
    fn holds_mark(&self, name: &str) -> bool {
        self.blocked
            .lock()
            .unwrap()
            .get(name)
            .is_some_and(|b| b.leaving || b.out)
    }

    /// Whether kept pod `name`'s engine may be leaving.
    fn leaving(&self, name: &str) -> bool {
        self.blocked
            .lock()
            .unwrap()
            .get(name)
            .is_some_and(|b| b.leaving)
    }

    /// Ask again how a leave that may be running ended: nothing else comes
    /// back to the pod before its retiring mark goes stale.
    fn follow_leave(&self, name: &str) {
        let followed = match self.blocked.lock().unwrap().get_mut(name) {
            Some(b) if b.leaving => {
                b.followed = true;
                true
            }
            _ => false,
        };
        if followed {
            self.retry_retire(name);
        }
    }

    /// Have the retry task retire `pod` now, and until it is gone.
    fn retire_soon(&self, name: &str, pod: &Pod) {
        let now = tokio::time::Instant::now();
        let mut blocked = self.blocked.lock().unwrap();
        let entry = blocked.entry(name.to_string()).or_insert(Blocked {
            uid: pod.metadata.uid.clone(),
            attempts: 0,
            next: now,
            retrying: false,
            leaving: false,
            out: false,
            followed: false,
        });
        entry.uid = pod.metadata.uid.clone();
        entry.followed = false;
        entry.next = entry.next.min(now + RETRY_MIN);
        drop(blocked);
        self.retry_retire(name);
    }

    /// Say that `pod` stays and why, and when it is asked again. Whether its
    /// engine may be leaving, so the retiring mark is not to be lifted.
    async fn keep(&self, name: &str, pod: &Pod, answer: &Answer, what: &str) -> (bool, String) {
        let (wait, leaving, said) = {
            let mut blocked = self.blocked.lock().unwrap();
            let entry = blocked.entry(name.to_string()).or_insert(Blocked {
                uid: pod.metadata.uid.clone(),
                attempts: 0,
                next: tokio::time::Instant::now(),
                retrying: false,
                leaving: false,
                out: false,
                followed: false,
            });
            if entry.uid != pod.metadata.uid {
                entry.uid = pod.metadata.uid.clone();
                entry.attempts = 0;
                entry.leaving = false;
                entry.out = false;
            }
            // An engine that stops answering may be leaving still.
            let leaving = match answer {
                Answer::Leaving(_) => true,
                Answer::Silent(_) => entry.leaving,
                _ => false,
            };
            entry.out = match answer {
                Answer::Out { .. } => true,
                Answer::Silent(_) => entry.out,
                _ => false,
            };
            // Said once while it lasts; asked often, to keep the mark.
            let said = leaving && entry.leaving;
            entry.leaving = leaving;
            let wait = if leaving {
                RETRY_MIN
            } else {
                entry.attempts = entry.attempts.saturating_add(1);
                retry_after(entry.attempts)
            };
            entry.next = tokio::time::Instant::now() + wait;
            (wait, leaving, said)
        };
        if said {
            tracing::debug!(pod = name, "engine pod still kept: {what}");
            return (leaving, what.to_string());
        }
        let namespace = &self.cfg.namespace;
        let id = block_id(pod).map_or_else(|| now_ms().to_string(), str::to_string);
        let force = force_value(pod, &id);
        let message = format!(
            "engine pod {name} is not deleted: {what}. Its state is an emptyDir, lost with the \
             pod, so it is deleted only once its engine has left the pool. It is tried again; \
             to delete it at the next look (within 5 minutes) and lose what only it holds: \
             kubectl -n {namespace} annotate --overwrite pod {name} \
             {ANNOTATION_FORCE_DELETE}={force}"
        );
        tracing::warn!(pod = name, retry_in = ?wait, "{message}");
        self.event(pod, "DeletionBlocked", &message).await;
        let mut meta = serde_json::json!({
            "annotations": {ANNOTATION_BLOCKED: format!("{id} {what}")},
        });
        if let Some(uid) = &pod.metadata.uid {
            meta["uid"] = serde_json::Value::String(uid.clone());
        }
        let patch = serde_json::json!({ "metadata": meta });
        if let Err(e) = self
            .pods
            .patch(name, &PatchParams::default(), &Patch::Merge(&patch))
            .await
        {
            tracing::warn!(pod = name, error = %e, "annotating a kept engine pod");
        }
        (self.holds_mark(name), message)
    }

    /// A warning event on engine pod `pod` (best effort).
    async fn event(&self, pod: &Pod, reason: &str, message: &str) {
        use k8s_openapi::api::core::v1::{Event, ObjectReference};
        let name = pod.metadata.name.clone().unwrap_or_default();
        let now = k8s_openapi::apimachinery::pkg::apis::meta::v1::Time(
            k8s_openapi::jiff::Timestamp::now(),
        );
        let event = Event {
            metadata: ObjectMeta {
                generate_name: Some(format!("{name}.")),
                namespace: Some(self.cfg.namespace.clone()),
                ..Default::default()
            },
            involved_object: ObjectReference {
                api_version: Some("v1".into()),
                kind: Some("Pod".into()),
                name: Some(name.clone()),
                namespace: Some(self.cfg.namespace.clone()),
                uid: pod.metadata.uid.clone(),
                ..Default::default()
            },
            reason: Some(reason.into()),
            message: Some(message.into()),
            type_: Some("Warning".into()),
            first_timestamp: Some(now.clone()),
            last_timestamp: Some(now),
            count: Some(1),
            source: Some(k8s_openapi::api::core::v1::EventSource {
                component: Some("constellation-csi-controller".into()),
                host: None,
            }),
            ..Default::default()
        };
        let events: Api<Event> = Api::namespaced(self.client.clone(), &self.cfg.namespace);
        if let Err(e) = events.create(&PostParams::default(), &event).await {
            tracing::warn!(pod = name, error = %e, "recording an event");
        }
    }

    /// A kept pod whose retry did nothing is looked at again later.
    fn postpone(&self, name: &str) {
        if let Some(b) = self.blocked.lock().unwrap().get_mut(name) {
            let now = tokio::time::Instant::now();
            if b.next <= now {
                let wait = if b.leaving {
                    RETRY_MIN
                } else {
                    retry_after(b.attempts)
                };
                b.next = now + wait;
            }
        }
    }

    /// Forget kept pod `name`: incarnation `uid` of it is gone.
    fn drop_blocked(&self, name: &str, uid: Option<&str>) {
        self.blocked.lock().unwrap().remove(name);
        if let Some(uid) = uid {
            self.node_missing.lock().unwrap().remove(uid);
        }
    }

    /// Retry a retire that kept its pod, until the pod is gone: nothing else
    /// comes back to a pod a delete started.
    fn retry_retire(&self, name: &str) {
        match self.blocked.lock().unwrap().get_mut(name) {
            Some(b) if !b.retrying => b.retrying = true,
            _ => return,
        }
        let name = name.to_string();
        let this = self.this.clone();
        tokio::spawn(async move {
            loop {
                let next = match this.upgrade() {
                    Some(t) => t.blocked.lock().unwrap().get(&name).map(|b| b.next),
                    None => None,
                };
                let Some(next) = next else {
                    return;
                };
                tokio::time::sleep_until(next).await;
                let Some(this) = this.upgrade() else {
                    return;
                };
                match this.pods.get_opt(&name).await {
                    Ok(Some(pod)) => {
                        let Some((uid, followed)) = this
                            .blocked
                            .lock()
                            .unwrap()
                            .get(&name)
                            .map(|b| (b.uid.clone(), b.followed))
                        else {
                            return;
                        };
                        // The retry is for the pod it was started for.
                        if uid != pod.metadata.uid {
                            this.drop_blocked(&name, uid.as_deref());
                            return;
                        }
                        if followed && !has_left(&pod) {
                            match this.standing(&pod).await {
                                Standing::Left => {}
                                Standing::Serving => {
                                    // Taken back: whoever asked looks again.
                                    this.blocked.lock().unwrap().remove(&name);
                                    this.unmark(&name).await;
                                    return;
                                }
                                Standing::Leaving | Standing::Unanswered(_) => {
                                    let _ = this.renew_mark(&name).await;
                                    this.postpone(&name);
                                    continue;
                                }
                            }
                        }
                        if let Err(e) = this.retire_once(&name).await {
                            tracing::info!(pod = %name, error = %e.message,
                                "retrying to retire a kept engine pod");
                        }
                    }
                    Ok(None) => {
                        let uid = this
                            .blocked
                            .lock()
                            .unwrap()
                            .get(&name)
                            .and_then(|b| b.uid.clone());
                        this.drop_blocked(&name, uid.as_deref());
                        return;
                    }
                    Err(e) => tracing::info!(pod = %name, error = %e, "reading a kept engine pod"),
                }
                // In use, or not read: ask again later.
                this.postpone(&name);
            }
        });
    }

    /// [`Self::delete_fenced`] once the engine left the registry (`left`)
    /// or not. A pod that stays although its engine left is marked
    /// [`ANNOTATION_LEFT`] (module docs): the next hold or bring-up of any
    /// replica replaces it.
    pub(super) async fn delete_after_leave(
        &self,
        name: &str,
        fenced: Pod,
        left: bool,
    ) -> Result<bool, ControlError> {
        let uid = fenced.metadata.uid.clone();
        let pod = fenced.clone();
        let deleted = self.delete_fenced(name, fenced, left).await;
        if matches!(deleted, Ok(true)) {
            self.drop_blocked(name, uid.as_deref());
        } else if left {
            // Its engine is out: it must go, and be tried until it has.
            self.mark_left(name, uid).await;
            self.retire_soon(name, &pod);
        }
        deleted
    }

    /// Mark incarnation `uid` of pod `name` [`ANNOTATION_LEFT`], whoever
    /// holds it (no resourceVersion: the mark must land). Best effort,
    /// logged: an unmarked left pod serves until it is retired again.
    async fn mark_left(&self, name: &str, uid: Option<String>) {
        let mut meta = serde_json::json!({
            "annotations": {ANNOTATION_LEFT: format!("{} {}", self.hold_key, now_ms())},
        });
        // The uid fences it: a merge patch naming another uid conflicts.
        if let Some(uid) = uid {
            meta["uid"] = serde_json::Value::String(uid);
        }
        let patch = serde_json::json!({ "metadata": meta });
        match self
            .pods
            .patch(name, &PatchParams::default(), &Patch::Merge(&patch))
            .await
        {
            Ok(_) => tracing::warn!(
                pod = name,
                "the engine pod's engine left the registry but the pod could not be deleted; \
                 marked left, so the next request replaces it"
            ),
            // Gone, or another incarnation by now (a uid is immutable).
            Err(e) if is_status(&e, 404) || is_status(&e, 409) || is_status(&e, 422) => {}
            Err(e) => tracing::error!(pod = name, error = %e,
                "marking an engine pod whose engine left the registry; it serves on until it is \
                 retired again"),
        }
    }

    /// [`Engines::retire`]: stop pod `name`, which a delete started only
    /// for itself, unless an RPC of any replica uses it. A pod that has to
    /// stay is tried again with back-off.
    pub(super) async fn retire_started(&self, name: &str) -> Result<(), ControlError> {
        let done = self.retire_once(name).await;
        self.retry_retire(name);
        done
    }

    async fn retire_once(&self, name: &str) -> Result<(), ControlError> {
        let lock = self.bringup_lock(name);
        let _guard = lock.lock().await;
        if let Some(pod) = self
            .pods
            .get_opt(name)
            .await
            .map_err(|e| kube_err("reading the engine pod", e))?
        {
            if has_left(&pod) {
                return delete_left(&self.pods, name, &pod).await;
            }
        }
        let Some(pod) = self.mark_retiring(name).await? else {
            tracing::debug!(pod = %name, "engine pod in use; not retiring it");
            return Ok(());
        };
        if self.leave_and_delete(name, &pod).await? {
            tracing::info!(pod = %name, "stopped the engine pod a delete started");
        } else if let Some(b) = self.blocked.lock().unwrap().get_mut(name) {
            b.followed = false;
        }
        Ok(())
    }

    /// Whether a PersistentVolume of this driver names filesystem
    /// `fs_uuid` as a pool volume.
    async fn pool_named_by_pv(&self, fs_uuid: &str) -> Result<bool, ControlError> {
        Ok(self
            .records_from_pvs()
            .await?
            .values()
            .any(|r| r.fs_uuid == fs_uuid))
    }

    // ---- pool records ----

    fn configmaps(&self) -> Api<ConfigMap> {
        Api::namespaced(self.client.clone(), &self.cfg.namespace)
    }

    /// The recorded pools, by pod name.
    pub async fn recorded_pools(&self) -> Result<BTreeMap<String, PoolRecord>, ControlError> {
        let cm = self
            .configmaps()
            .get_opt(POOLS_CONFIGMAP)
            .await
            .map_err(|e| kube_err("reading the pool records", e))?;
        Ok(parse_records(
            &cm.and_then(|cm| cm.data).unwrap_or_default(),
        ))
    }

    /// Record (or, `None`, forget) pod `pod`'s pool: one merge patch of
    /// its own key, so replicas recording different pools never conflict.
    async fn write_record(&self, pod: &str, rec: Option<&PoolRecord>) -> Result<(), ControlError> {
        let value = match rec {
            Some(rec) => serde_json::Value::String(
                serde_json::to_string(rec).map_err(|e| ControlError::failed(e.to_string()))?,
            ),
            None => serde_json::Value::Null,
        };
        let patch = serde_json::json!({"data": {pod: value}});
        let api = self.configmaps();
        for _ in 0..3 {
            match api
                .patch(
                    POOLS_CONFIGMAP,
                    &PatchParams::default(),
                    &Patch::Merge(&patch),
                )
                .await
            {
                Ok(_) => break,
                Err(e) if is_status(&e, 404) && rec.is_none() => break,
                Err(e) if is_status(&e, 404) => {
                    let cm = ConfigMap {
                        metadata: ObjectMeta {
                            name: Some(POOLS_CONFIGMAP.into()),
                            ..Default::default()
                        },
                        ..Default::default()
                    };
                    match api.create(&PostParams::default(), &cm).await {
                        Ok(_) => {}
                        Err(e) if is_status(&e, 409) => {}
                        Err(e) => return Err(kube_err("creating the pool records", e)),
                    }
                }
                Err(e) => return Err(kube_err("writing a pool record", e)),
            }
        }
        Ok(())
    }

    /// The record of PV `pv` (`Ok(None)`: not a pool volume of this
    /// driver), its StorageClass read (through `classes`, a per-call cache)
    /// only when the PV itself lacks what the record needs. A pool volume
    /// that yields no record is logged: its pool's trash cannot be found
    /// once its pod is gone.
    async fn record_of_pv(
        &self,
        pv: &PersistentVolume,
        classes: &mut HashMap<String, Option<StorageClass>>,
    ) -> Result<Option<(String, PoolRecord)>, ControlError> {
        if pool_volume_of(pv).is_none() {
            return Ok(None);
        }
        let csi = pv.spec.as_ref().and_then(|s| s.csi.as_ref());
        // What `PoolRecord::from_pv` takes from them: a PV carrying only
        // its shard there needs its class.
        let has_attributes = csi
            .and_then(|c| c.volume_attributes.as_ref())
            .is_some_and(|a| !own_parameters(a).is_empty());
        let has_secret = pv.metadata.annotations.as_ref().is_some_and(|a| {
            a.contains_key(ANNOTATION_DELETION_SECRET_NAME)
                && a.contains_key(ANNOTATION_DELETION_SECRET_NAMESPACE)
        });
        let class_name = pv
            .spec
            .as_ref()
            .and_then(|s| s.storage_class_name.clone())
            .filter(|n| !n.is_empty());
        let mut class = None;
        if !(has_attributes && has_secret) {
            if let Some(class_name) = &class_name {
                if !classes.contains_key(class_name) {
                    let api: Api<StorageClass> = Api::all(self.client.clone());
                    let read = api
                        .get_opt(class_name)
                        .await
                        .map_err(|e| kube_err(&format!("reading StorageClass {class_name}"), e))?;
                    classes.insert(class_name.clone(), read);
                }
                class = classes.get(class_name).cloned().flatten();
            }
        }
        let pv_name = pv.metadata.name.as_deref().unwrap_or("");
        match PoolRecord::from_pv(pv, class.as_ref()) {
            Ok(rec) => {
                if rec.secret.is_none() && !has_secret && class.is_none() {
                    tracing::warn!(pv = pv_name, class = ?class_name,
                        "a pool volume names no deletion secret and its StorageClass is gone: \
                         its pool is recorded without credentials");
                }
                let (_, pod) = rec.pool().map_err(ControlError::failed)?;
                Ok(Some((pod, rec)))
            }
            Err(why) => {
                tracing::warn!(pv = pv_name, class = ?class_name, why,
                    "a pool volume of this driver yields no pool record: its pool's trash \
                     is not purged once its engine pod is gone");
                Ok(None)
            }
        }
    }

    /// The pools this driver's PersistentVolumes name, by pod name: one
    /// record per pool, from the first PV of it that yields one.
    async fn records_from_pvs(&self) -> Result<BTreeMap<String, PoolRecord>, ControlError> {
        let pvs: Api<PersistentVolume> = Api::all(self.client.clone());
        let mut classes = HashMap::new();
        let mut seen: HashSet<String> = HashSet::new();
        let mut out = BTreeMap::new();
        let mut params = ListParams::default().limit(500);
        loop {
            let page = pvs
                .list(&params)
                .await
                .map_err(|e| kube_err("listing PersistentVolumes", e))?;
            for pv in &page.items {
                let Some((fs_uuid, _)) = pool_volume_of(pv) else {
                    continue;
                };
                if seen.contains(&fs_uuid) {
                    continue;
                }
                if let Some((pod, rec)) = self.record_of_pv(pv, &mut classes).await? {
                    seen.insert(fs_uuid);
                    out.insert(pod, rec);
                }
            }
            match page.metadata.continue_ {
                Some(token) if !token.is_empty() => params = params.continue_token(&token),
                _ => return Ok(out),
            }
        }
    }

    /// [`Engines::record_trash`]: record the pool of filesystem `fs_uuid`
    /// from the PV of volume `volume_id` (else from any PV naming the
    /// pool). Always written: another replica may have forgotten the
    /// record since (a reap), and one merge patch is idempotent.
    pub(super) async fn record_pool_of(
        &self,
        fs_uuid: &str,
        volume_id: &str,
    ) -> Result<(), ControlError> {
        let mut classes = HashMap::new();
        let mut found = None;
        // The PV of the volume being deleted: still there (external-
        // provisioner removes it only once the delete succeeded), and one
        // read instead of a list of every PV.
        if let Ok(VolumeId::Pool { name, .. }) = VolumeId::parse(volume_id) {
            let pvs: Api<PersistentVolume> = Api::all(self.client.clone());
            let pv = pvs
                .get_opt(&name)
                .await
                .map_err(|e| kube_err("reading the PersistentVolume", e))?;
            if let Some(pv) = pv.filter(|pv| {
                pv.spec
                    .as_ref()
                    .and_then(|s| s.csi.as_ref())
                    .is_some_and(|c| c.volume_handle == volume_id)
            }) {
                found = self.record_of_pv(&pv, &mut classes).await?;
            }
        }
        if found.is_none() {
            found = self
                .records_from_pvs()
                .await?
                .into_iter()
                .find(|(_, r)| r.fs_uuid == fs_uuid);
        }
        let Some((pod, rec)) = found else {
            tracing::warn!(
                fs_uuid,
                volume_id,
                "no PersistentVolume yields a record of this pool; trashing without one"
            );
            return Ok(());
        };
        self.write_record(&pod, Some(&rec)).await
    }

    /// Pod `name` of recorded pool `rec`, brought up when it is not (from
    /// the record), held and attached for the purge worker's calls.
    ///
    /// Credentials only for a pod this replica starts: it unlocks it (from
    /// the credentials this process knows, else the class's provisioner
    /// secret) and follows its Secret's rotations, as the replica whose
    /// request starts a pod does. A pod that runs already is another
    /// replica's or an earlier pass's: it is attached without any, and
    /// unlocked only while it still waits for them. A second unlock or a
    /// second rotation push from this replica would be one more credential
    /// generation for nothing — or, with a Secret read here racing a
    /// rotation, the old key pair put back.
    async fn bring_up_recorded(
        &self,
        name: &str,
        rec: &PoolRecord,
    ) -> Result<PoolClient, ControlError> {
        let (pool, pod) = rec.pool().map_err(ControlError::unavailable)?;
        if pod != name {
            return Err(ControlError::unavailable(format!(
                "the pool recorded under {name} is now {pod}'s (its class changed)"
            )));
        }
        let spec = engine_pod(&pool, &self.cfg, self.owner.as_ref());
        self.specs
            .lock()
            .unwrap()
            .entry(name.to_string())
            .or_insert_with(|| spec.clone());
        let lock = self.bringup_lock(name);
        let _guard = lock.lock().await;
        let running = self
            .pods
            .get_opt(name)
            .await
            .map_err(|e| kube_err("reading the engine pod", e))?
            .is_some_and(|p| p.metadata.deletion_timestamp.is_none());
        if !running {
            self.watch_rotations(name, &pool);
            let mut creds = self.known_secrets(name).await.is_some();
            if !creds && awaits_unlock(&spec) {
                if let Some((namespace, secret)) = &rec.secret {
                    if let Some(data) = self.read_secret(namespace, secret, &rec.fs_uuid).await {
                        self.remember(name, &data);
                        creds = unlock_params("", &data).is_some();
                    }
                }
            }
            // A pod that would only wait for credentials nobody here has
            // (its class's secret gone or unreadable) is not started: it
            // could neither be purged through nor reaped.
            if awaits_unlock(&spec) && !creds {
                return Err(ControlError::unavailable(format!(
                    "not starting {name}: it needs its credentials and the controller has none \
                     (the class's provisioner secret {:?} is gone or not readable)",
                    rec.secret
                )));
            }
        }
        let pod = self.ensure_ready(name, Some(&spec)).await?;
        let Held::Yes(hold) = self.hold(name, &pod).await? else {
            return Err(retiring_error(name));
        };
        let relay = if running && awaits_unlock(&pod) && self.live_relay(&pod).is_none() {
            self.attach_running(name, &pod).await?
        } else {
            // No secrets of its own: a fresh incarnation is unlocked from
            // the known ones, a running one keeps what it has.
            self.attach(name, &pod, &Secrets::default()).await?
        };
        Ok(PoolClient {
            relay,
            _hold: Some(hold),
        })
    }

    /// Running, ready pod `name` with no record, held and attached for the
    /// purge worker's calls (`None`: not up).
    async fn open_running(&self, name: &str) -> Result<Option<PoolClient>, ControlError> {
        let lock = self.bringup_lock(name);
        let _guard = lock.lock().await;
        let pod = match self.pods.get_opt(name).await {
            Ok(Some(pod)) if pod_ready(&pod) && pod.metadata.deletion_timestamp.is_none() => pod,
            Ok(_) => return Ok(None),
            Err(e) => return Err(kube_err("reading the engine pod", e)),
        };
        let Held::Yes(hold) = self.hold(name, &pod).await? else {
            return Ok(None);
        };
        let relay = if awaits_unlock(&pod) && self.live_relay(&pod).is_none() {
            self.attach_running(name, &pod).await?
        } else {
            self.attach(name, &pod, &Secrets::default()).await?
        };
        Ok(Some(PoolClient {
            relay,
            _hold: Some(hold),
        }))
    }

    /// One pool of a purge pass ([`PurgeBackend::pools`]): recorded pools
    /// brought up, unrecorded running ones attached (`None`: skip it).
    async fn open_pool(
        &self,
        name: &str,
        rec: Option<&PoolRecord>,
        up: bool,
    ) -> Result<Option<PoolClient>, ControlError> {
        let Some(rec) = rec else {
            return self.open_running(name).await;
        };
        // Starting it anew: only while it is still on record (a reap
        // elsewhere, or an uninstall's teardown, may have dropped it since
        // this pass read the records).
        if !up {
            let now = self.recorded_pools().await?;
            if now.get(name) != Some(rec) {
                return Ok(None);
            }
        }
        self.bring_up_recorded(name, rec).await.map(Some)
    }

    /// Recorded pool `name` failed to come up this pass, the PVs this
    /// pass listed saying `this_pass` about it: once [`give_up`] says so,
    /// its record (and its pod, unless held) goes — its trash, if any,
    /// stays in the bucket, logged.
    async fn note_bringup_failure(
        &self,
        name: &str,
        rec: &PoolRecord,
        this_pass: PvWord,
        why: &str,
    ) {
        let (passes, failing_for) = count_bringup_failure(
            &mut self.bringup_failures.lock().unwrap(),
            name,
            Instant::now(),
            this_pass,
        );
        if give_up(passes, failing_for, this_pass, None) != GiveUp::Recheck {
            return;
        }
        // A PV naming it since (a new volume in that pool) keeps it.
        let recheck = match self.pool_named_by_pv(&rec.fs_uuid).await {
            Ok(false) => PvWord::Unnamed,
            Ok(true) => {
                self.bringup_failures.lock().unwrap().remove(name);
                PvWord::Named
            }
            Err(e) => {
                tracing::info!(pod = name, error = %e.message, "not dropping a pool record now");
                PvWord::Unknown
            }
        };
        if give_up(passes, failing_for, this_pass, Some(recheck)) != GiveUp::Drop {
            return;
        }
        let lock = self.bringup_lock(name);
        let guard = lock.lock().await;
        let exists = match self.pods.get_opt(name).await {
            Ok(pod) => pod.is_some(),
            Err(e) => {
                tracing::info!(pod = name, error = %e, "not dropping a pool record now");
                return;
            }
        };
        if exists {
            let marked = match self.mark_retiring(name).await {
                Ok(Some(marked)) => marked,
                Ok(None) => return,
                Err(e) => {
                    tracing::info!(pod = name, error = %e.message, "not dropping a pool record now");
                    return;
                }
            };
            match self.leave_and_delete(name, &marked).await {
                Ok(true) => {}
                Ok(false) => return self.follow_leave(name),
                Err(e) => {
                    tracing::info!(pod = name, error = %e.message, "not dropping a pool record now");
                    return;
                }
            }
        }
        drop(guard);
        match self.write_record(name, None).await {
            Ok(()) => {
                self.bringup_failures.lock().unwrap().remove(name);
                tracing::warn!(pod = name, fs_uuid = %rec.fs_uuid, bucket = ?rec.parameters.get("bucket"),
                    prefix = ?rec.parameters.get("prefix"), why,
                    "dropped the record of a pool no PersistentVolume names and whose engine pod \
                     has not come up for a long time; any trash it still has stays in the bucket")
            }
            Err(e) => tracing::warn!(pod = name, error = %e.message, "dropping a pool record"),
        }
    }

    /// Attach to running pod `name` without unlocking it, unless it still
    /// waits for its credentials ([`Self::bring_up_recorded`]). The caller
    /// holds its bring-up lock.
    async fn attach_running(&self, name: &str, pod: &Pod) -> Result<Arc<Relay>, ControlError> {
        let relay = self.dial_relay(pod).await?;
        match relay.client.fs_list().await {
            Ok(_) => {
                self.learn_uuid(pod, &relay).await?;
                Ok(relay)
            }
            Err(e) if is_awaiting_unlock(&e) => {
                // Waiting indeed: the first unlock of this incarnation.
                self.relays.lock().unwrap().remove(name);
                drop(relay);
                self.attach(name, pod, &Secrets::default()).await
            }
            Err(e) => {
                self.relays.lock().unwrap().remove(name);
                Err(e)
            }
        }
    }
}

/// The wait before a watch that ended or failed is started again.
const WATCH_AGAIN: Duration = Duration::from_secs(5);

impl EnginePodManager {
    /// Watch the controller-owned pods for the end of their engines, for as
    /// long as the manager lives. An eviction or a plain delete leaves nothing
    /// to read later: the pod object goes as soon as the kubelet has said that
    /// its containers stopped. What is missed here (this replica was not
    /// running) is only reported by the sweep, never taken for an end.
    pub fn watch_ends(self: &Arc<Self>) {
        let this = Arc::downgrade(self);
        tokio::spawn(async move {
            let mut seen = None;
            while let Some(manager) = this.upgrade() {
                if let Err(e) = manager.follow_pods(&mut seen).await {
                    tracing::warn!(error = %e, "watching the controller-owned engine pods");
                }
                drop(manager);
                tokio::time::sleep(WATCH_AGAIN).await;
            }
        });
    }

    /// Watch the controller-owned pods until the server ends the watch. `seen`:
    /// the resource version up to which every change was looked at. The next
    /// watch goes on from there, so nothing is missed in between; without one,
    /// or when the server does not keep it any more, the pods are listed.
    async fn follow_pods(&self, seen: &mut Option<String>) -> Result<(), kube::Error> {
        use kube::api::{WatchEvent, WatchParams};
        let selector = format!("{LABEL_COMPONENT}=engine,{LABEL_OWNER}=controller");
        let from = match seen.take() {
            Some(from) => from,
            None => {
                let params = ListParams::default().labels(&selector);
                let now = self.pods.list(&params).await?;
                now.items.iter().for_each(|pod| self.note_end(pod));
                now.metadata.resource_version.unwrap_or_default()
            }
        };
        let params = WatchParams::default().labels(&selector);
        *seen = Some(from.clone());
        let mut events = std::pin::pin!(self.pods.watch(&params, &from).await?);
        let mut unread = None;
        while let Some(event) = events.next().await {
            // (An answer that is an error comes as an event, too.)
            let event = match event {
                Ok(WatchEvent::Error(e)) => Err(kube::Error::Api(e)),
                other => other,
            };
            let event = match event {
                Ok(event) => event,
                // An error answer in plain text, of a server under load, or
                // one event that does not read. (kube takes any JSON object
                // that is no event for a status, one without a code.) A list
                // would miss every pod that has gone since `seen`.
                Err(e) if is_status(&e, 0) || matches!(e, kube::Error::SerdeError(_)) => {
                    unread.get_or_insert(e);
                    continue;
                }
                Err(e) => {
                    if is_status(&e, 410) {
                        *seen = None;
                    }
                    return Err(e);
                }
            };
            let version = match event {
                WatchEvent::Added(pod) | WatchEvent::Modified(pod) | WatchEvent::Deleted(pod) => {
                    self.note_end(&pod);
                    pod.metadata.resource_version
                }
                WatchEvent::Bookmark(mark) => Some(mark.metadata.resource_version),
                WatchEvent::Error(_) => None,
            };
            if version.is_some() {
                *seen = version;
            }
        }
        unread.map_or(Ok(()), Err)
    }

    /// Remember the engine of `pod` if it ended.
    fn note_end(&self, pod: &Pod) {
        let engine = annotation(pod, ANNOTATION_ENGINE_NODE);
        let (Some(name), Some(engine)) = (&pod.metadata.name, engine) else {
            return;
        };
        if engine_ended(pod) {
            let mut seen = self.ended_seen.lock().unwrap();
            add_ended(seen.entry(name.clone()).or_default(), engine);
        }
    }
}

#[async_trait]
impl PurgeBackend for EnginePodManager {
    async fn pools(&self, skip: &HashSet<String>) -> Result<Vec<PurgePool>, ControlError> {
        let mut records = self.recorded_pools().await?;
        let mut named_by_pvs: Option<BTreeSet<String>> = None;
        match self.records_from_pvs().await {
            Ok(from_pvs) => {
                let named: BTreeSet<String> = from_pvs.keys().cloned().collect();
                // A pool named again starts its failures over.
                self.bringup_failures
                    .lock()
                    .unwrap()
                    .retain(|pod, _| !named.contains(pod));
                named_by_pvs = Some(named);
                for (pod, rec) in from_pvs {
                    if records.get(&pod) != Some(&rec) {
                        if let Err(e) = self.write_record(&pod, Some(&rec)).await {
                            tracing::warn!(pod, error = %e.message, "recording a pool");
                        }
                    }
                    records.insert(pod, rec);
                }
            }
            Err(e) => tracing::warn!(error = %e.message,
                "listing the pools PersistentVolumes name; this pass covers the recorded ones"),
        }
        let selector = format!("{LABEL_COMPONENT}=engine,{LABEL_OWNER}=controller");
        let up: BTreeSet<String> = self
            .pods
            .list(&ListParams::default().labels(&selector))
            .await
            .map_err(|e| kube_err("listing engine pods", e))?
            .items
            .into_iter()
            .filter(|p| p.metadata.deletion_timestamp.is_none())
            .filter_map(|p| p.metadata.name)
            .collect();
        let names: BTreeSet<String> = records.keys().cloned().chain(up.iter().cloned()).collect();
        let candidates: Vec<(String, String)> = names
            .into_iter()
            .filter(|name| !skip.contains(name))
            .filter_map(|name| {
                let unit = name
                    .strip_prefix("constellation-engine-")
                    .and_then(|n| n.strip_suffix("-controller"))?
                    .to_string();
                Some((name, unit))
            })
            .collect();
        // Concurrently: a pool that cannot come up waits out the ready
        // timeout alongside the others, not ahead of them (the pass still
        // ends only once it gave up: one ready timeout, not one per pool).
        let opened: Vec<_> = futures::stream::iter(candidates)
            .map(|(name, unit)| {
                let rec = records.get(&name);
                let up = up.contains(&name);
                async move {
                    let opened = self.open_pool(&name, rec, up).await;
                    (name, unit, opened)
                }
            })
            .buffer_unordered(BRINGUP_CONCURRENCY)
            .collect()
            .await;
        let mut pools = Vec::new();
        for (name, unit, opened) in opened {
            match opened {
                Ok(Some(client)) => {
                    self.bringup_failures.lock().unwrap().remove(&name);
                    pools.push(PurgePool {
                        uid: client.relay.uid.clone(),
                        pod: name,
                        unit,
                        client: Arc::new(client),
                    })
                }
                Ok(None) => {}
                Err(e) => {
                    tracing::info!(pod = %name, error = %e.message,
                        "not purging through this engine pod now");
                    // Only a record nothing else vouches for is ever given
                    // up on: a PV naming the pool keeps it, and so does a
                    // pass that could not list the PVs ([`give_up`]).
                    if let Some(rec) = records.get(&name) {
                        let this_pass = match &named_by_pvs {
                            None => PvWord::Unknown,
                            Some(named) if named.contains(&name) => PvWord::Named,
                            Some(_) => PvWord::Unnamed,
                        };
                        self.note_bringup_failure(&name, rec, this_pass, &e.message)
                            .await;
                    }
                }
            }
        }
        Ok(pools)
    }

    async fn node_names(&self) -> Result<HashSet<String>, ControlError> {
        use k8s_openapi::api::core::v1::Node;
        let nodes: Api<Node> = Api::all(self.client.clone());
        Ok(nodes
            .list(&ListParams::default())
            .await
            .map_err(|e| kube_err("listing nodes", e))?
            .items
            .into_iter()
            .filter_map(|n| n.metadata.name)
            .collect())
    }

    async fn ended_engines(&self, pool: &PurgePool) -> Result<HashSet<u64>, ControlError> {
        // The pod first, then its engine, then a compare-and-swap: a worker
        // that lost its lease meanwhile writes nothing over a newer answer.
        let pod = self
            .pods
            .get_opt(&pool.pod)
            .await
            .map_err(|e| kube_err("reading the engine pod", e))?
            .filter(|p| p.metadata.uid.as_deref() == Some(&pool.uid));
        let fs_uuid = pod
            .as_ref()
            .and_then(|p| p.metadata.labels.as_ref()?.get(LABEL_FS_UUID));
        let (Some(pod), Some(fs_uuid)) = (&pod, fs_uuid) else {
            return Ok(HashSet::new());
        };
        let now = format!("{fs_uuid}/{}", pool.client.node_id().await?);
        let was = annotation(pod, ANNOTATION_ENGINE_NODE);
        let mut list = ended(pod);
        let seen = self.ended_seen.lock().unwrap().get(&pool.pod).cloned();
        // Another engine in the same pod: the kubelet starts a container
        // again only once the one before has ended.
        for engine in seen.iter().flatten().map(String::as_str).chain(was) {
            if engine != now {
                add_ended(&mut list, engine);
            }
        }
        if was != Some(now.as_str()) || list != ended(pod) {
            let patch = serde_json::json!({ "metadata": {
                "uid": pod.metadata.uid,
                "resourceVersion": pod.metadata.resource_version,
                "annotations": {
                    ANNOTATION_ENGINE_NODE: now,
                    ANNOTATION_ENDED: (!list.is_empty()).then(|| list.join(",")),
                },
            }});
            self.pods
                .patch(&pool.pod, &PatchParams::default(), &Patch::Merge(&patch))
                .await
                .map_err(|e| kube_err("annotating the engine pod", e))?;
        }
        // (A pool made anew under the same name counts its nodes anew.)
        let ids = list.iter().filter_map(|e| e.rsplit_once('/'));
        Ok(ids
            .filter(|(uuid, _)| uuid == fs_uuid)
            .filter_map(|(_, id)| id.parse().ok())
            .collect())
    }

    async fn report_unvouched(
        &self,
        name: &str,
        records: &[(u64, String)],
    ) -> Result<(), ControlError> {
        let Some(pod) = self
            .pods
            .get_opt(name)
            .await
            .map_err(|e| kube_err("reading the engine pod", e))?
        else {
            return Ok(());
        };
        let listed = |some: &[(u64, String)]| {
            let each: Vec<String> = some
                .iter()
                .map(|(id, host)| format!("{id} {host}"))
                .collect();
            each.join(", ")
        };
        let value = (!records.is_empty()).then(|| listed(records));
        if annotation(&pod, ANNOTATION_UNVOUCHED) == value.as_deref() {
            return Ok(());
        }
        let mut meta = serde_json::json!({ "annotations": {ANNOTATION_UNVOUCHED: value} });
        if let Some(uid) = &pod.metadata.uid {
            meta["uid"] = serde_json::Value::String(uid.clone());
        }
        self.pods
            .patch(
                name,
                &PatchParams::default(),
                &Patch::Merge(&serde_json::json!({ "metadata": meta })),
            )
            .await
            .map_err(|e| kube_err("annotating the engine pod", e))?;
        if records.is_empty() {
            return Ok(());
        }
        // (An event's message holds 1024 bytes; the annotation has them all.)
        let shown = &records[..records.len().min(8)];
        let message = format!(
            "{} engine(s) of this pool are not connected, and nothing here confirms that they \
             ended: {}{}. Each may still run, hold changes that are not in the bucket, or serve \
             another cluster, so none is retired. While it is listed, a single live node does not \
             count as alone. Start it again with its state directory. Only if its disk is lost: read \
             docs/how-to-guides/operations/stuck-changes.md, then constellation leave <target> \
             --node-id <id>; this gives up the changes that only it holds",
            records.len(),
            listed(shown),
            if shown.len() < records.len() {
                ", ..."
            } else {
                ""
            },
        );
        tracing::warn!(pod = name, nodes = records.len(), "{message}");
        self.event(&pod, "UnvouchedNodes", &message).await;
        Ok(())
    }

    async fn reap(&self, name: &str) -> Result<bool, ControlError> {
        let lock = self.bringup_lock(name);
        let _guard = lock.lock().await;
        // Its retry task has it; the engine is not asked about its pool.
        if self.leaving(name) {
            return Ok(false);
        }
        let Some(marked) = self.mark_retiring(name).await? else {
            return Ok(false);
        };
        // Marked: no RPC of any replica can start using it now. Still
        // empty? A PV of it, or anything under /volumes or /.trash, keeps it.
        let still_empty = async {
            // (Attached first: it puts the uuid on a pod that has none yet.)
            let relay = self.attach(name, &marked, &Secrets::default()).await?;
            let uuid = self
                .by_uuid
                .lock()
                .unwrap()
                .iter()
                .find_map(|(uuid, pod)| (pod == name).then(|| uuid.clone()));
            if let Some(uuid) = uuid {
                if self.pool_named_by_pv(&uuid).await? {
                    return Ok(false);
                }
            }
            for dir in [
                replicix_csi_common::volume_id::VOLUMES_DIR,
                replicix_csi_common::volume_id::TRASH_DIR,
            ] {
                match relay.client.browse_readdir(dir).await {
                    Ok(listing) if listing.entries.is_empty() => {}
                    Err(e) if crate::purge::not_found(&e) => {}
                    Ok(_) => return Ok(false),
                    Err(e) => return Err(e),
                }
            }
            Ok::<bool, ControlError>(true)
        }
        .await;
        match still_empty {
            Ok(true) => {}
            Ok(false) => {
                self.unmark(name).await;
                return Ok(false);
            }
            Err(e) => {
                self.unmark(name).await;
                return Err(e);
            }
        }
        if !self.leave_and_delete(name, &marked).await? {
            self.follow_leave(name);
            return Ok(false);
        }
        if let Err(e) = self.write_record(name, None).await {
            tracing::warn!(pod = name, error = %e.message,
                "forgetting the reaped pool's record; the next pass brings its pod back and reaps it again");
        }
        Ok(true)
    }

    async fn roll_if_drifted(&self, name: &str) -> Result<bool, ControlError> {
        let lock = self.bringup_lock(name);
        let _guard = lock.lock().await;
        let Some(pod) = self
            .pods
            .get_opt(name)
            .await
            .map_err(|e| kube_err("reading the engine pod", e))?
        else {
            return Ok(false);
        };
        if pod.metadata.deletion_timestamp.is_some() || !drifted_from(&pod, &self.cfg) {
            return Ok(false);
        }
        let Some(marked) = self.mark_retiring(name).await? else {
            return Ok(false);
        };
        let replacement = controller_replacement(&marked, &self.cfg);
        tracing::info!(pod = name, image = %self.cfg.image,
            "replacing a controller-owned engine pod whose settings drifted");
        if !self.leave_and_delete(name, &marked).await? {
            self.follow_leave(name);
            return Ok(false);
        }
        self.wait_deleted(name).await?;
        self.specs
            .lock()
            .unwrap()
            .insert(name.to_string(), replacement.clone());
        let pod = self.ensure_ready(name, Some(&replacement)).await?;
        // Unlocked from what this process holds for it, if anything; else
        // the next request that carries the class's secret does it.
        if let Err(e) = self.attach(name, &pod, &Secrets::default()).await {
            tracing::info!(pod = name, error = %e.message,
                "the replacement waits for a request to unlock it");
        }
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pod_with(annotations: &[(&str, String)]) -> Pod {
        Pod {
            metadata: ObjectMeta {
                annotations: Some(
                    annotations
                        .iter()
                        .map(|(k, v)| (k.to_string(), v.clone()))
                        .collect(),
                ),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    #[test]
    fn hold_keys_are_valid_annotation_names_per_replica() {
        let a = hold_key("constellation-csi-controller-7d9f-abcde");
        let b = hold_key("constellation-csi-controller-7d9f-fghij");
        assert_ne!(a, b);
        assert_eq!(a, hold_key("constellation-csi-controller-7d9f-abcde"));
        let name = a.split_once('/').unwrap().1;
        assert!(name.len() <= 63);
        assert!(name.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'-'));
    }

    #[test]
    fn only_other_replicas_live_holds_count() {
        let (me, other, third) = (hold_key("me"), hold_key("other"), hold_key("third"));
        let now = 1_000_000_000u64;
        let skew = HOLD_SKEW.as_millis() as u64;
        let pod = pod_with(&[
            (me.as_str(), (now + 60_000).to_string()),
            (other.as_str(), (now + 1).to_string()),
            // Expired, but within the skew allowance: still live.
            (third.as_str(), (now - skew + 1).to_string()),
            ("constellation.replicix.com/engine-config", "x".into()),
        ]);
        let mut live = live_holds(&pod, &me, now);
        live.sort();
        let mut want = vec![other.clone(), third.clone()];
        want.sort();
        assert_eq!(live, want);
        // Past the skew: gone.
        assert_eq!(live_holds(&pod, &me, now + skew + 2), Vec::<String>::new());
        // Unreadable: live (never retire on a value we cannot read).
        let pod = pod_with(&[(other.as_str(), "soon".into())]);
        assert_eq!(live_holds(&pod, &me, now), vec![other]);
    }

    #[test]
    fn a_retiring_mark_goes_stale() {
        let now = 1_000_000_000u64;
        let pod = pod_with(&[(ANNOTATION_RETIRING, format!("{} {now}", hold_key("a")))]);
        let (ttl, skew) = (
            RETIRING_TTL.as_millis() as u64,
            HOLD_SKEW.as_millis() as u64,
        );
        assert_eq!(retiring_by(&pod, now + 1), Some(hold_key("a")));
        // Others honour it for the skew allowance past its TTL; its own
        // replica trusts it only within the TTL by its own clock.
        assert_eq!(retiring_by(&pod, now + ttl), Some(hold_key("a")));
        assert_eq!(retiring_by(&pod, now + ttl + skew), None);
        assert!(own_mark_fresh(&pod, &hold_key("a"), now + ttl - 1));
        assert!(!own_mark_fresh(&pod, &hold_key("a"), now + ttl));
        assert!(!own_mark_fresh(&pod, &hold_key("b"), now + 1));
        assert_eq!(
            retiring_by(&pod_with(&[(ANNOTATION_RETIRING, "junk".into())]), now),
            None
        );
        assert_eq!(retiring_by(&pod_with(&[]), now), None);
        let stripped = without_holds(pod.metadata.annotations.clone()).unwrap();
        assert!(stripped.is_empty());
    }

    /// The protocol's two writes over one object with compare-and-swap
    /// semantics, interleaved every way two replicas can: a hold and a
    /// mark never both succeed while the other is fresh.
    #[test]
    fn a_hold_and_a_mark_never_both_win() {
        // A tiny object store: (resourceVersion, annotations).
        #[derive(Clone)]
        struct Obj {
            rv: u64,
            pod: Pod,
        }
        let (a, b) = (hold_key("replica-a"), hold_key("replica-b"));
        let now = 5_000_000u64;
        // Replica A wants to hold; replica B wants to retire. Each reads,
        // decides, then writes with the version it read.
        for order in 0..4 {
            let mut obj = Obj {
                rv: 1,
                pod: pod_with(&[]),
            };
            let read_a = obj.clone();
            let read_b = obj.clone();
            let hold = |obj: &mut Obj, read: &Obj| -> bool {
                if retiring_by(&read.pod, now).is_some_and(|w| w != a) || read.rv != obj.rv {
                    return false;
                }
                obj.rv += 1;
                obj.pod
                    .metadata
                    .annotations
                    .get_or_insert_with(BTreeMap::new)
                    .insert(a.clone(), (now + 120_000).to_string());
                true
            };
            let mark = |obj: &mut Obj, read: &Obj| -> bool {
                if !live_holds(&read.pod, &b, now).is_empty() || read.rv != obj.rv {
                    return false;
                }
                obj.rv += 1;
                obj.pod
                    .metadata
                    .annotations
                    .get_or_insert_with(BTreeMap::new)
                    .insert(ANNOTATION_RETIRING.into(), format!("{b} {now}"));
                true
            };
            let (hold_won, mark_won) = match order {
                // Both read first, then write in either order.
                0 => {
                    let h = hold(&mut obj, &read_a);
                    (h, mark(&mut obj, &read_b))
                }
                1 => {
                    let m = mark(&mut obj, &read_b);
                    (hold(&mut obj, &read_a), m)
                }
                // One completes before the other reads.
                2 => {
                    let h = hold(&mut obj, &read_a);
                    let read_b = obj.clone();
                    (h, mark(&mut obj, &read_b))
                }
                _ => {
                    let m = mark(&mut obj, &read_b);
                    let read_a = obj.clone();
                    (hold(&mut obj, &read_a), m)
                }
            };
            assert!(
                !(hold_won && mark_won),
                "order {order}: a hold and a retire both went ahead"
            );
            assert!(hold_won || mark_won, "order {order}: somebody wins");
        }
    }

    fn pool_pv(
        fs: &str,
        attributes: &[(&str, &str)],
        annotations: &[(&str, &str)],
    ) -> PersistentVolume {
        use k8s_openapi::api::core::v1::{CSIPersistentVolumeSource, PersistentVolumeSpec};
        let handle = VolumeId::Pool {
            fs_uuid: fs.into(),
            shard: 1,
            name: "pvc-1".into(),
        }
        .to_string();
        let map = |kv: &[(&str, &str)]| -> BTreeMap<String, String> {
            kv.iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect()
        };
        PersistentVolume {
            metadata: ObjectMeta {
                name: Some("pvc-1".into()),
                annotations: Some(map(annotations)),
                ..Default::default()
            },
            spec: Some(PersistentVolumeSpec {
                csi: Some(CSIPersistentVolumeSource {
                    driver: crate::identity::DRIVER_NAME.into(),
                    volume_handle: handle,
                    volume_attributes: Some(map(attributes)),
                    ..Default::default()
                }),
                storage_class_name: Some("pool".into()),
                claim_ref: Some(k8s_openapi::api::core::v1::ObjectReference {
                    name: Some("data".into()),
                    namespace: Some("app".into()),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    #[test]
    fn a_pool_record_rebuilds_its_pool_and_pod_name() {
        let params: BTreeMap<String, String> = [
            ("bucket", "b"),
            ("prefix", "pool"),
            ("shards", "2"),
            (
                "csi.storage.k8s.io/provisioner-secret-name",
                "creds-${pvc.name}",
            ),
            (
                "csi.storage.k8s.io/provisioner-secret-namespace",
                "${pvc.namespace}",
            ),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        let class = StorageClass {
            parameters: Some(params.clone()),
            ..Default::default()
        };
        let pool_params: HashMap<String, String> = params.clone().into_iter().collect();
        let class_params = ClassParams::parse(&pool_params, crate::params::DEFAULT_PREFIX).unwrap();
        let fs = "0190c3b4-0000-7000-8000-000000000001";
        // What a provisioned PV carries: the class parameters minus the
        // CO's keys, and the provisioner's own identity key.
        let attributes = [
            ("bucket", "b"),
            ("prefix", "pool"),
            ("shards", "2"),
            ("storage.kubernetes.io/csiProvisionerIdentity", "1700-csi"),
        ];
        let annotations = [
            (ANNOTATION_DELETION_SECRET_NAME, "creds-data"),
            (ANNOTATION_DELETION_SECRET_NAMESPACE, "app"),
        ];
        let pv = pool_pv(fs, &attributes, &annotations);
        let want = PoolRef {
            class: class_params,
            shard: 1,
            secrets: BTreeMap::new(),
        };

        // The class gone (deleted before its PVCs): nothing is lost.
        let rec = PoolRecord::from_pv(&pv, None).unwrap();
        assert_eq!((rec.fs_uuid.as_str(), rec.shard), (fs, 1));
        assert_eq!(rec.secret, Some(("app".into(), "creds-data".into())));
        assert!(rec.parameters.keys().all(|k| !k.contains('/')));
        let (pool, name) = rec.pool().unwrap();
        assert_eq!(name, pod_name(&want));
        assert_eq!(pool, want);
        // The class still there: the same record (the PV wins).
        assert_eq!(PoolRecord::from_pv(&pv, Some(&class)).unwrap(), rec);

        // No deletion-secret annotations: the class's, resolved for the PV.
        let bare = pool_pv(fs, &attributes, &[]);
        assert_eq!(PoolRecord::from_pv(&bare, Some(&class)).unwrap(), rec);
        assert_eq!(PoolRecord::from_pv(&bare, None).unwrap().secret, None);
        // No attributes either: the class's parameters, else no record.
        let empty = pool_pv(fs, &[], &[]);
        assert_eq!(PoolRecord::from_pv(&empty, Some(&class)).unwrap(), rec);
        assert!(PoolRecord::from_pv(&empty, None).is_err());
        // Attributes that cannot be a pool of that shard: no record.
        assert!(PoolRecord::from_pv(&pool_pv(fs, &[("bucket", "b")], &annotations), None).is_err());

        // Through the ConfigMap and back.
        let data = BTreeMap::from([
            (name.clone(), serde_json::to_string(&rec).unwrap()),
            ("junk".to_string(), "{".to_string()),
        ]);
        assert_eq!(parse_records(&data), BTreeMap::from([(name, rec.clone())]));
        // A class that lost the shard: not rebuildable.
        let mut fewer = rec;
        fewer.parameters.insert("shards".into(), "1".into());
        assert!(fewer.pool().is_err());
    }

    #[test]
    fn a_record_is_given_up_on_only_when_no_pv_vouches_for_it_twice() {
        use GiveUp::*;
        use PvWord::*;
        let (n, after) = (GIVE_UP_PASSES, GIVE_UP_AFTER);
        let hour = Duration::from_secs(3600);
        // Not yet: too few passes, or not long enough.
        assert_eq!(give_up(n - 1, after + hour, Unnamed, None), Keep);
        assert_eq!(
            give_up(n, after - Duration::from_secs(1), Unnamed, None),
            Keep
        );
        // Due: the PVs are listed once more first.
        assert_eq!(give_up(n, after, Unnamed, None), Recheck);
        assert_eq!(give_up(n + 5, after + hour, Unnamed, None), Recheck);
        assert_eq!(give_up(n, after, Unnamed, Some(Unnamed)), Drop);
        // A PV naming the pool since keeps it; so does a re-check that
        // could not list the PVs.
        assert_eq!(give_up(n, after, Unnamed, Some(Named)), Keep);
        assert_eq!(give_up(n, after, Unnamed, Some(Unknown)), Keep);
        // A pass whose own listing failed, or named the pool, drops nothing.
        for recheck in [None, Some(Unnamed), Some(Named), Some(Unknown)] {
            assert_eq!(give_up(n + 5, after + hour, Unknown, recheck), Keep);
            assert_eq!(give_up(n + 5, after + hour, Named, recheck), Keep);
        }
    }

    #[test]
    fn bringup_failures_count_passes_in_a_row_without_a_pv() {
        let mut failures = HashMap::new();
        let t0 = Instant::now();
        let at = |m: u64| t0 + Duration::from_secs(60 * m);
        let count = |f: &mut HashMap<_, _>, m, w| count_bringup_failure(f, "p", at(m), w);
        assert_eq!(
            count(&mut failures, 0, PvWord::Unnamed),
            (1, Duration::ZERO)
        );
        // A pass that could not list the PVs does not count, nor reset.
        assert_eq!(
            count(&mut failures, 30, PvWord::Unknown),
            (1, Duration::from_secs(1800))
        );
        assert_eq!(
            count(&mut failures, 40, PvWord::Unnamed),
            (2, Duration::from_secs(2400))
        );
        assert_eq!(
            count(&mut failures, 60, PvWord::Unnamed),
            (3, GIVE_UP_AFTER)
        );
        assert_eq!(
            give_up(3, GIVE_UP_AFTER, PvWord::Unnamed, None),
            GiveUp::Recheck
        );
        // Named by a PV again: the count starts over.
        assert_eq!(count(&mut failures, 61, PvWord::Named), (0, Duration::ZERO));
        assert!(failures.is_empty());
        assert_eq!(
            count(&mut failures, 62, PvWord::Unnamed),
            (1, Duration::ZERO)
        );
        // Other pools are counted apart.
        count_bringup_failure(&mut failures, "q", at(63), PvWord::Unnamed);
        assert_eq!(failures.len(), 2);
    }

    #[test]
    fn a_pv_carrying_only_its_shard_has_no_own_parameters() {
        let attrs = BTreeMap::from([
            (
                replicix_csi_common::params::SHARD_KEY.to_string(),
                "1".to_string(),
            ),
            (
                "storage.kubernetes.io/csiProvisionerIdentity".to_string(),
                "1700-csi".to_string(),
            ),
        ]);
        assert!(own_parameters(&attrs).is_empty());
        let mut more = attrs;
        more.insert("bucket".into(), "b".into());
        assert_eq!(
            own_parameters(&more),
            BTreeMap::from([("bucket".to_string(), "b".to_string())])
        );
    }

    /// An in-memory pod API for one pod (GET, merge PATCH with the
    /// resourceVersion/uid fences, DELETE with preconditions, POST), with
    /// hooks that run another writer's change just before a request.
    mod fake_api {
        use super::*;
        use http::{Method, Request, Response};
        use kube::client::Body;
        use std::collections::VecDeque;

        type Hook = Box<dyn FnOnce(&mut PodStore) + Send>;

        #[derive(Default)]
        pub struct PodStore {
            pub pod: Option<Pod>,
            rv: u64,
            uids: u64,
            hooks: VecDeque<(Method, Hook)>,
            /// Every request's method, in order.
            pub requests: Vec<Method>,
            /// The messages of the events posted.
            pub events: Vec<String>,
            /// The node names that exist.
            pub nodes: Vec<String>,
            /// What the next watch sends.
            pub watched: Vec<serde_json::Value>,
            /// The lists of pods, and the versions that watches began at.
            pub pod_reads: Vec<String>,
            /// The code that the next watch is refused with.
            pub refuse_watch: Option<u16>,
            /// The same, in plain text: a server under load, or a proxy.
            pub refuse_watch_plainly: Option<u16>,
            /// How many of the next DELETEs the server fails.
            pub fail_deletes: u32,
        }

        impl PodStore {
            /// Store `pod` as a write: a new resourceVersion, a uid if
            /// it has none (a new incarnation).
            pub fn put(&mut self, mut pod: Pod) {
                self.rv += 1;
                pod.metadata.resource_version = Some(self.rv.to_string());
                if pod.metadata.uid.is_none() {
                    self.uids += 1;
                    pod.metadata.uid = Some(format!("uid-{}", self.uids));
                }
                self.pod = Some(pod);
            }

            /// Another writer sets (or removes) one annotation.
            pub fn annotate(&mut self, key: &str, value: Option<String>) {
                let mut pod = self.pod.clone().expect("a pod");
                let a = pod.metadata.annotations.get_or_insert_with(BTreeMap::new);
                match value {
                    Some(v) => a.insert(key.to_string(), v),
                    None => a.remove(key),
                };
                self.put(pod);
            }

            pub fn annotation(&self, key: &str) -> Option<String> {
                self.pod
                    .as_ref()?
                    .metadata
                    .annotations
                    .as_ref()?
                    .get(key)
                    .cloned()
            }

            /// Run `hook` just before the next `method` request.
            pub fn before(
                &mut self,
                method: Method,
                hook: impl FnOnce(&mut PodStore) + Send + 'static,
            ) {
                self.hooks.push_back((method, Box::new(hook)));
            }

            pub fn count(&self, method: &Method) -> usize {
                self.requests.iter().filter(|m| *m == method).count()
            }
        }

        fn json(code: u16, value: &impl Serialize) -> Response<Body> {
            Response::builder()
                .status(code)
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(value).unwrap()))
                .unwrap()
        }

        fn status(code: u16, reason: &str) -> Response<Body> {
            json(
                code,
                &serde_json::json!({"kind": "Status", "apiVersion": "v1", "metadata": {},
                    "status": "Failure", "message": reason, "reason": reason, "code": code}),
            )
        }

        fn handle(
            store: &mut PodStore,
            method: Method,
            (path, query): (&str, &str),
            body: &[u8],
        ) -> Response<Body> {
            if store.hooks.front().is_some_and(|(m, _)| *m == method) {
                let (_, hook) = store.hooks.pop_front().unwrap();
                hook(store);
            }
            store.requests.push(method.clone());
            let named = path.contains("/pods/");
            let body: serde_json::Value = if body.is_empty() {
                serde_json::Value::Null
            } else {
                serde_json::from_slice(body).unwrap()
            };
            if path.contains("/events") {
                store
                    .events
                    .push(body["message"].as_str().unwrap_or_default().to_string());
                return json(201, &body);
            }
            if method == Method::GET && path.ends_with("/pods") {
                store.pod_reads.push(match query.contains("watch=true") {
                    true => query
                        .split('&')
                        .find_map(|q| q.strip_prefix("resourceVersion="))
                        .unwrap_or_default()
                        .to_string(),
                    false => "list".to_string(),
                });
                if query.contains("watch=true") {
                    if let Some(code) = store.refuse_watch.take() {
                        return status(code, "refused");
                    }
                    if let Some(code) = store.refuse_watch_plainly.take() {
                        let text = "This request caused apiserver to panic.\nTry again.\n";
                        let mut answer = Response::new(Body::from(text.as_bytes().to_vec()));
                        *answer.status_mut() = http::StatusCode::from_u16(code).unwrap();
                        return answer;
                    }
                    let events = std::mem::take(&mut store.watched);
                    let lines: String = events.iter().map(|e| format!("{e}\n")).collect();
                    return Response::new(Body::from(lines.into_bytes()));
                }
                let items: Vec<&Pod> = store.pod.iter().collect();
                return json(
                    200,
                    &serde_json::json!({"apiVersion": "v1", "kind": "PodList",
                        "metadata": {"resourceVersion": "1"}, "items": items}),
                );
            }
            if path.ends_with("/persistentvolumes") {
                return json(
                    200,
                    &serde_json::json!({"apiVersion": "v1", "kind": "PersistentVolumeList",
                        "metadata": {}, "items": []}),
                );
            }
            if let Some((_, node)) = path.split_once("/nodes/") {
                return match store.nodes.iter().any(|n| n == node) {
                    true => json(
                        200,
                        &serde_json::json!({"apiVersion": "v1", "kind": "Node",
                            "metadata": {"name": node}}),
                    ),
                    false => status(404, "NotFound"),
                };
            }
            if path.ends_with("/status") {
                let Some(mut pod) = store.pod.clone() else {
                    return status(404, "NotFound");
                };
                let conditions =
                    serde_json::from_value(body["status"]["conditions"].clone()).unwrap();
                pod.status.get_or_insert_with(Default::default).conditions = Some(conditions);
                store.put(pod);
                return json(200, store.pod.as_ref().unwrap());
            }
            let differs = |want: &serde_json::Value, have: &Option<String>| {
                want.as_str().is_some_and(|w| Some(w) != have.as_deref())
            };
            match method {
                Method::GET if named => match &store.pod {
                    Some(pod) => json(200, pod),
                    None => status(404, "NotFound"),
                },
                Method::PATCH if named => {
                    let Some(mut pod) = store.pod.clone() else {
                        return status(404, "NotFound");
                    };
                    let meta = &body["metadata"];
                    if differs(&meta["resourceVersion"], &pod.metadata.resource_version) {
                        return status(409, "Conflict");
                    }
                    if differs(&meta["uid"], &pod.metadata.uid) {
                        return status(422, "Invalid");
                    }
                    if let Some(annotations) = meta["annotations"].as_object() {
                        let a = pod.metadata.annotations.get_or_insert_with(BTreeMap::new);
                        for (k, v) in annotations {
                            match v.as_str() {
                                Some(v) => a.insert(k.clone(), v.to_string()),
                                None => a.remove(k),
                            };
                        }
                    }
                    store.put(pod);
                    json(200, store.pod.as_ref().unwrap())
                }
                Method::DELETE if named => {
                    if store.fail_deletes > 0 {
                        store.fail_deletes -= 1;
                        return status(500, "InternalError");
                    }
                    let Some(pod) = &store.pod else {
                        return status(404, "NotFound");
                    };
                    let pre = &body["preconditions"];
                    if differs(&pre["resourceVersion"], &pod.metadata.resource_version)
                        || differs(&pre["uid"], &pod.metadata.uid)
                    {
                        return status(409, "Conflict");
                    }
                    let gone = store.pod.take().unwrap();
                    json(200, &gone)
                }
                Method::POST if !named => {
                    if store.pod.is_some() {
                        return status(409, "AlreadyExists");
                    }
                    let mut pod: Pod = serde_json::from_value(body).unwrap();
                    pod.metadata.uid = None;
                    pod.status = Some(k8s_openapi::api::core::v1::PodStatus {
                        phase: Some("Running".into()),
                        conditions: Some(vec![k8s_openapi::api::core::v1::PodCondition {
                            type_: "Ready".into(),
                            status: "True".into(),
                            ..Default::default()
                        }]),
                        ..Default::default()
                    });
                    store.put(pod);
                    json(201, store.pod.as_ref().unwrap())
                }
                _ => status(405, "MethodNotAllowed"),
            }
        }

        pub fn client(store: Arc<Mutex<PodStore>>) -> kube::Client {
            let service = tower::service_fn(move |req: Request<Body>| {
                let store = store.clone();
                async move {
                    let (parts, body) = req.into_parts();
                    let body = body.collect_bytes().await.unwrap();
                    let response = handle(
                        &mut store.lock().unwrap(),
                        parts.method,
                        (parts.uri.path(), parts.uri.query().unwrap_or_default()),
                        &body,
                    );
                    Ok::<_, std::convert::Infallible>(response)
                }
            });
            kube::Client::new(service, "constellation-csi")
        }
    }

    use crate::control_client::InMemoryControl;
    use fake_api::PodStore;
    use http::Method;

    const POD: &str = "constellation-engine-pool-0123456789-controller";

    /// A controller replica named `identity` over `store`'s API (no
    /// renewal task: the tests run its rounds).
    fn replica(store: &Arc<Mutex<PodStore>>, identity: &str) -> Arc<EnginePodManager> {
        let client = fake_api::client(store.clone());
        let cfg = EnginePodConfig {
            namespace: "constellation-csi".into(),
            image: "constellation-csi:dev".into(),
            image_pull_policy: None,
            host_root: "/var/lib/constellation-csi".into(),
            owner_deployment: None,
            owner_daemonset: None,
            resources: None,
            log_level: "info".into(),
            ready_timeout: Duration::from_secs(10),
            service_account: None,
        };
        let refresher = Refresher::new(Arc::new(
            replicix_csi_common::credentials::KubeSecrets::new(client.clone()),
        ));
        Arc::new_cyclic(|this| EnginePodManager {
            pods: Api::namespaced(client.clone(), &cfg.namespace),
            client,
            cfg,
            owner: None,
            relays: Mutex::default(),
            by_uuid: Mutex::default(),
            specs: Mutex::default(),
            bringup: Mutex::default(),
            secrets: Mutex::default(),
            watched: Mutex::default(),
            refresher,
            hold_key: hold_key(identity),
            holds: Mutex::default(),
            bringup_failures: Mutex::default(),
            node_missing: Mutex::default(),
            ended_seen: Mutex::default(),
            blocked: Mutex::default(),
            this: this.clone(),
        })
    }

    fn engine_pod_named(annotations: &[(&str, String)]) -> Pod {
        let mut pod = pod_with(annotations);
        pod.metadata.name = Some(POD.into());
        pod
    }

    fn store_with(annotations: &[(&str, String)]) -> Arc<Mutex<PodStore>> {
        let store = Arc::new(Mutex::new(PodStore::default()));
        store.lock().unwrap().put(engine_pod_named(annotations));
        store
    }

    fn current(store: &Arc<Mutex<PodStore>>) -> Pod {
        store.lock().unwrap().pod.clone().expect("the pod")
    }

    /// The report stands on the pod while it holds, is said once, and a
    /// replacement of the pod starts without it.
    #[tokio::test]
    async fn engines_without_a_node_are_shown_on_the_pod_and_said_once() {
        let store = store_with(&[]);
        let r = replica(&store, "replica-a");
        let shown = || annotation(&current(&store), ANNOTATION_UNVOUCHED).map(str::to_string);
        let events = || store.lock().unwrap().events.clone();
        r.report_unvouched(POD, &[]).await.unwrap();
        assert_eq!((shown(), events().len()), (None, 0));

        let one = [(5, "csi-node-gone-0123456789".to_string())];
        for _ in 0..2 {
            r.report_unvouched(POD, &one).await.unwrap();
            assert_eq!(shown().as_deref(), Some("5 csi-node-gone-0123456789"));
            assert_eq!(events().len(), 1, "{:?}", events());
        }
        assert!(
            events()[0].contains("leave <target> --node-id <id>"),
            "{:?}",
            events()
        );
        // Nor does it take over whose engine ran there: with another engine in
        // it, that one would pass for ended.
        let mut old = current(&store).metadata.annotations.unwrap();
        old.insert(ANNOTATION_ENGINE_NODE.into(), "fs-1/3".into());
        let kept = without_holds(Some(old)).unwrap();
        assert!(!kept.contains_key(ANNOTATION_UNVOUCHED));
        assert!(!kept.contains_key(ANNOTATION_ENGINE_NODE));

        let many: Vec<_> = (0..40)
            .map(|i| (i, format!("csi-node-{}", "h".repeat(47))))
            .collect();
        r.report_unvouched(POD, &many).await.unwrap();
        assert_eq!(shown().unwrap().split(", ").count(), 40);
        assert_eq!(events().len(), 2);
        assert!(events()[1].len() <= 1024, "{}", events()[1].len());

        r.report_unvouched(POD, &[]).await.unwrap();
        assert_eq!((shown(), events().len()), (None, 2));
    }

    /// `POD` as it is now, with `node` as its engine's registry id.
    fn purge_pool(store: &Arc<Mutex<PodStore>>, node: u64) -> PurgePool {
        let fs = Arc::new(InMemoryControl::default());
        fs.set_node_id(node);
        PurgePool {
            pod: POD.into(),
            uid: current(store).metadata.uid.unwrap(),
            unit: "pool".into(),
            client: fs,
        }
    }

    /// `status`, as the kubelet writes it.
    fn kubelet_status(pod: &mut Pod, status: serde_json::Value) {
        pod.status = Some(serde_json::from_value(status).unwrap());
        let written = serde_json::json!([{"manager": "kubelet", "operation": "Update",
            "subresource": "status", "fieldsType": "FieldsV1",
            "fieldsV1": {"f:status": {"f:phase": {}}}}]);
        pod.metadata.managed_fields = Some(serde_json::from_value(written).unwrap());
    }

    fn set_status(store: &Arc<Mutex<PodStore>>, status: serde_json::Value) {
        let mut s = store.lock().unwrap();
        let mut pod = s.pod.clone().unwrap();
        kubelet_status(&mut pod, status);
        s.put(pod);
    }

    /// The pod's replacement, labelled as its engine's first call does.
    async fn replaced(r: &EnginePodManager, store: &Arc<Mutex<PodStore>>, fs_uuid: &str) {
        let spec = engine_pod_named(&[]);
        r.ensure_ready(POD, Some(&spec)).await.unwrap();
        let mut s = store.lock().unwrap();
        let mut pod = s.pod.clone().unwrap();
        let labels = pod.metadata.labels.get_or_insert_with(BTreeMap::new);
        labels.insert(LABEL_FS_UUID.into(), fs_uuid.into());
        s.put(pod);
    }

    /// Only the kubelet's word that the container ended makes an earlier
    /// engine one that may be retired.
    #[tokio::test(start_paused = true)]
    async fn an_engine_ended_only_when_the_kubelet_says_so() {
        let ended = |reason: &str| {
            serde_json::json!([{"name": ENGINE_CONTAINER, "image": "i", "imageID": "",
                "ready": false, "restartCount": 0,
                "state": {"terminated": {"exitCode": 1, "reason": reason}}}])
        };
        let running = serde_json::json!([{"name": ENGINE_CONTAINER, "image": "i", "imageID": "",
            "ready": true, "restartCount": 0, "state": {"running": {}}}]);
        let target = |reason: &str| serde_json::json!([{"type": "DisruptionTarget", "status": "True", "reason": reason}]);
        let ready = |reason: &str| serde_json::json!({"type": "Ready", "status": "False", "reason": reason});
        let failed = |containers: &serde_json::Value, conditions: serde_json::Value| {
            Some(
                serde_json::json!({"phase": "Failed", "containerStatuses": containers,
                "conditions": conditions}),
            )
        };
        let none = || serde_json::json!([]);
        // The kubelet's own mark of the end, with `more` beside it.
        let marked = |more: serde_json::Value| {
            let mut all = vec![ready("PodFailed")];
            all.extend(more.as_array().unwrap().iter().cloned());
            serde_json::Value::from(all)
        };
        // In a pod that goes on, the kubelet starts the container again.
        for (phase, ends) in [("Running", false), ("Failed", true)] {
            let store = store_with(&[(ANNOTATION_ENGINE_NODE, "fs-1/3".into())]);
            let status = serde_json::json!({"phase": phase, "containerStatuses": ended("Error"),
                "conditions": marked(none())});
            set_status(&store, status);
            let mut next = engine_pod_named(&[]);
            carry_ended(&current(&store), &mut next);
            assert_eq!(!super::ended(&next).is_empty(), ends, "{phase}");
        }
        for (status, retired) in [
            (failed(&ended("Error"), marked(none())), true),
            (
                failed(&ended("Error"), marked(target("TerminationByKubelet"))),
                true,
            ),
            (
                failed(&ended("Error"), marked(target("EvictionByEvictionAPI"))),
                true,
            ),
            // The control plane gave the machine up; the state may be old.
            (
                failed(&ended("Error"), marked(target("DeletionByPodGC"))),
                false,
            ),
            (
                failed(&ended("ContainerStatusUnknown"), marked(none())),
                false,
            ),
            (failed(&running, marked(none())), false),
            (failed(&none(), marked(none())), false),
            // Deleted by force: the object is gone, the engine may not be.
            (None, false),
        ] {
            let store = pool_pod();
            let r = replica(&store, "replica-a");
            assert!(r
                .ended_engines(&purge_pool(&store, 3))
                .await
                .unwrap()
                .is_empty());
            let what = format!("{status:?}");
            match status {
                Some(status) => set_status(&store, status),
                None => store.lock().unwrap().pod = None,
            }
            replaced(&r, &store, "fs-1").await;
            let ids = r.ended_engines(&purge_pool(&store, 7)).await.unwrap();
            assert_eq!(ids, HashSet::from_iter(retired.then_some(3)), "{what}");
            if !retired {
                continue;
            }
            // Known still after one more replacement, whose own end is not.
            store.lock().unwrap().pod.as_mut().unwrap().status = None;
            let mut next = engine_pod_named(&[]);
            carry_ended(&current(&store), &mut next);
            assert_eq!(super::ended(&next), vec!["fs-1/3".to_string()]);
            // Not in a pool made anew, which counts its nodes anew.
            set_status(&store, serde_json::json!({"phase": "Failed"}));
            replaced(&r, &store, "fs-2").await;
            let ids = r.ended_engines(&purge_pool(&store, 7)).await.unwrap();
            assert!(ids.is_empty(), "{ids:?}");
        }
    }

    /// The engine crashed, its machine was cut off before the kubelet could say
    /// that it started it again, and the garbage collector gave the pod up (the
    /// out-of-service taint). It writes the final phase and nothing else, so the
    /// engine may well run. Fails before: it passed for ended.
    #[test]
    fn a_pod_that_the_garbage_collector_failed_did_not_end() {
        let evicted = serde_json::json!({"type": "DisruptionTarget", "status": "True",
            "reason": "DeletionByTaintManager"});
        let ready = |reason: &str| serde_json::json!({"type": "Ready", "status": "False", "reason": reason});
        for (conditions, ends) in [
            (serde_json::json!([]), false),
            (serde_json::json!([ready("ContainersNotReady")]), false),
            (serde_json::json!([evicted.clone()]), false),
            (
                serde_json::json!([ready("ContainersNotReady"), evicted.clone()]),
                false,
            ),
            (
                serde_json::json!([{"type": "Ready", "status": "True", "reason": "PodFailed"}]),
                false,
            ),
            // The same pod, when the kubelet saw it end.
            (serde_json::json!([ready("PodFailed"), evicted]), true),
        ] {
            let mut pod = engine_pod_named(&[(ANNOTATION_ENGINE_NODE, "fs-1/3".into())]);
            let status = serde_json::json!({"phase": "Failed", "conditions": conditions,
                "containerStatuses": [{"name": ENGINE_CONTAINER, "image": "i", "imageID": "",
                    "ready": false, "restartCount": 0,
                    "state": {"terminated": {"exitCode": 1, "reason": "Error"}}}]});
            kubelet_status(&mut pod, status.clone());
            let mut next = engine_pod_named(&[]);
            carry_ended(&pod, &mut next);
            assert_eq!(!super::ended(&next).is_empty(), ends, "{status}");
        }
    }

    /// The last objects of two pods of a real cluster (Kubernetes 1.37), both
    /// with their container stopped between two starts: one drained, one on a
    /// machine that was cut off and got the out-of-service taint. (Names, ids
    /// and addresses are made up or left out.)
    #[test]
    fn real_pods_ended_only_when_the_kubelet_wrote_the_phase() {
        let saved = include_str!("testdata/ended_pods.json");
        let saved: serde_json::Value = serde_json::from_str(saved).unwrap();
        let pod = |name: &str| -> Pod { serde_json::from_value(saved[name].clone()).unwrap() };
        let (drained, given_up) = (pod("drained"), pod("garbage_collected"));
        assert!(engine_ended(&drained));
        assert!(!engine_ended(&given_up));

        // The kubelet had evicted the pod, but was cut off before it wrote the
        // phase. Fails before: it passed for ended.
        let mut evicted = given_up.clone();
        let theirs = drained.status.as_ref().unwrap().conditions.clone();
        evicted.status.as_mut().unwrap().conditions = theirs;
        assert!(!engine_ended(&evicted));

        // Nobody's phase, or not the kubelet's alone.
        let mut unknown = drained.clone();
        unknown.metadata.managed_fields = None;
        assert!(!engine_ended(&unknown));
        let mut both = drained.clone();
        let more = given_up.metadata.managed_fields.unwrap();
        both.metadata.managed_fields.as_mut().unwrap().extend(more);
        assert!(!engine_ended(&both));
    }

    /// A watch goes on where the last one stopped, also after a failure, so a
    /// pod that goes in between is seen; when the server does not keep that
    /// version any more, the pods are listed.
    #[tokio::test]
    async fn the_watch_goes_on_from_the_last_version_it_saw() {
        let store = pool_pod();
        let r = replica(&store, "replica-a");
        let pod = |version: &str| {
            let mut pod = serde_json::to_value(current(&store)).unwrap();
            pod["metadata"]["resourceVersion"] = version.into();
            serde_json::json!({"type": "MODIFIED", "object": pod})
        };
        let bookmark = |version: &str| {
            serde_json::json!({"type": "BOOKMARK", "object": {"apiVersion": "v1", "kind": "Pod",
                "metadata": {"resourceVersion": version}}})
        };
        let error = |code: u16| {
            serde_json::json!({"type": "ERROR", "object": {"kind": "Status", "apiVersion": "v1",
                "metadata": {}, "status": "Failure", "message": "m", "reason": "r", "code": code}})
        };
        let mut seen = None;
        for (events, fails) in [
            (vec![pod("7")], false),
            (vec![pod("8"), bookmark("9")], false),
            (vec![pod("10"), error(500)], true),
            (vec![error(410)], true),
            (vec![], false),
            (vec![], false),
        ] {
            store.lock().unwrap().watched = events;
            assert_eq!(r.follow_pods(&mut seen).await.is_err(), fails);
        }
        let reads = std::mem::take(&mut store.lock().unwrap().pod_reads);
        assert_eq!(reads, ["list", "1", "7", "9", "10", "list", "1", "1"]);

        store.lock().unwrap().watched = vec![pod("12")];
        r.follow_pods(&mut seen).await.unwrap();
        for code in [500, 410] {
            store.lock().unwrap().refuse_watch = Some(code);
            r.follow_pods(&mut seen).await.unwrap_err();
        }
        r.follow_pods(&mut seen).await.unwrap();
        let reads = std::mem::take(&mut store.lock().unwrap().pod_reads);
        assert_eq!(reads, ["1", "12", "12", "list", "1"]);

        // Neither an error in plain text nor an event that does not read has
        // the pods listed, which would miss one that has gone.
        store.lock().unwrap().watched = vec![pod("13")];
        r.follow_pods(&mut seen).await.unwrap();
        for code in [429, 500] {
            store.lock().unwrap().refuse_watch_plainly = Some(code);
            r.follow_pods(&mut seen).await.unwrap_err();
        }
        let unreadable = serde_json::json!({"type": "MODIFIED", "object": 5});
        store.lock().unwrap().watched = vec![unreadable.clone()];
        r.follow_pods(&mut seen).await.unwrap_err();
        store.lock().unwrap().watched = vec![unreadable, pod("14")];
        r.follow_pods(&mut seen).await.unwrap_err();
        r.follow_pods(&mut seen).await.unwrap();
        let reads = std::mem::take(&mut store.lock().unwrap().pod_reads);
        assert_eq!(reads, ["1", "13", "13", "13", "13", "14"]);
    }

    /// A drain or a plain delete: the object goes once the kubelet has said
    /// that the containers stopped, and only the watch sees that. A forced
    /// delete of a running pod looks the same but for the status.
    #[tokio::test]
    async fn a_drained_pods_engine_ended_and_a_forced_ones_did_not() {
        for forced in [false, true] {
            let store = pool_pod();
            let r = replica(&store, "replica-a");
            r.ended_engines(&purge_pool(&store, 3)).await.unwrap();
            let state = match forced {
                true => serde_json::json!({"running": {}}),
                false => serde_json::json!({"terminated": {"exitCode": 0, "reason": "Completed"}}),
            };
            let phase = if forced { "Running" } else { "Succeeded" };
            set_status(
                &store,
                serde_json::json!({"phase": phase, "containerStatuses": [{
                    "name": ENGINE_CONTAINER, "image": "i", "imageID": "", "ready": false,
                    "restartCount": 0, "state": state}],
                    "conditions": [{"type": "Ready", "status": "False",
                        "reason": if forced { "ContainersNotReady" } else { "PodCompleted" }}]}),
            );
            {
                let mut s = store.lock().unwrap();
                let last = s.pod.take().unwrap();
                s.watched = vec![serde_json::json!({"type": "DELETED", "object": last})];
            }
            r.follow_pods(&mut None).await.unwrap();
            assert!(store.lock().unwrap().watched.is_empty(), "sent");
            replaced(&r, &store, "fs-1").await;
            let ids = r.ended_engines(&purge_pool(&store, 7)).await.unwrap();
            assert_eq!(ids, HashSet::from_iter((!forced).then_some(3)), "{forced}");
        }
    }

    /// The same pod with another engine: its container was started again, so
    /// the one before ended. What an older relay, or a worker that was slow,
    /// says of another pod or an older read is not noted.
    #[tokio::test]
    async fn an_engine_ended_when_its_own_pod_runs_another() {
        let store = pool_pod();
        let r = replica(&store, "replica-a");
        let other = PurgePool {
            uid: "uid-other".into(),
            ..purge_pool(&store, 2)
        };
        assert!(r.ended_engines(&other).await.unwrap().is_empty());
        let noted = |key| annotation(&current(&store), key).map(str::to_string);
        assert_eq!(noted(ANNOTATION_ENGINE_NODE), None);
        r.ended_engines(&purge_pool(&store, 3)).await.unwrap();
        assert_eq!(noted(ANNOTATION_ENGINE_NODE).as_deref(), Some("fs-1/3"));

        store.lock().unwrap().before(Method::PATCH, |s| {
            s.annotate(ANNOTATION_ENGINE_NODE, Some("fs-1/4".into()));
        });
        let slow = r.ended_engines(&purge_pool(&store, 5)).await;
        assert!(slow.is_err(), "{slow:?}");
        assert_eq!(noted(ANNOTATION_ENDED), None);

        let ids = r.ended_engines(&purge_pool(&store, 6)).await.unwrap();
        assert_eq!(ids, HashSet::from([4]));
        assert_eq!(noted(ANNOTATION_ENGINE_NODE).as_deref(), Some("fs-1/6"));
        let ids = r.ended_engines(&purge_pool(&store, 6)).await.unwrap();
        assert_eq!(ids, HashSet::from([4]));
    }

    #[tokio::test]
    async fn a_hold_renewal_is_a_compare_and_swap_that_yields_to_a_fresh_mark() {
        let (a, b) = (hold_key("replica-a"), hold_key("replica-b"));
        let now = now_ms();
        let store = store_with(&[(a.as_str(), (now + 1_000).to_string())]);
        let ra = replica(&store, "replica-a");
        ra.holds.lock().unwrap().insert(
            POD.into(),
            HoldState {
                count: 1,
                until_ms: now + 1_000,
            },
        );

        // Unmarked: renewed, and the write that raced it is retried.
        store.lock().unwrap().before(Method::PATCH, |s| {
            s.annotate("status-update", Some("x".into()))
        });
        let until = ra.renew_hold(POD).await.unwrap().expect("renewed");
        assert!(until >= now + HOLD_FOR.as_millis() as u64);
        assert_eq!(
            store.lock().unwrap().annotation(&a),
            Some(until.to_string())
        );
        assert_eq!(store.lock().unwrap().count(&Method::PATCH), 2);

        // A stale mark of another replica does not stop it.
        let stale = now - (RETIRING_TTL + HOLD_SKEW).as_millis() as u64 - 1;
        store
            .lock()
            .unwrap()
            .annotate(ANNOTATION_RETIRING, Some(format!("{b} {stale}")));
        assert!(ra.renew_hold(POD).await.unwrap().is_some());

        // A fresh one does: nothing is written, the retire goes on.
        store
            .lock()
            .unwrap()
            .annotate(ANNOTATION_RETIRING, Some(format!("{b} {}", now_ms())));
        let before = current(&store);
        assert_eq!(ra.renew_hold(POD).await.unwrap(), None);
        assert_eq!(current(&store), before);

        // The renewal round forgets the hold; the next RPC does not take
        // the fast path but finds the mark and waits for the pod to go.
        ra.holds.lock().unwrap().get_mut(POD).unwrap().until_ms = now;
        ra.renew_holds().await;
        assert_eq!(ra.holds.lock().unwrap()[POD].until_ms, 0);
        assert!(matches!(
            ra.hold(POD, &current(&store)).await.unwrap(),
            Held::Retiring
        ));
        assert_eq!(ra.held_here(POD), 1);
        assert_eq!(current(&store), before);

        // Another incarnation (no hold of this replica on it): lost too.
        store.lock().unwrap().pod = None;
        store.lock().unwrap().put(engine_pod_named(&[]));
        assert_eq!(ra.renew_hold(POD).await.unwrap(), None);
        // Gone: lost.
        store.lock().unwrap().pod = None;
        assert_eq!(ra.renew_hold(POD).await.unwrap(), None);
    }

    #[tokio::test]
    async fn the_hold_fast_path_needs_a_live_hold() {
        let a = hold_key("replica-a");
        let now = now_ms();
        let store = store_with(&[(a.as_str(), (now + 60_000).to_string())]);
        let ra = replica(&store, "replica-a");
        ra.holds.lock().unwrap().insert(
            POD.into(),
            HoldState {
                count: 1,
                until_ms: now + 60_000,
            },
        );
        // Live: no request at all.
        let Held::Yes(second) = ra.hold(POD, &current(&store)).await.unwrap() else {
            panic!("held");
        };
        assert!(store.lock().unwrap().requests.is_empty());
        assert_eq!(ra.held_here(POD), 2);
        drop(second);
        // Lapsed: written again (a compare-and-swap).
        ra.holds.lock().unwrap().get_mut(POD).unwrap().until_ms = now - 1;
        let Held::Yes(_third) = ra.hold(POD, &current(&store)).await.unwrap() else {
            panic!("held");
        };
        assert_eq!(store.lock().unwrap().count(&Method::PATCH), 1);
        assert!(ra.holds.lock().unwrap()[POD].until_ms > now);
    }

    #[tokio::test]
    async fn renew_mark_goes_on_only_with_its_own_fresh_mark_and_no_other_hold() {
        let (a, b) = (hold_key("replica-a"), hold_key("replica-b"));
        let store = store_with(&[(ANNOTATION_RETIRING, format!("{b} {}", now_ms()))]);
        let rb = replica(&store, "replica-b");
        // A racing status update: the swap is retried.
        store.lock().unwrap().before(Method::PATCH, |s| {
            s.annotate("status-update", Some("x".into()))
        });
        let renewed = rb.renew_mark(POD).await.unwrap().expect("renewed");
        assert_eq!(Some(renewed), store.lock().unwrap().pod.clone());
        assert_eq!(store.lock().unwrap().count(&Method::PATCH), 2);

        // Another replica's live hold: not renewed.
        store
            .lock()
            .unwrap()
            .annotate(&a, Some((now_ms() + 60_000).to_string()));
        assert_eq!(rb.renew_mark(POD).await.unwrap(), None);
        store.lock().unwrap().annotate(&a, None);
        // Its own mark gone stale by its own clock, or someone else's.
        let stale = now_ms() - RETIRING_TTL.as_millis() as u64;
        store
            .lock()
            .unwrap()
            .annotate(ANNOTATION_RETIRING, Some(format!("{b} {stale}")));
        assert_eq!(rb.renew_mark(POD).await.unwrap(), None);
        store
            .lock()
            .unwrap()
            .annotate(ANNOTATION_RETIRING, Some(format!("{a} {}", now_ms())));
        assert_eq!(rb.renew_mark(POD).await.unwrap(), None);
        store.lock().unwrap().pod = None;
        assert_eq!(rb.renew_mark(POD).await.unwrap(), None);
    }

    #[tokio::test]
    async fn delete_fenced_deletes_only_what_its_fresh_mark_still_fences() {
        let (a, b) = (hold_key("replica-a"), hold_key("replica-b"));
        let marked = || store_with(&[(ANNOTATION_RETIRING, format!("{b} {}", now_ms()))]);

        // Untouched since the renewal: deleted.
        let store = marked();
        let rb = replica(&store, "replica-b");
        let fenced = rb.renew_mark(POD).await.unwrap().unwrap();
        assert!(rb.delete_fenced(POD, fenced, true).await.unwrap());
        assert!(store.lock().unwrap().pod.is_none());

        // A status update in between: re-read, still fenced, deleted.
        let store = marked();
        let rb = replica(&store, "replica-b");
        let fenced = rb.renew_mark(POD).await.unwrap().unwrap();
        store.lock().unwrap().before(Method::DELETE, |s| {
            s.annotate("status-update", Some("x".into()))
        });
        assert!(rb.delete_fenced(POD, fenced, true).await.unwrap());
        assert!(store.lock().unwrap().pod.is_none());
        assert_eq!(store.lock().unwrap().count(&Method::DELETE), 2);

        // The same without a confirmed leave: the verdict is old, kept.
        let store = marked();
        let rb = replica(&store, "replica-b");
        let fenced = rb.renew_mark(POD).await.unwrap().unwrap();
        store.lock().unwrap().before(Method::DELETE, |s| {
            s.annotate("status-update", Some("x".into()))
        });
        assert!(!rb.delete_fenced(POD, fenced, false).await.unwrap());
        assert!(store.lock().unwrap().pod.is_some());

        // Another replica's hold in between: kept.
        let store = marked();
        let rb = replica(&store, "replica-b");
        let fenced = rb.renew_mark(POD).await.unwrap().unwrap();
        let hold = (a.clone(), (now_ms() + 120_000).to_string());
        store
            .lock()
            .unwrap()
            .before(Method::DELETE, move |s| s.annotate(&hold.0, Some(hold.1)));
        assert!(!rb.delete_fenced(POD, fenced, true).await.unwrap());
        assert!(store.lock().unwrap().annotation(&a).is_some());

        // Another incarnation in between: not this retire's, left alone.
        let store = marked();
        let rb = replica(&store, "replica-b");
        let fenced = rb.renew_mark(POD).await.unwrap().unwrap();
        store.lock().unwrap().before(Method::DELETE, |s| {
            s.pod = None;
            s.put(engine_pod_named(&[]));
        });
        assert!(rb.delete_fenced(POD, fenced.clone(), true).await.unwrap());
        assert_ne!(current(&store).metadata.uid, fenced.metadata.uid);
    }

    #[tokio::test]
    async fn a_pod_kept_after_its_engine_left_is_marked_and_replaced() {
        let (a, b) = (hold_key("replica-a"), hold_key("replica-b"));
        let marked = || store_with(&[(ANNOTATION_RETIRING, format!("{b} {}", now_ms()))]);
        let take_over = |store: &Arc<Mutex<PodStore>>| {
            let hold = (a.clone(), (now_ms() + 120_000).to_string());
            store
                .lock()
                .unwrap()
                .before(Method::DELETE, move |s| s.annotate(&hold.0, Some(hold.1)));
        };

        // The engine did not leave: a refused delete marks nothing.
        let store = marked();
        let rb = replica(&store, "replica-b");
        let fenced = rb.renew_mark(POD).await.unwrap().unwrap();
        take_over(&store);
        assert!(!rb.delete_after_leave(POD, fenced, false).await.unwrap());
        assert!(!has_left(&current(&store)));

        // It left: the pod is marked left, whoever holds it.
        let store = marked();
        let rb = replica(&store, "replica-b");
        let fenced = rb.renew_mark(POD).await.unwrap().unwrap();
        take_over(&store);
        assert!(!rb.delete_after_leave(POD, fenced, true).await.unwrap());
        let kept = current(&store);
        assert!(has_left(&kept));
        let first_uid = kept.metadata.uid.clone();
        // (Replica b would go on retiring it, and take it from under replica a.)
        drop(rb);

        // The holding replica's next hold, even with its hold live and
        // counted here, deletes it and waits for a fresh one.
        let ra = replica(&store, "replica-a");
        ra.holds.lock().unwrap().insert(
            POD.into(),
            HoldState {
                count: 1,
                until_ms: now_ms() + 120_000,
            },
        );
        assert!(matches!(ra.hold(POD, &kept).await.unwrap(), Held::Retiring));
        assert!(store.lock().unwrap().pod.is_none());

        // A bring-up replaces a left pod with a fresh, unmarked one (here
        // from its own spec).
        store.lock().unwrap().put(kept.clone());
        let fresh = ra.ensure_ready(POD, None).await.unwrap();
        assert_ne!(fresh.metadata.uid, first_uid);
        assert!(!has_left(&fresh));
        assert!(fresh.metadata.annotations.as_ref().unwrap().is_empty());
        let Held::Yes(_hold) = ra.hold(POD, &fresh).await.unwrap() else {
            panic!("held");
        };
        assert!(store.lock().unwrap().annotation(&a).is_some());
    }

    // ---- a pod that may hold what the log does not ----

    fn held() -> UnshippedReport {
        UnshippedReport {
            journal: 3,
            ..Default::default()
        }
    }

    /// A running engine pod on node `n1`, which exists. The fake API has no
    /// exec, so its engine cannot be asked anything.
    fn running_pod(annotations: &[(&str, String)]) -> Arc<Mutex<PodStore>> {
        let store = store_with(annotations);
        {
            let mut s = store.lock().unwrap();
            let mut pod = s.pod.clone().unwrap();
            pod.status = Some(
                serde_json::from_value(serde_json::json!({"phase": "Running",
                    "containerStatuses": [{"name": "engine", "image": "i", "imageID": "",
                        "ready": true, "restartCount": 0,
                        "state": {"running": {}}}]}))
                .unwrap(),
            );
            pod.spec.get_or_insert_with(Default::default).node_name = Some("n1".into());
            s.put(pod);
            s.nodes = vec!["n1".into()];
        }
        store
    }

    fn set_phase(store: &Arc<Mutex<PodStore>>, phase: &str) {
        let mut s = store.lock().unwrap();
        let mut pod = s.pod.clone().unwrap();
        pod.status.get_or_insert_with(Default::default).phase = Some(phase.into());
        s.put(pod);
    }

    fn stays_with(held: UnshippedReport) -> Answer {
        Answer::Stays {
            why: "node.leave: refused".into(),
            held,
        }
    }

    /// While an engine may be leaving, its pod keeps the mark, asked again
    /// often, its own replica holds off too, and it is said once. An engine
    /// that stops answering may be leaving still; a refusal ends it.
    #[tokio::test(start_paused = true)]
    async fn a_leaving_engine_keeps_its_mark_until_it_says_how_it_ended() {
        let store = running_pod(&[(
            ANNOTATION_RETIRING,
            format!("{} {}", hold_key("replica-a"), now_ms()),
        )]);
        let r = replica(&store, "replica-a");
        let leaving = Answer::Leaving("under way".into());
        for answer in [
            leaving.clone(),
            leaving.clone(),
            Answer::Silent("gone".into()),
        ] {
            let fenced = r.renew_mark(POD).await.unwrap().unwrap();
            assert!(!r.delete_if_allowed(POD, fenced, answer).await.unwrap());
            let s = store.lock().unwrap();
            assert!(s.annotation(ANNOTATION_RETIRING).is_some());
            assert_eq!(s.events.len(), 1);
        }
        assert!(r.leaving(POD));
        {
            let blocked = r.blocked.lock().unwrap();
            let next = blocked.get(POD).unwrap().next;
            assert_eq!(next - tokio::time::Instant::now(), RETRY_MIN);
        }
        let pod = current(&store);
        assert!(matches!(r.hold(POD, &pod).await.unwrap(), Held::Retiring));
        assert!(!r.reap(POD).await.unwrap());
        // Asked between retries: backing off, and the mark stays.
        assert!(!r.leave_and_delete(POD, &pod).await.unwrap());
        assert!(current(&store)
            .metadata
            .annotations
            .unwrap()
            .contains_key(ANNOTATION_RETIRING));

        let fenced = r.renew_mark(POD).await.unwrap().unwrap();
        let refused = stays_with(UnshippedReport::default());
        assert!(!r.delete_if_allowed(POD, fenced, refused).await.unwrap());
        assert!(!r.leaving(POD));
        assert_eq!(store.lock().unwrap().annotation(ANNOTATION_RETIRING), None);
        assert!(matches!(
            r.hold(POD, &current(&store)).await.unwrap(),
            Held::Yes(_)
        ));
    }

    /// The fake API has no exec: what `attach` finds is a relay already
    /// there, into the pod as it is now, answered by `fs`.
    fn seed_relay(r: &EnginePodManager, store: &Arc<Mutex<PodStore>>, fs: &Arc<InMemoryControl>) {
        let relay = Relay {
            uid: current(store).metadata.uid.unwrap(),
            client: fs.clone(),
            process: None,
            unlocked: Mutex::new(None),
        };
        r.relays
            .lock()
            .unwrap()
            .insert(POD.to_string(), Arc::new(relay));
    }

    /// A running pod of a pool, as far as a reap and a roll look: labelled,
    /// and made by other settings than the replica's.
    fn pool_pod() -> Arc<Mutex<PodStore>> {
        let store = running_pod(&[]);
        {
            let mut s = store.lock().unwrap();
            let mut pod = s.pod.clone().unwrap();
            pod.metadata
                .labels
                .get_or_insert_with(BTreeMap::new)
                .insert(LABEL_FS_UUID.into(), "fs-1".into());
            s.put(pod);
        }
        store
    }

    fn hanging() -> Arc<InMemoryControl> {
        let fs = Arc::new(InMemoryControl::default());
        fs.set_unshipped(Some(UnshippedReport::default()));
        fs.hang_next_leave();
        fs
    }

    fn leaves_sent(fs: &InMemoryControl) -> usize {
        fs.calls()
            .iter()
            .filter(|(m, _)| *m == "node.leave")
            .count()
    }

    /// The hung leave ends well: the retry this replica started on its own
    /// deletes the pod, without sending a second one.
    async fn followed_to_the_end(
        r: &EnginePodManager,
        store: &Arc<Mutex<PodStore>>,
        fs: &Arc<InMemoryControl>,
    ) {
        assert!(r.leaving(POD));
        assert_eq!(store.lock().unwrap().count(&Method::DELETE), 0);
        assert!(store
            .lock()
            .unwrap()
            .annotation(ANNOTATION_RETIRING)
            .is_some());
        fs.finish_hung_leave(true);
        seed_relay(r, store, fs);
        tokio::time::sleep(RETRY_MIN * 2).await;
        assert!(
            store.lock().unwrap().pod.is_none(),
            "nothing came back to it"
        );
        assert_eq!(leaves_sent(fs), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_reap_follows_a_leave_that_is_still_running() {
        let store = pool_pod();
        let r = replica(&store, "replica-a");
        let fs = hanging();
        seed_relay(&r, &store, &fs);
        assert!(!r.reap(POD).await.unwrap());
        followed_to_the_end(&r, &store, &fs).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_roll_follows_a_leave_that_is_still_running() {
        let store = pool_pod();
        let r = replica(&store, "replica-a");
        let fs = hanging();
        seed_relay(&r, &store, &fs);
        assert!(!r.roll_if_drifted(POD).await.unwrap());
        followed_to_the_end(&r, &store, &fs).await;
    }

    #[tokio::test(start_paused = true)]
    async fn dropping_a_pool_record_follows_a_leave_that_is_still_running() {
        let store = pool_pod();
        let r = replica(&store, "replica-a");
        let fs = hanging();
        seed_relay(&r, &store, &fs);
        let since = Instant::now().checked_sub(GIVE_UP_AFTER * 2).unwrap();
        r.bringup_failures
            .lock()
            .unwrap()
            .insert(POD.into(), (since, GIVE_UP_PASSES));
        let record = PoolRecord {
            fs_uuid: "fs-1".into(),
            shard: 0,
            parameters: BTreeMap::new(),
            secret: None,
        };
        r.note_bringup_failure(POD, &record, PvWord::Unnamed, "gone")
            .await;
        followed_to_the_end(&r, &store, &fs).await;
    }

    /// A client took the relay between the mark and the retire: the mark is
    /// lifted, unless a leave may be running.
    #[tokio::test(start_paused = true)]
    async fn a_relay_in_use_lifts_the_mark_unless_a_leave_may_run() {
        for leaving in [false, true] {
            let store = running_pod(&[(
                ANNOTATION_RETIRING,
                format!("{} {}", hold_key("replica-a"), now_ms()),
            )]);
            let r = replica(&store, "replica-a");
            if leaving {
                let fenced = r.renew_mark(POD).await.unwrap().unwrap();
                let answer = Answer::Leaving("under way".into());
                assert!(!r.delete_if_allowed(POD, fenced, answer).await.unwrap());
                // Due again, so only the relay stands in the way.
                tokio::time::sleep(RETRY_MIN * 2).await;
            }
            let fs = Arc::new(InMemoryControl::default());
            seed_relay(&r, &store, &fs);
            let _client = r.relays.lock().unwrap().get(POD).cloned();
            let pod = current(&store);
            assert!(!r.leave_and_delete(POD, &pod).await.unwrap());
            assert!(fs.calls().is_empty());
            let mark = store.lock().unwrap().annotation(ANNOTATION_RETIRING);
            assert_eq!(mark.is_some(), leaving);
        }
    }

    /// What a replica knew of a leave is gone with its process, and its mark
    /// lapses: the next one asks the engine, sends nothing while the leave
    /// runs, and keeps the pod, as it does if the engine says nothing.
    #[tokio::test(start_paused = true)]
    async fn a_new_replica_asks_before_it_deletes_a_leaving_pod() {
        for reachable in [true, false] {
            let stale = now_ms() - (RETIRING_TTL + HOLD_SKEW).as_millis() as u64 - 1;
            let store = running_pod(&[(
                ANNOTATION_RETIRING,
                format!("{} {stale}", hold_key("replica-a")),
            )]);
            let r = replica(&store, "replica-b");
            let fs = hanging();
            fs.node_leave(LeaveParams {
                node_id: None,
                force: false,
            })
            .await
            .unwrap_err();
            if reachable {
                seed_relay(&r, &store, &fs);
            }
            // An RPC first: it neither uses the pod nor clears the mark.
            let pod = current(&store);
            assert!(matches!(r.hold(POD, &pod).await.unwrap(), Held::Retiring));
            assert!(store
                .lock()
                .unwrap()
                .annotation(ANNOTATION_RETIRING)
                .is_some());
            r.retire_started(POD).await.unwrap();
            let s = store.lock().unwrap();
            assert_eq!(s.count(&Method::DELETE), 0);
            assert!(s.pod.is_some());
            let mark = s.annotation(ANNOTATION_RETIRING).expect("the mark");
            assert!(
                mark.starts_with(&hold_key("replica-a")),
                "not taken over: {mark}"
            );
            assert_eq!(leaves_sent(&fs), 1, "only the dead replica's");
        }
    }

    /// Nor does a new replica delete a pod whose leave was refused: it asks
    /// again, and is refused again.
    #[tokio::test(start_paused = true)]
    async fn a_new_replica_keeps_a_pod_whose_leave_is_refused() {
        let store = running_pod(&[]);
        let r = replica(&store, "replica-b");
        let fs = Arc::new(InMemoryControl::default());
        fs.set_unshipped(Some(UnshippedReport::default()));
        fs.refuse_next_leaves(1);
        seed_relay(&r, &store, &fs);
        r.retire_started(POD).await.unwrap();
        assert_eq!(leaves_sent(&fs), 1);
        let s = store.lock().unwrap();
        assert_eq!(s.count(&Method::DELETE), 0);
        assert!(s.pod.is_some());
    }

    /// A stale mark of another replica, whose engine answers that it serves
    /// on: a hold clears it. One that left: the hold waits and the pod goes.
    #[tokio::test(start_paused = true)]
    async fn a_hold_asks_before_it_clears_another_replicas_stale_mark() {
        for left in [false, true] {
            let stale = now_ms() - (RETIRING_TTL + HOLD_SKEW).as_millis() as u64 - 1;
            let store = running_pod(&[(
                ANNOTATION_RETIRING,
                format!("{} {stale}", hold_key("replica-a")),
            )]);
            let r = replica(&store, "replica-b");
            let fs = Arc::new(InMemoryControl::default());
            fs.set_unshipped(Some(UnshippedReport::default()));
            if left {
                fs.node_leave(LeaveParams {
                    node_id: None,
                    force: false,
                })
                .await
                .unwrap();
            }
            seed_relay(&r, &store, &fs);
            let pod = current(&store);
            let held = r.hold(POD, &pod).await.unwrap();
            assert_eq!(matches!(held, Held::Yes(_)), !left);
            if left {
                tokio::time::sleep(RETRY_MIN * 2).await;
                assert!(store.lock().unwrap().pod.is_none());
            } else {
                assert_eq!(store.lock().unwrap().annotation(ANNOTATION_RETIRING), None);
            }
        }
    }

    /// Copies of other nodes' changes keep the pod: nothing is sent while
    /// the engine holds some, and an answered leave is looked at again.
    #[tokio::test(start_paused = true)]
    async fn a_leave_is_not_the_last_word_on_what_the_engine_holds() {
        // Copies held before: the leave waits for them.
        let fs = InMemoryControl::default();
        fs.set_unshipped(Some(UnshippedReport {
            held_for_others: 2,
            ..Default::default()
        }));
        fs.set_unshipped_after_leave(UnshippedReport::default());
        assert_eq!(ask_to_go(POD, &fs).await, Answer::Left);
        assert_eq!(leaves_sent(&fs), 1);

        let fs = InMemoryControl::default();
        fs.set_unshipped(Some(UnshippedReport::default()));
        fs.set_unshipped_after_leave(held());
        assert!(matches!(ask_to_go(POD, &fs).await, Answer::Out { .. }));
        assert_eq!(leaves_sent(&fs), 1);
    }

    /// Nor is a pod deleted whose engine left and holds nothing but an operation set
    /// aside: its store goes with it. (It was.) The report is as the engine sends it.
    #[tokio::test]
    async fn a_pod_with_an_operation_set_aside_is_kept() {
        let report = serde_json::from_value(serde_json::json!({"journal": 0, "uploads": 0,
            "replays": 0, "held_for_others": 0, "awaiting_log": 0, "set_aside": 1}))
        .unwrap();
        let fs = InMemoryControl::default();
        fs.set_unshipped(Some(UnshippedReport::default()));
        fs.set_unshipped_after_leave(report);
        let answer = ask_to_go(POD, &fs).await;
        assert_eq!(leaves_sent(&fs), 1);
        let store = running_pod(&[]);
        let verdict = judge(&answer, &current(&store), false);
        assert!(
            matches!(verdict, Verdict::Keep(_)),
            "{answer:?}: {verdict:?}"
        );
    }

    /// A status that shows no start may lag: an engine that answers has run.
    #[test]
    fn a_pod_that_reads_as_never_started_is_kept_when_its_engine_answers() {
        let store = store_with(&[]);
        set_phase(&store, "Pending");
        let pod = current(&store);
        for answer in [
            stays_with(held()),
            Answer::Leaving("under way".into()),
            Answer::Departed("3 journal rows".into()),
        ] {
            let verdict = judge(&answer, &pod, false);
            assert!(
                matches!(verdict, Verdict::Keep(_)),
                "{answer:?}: {verdict:?}"
            );
        }
        for answer in [Answer::Silent("no".into()), Answer::AwaitingUnlock] {
            let verdict = judge(&answer, &pod, false);
            assert!(matches!(verdict, Verdict::Delete { .. }), "{answer:?}");
        }
    }

    /// A pending status that lags does not outweigh what else says that the
    /// engine may have served: credentials sent, a filesystem label, or a
    /// node under an engine that needs no unlock.
    #[test]
    fn a_pending_status_is_not_believed_of_a_pod_that_may_have_served() {
        let pod = |node: bool, awaits: bool, unlock_sent: bool, labelled: bool| {
            let store = store_with(&[]);
            set_phase(&store, "Pending");
            let mut pod = current(&store);
            let args: &[&str] = if awaits { &["--await-unlock"] } else { &[] };
            let spec = serde_json::from_value(serde_json::json!({
                "containers": [{"name": ENGINE_CONTAINER, "image": "i", "args": args}]
            }));
            pod.spec = Some(spec.unwrap());
            pod.spec.as_mut().unwrap().node_name = node.then(|| "n1".to_string());
            if unlock_sent {
                pod.metadata
                    .annotations
                    .get_or_insert_with(BTreeMap::new)
                    .insert(ANNOTATION_UNLOCK_SENT.into(), "true".into());
            }
            if labelled {
                pod.metadata
                    .labels
                    .get_or_insert_with(BTreeMap::new)
                    .insert(LABEL_FS_UUID.into(), "fs-1".into());
            }
            pod
        };
        for answer in [Answer::Silent("no".into()), Answer::AwaitingUnlock] {
            for kept in [
                pod(true, true, true, false),
                pod(true, true, false, true),
                pod(false, true, true, false),
                pod(true, false, false, false),
            ] {
                let verdict = judge(&answer, &kept, false);
                // (A pod never restarted and never served may go while it
                // only waits for credentials.)
                assert!(
                    matches!(verdict, Verdict::Keep(_))
                        || (answer == Answer::AwaitingUnlock && !has_served(&kept)),
                    "{answer:?}: {kept:?}"
                );
            }
            for gone in [
                pod(true, true, false, false),
                pod(false, false, false, false),
            ] {
                let verdict = judge(&answer, &gone, false);
                assert!(
                    matches!(verdict, Verdict::Delete { .. }),
                    "{answer:?}: {gone:?}"
                );
            }
        }
    }

    /// A missing Node object does not outweigh an engine that answers.
    #[test]
    fn a_missing_node_takes_only_a_pod_whose_engine_is_silent() {
        let pod = current(&running_pod(&[]));
        for answer in [stays_with(held()), Answer::Leaving("under way".into())] {
            let verdict = judge(&answer, &pod, true);
            assert!(
                matches!(verdict, Verdict::Keep(_)),
                "{answer:?}: {verdict:?}"
            );
        }
        let silent = judge(&Answer::Silent("no".into()), &pod, true);
        assert!(matches!(silent, Verdict::Delete { .. }));
    }

    /// One 404 is not the end of a node: it is asked again, and a node that
    /// is there again starts over.
    #[tokio::test(start_paused = true)]
    async fn a_node_is_gone_only_when_it_stays_gone() {
        let store = running_pod(&[]);
        let r = replica(&store, "replica-a");
        let pod = current(&store);
        store.lock().unwrap().nodes.clear();
        assert!(!r.node_gone(&pod).await);
        store.lock().unwrap().nodes = vec!["n1".into()];
        tokio::time::sleep(RETRY_MIN).await;
        assert!(!r.node_gone(&pod).await);
        store.lock().unwrap().nodes.clear();
        assert!(!r.node_gone(&pod).await, "starts over");
        tokio::time::sleep(RETRY_MIN).await;
        assert!(r.node_gone(&pod).await);
    }

    /// An engine whose leave does not wait for copies of other nodes' rows
    /// is not asked to leave, and not taken to have left well.
    #[tokio::test]
    async fn an_engine_whose_leave_does_not_wait_is_refused() {
        for left in [false, true] {
            let fs = InMemoryControl::default();
            fs.set_unshipped(Some(UnshippedReport::default()));
            if left {
                fs.node_leave(LeaveParams {
                    node_id: None,
                    force: false,
                })
                .await
                .unwrap();
            }
            fs.leave_does_not_wait();
            let before = leaves_sent(&fs);
            let answer = ask_to_go(POD, &fs).await;
            assert_ne!(answer, Answer::Left);
            assert_eq!(leaves_sent(&fs), before);
            let pod = current(&running_pod(&[]));
            let Verdict::Keep(why) = judge(&answer, &pod, false) else {
                panic!("{answer:?}");
            };
            assert!(why.contains("upgrade"), "{why}");
        }
    }

    /// The first unlock is noted on the pod before it is sent: the uuid
    /// label follows only once the engine answered.
    #[tokio::test]
    async fn a_pod_that_was_sent_its_credentials_counts_as_having_served() {
        let store = running_pod(&[]);
        let r = replica(&store, "replica-a");
        let mut secrets = Secrets::default();
        secrets.insert("aws_access_key_id".into(), "test-key".into());
        secrets.insert("aws_secret_access_key".into(), "test-secret".into());
        // (The fake API has no exec: the unlock itself fails.)
        r.unlock_once(&current(&store), &secrets).await.unwrap_err();
        let pod = current(&store);
        let verdict = judge(&Answer::AwaitingUnlock, &pod, false);
        assert!(matches!(verdict, Verdict::Keep(_)), "{verdict:?}");
        let fresh = without_holds(pod.metadata.annotations.clone()).unwrap_or_default();
        assert!(fresh.is_empty(), "{fresh:?}");
    }

    /// A pod made from an older one says what its engine says as it exits.
    #[tokio::test]
    async fn a_replacement_reports_why_its_engine_exited() {
        let pool = store_with(&[]);
        let mut old = current(&pool);
        old.spec = Some(
            serde_json::from_value(serde_json::json!({
                "containers": [{"name": ENGINE_CONTAINER, "image": "i"}]
            }))
            .unwrap(),
        );
        let cfg = replica(&pool, "replica-a").cfg.clone();
        let next = controller_replacement(&old, &cfg);
        assert_eq!(
            next.spec.unwrap().containers[0]
                .termination_message_policy
                .as_deref(),
            Some("FallbackToLogsOnError")
        );
    }

    /// An engine out of the registry that still holds rows keeps the mark:
    /// no RPC is served by it, and the block stays as the operator read it.
    #[tokio::test(start_paused = true)]
    async fn an_engine_that_is_out_and_holds_rows_keeps_the_mark() {
        let store = running_pod(&[]);
        let r = replica(&store, "replica-a");
        let fs = Arc::new(InMemoryControl::default());
        fs.set_unshipped(Some(held()));
        fs.node_leave(LeaveParams {
            node_id: None,
            force: false,
        })
        .await
        .unwrap();
        seed_relay(&r, &store, &fs);
        r.retire_started(POD).await.unwrap();
        let block = store.lock().unwrap().annotation(ANNOTATION_BLOCKED);
        assert!(block.is_some());
        for _ in 0..2 {
            assert!(store
                .lock()
                .unwrap()
                .annotation(ANNOTATION_RETIRING)
                .is_some());
            seed_relay(&r, &store, &fs);
            assert!(matches!(
                r.hold(POD, &current(&store)).await.unwrap(),
                Held::Retiring
            ));
            tokio::time::sleep(RETRY_MIN * 2).await;
        }
        assert_eq!(store.lock().unwrap().annotation(ANNOTATION_BLOCKED), block);
        assert!(store.lock().unwrap().pod.is_some());
    }

    /// A delete of a volume says what a departed engine says, rather than
    /// waiting for it to come up.
    #[tokio::test(start_paused = true)]
    async fn a_delete_is_told_that_the_engine_left() {
        let store = pool_pod();
        exits_saying(
            &store,
            "constellation: left the cluster; its store still holds 3 rows",
        );
        let r = replica(&store, "replica-a");
        // (The fake API does not list pods.)
        r.by_uuid.lock().unwrap().insert("fs-1".into(), POD.into());
        let Err(e) = r.running("fs-1", &Secrets::default()).await else {
            panic!("served");
        };
        assert!(e.message.contains("3 rows"), "{}", e.message);
    }

    fn exits_saying(store: &Arc<Mutex<PodStore>>, said: &str) {
        let mut s = store.lock().unwrap();
        let mut pod = s.pod.clone().unwrap();
        pod.status = Some(
            serde_json::from_value(serde_json::json!({"phase": "Running",
                "containerStatuses": [{"name": ENGINE_CONTAINER, "image": "i", "imageID": "",
                    "ready": false, "restartCount": 4,
                    "state": {"waiting": {"reason": "CrashLoopBackOff"}},
                    "lastState": {"terminated": {"exitCode": 1, "message": said}}}]}))
            .unwrap(),
        );
        s.put(pod);
    }

    /// Only a whole line says it, and one that holds something wins: the
    /// message is a log tail, which names what users named.
    #[test]
    fn only_a_whole_line_says_that_an_engine_left() {
        let said = |text: &str| {
            let store = running_pod(&[]);
            exits_saying(&store, text);
            departed(&current(&store))
        };
        let empty = "constellation: left the cluster; its store holds nothing";
        let holds = "constellation: left the cluster; its store still holds 3 rows";
        assert_eq!(said(&format!("Error: gone\n    {empty}\n")), Some(None));
        assert_eq!(said(&format!("open \"{empty}\" failed")), None);
        for both in [format!("{empty}\n{holds}"), format!("{holds}\n{empty}")] {
            assert!(matches!(said(&both), Some(Some(_))), "{both}");
        }
    }

    /// Another replica replaced a terminated pod meanwhile: the new one is
    /// not deleted.
    #[tokio::test]
    async fn a_terminated_pod_is_deleted_only_as_it_was_read() {
        let store = running_pod(&[]);
        set_phase(&store, "Failed");
        let r = replica(&store, "replica-a");
        store.lock().unwrap().before(Method::DELETE, |s| {
            let mut fresh = s.pod.clone().unwrap();
            fresh.metadata.uid = Some("uid-other".into());
            fresh.status = Some(
                serde_json::from_value(serde_json::json!({"phase": "Running",
                    "conditions": [{"type": "Ready", "status": "True"}]}))
                .unwrap(),
            );
            s.put(fresh);
        });
        let spec = current(&store);
        let ready = r.ensure_ready(POD, Some(&spec)).await.unwrap();
        assert_eq!(ready.metadata.uid.as_deref(), Some("uid-other"));
        assert!(store.lock().unwrap().pod.is_some());
    }

    /// A pod that has run (it carries its filesystem's uuid) may hold
    /// changes although its status shows no restart yet. Its replacement
    /// does not carry the uuid on.
    #[tokio::test]
    async fn an_engine_that_waits_for_credentials_but_has_run_is_kept() {
        let store = pool_pod();
        let used = current(&store);
        assert!(matches!(
            judge(&Answer::AwaitingUnlock, &used, false),
            Verdict::Keep(_)
        ));
        let cfg = replica(&store, "replica-a").cfg.clone();
        let next = controller_replacement(&used, &cfg);
        assert!(!next
            .metadata
            .labels
            .unwrap_or_default()
            .contains_key(LABEL_FS_UUID));
    }

    /// A client holds the lock only while it looks, not while it waits.
    #[tokio::test(start_paused = true)]
    async fn an_rpc_that_waits_for_a_retire_does_not_hold_the_bringup_lock() {
        let store = running_pod(&[(
            ANNOTATION_RETIRING,
            format!("{} {}", hold_key("replica-a"), now_ms()),
        )]);
        {
            let mut s = store.lock().unwrap();
            let mut pod = s.pod.clone().unwrap();
            pod.status.as_mut().unwrap().conditions = Some(vec![serde_json::from_value(
                serde_json::json!({"type": "Ready", "status": "True"}),
            )
            .unwrap()]);
            s.put(pod);
        }
        let r = replica(&store, "replica-b");
        let waiting = tokio::spawn({
            let r = r.clone();
            async move { r.connect(POD, None, &Secrets::default()).await.map(|_| ()) }
        });
        tokio::time::sleep(Duration::from_millis(1500)).await;
        assert!(!waiting.is_finished());
        assert!(r.bringup_lock(POD).try_lock().is_ok());
        waiting.abort();
    }

    /// A reap whose leave was taken back stops there: the next purge pass
    /// looks again whether the pool is still empty.
    #[tokio::test(start_paused = true)]
    async fn a_followed_leave_that_is_taken_back_retires_nothing() {
        let store = pool_pod();
        let r = replica(&store, "replica-a");
        let fs = hanging();
        seed_relay(&r, &store, &fs);
        assert!(!r.reap(POD).await.unwrap());
        fs.finish_hung_leave(false);
        seed_relay(&r, &store, &fs);
        tokio::time::sleep(RETRY_MIN * 3).await;
        assert_eq!(leaves_sent(&fs), 1);
        assert!(store.lock().unwrap().pod.is_some());
        assert!(!r.leaving(POD));
        assert_eq!(store.lock().unwrap().annotation(ANNOTATION_RETIRING), None);
    }

    /// The retry is for one incarnation: a fresh pod under the name is left
    /// alone.
    #[tokio::test(start_paused = true)]
    async fn a_retry_stops_at_another_incarnation() {
        let store = running_pod(&[]);
        let r = replica(&store, "replica-a");
        let fs = Arc::new(InMemoryControl::default());
        fs.set_unshipped(Some(UnshippedReport::default()));
        fs.refuse_next_leaves(1);
        seed_relay(&r, &store, &fs);
        r.retire_started(POD).await.unwrap();
        {
            let mut s = store.lock().unwrap();
            let mut pod = s.pod.clone().unwrap();
            pod.metadata.uid = None;
            pod.metadata.annotations = None;
            s.put(pod);
        }
        seed_relay(&r, &store, &fs);
        tokio::time::sleep(RETRY_MAX * 2).await;
        assert_eq!(leaves_sent(&fs), 1);
        assert!(store.lock().unwrap().pod.is_some());
    }

    /// The engine left and the delete failed: it is tried again.
    #[tokio::test(start_paused = true)]
    async fn a_failed_delete_after_a_leave_is_retried() {
        let store = running_pod(&[]);
        store.lock().unwrap().fail_deletes = 1;
        let r = replica(&store, "replica-a");
        let fs = Arc::new(InMemoryControl::default());
        fs.set_unshipped(Some(UnshippedReport::default()));
        seed_relay(&r, &store, &fs);
        let _ = r.retire_started(POD).await;
        assert!(store.lock().unwrap().pod.is_some());
        tokio::time::sleep(RETRY_MAX * 2).await;
        assert!(store.lock().unwrap().pod.is_none());
    }

    /// Force answers one block of one pod; a hold withdraws the block.
    #[tokio::test(start_paused = true)]
    async fn force_counts_only_for_the_block_it_was_given_for() {
        const BLOCKED: &str = "constellation.replicix.com/deletion-blocked";
        let store = running_pod(&[]);
        let r = replica(&store, "replica-a");
        let fs = Arc::new(InMemoryControl::default());
        fs.set_unshipped(Some(held()));
        fs.refuse_next_leaves(100);
        let refused = stays_with(held());
        let keep = || async {
            let fenced = r.mark_retiring(POD).await.unwrap().unwrap();
            r.delete_if_allowed(POD, fenced, refused.clone())
                .await
                .unwrap()
        };
        seed_relay(&r, &store, &fs);
        assert!(!keep().await);
        let block = store
            .lock()
            .unwrap()
            .annotation(BLOCKED)
            .expect("the block");
        let id = block.split(' ').next().unwrap().to_string();
        let uid = current(&store).metadata.uid.unwrap();
        assert!(store.lock().unwrap().events[0].contains(&format!("discard-unshipped:{uid}/{id}")));
        for wrong in [
            "discard-unshipped".to_string(),
            format!("discard-unshipped:other/{id}"),
            format!("discard-unshipped:{uid}/1"),
        ] {
            store
                .lock()
                .unwrap()
                .annotate(ANNOTATION_FORCE_DELETE, Some(wrong));
            assert!(!keep().await);
        }

        // A hold after the block withdraws it, and what answered it.
        assert!(matches!(
            r.hold(POD, &current(&store)).await.unwrap(),
            Held::Yes(_)
        ));
        assert_eq!(store.lock().unwrap().annotation(BLOCKED), None);
        assert_eq!(
            store.lock().unwrap().annotation(ANNOTATION_FORCE_DELETE),
            None
        );
        r.holds.lock().unwrap().clear();
        {
            let mut s = store.lock().unwrap();
            let key = r.hold_key.clone();
            s.annotate(&key, None);
        }

        // For the block that stands: no RPC is served, and the pod goes.
        assert!(!keep().await);
        let block = store
            .lock()
            .unwrap()
            .annotation(BLOCKED)
            .expect("the block");
        let id = block.split(' ').next().unwrap().to_string();
        store.lock().unwrap().annotate(
            ANNOTATION_FORCE_DELETE,
            Some(format!("discard-unshipped:{uid}/{id}")),
        );
        assert!(matches!(
            r.hold(POD, &current(&store)).await.unwrap(),
            Held::Retiring
        ));
        seed_relay(&r, &store, &fs);
        tokio::time::sleep(RETRY_MIN * 2).await;
        assert!(store.lock().unwrap().pod.is_none());
    }

    /// An engine that left and exits at every start: the pod is replaced
    /// when it says its store holds nothing, else kept until forced.
    #[tokio::test(start_paused = true)]
    async fn an_engine_that_left_and_exits_is_not_a_silent_crash_loop() {
        for empty in [true, false] {
            let store = running_pod(&[]);
            let said = if empty {
                "Error: it left the pool\nconstellation: left the cluster; its store holds nothing"
            } else {
                "Error: it left the pool\n\
                 constellation: left the cluster; its store still holds 3 journal rows"
            };
            {
                let mut s = store.lock().unwrap();
                let mut pod = s.pod.clone().unwrap();
                let c = &mut pod
                    .status
                    .as_mut()
                    .unwrap()
                    .container_statuses
                    .as_mut()
                    .unwrap()[0];
                c.restart_count = 4;
                c.ready = false;
                c.state = Some(
                    serde_json::from_value(
                        serde_json::json!({"waiting": {"reason": "CrashLoopBackOff"}}),
                    )
                    .unwrap(),
                );
                c.last_state = Some(
                    serde_json::from_value(
                        serde_json::json!({"terminated": {"exitCode": 1, "message": said}}),
                    )
                    .unwrap(),
                );
                s.put(pod);
            }
            let r = replica(&store, "replica-a");
            let spec = engine_config_spec();
            let first = current(&store).metadata.uid;
            let ready = r.ensure_ready(POD, Some(&spec)).await;
            let now = store.lock().unwrap().pod.clone();
            if empty {
                assert_ne!(ready.unwrap().metadata.uid, first);
            } else {
                let e = ready.unwrap_err();
                assert!(e.message.contains("3 journal rows"), "{}", e.message);
                assert!(e.message.contains(ANNOTATION_FORCE_DELETE), "{}", e.message);
                assert_eq!(now.unwrap().metadata.uid, first);
                assert_eq!(store.lock().unwrap().events.len(), 1);
            }
        }
    }

    fn engine_config_spec() -> Pod {
        serde_json::from_value(serde_json::json!({"apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": POD}}))
        .unwrap()
    }

    /// A pod whose engine cannot be asked stays, and says so.
    #[tokio::test(start_paused = true)]
    async fn a_delete_keeps_a_pod_whose_engine_does_not_answer() {
        let store = running_pod(&[]);
        let r = replica(&store, "replica-a");
        r.retire_started(POD).await.unwrap();
        {
            let s = store.lock().unwrap();
            assert_eq!(s.count(&Method::DELETE), 0);
            assert!(s.pod.is_some());
            assert_eq!(
                s.annotation(ANNOTATION_RETIRING),
                None,
                "the mark is lifted"
            );
            let block = s.annotation(ANNOTATION_BLOCKED).expect("the block");
            assert!(block.contains("not known"), "{block}");
            assert!(s.events[0].contains(POD), "{}", s.events[0]);
            assert!(
                s.events[0].contains("force-delete=discard-unshipped:"),
                "{}",
                s.events[0]
            );
            assert_eq!(s.events.len(), 1);
        }
        // Again at once: backing off, nothing is asked.
        r.retire_started(POD).await.unwrap();
        assert_eq!(store.lock().unwrap().events.len(), 1);
        // Later, on its own.
        tokio::time::sleep(RETRY_MIN + Duration::from_secs(1)).await;
        assert_eq!(store.lock().unwrap().events.len(), 2);
        assert_eq!(store.lock().unwrap().count(&Method::DELETE), 0);
        // The annotation deletes it, backing off or not, and says what is lost.
        {
            let mut s = store.lock().unwrap();
            let block = s.annotation(ANNOTATION_BLOCKED).unwrap();
            let pod = s.pod.clone().unwrap();
            let force = force_value(&pod, block.split(' ').next().unwrap());
            s.annotate(ANNOTATION_FORCE_DELETE, Some(force));
        }
        r.retire_started(POD).await.unwrap();
        let s = store.lock().unwrap();
        assert!(s.pod.is_none());
        assert!(
            s.events.last().unwrap().contains("deleted by force"),
            "{:?}",
            s.events
        );
    }

    /// A pod made from a forced one's spec is not forced.
    #[test]
    fn a_respawned_pod_is_not_forced() {
        let annotations = [(ANNOTATION_FORCE_DELETE.to_string(), FORCE_DELETE.into())];
        let stripped = without_holds(Some(annotations.into())).unwrap();
        assert!(stripped.is_empty(), "{stripped:?}");
    }

    #[tokio::test]
    async fn only_the_force_value_forces() {
        let store = running_pod(&[(ANNOTATION_FORCE_DELETE, "true".into())]);
        replica(&store, "replica-a")
            .retire_started(POD)
            .await
            .unwrap();
        assert!(store.lock().unwrap().pod.is_some());
    }

    #[tokio::test]
    async fn a_delete_takes_a_pod_that_never_ran() {
        let store = store_with(&[]);
        set_phase(&store, "Pending");
        replica(&store, "replica-a")
            .retire_started(POD)
            .await
            .unwrap();
        let s = store.lock().unwrap();
        assert!(s.pod.is_none());
        assert!(s.events.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn a_terminated_pod_or_one_on_a_lost_node_goes_and_says_what_is_lost() {
        for lost_node in [false, true] {
            let store = running_pod(&[]);
            if lost_node {
                store.lock().unwrap().nodes.clear();
            } else {
                set_phase(&store, "Failed");
            }
            let r = replica(&store, "replica-a");
            r.retire_started(POD).await.unwrap();
            if lost_node {
                assert!(store.lock().unwrap().pod.is_some(), "one look");
                tokio::time::sleep(RETRY_MIN * 2).await;
            }
            assert!(
                r.node_missing.lock().unwrap().is_empty(),
                "goes with the pod"
            );
            let s = store.lock().unwrap();
            assert!(s.pod.is_none());
            let said = s.events.last().unwrap();
            let want = if lost_node {
                "no longer exists"
            } else {
                "has terminated"
            };
            assert!(said.contains(want), "{said}");
        }
    }

    #[tokio::test]
    async fn an_engine_that_cannot_leave_is_asked_what_it_holds() {
        let fs = InMemoryControl::default();
        fs.set_unshipped(Some(UnshippedReport::default()));
        assert_eq!(ask_to_go(POD, &fs).await, Answer::Left);
        // It left: what it holds says whether that was a leave.
        fs.set_unshipped(None);
        assert_eq!(
            ask_to_go(POD, &fs).await,
            Answer::Silent("it is retired from the registry; node.unshipped: no report set".into())
        );
        fs.set_unshipped(Some(held()));
        assert!(matches!(ask_to_go(POD, &fs).await, Answer::Out { held: h, .. } if h == held()));
        fs.set_unshipped(Some(UnshippedReport::default()));
        assert_eq!(ask_to_go(POD, &fs).await, Answer::Left);
        assert_eq!(
            fs.leaves(),
            vec![None],
            "a node that left is not asked again"
        );

        let fs = InMemoryControl::default();
        fs.set_unshipped(Some(UnshippedReport::default()));
        for report in [UnshippedReport::default(), held()] {
            fs.refuse_next_leaves(1);
            fs.set_unshipped(Some(report));
            assert!(matches!(
                ask_to_go(POD, &fs).await,
                Answer::Stays { held: h, .. } if h == report
            ));
        }
        // One that cannot say what it holds after it left is not taken for
        // empty.
        fs.set_unshipped(None);
        assert!(matches!(ask_to_go(POD, &fs).await, Answer::Silent(_)));

        let fs = InMemoryControl::default();
        // A call that timed out: asked again, not sent again, until it ends.
        let sent = |fs: &InMemoryControl| {
            fs.calls()
                .iter()
                .filter(|(m, _)| *m == "node.leave")
                .count()
        };
        let before = sent(&fs);
        fs.set_unshipped(Some(UnshippedReport::default()));
        fs.hang_next_leave();
        for _ in 0..2 {
            assert!(matches!(ask_to_go(POD, &fs).await, Answer::Leaving(_)));
        }
        assert_eq!(sent(&fs), before + 1, "not sent while it may be running");
        fs.finish_hung_leave(true);
        fs.set_unshipped(Some(UnshippedReport::default()));
        assert_eq!(ask_to_go(POD, &fs).await, Answer::Left);

        // Done, the answer lost: the engine says so.
        let fs = InMemoryControl::default();
        fs.set_unshipped(Some(UnshippedReport::default()));
        fs.lose_next_leave_answer(false);
        assert_eq!(ask_to_go(POD, &fs).await, Answer::Left);

        // Lost, and nothing can be asked: how it ended is not known.
        let fs = InMemoryControl::default();
        fs.set_unshipped(Some(UnshippedReport::default()));
        fs.lose_next_leave_answer(true);
        assert!(matches!(ask_to_go(POD, &fs).await, Answer::Leaving(_)));
        // Still unreachable at the next look.
        assert!(matches!(ask_to_go(POD, &fs).await, Answer::Silent(_)));
    }

    /// What `delete_if_allowed` does with what `fs` answers: whether the
    /// pod went, and the pod store.
    async fn retired(fs: &InMemoryControl) -> (bool, Arc<Mutex<PodStore>>) {
        let store = running_pod(&[(
            ANNOTATION_RETIRING,
            format!("{} {}", hold_key("replica-a"), now_ms()),
        )]);
        let r = replica(&store, "replica-a");
        let fenced = r.renew_mark(POD).await.unwrap().unwrap();
        let answer = ask_to_go(POD, fs).await;
        let deleted = r.delete_if_allowed(POD, fenced, answer).await.unwrap();
        (deleted, store)
    }

    #[tokio::test]
    async fn a_refused_leave_keeps_the_pod_even_with_nothing_unshipped() {
        let fs = InMemoryControl::default();
        fs.refuse_next_leaves(1);
        fs.set_unshipped(Some(UnshippedReport::default()));
        let (deleted, store) = retired(&fs).await;
        let s = store.lock().unwrap();
        assert!(!deleted && s.pod.is_some());
        assert_eq!(
            s.annotation(ANNOTATION_RETIRING),
            None,
            "the mark is lifted"
        );
        let said = s.events.last().unwrap();
        assert!(said.contains("continuation epoch"), "{said}");
        assert!(said.contains("0 journal rows"), "{said}");
    }

    #[tokio::test]
    async fn a_leave_that_is_still_running_keeps_the_pod_and_the_mark() {
        let fs = InMemoryControl::default();
        fs.hang_next_leave();
        fs.set_unshipped(Some(UnshippedReport::default()));
        let (deleted, store) = retired(&fs).await;
        let s = store.lock().unwrap();
        assert!(!deleted && s.pod.is_some());
        assert!(s.annotation(ANNOTATION_RETIRING).is_some());
        assert!(
            s.events.last().unwrap().contains("under way"),
            "{:?}",
            s.events
        );
    }

    #[tokio::test]
    async fn the_engines_answer_decides() {
        for (answer, deleted) in [
            (Answer::Left, true),
            (Answer::AwaitingUnlock, true),
            (stays_with(UnshippedReport::default()), false),
            (stays_with(held()), false),
            (Answer::Leaving("under way".into()), false),
            (Answer::Silent("timed out".into()), false),
        ] {
            let store = running_pod(&[(
                ANNOTATION_RETIRING,
                format!("{} {}", hold_key("replica-a"), now_ms()),
            )]);
            let r = replica(&store, "replica-a");
            let fenced = r.renew_mark(POD).await.unwrap().unwrap();
            assert_eq!(
                r.delete_if_allowed(POD, fenced, answer.clone())
                    .await
                    .unwrap(),
                deleted,
                "{answer:?}"
            );
            assert_eq!(store.lock().unwrap().pod.is_none(), deleted, "{answer:?}");
            if answer == stays_with(held()) {
                let s = store.lock().unwrap();
                assert!(s.events[0].contains("3 journal rows"), "{:?}", s.events);
            }
            let marked = store.lock().unwrap().annotation(ANNOTATION_RETIRING);
            if !deleted {
                let leaving = matches!(answer, Answer::Leaving(_));
                assert_eq!(marked.is_some(), leaving, "{answer:?}");
            }
        }
        // Waiting for credentials after a restart: its store may hold anything.
        let mut pod = running_pod(&[]).lock().unwrap().pod.clone().unwrap();
        pod.status
            .as_mut()
            .unwrap()
            .container_statuses
            .as_mut()
            .unwrap()[0]
            .restart_count = 1;
        assert!(matches!(
            judge(&Answer::AwaitingUnlock, &pod, false),
            Verdict::Keep(_)
        ));
    }

    /// Pending after a restart is not "never ran".
    #[test]
    fn a_pod_that_restarted_has_run() {
        let mut pod = running_pod(&[]).lock().unwrap().pod.clone().unwrap();
        let status = pod.status.as_mut().unwrap();
        status.phase = Some("Pending".into());
        assert!(!never_ran(&pod), "a running container");
        let c = &mut pod
            .status
            .as_mut()
            .unwrap()
            .container_statuses
            .as_mut()
            .unwrap()[0];
        c.state = None;
        c.restart_count = 1;
        assert!(!never_ran(&pod));
        assert_eq!(retry_after(1), RETRY_MIN);
        assert_eq!(retry_after(2), 2 * RETRY_MIN);
        assert_eq!(retry_after(40), RETRY_MAX);
    }
}
