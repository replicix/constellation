//! Plan 30 §M10 in the simulation: continuation epochs with flexible
//! quorums, and the single-authority check.
//!
//! The daemon's epoch coordinator (`crates/cli/src/epoch.rs`) runs its
//! propose/ack/activate exchange over P2P; the sim runs the same
//! decisions atomically, with its omniscient view of who is cut from S3
//! and who can reach whom — the protocol's messages add nothing a
//! reordering could break, since every decision is local to one member
//! (its quorum, its join gate, its claim) or the proposer's resolution
//! of the acks it collected:
//!
//! - an [`epoch_outage`] cuts the holder and some others from S3 and
//!   from everyone else over P2P, then, after a grace, tries to form an
//!   epoch among them every 100 ms: at least `N − f` members, every
//!   member alive, with a heartbeat advertising `f` landed (`f > 0`), and
//!   through its join gate (`Meta::promise_join_begin`: its own last
//!   issued promise expired in its clock); the members' claims are
//!   resolved by `resolve_epoch_claims`, and each member's core gets the
//!   activation (`Control::Epoch` with the carrier and the stale floor);
//! - a member that dies or loses a peer freezes its epoch; at the heal
//!   S3 returns and the cores close their epochs themselves
//!   (`Action::EpochClose` → the node driver);
//! - [`sample_authority`] checks, every 25 ms of simulated time, that no
//!   continuation-epoch hold coexists with another node's usable S3 lease
//!   or another hold.

use super::history::NsOp;
use super::node::{CoreView, NodeHandle, SimEpoch};
use super::run::{mutate_op, Cluster};
use super::store::{Fault, OpKind, Rule, When};
use constellation_authority::{resolve_epoch_claims, ClientReply, EpochAckClaim, NodeId};
use constellation_meta::store::{EpochEnd, EpochFate};
use constellation_meta::MutateOutcome;
use constellation_net::{
    proposer_of, resolve_promise, EpochCarrier, EpochMachine, EpochPromise, EpochResolved,
    EpochVerdict,
};
use constellation_types::Code;
use std::cell::Cell;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::oneshot::error::TryRecvError;

thread_local! {
    /// Authority samples taken by this thread's run.
    pub static SAMPLES: Cell<u64> = const { Cell::new(0) };
    /// Node-samples whose usable S3 lease was not counted as an authority
    /// because the node's release CAS was out and it was fenced.
    pub static FENCED_RELEASE: Cell<u64> = const { Cell::new(0) };
    /// The sampler counts but reports nothing: for a test that asks what two
    /// authorities do to the log, where every run would else end at the
    /// first sample of them. No label sets it.
    pub static SAMPLER_SILENT: Cell<bool> = const { Cell::new(false) };
}

/// The fault: see `FaultKind::EpochOutage`.
pub async fn epoch_outage(
    cluster: Arc<Cluster>,
    at_ms: u64,
    members: usize,
    for_ms: u64,
    log: Arc<Mutex<Vec<String>>>,
) {
    let note = |s: String| log.lock().unwrap().push(s);
    let Some(lease) = super::node::read_lease(&cluster.env.bucket).await else {
        note(format!("t={at_ms} epoch-outage: no lease yet"));
        return;
    };
    let ids = cluster.ids();
    if !ids.contains(&lease.holder) {
        note(format!(
            "t={at_ms} epoch-outage: holder {} unknown",
            lease.holder
        ));
        return;
    }
    let mut cut: Vec<NodeId> = vec![lease.holder];
    cut.extend(
        ids.iter()
            .copied()
            .filter(|n| *n != lease.holder)
            .take(members.saturating_sub(1)),
    );
    cut.sort_unstable();
    let rest: Vec<NodeId> = ids.iter().copied().filter(|n| !cut.contains(n)).collect();
    note(format!(
        "t={at_ms} epoch outage: {cut:?} lose S3 and P2P to {rest:?} for {for_ms}ms (holder {})",
        lease.holder
    ));
    for n in &cut {
        cluster.env.bucket.set_cut(*n, true);
        for r in &rest {
            cluster.env.bus.set_partition(*n, *r, true);
        }
    }
    drive_epoch(&cluster, at_ms, &cut, for_ms, &note).await;
    note(format!("t={} epoch outage healed", at_ms + for_ms));
    for n in &cut {
        cluster.env.bucket.set_cut(*n, false);
        for r in &rest {
            cluster.env.bus.set_partition(*n, *r, false);
        }
    }
    unfreeze_after_heal(&cluster, &cut).await;
}

/// The fault: see `FaultKind::HolderCutEpoch`. Only the holder loses S3;
/// P2P stays up. The holder proposes an epoch to everyone it reaches,
/// and each asked node joins only by the daemon's member rule
/// (`EpochManager::handle_propose_checked`): a member that reaches S3
/// declines — this is no bucket outage, and a member of an open epoch
/// runs no S3 acquisition, so joining would leave it frozen (EROFS) if
/// the holder then died. `decline: false` is the rule's absence: every
/// live peer joins.
pub async fn holder_cut_epoch(
    cluster: Arc<Cluster>,
    at_ms: u64,
    for_ms: u64,
    decline: bool,
    log: Arc<Mutex<Vec<String>>>,
) {
    let note = |s: String| log.lock().unwrap().push(s);
    let Some(lease) = super::node::read_lease(&cluster.env.bucket).await else {
        note(format!("t={at_ms} holder-cut-epoch: no lease yet"));
        return;
    };
    if !cluster.ids().contains(&lease.holder) {
        return;
    }
    note(format!(
        "t={at_ms} holder {} alone loses S3 for {for_ms}ms (members decline with S3: {decline})",
        lease.holder
    ));
    cluster.env.bucket.set_cut(lease.holder, true);
    let candidates: Vec<NodeId> = if decline {
        // The members the rule admits: the nodes cut from S3.
        cluster
            .ids()
            .into_iter()
            .filter(|n| cluster.env.bucket.is_cut(*n))
            .collect()
    } else {
        cluster.ids()
    };
    drive_epoch(&cluster, at_ms, &candidates, for_ms, &note).await;
    note(format!("t={} holder-cut-epoch healed", at_ms + for_ms));
    cluster.env.bucket.set_cut(lease.holder, false);
    unfreeze_after_heal(&cluster, &candidates).await;
}

/// What a member of the holder's epoch meets beside it
/// (`FaultKind::LateProposal`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OtherProposal {
    /// A proposal the holder had given up before it formed this epoch, and
    /// then its abort, both handled after the epoch's activation.
    LateActive,
    /// The same between the member's ack and the activation.
    LatePromised,
    /// The member's own: it acked the holder's while it pinged its peers.
    /// The holder has activated by then and declines it.
    Own,
    /// None, but it never hears the activation (ADR-99): it asks, and for
    /// most of the outage no answer comes back. With four nodes, two such
    /// members.
    Lost,
    /// None, but the holder acks with a renewal out, S3 answers it again (a
    /// daemon whose last round failed acks without asking S3), and it flushes
    /// and lets the renewed lease go before it hears the activation
    /// (`let_go`).
    LetGo,
    /// None, but the holder acks with a renewal out, which lands after the
    /// activation (`let_go`).
    RenewalOut,
    /// As `LetGo`, but the holder's core has not heard of the epoch when it
    /// goes to take the lease again, and the holder restarts before it hears
    /// the activation.
    TakenAgain,
    /// As `TakenAgain`, but the release fails unanswered, and the holder goes
    /// to end the doubt with a renewal.
    KeptInDoubt,
    /// As `KeptInDoubt`, but the holder's core has heard of the epoch, and ends
    /// the doubt with another release. It doesn't restart.
    ReleasedAgain,
    /// The holder acks with two renewals unanswered, of which the first
    /// landed. It closes the epoch, and S3 goes away again under its claim,
    /// which lands. Then the next epoch forms (`sent_and_closed`).
    ReclaimInDoubt,
    /// The holder acks with a renewal unanswered that landed, and with a
    /// reconfiguration under way: the epoch carries nothing. It closes it, and
    /// the next one forms before it claims the lease (`sent_and_closed`).
    ClosedUncarried,
    /// The holder acks with two renewals unanswered, of which the first landed.
    /// S3 is back for the other members first (`sent_and_closed`).
    Unanswered,
    /// As `Unanswered`, but the holder has given the epoch's hold to a member, and
    /// S3 is back for everyone but that one first.
    UnansweredGiven,
    /// None, but the holder's release got no answer when S3 went away, and it
    /// gives the lease up in the epoch: nobody holds it (`given_up`).
    GivenUp,
}

thread_local! {
    /// The last run's activation met the lease as the `OtherProposal` that
    /// `let_go` plays says.
    pub static LET_GO: Cell<bool> = const { Cell::new(false) };
}

/// The runs in which it did: a sweep of the labels checks that they are not
/// about nothing.
pub static LET_GO_RUNS: AtomicU64 = AtomicU64::new(0);

/// `node`'s view shows `met`, or 5 s have passed.
async fn until(node: &NodeHandle, met: impl Fn(&CoreView) -> bool) {
    for _ in 0..5_000 {
        if met(&node.view()) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

/// [`OtherProposal::LetGo`] and those after it: S3 is away from the holder
/// for another `holder_ms` from the activation on (once the renewal has
/// landed); the others reach it.
async fn let_go(
    cluster: Arc<Cluster>,
    other: OtherProposal,
    holder_ms: u64,
    note: &impl Fn(String),
) {
    let met = |it: bool| {
        LET_GO.with(|l| l.set(it));
        LET_GO_RUNS.fetch_add(u64::from(it), Ordering::Relaxed);
    };
    LET_GO.with(|l| l.set(false));
    let bucket = &cluster.env.bucket;
    let ids = cluster.ids();
    let renewing = || {
        let id = bucket.peek_lease()?.holder;
        let view = ids.contains(&id).then(|| cluster.get(id).view())?;
        let out = view.job_phase.is_some_and(|p| p.starts_with("Renew"));
        (view.s3_held.is_some() && out).then_some(id)
    };
    let mut waited = 0;
    let holder = loop {
        if let Some(id) = renewing() {
            break id;
        }
        waited += 1;
        if waited > 30_000 {
            return note("let-go: no renewal".into());
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    };
    let others: Vec<NodeId> = ids.iter().copied().filter(|n| *n != holder).collect();
    let cut_others = |cut| others.iter().for_each(|n| bucket.set_cut(*n, cut));
    cut_others(true);
    let untold = matches!(
        other,
        OtherProposal::TakenAgain | OtherProposal::KeptInDoubt
    )
    .then_some(holder);
    let formed = try_form(
        &cluster,
        &ids,
        &[holder],
        others.first().copied(),
        untold,
        None,
    );
    let carried = cluster.get(others[0]).shared.epoch.lock().unwrap().carrier;
    let (Formation::Formed(members, _), Some(carried)) = (formed, carried) else {
        cut_others(false);
        return note("let-go: no epoch, or none with a lease".into());
    };
    let node = cluster.get(holder);
    if other == OtherProposal::RenewalOut {
        let end = || bucket.peek_lease().expect("a lease").expires_unix_ms;
        let (before, out) = (end(), renewing() == Some(holder));
        resolve_promised(&cluster, &ids);
        for _ in 0..5_000 {
            tokio::time::sleep(Duration::from_millis(1)).await;
            if end() != before {
                break;
            }
        }
        met(out && end() != before && node.view().epoch_held);
        note(format!(
            "t={} epoch of {members:?} carries {carried:?}; the lease ended at {before}, now at \
             {}; S3 away from the holder for {holder_ms}ms",
            cluster.env.clock.elapsed_ms(),
            end(),
        ));
        bucket.set_cut(holder, holder_ms > 0);
        cut_others(false);
        tokio::time::sleep(Duration::from_millis(holder_ms)).await;
        bucket.set_cut(holder, false);
        unfreeze_after_heal(&cluster, &ids).await;
        return;
    }
    let in_doubt = matches!(
        other,
        OtherProposal::KeptInDoubt | OtherProposal::ReleasedAgain
    );
    if in_doubt {
        let times_out = |op| Rule::new(Some(holder), op, "leases/", When::From(1), Fault::Timeout);
        bucket.script(times_out(OpKind::Put).releases_only());
        bucket.script(times_out(OpKind::Get));
    }
    let before = node.view().stats;
    drop(node.control(constellation_authority::Control::Flush));
    if in_doubt {
        until(&node, |v| {
            v.stats.release_unresolved > before.release_unresolved
        })
        .await;
        bucket.unscript(Some(holder), OpKind::Put, "leases/");
        bucket.unscript(Some(holder), OpKind::Get, "leases/");
        until(&node, |v| match other {
            OtherProposal::ReleasedAgain => v.s3_held.is_none(),
            _ => v.stats.release_unresolved_renewals > 0,
        })
        .await;
        // (It lands, if it was sent.)
        tokio::time::sleep(Duration::from_millis(500)).await;
    } else {
        until(&node, |v| v.s3_held.is_none()).await;
    }
    let object = bucket.peek_lease().expect("a lease");
    let let_go = object.released && object.holder == carried.node && object.epoch == carried.epoch;
    if other == OtherProposal::TakenAgain {
        // (Until the pause after a release is over.)
        let until = tokio::time::Instant::now() + Duration::from_secs(3);
        while tokio::time::Instant::now() < until && bucket.peek_lease().is_some_and(|l| l.released)
        {
            let done = node.control(constellation_authority::Control::Acquire);
            let _ = tokio::time::timeout(Duration::from_secs(1), done).await;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    met(match other {
        OtherProposal::KeptInDoubt => node.view().stats.release_unresolved_renewals > 0,
        OtherProposal::ReleasedAgain => {
            let after = node.view().stats;
            let_go
                && after.release_unresolved_again > before.release_unresolved_again
                && after.releases > before.releases
        }
        _ => let_go,
    });
    let object = bucket.peek_lease().expect("a lease");
    note(format!(
        "t={} epoch of {members:?} carries {carried:?}; the holder hears it with the lease {} \
         (epoch {}, expires {}); S3 away from it for {holder_ms}ms",
        cluster.env.clock.elapsed_ms(),
        if object.released { "released" } else { "held" },
        object.epoch,
        object.expires_unix_ms,
    ));
    bucket.set_cut(holder, holder_ms > 0);
    // (A holder that is down restarts by the fault that took it down.)
    let restarts = !matches!(other, OtherProposal::LetGo | OtherProposal::ReleasedAgain);
    if restarts && cluster.get(holder).alive() {
        let now = cluster.env.clock.wall().0;
        let at_ms = cluster.env.clock.elapsed_ms();
        cluster.note_takedown(holder, Some(now), at_ms).await;
        let meta = cluster.crash(holder);
        cluster.host_resumed(holder).await;
        cluster.restart(holder, Some(meta));
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    resolve_promised(&cluster, &ids);
    // (The holder handles it first.)
    tokio::time::sleep(Duration::from_millis(5)).await;
    cut_others(false);
    tokio::time::sleep(Duration::from_millis(holder_ms)).await;
    bucket.set_cut(holder, false);
    unfreeze_after_heal(&cluster, &ids).await;
}

/// [`OtherProposal::ReclaimInDoubt`] and [`OtherProposal::ClosedUncarried`]:
/// S3 is away from the holder for `holder_ms` from the second epoch on; the
/// others reach it.
async fn sent_and_closed(
    cluster: Arc<Cluster>,
    other: OtherProposal,
    holder_ms: u64,
    note: &impl Fn(String),
) {
    let uncarried = other == OtherProposal::ClosedUncarried;
    let reclaim = !uncarried;
    LET_GO.with(|l| l.set(false));
    let bucket = &cluster.env.bucket;
    let ids = cluster.ids();
    let end = || bucket.peek_lease().map_or(0, |l| l.expires_unix_ms);
    let phase =
        |node: &NodeHandle, is: &str| node.view().job_phase.is_some_and(|p| p.starts_with(is));
    // (Under slow lease reads the first claim lands later than the fault.)
    for _ in 0..5_000 {
        if bucket.peek_lease().is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let Some(lease) = super::node::read_lease(bucket).await else {
        return note("sent-and-closed: no lease".into());
    };
    let holder = lease.holder;
    if !ids.contains(&holder) {
        return;
    }
    let node = cluster.get(holder);
    let others: Vec<NodeId> = ids.iter().copied().filter(|n| *n != holder).collect();
    let cut_others = |cut| others.iter().for_each(|n| bucket.set_cut(*n, cut));
    let puts = |when, fault| {
        bucket.unscript(Some(holder), OpKind::Put, "leases/");
        bucket.script(Rule::new(Some(holder), OpKind::Put, "leases/", when, fault));
    };
    if !reclaim {
        let listed = || bucket.peek_lease().is_some_and(|l| !l.backups.is_empty());
        until(&node, |v| listed() && !v.claim.reconfig_busy).await;
    }
    // The renewals: the first lands, and none has an answer.
    let first = end();
    puts(When::Nth(1), Fault::AppliedThenTimeout);
    for _ in 0..30_000 {
        if end() != first {
            break;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    puts(When::From(1), Fault::Timeout);
    until(&node, |_| !phase(&node, "Renew")).await;
    if reclaim {
        until(&node, |_| phase(&node, "Renew")).await;
        until(&node, |_| !phase(&node, "Renew")).await;
    }
    if other == OtherProposal::UnansweredGiven {
        // (It gives no hold away with rows that only it has.)
        until(&node, |v| v.journal_len == 0).await;
    }
    cut_others(true);
    let by = others.first().copied();
    let formed = try_form(&cluster, &ids, &[], by, None, (!reclaim).then_some(holder));
    let healed = || bucket.unscript(Some(holder), OpKind::Put, "leases/");
    if !matches!(formed, Formation::Formed(..)) {
        healed();
        cut_others(false);
        return note("sent-and-closed: no epoch".into());
    }
    let landed = end();
    if matches!(
        other,
        OtherProposal::Unanswered | OtherProposal::UnansweredGiven
    ) {
        bucket.set_cut(holder, true);
        healed();
        let mut owner = node.clone();
        if other == OtherProposal::UnansweredGiven {
            owner = cluster.get(others[0]);
            for _ in 0..50 {
                if owner.view().epoch_held {
                    break;
                }
                let done = owner.control(constellation_authority::Control::Acquire);
                let _ = tokio::time::timeout(Duration::from_secs(1), done).await;
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
        until(&owner, |v| v.epoch_held).await;
        let met = landed != first && owner.view().epoch_held;
        LET_GO.with(|l| l.set(met));
        LET_GO_RUNS.fetch_add(u64::from(met), Ordering::Relaxed);
        note(format!(
            "t={} the lease ended at {first}, now at {landed}; node {} holds the epoch: {met}; \
             S3 away from it for {holder_ms}ms",
            cluster.env.clock.elapsed_ms(),
            owner.id,
        ));
        ids.iter().for_each(|n| bucket.set_cut(*n, *n == owner.id));
        tokio::time::sleep(Duration::from_millis(holder_ms)).await;
        bucket.set_cut(owner.id, false);
        unfreeze_after_heal(&cluster, &ids).await;
        return;
    }
    let first_carries = node.shared.epoch.lock().unwrap().carrier.is_some();
    // The holder closes it. Then S3 goes away: under the claim, or before it.
    puts(When::From(1), Fault::AppliedThenTimeout);
    until(&node, |_| !node.shared.epoch.lock().unwrap().open).await;
    if reclaim {
        until(&node, |_| end() != landed).await;
    }
    bucket.set_cut(holder, true);
    healed();
    // (The claim waits for an answer, and then reads the lease, in vain.)
    until(&node, |_| !phase(&node, "Cas")).await;
    if !reclaim {
        cut_others(false);
        let open = |n: &NodeId| cluster.get(*n).shared.epoch.lock().unwrap().open;
        for _ in 0..2_000 {
            if !others.iter().any(open) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        cut_others(true);
    }
    let mut formed = None;
    for _ in 0..100 {
        if let Formation::Formed(members, _) = try_form(&cluster, &ids, &[], None, None, None) {
            formed = Some(members);
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tokio::time::sleep(Duration::from_millis(5)).await;
    let carried = node.shared.epoch.lock().unwrap().carrier;
    let met = formed.is_some()
        && first_carries == reclaim
        && landed != first
        && (end() != landed || !reclaim)
        && carried.is_some_and(|c| c.node == holder);
    LET_GO.with(|l| l.set(met));
    LET_GO_RUNS.fetch_add(u64::from(met), Ordering::Relaxed);
    note(format!(
        "t={} second epoch of {formed:?} carries {carried:?}; the lease ended at {first}, then \
         {landed}, now {}; held: {}; S3 away from the holder for {holder_ms}ms",
        cluster.env.clock.elapsed_ms(),
        end(),
        node.view().epoch_held,
    ));
    cut_others(false);
    tokio::time::sleep(Duration::from_millis(holder_ms)).await;
    bucket.set_cut(holder, false);
    unfreeze_after_heal(&cluster, &ids).await;
}

/// [`OtherProposal::GivenUp`]: a write on the holder is refused at once, one on
/// another member waits, and goes through when S3 is back `away_ms` later,
/// within its deadline and with no operator.
async fn given_up(cluster: Arc<Cluster>, away_ms: u64, note: &impl Fn(String)) {
    LET_GO.with(|l| l.set(false));
    let bucket = &cluster.env.bucket;
    let ids = cluster.ids();
    let Some(holder) = super::node::read_lease(bucket).await.map(|l| l.holder) else {
        return note("given-up: no lease".into());
    };
    if !ids.contains(&holder) {
        return;
    }
    let node = cluster.get(holder);
    let before = node.view().stats;
    let times_out = |op| Rule::new(Some(holder), op, "leases/", When::From(1), Fault::Timeout);
    bucket.script(times_out(OpKind::Put).releases_only());
    bucket.script(times_out(OpKind::Get));
    drop(node.control(constellation_authority::Control::Flush));
    until(&node, |v| {
        v.stats.release_unresolved > before.release_unresolved
    })
    .await;
    ids.iter().for_each(|n| bucket.set_cut(*n, true));
    bucket.unscript(Some(holder), OpKind::Put, "leases/");
    bucket.unscript(Some(holder), OpKind::Get, "leases/");
    let formed = try_form(&cluster, &ids, &[], Some(holder), None, None);
    resolve_promised(&cluster, &ids);
    let gave_up =
        |v: &CoreView| v.stats.release_unresolved_gave_up > before.release_unresolved_gave_up;
    for _ in 0..2 {
        until(&node, gave_up).await;
    }
    let nobody = || {
        let e = node.shared.epoch.lock().unwrap();
        e.active && e.carrier.is_some_and(|c| c.node == holder) && gave_up(&node.view())
    };
    // (A node may reboot at any time.)
    let up = |n: &NodeId| *n != holder && cluster.get(*n).alive();
    let member = ids.iter().copied().find(up);
    let met = matches!(formed, Formation::Formed(..)) && nobody() && member.is_some();
    note(format!(
        "t={} nobody holds the epoch of node {holder}'s lease: {met}; S3 away for {away_ms}ms",
        cluster.env.clock.elapsed_ms(),
    ));
    let (Some(member), true) = (member, met) else {
        ids.iter().for_each(|n| bucket.set_cut(*n, false));
        return unfreeze_after_heal(&cluster, &ids).await;
    };
    let write = |on: NodeId, name: &str| {
        let on = cluster.get(on);
        let op = NsOp::Create(name.into());
        on.submit(on.next_rid(), mutate_op(&on.meta, &op).expect("a create"))
    };
    let refused = tokio::time::timeout(Duration::from_millis(100), write(holder, "refused"));
    assert!(
        matches!(
            refused.await,
            Ok(Ok(ClientReply::Outcome(MutateOutcome::Errno(
                Code::ReadOnly
            ))))
        ),
        "a write on the node that gave up is not refused at once"
    );
    let mut waits = write(member, "waits");
    tokio::time::sleep(Duration::from_millis(away_ms)).await;
    let early = waits.try_recv();
    assert!(
        early.is_err(),
        "answered in an epoch that nobody holds: {early:?}"
    );
    ids.iter().for_each(|n| bucket.set_cut(*n, false));
    let answer = async {
        match early {
            Err(TryRecvError::Closed) => Err(()),
            _ => waits.await.map_err(drop),
        }
    };
    let (answer, ()) = tokio::join!(answer, unfreeze_after_heal(&cluster, &ids));
    let met = match answer {
        Ok(answer) => {
            assert!(
                matches!(answer, ClientReply::Outcome(MutateOutcome::Accepted { .. })),
                "the write that waited: {answer:?}"
            );
            true
        }
        // (The member rebooted.)
        Err(_) => false,
    };
    LET_GO.with(|l| l.set(met));
    LET_GO_RUNS.fetch_add(u64::from(met), Ordering::Relaxed);
}

/// The fault: see `FaultKind::LateProposal`. What the member does is the
/// daemon's machine's answer (`EpochMachine`).
pub async fn late_proposal(
    cluster: Arc<Cluster>,
    at_ms: u64,
    other: OtherProposal,
    (for_ms, holder_ms): (u64, u64),
    log: Arc<Mutex<Vec<String>>>,
) {
    let note = |s: String| log.lock().unwrap().push(s);
    use OtherProposal::{
        ClosedUncarried, GivenUp, KeptInDoubt, LetGo, ReclaimInDoubt, ReleasedAgain, RenewalOut,
        TakenAgain, Unanswered, UnansweredGiven,
    };
    if other == GivenUp {
        return given_up(cluster, holder_ms, &note).await;
    }
    if matches!(
        other,
        ReclaimInDoubt | ClosedUncarried | Unanswered | UnansweredGiven
    ) {
        return sent_and_closed(cluster, other, holder_ms, &note).await;
    }
    if matches!(
        other,
        LetGo | RenewalOut | TakenAgain | KeptInDoubt | ReleasedAgain
    ) {
        return let_go(cluster, other, holder_ms, &note).await;
    }
    let Some(lease) = super::node::read_lease(&cluster.env.bucket).await else {
        note(format!("t={at_ms} late-proposal: no lease yet"));
        return;
    };
    let ids = cluster.ids();
    let Some(slow) = ids.iter().copied().find(|n| *n != lease.holder) else {
        return;
    };
    if !ids.contains(&lease.holder) {
        return;
    }
    note(format!(
        "t={at_ms} bucket outage for {for_ms}ms, {holder_ms}ms more for the holder {}; node \
         {slow} meets another proposal: {other:?}",
        lease.holder
    ));
    for n in &ids {
        cluster.env.bucket.set_cut(*n, true);
    }
    let unheard: Vec<NodeId> = match other {
        OtherProposal::LateActive
        | LetGo
        | RenewalOut
        | TakenAgain
        | KeptInDoubt
        | ReleasedAgain
        | ReclaimInDoubt
        | ClosedUncarried
        | Unanswered
        | UnansweredGiven
        | GivenUp => Vec::new(),
        OtherProposal::Lost => ids
            .iter()
            .copied()
            .filter(|n| *n != lease.holder)
            .take((ids.len() / 2).max(1))
            .collect(),
        OtherProposal::LatePromised | OtherProposal::Own => vec![slow],
    };
    let mut elapsed = 0;
    let mut formed = None;
    while elapsed < for_ms {
        tokio::time::sleep(FORM_EVERY).await;
        elapsed += FORM_EVERY.as_millis() as u64;
        if elapsed < 300 || formed.is_some() {
            continue;
        }
        if let Formation::Formed(members, _) =
            try_form(&cluster, &ids, &unheard, Some(lease.holder), None, None)
        {
            note(format!("t={} epoch formed: {members:?}", at_ms + elapsed));
            if other == OtherProposal::Lost {
                note(format!("nodes {unheard:?} do not hear the activation"));
            } else if members.contains(&slow) && members.contains(&lease.holder) {
                other_proposal(&cluster, slow, lease.holder, &members, other, &note);
            }
            formed = Some(members);
        }
    }
    for n in ids.iter().filter(|n| **n != lease.holder) {
        cluster.env.bucket.set_cut(*n, false);
    }
    note(format!(
        "t={} S3 is back but for the holder",
        at_ms + for_ms
    ));
    // The carried lease ends about a TTL after the cut. Then the slow member
    // cannot reach the holder for a while, so its writes need the lease; the
    // epoch freezes meanwhile and thaws.
    let third = holder_ms / 3;
    for part in [None, Some(true), Some(false)] {
        if let (Some(cut), Some(members)) = (part, &formed) {
            note(format!("node {slow} loses the holder: {cut}"));
            cluster.env.bus.set_partition(slow, lease.holder, cut);
            tokio::time::sleep(FORM_EVERY).await;
            set_frozen(&cluster, members, cut);
        }
        let mut waited = 0;
        while waited < third {
            tokio::time::sleep(FORM_EVERY).await;
            waited += FORM_EVERY.as_millis() as u64;
            // The answers get through in the last third.
            if part == Some(false) {
                resolve_promised(&cluster, &ids);
            }
        }
    }
    cluster.env.bucket.set_cut(lease.holder, false);
    note(format!("t={} healed", at_ms + for_ms + holder_ms));
    unfreeze_after_heal(&cluster, &ids).await;
}

/// `slow`, a member of the epoch `proposer` just formed, meets `other`, and
/// then, if it has not had it, that epoch's activation.
fn other_proposal(
    cluster: &Cluster,
    slow: NodeId,
    proposer: NodeId,
    members: &[NodeId],
    other: OtherProposal,
    note: &impl Fn(String),
) {
    let node = cluster.get(slow);
    let was = node.shared.epoch.lock().unwrap().clone();
    let promise = |id: &str| EpochPromise::new(id, members.to_vec(), Default::default(), 0);
    let formed = was.id.clone().expect("in the epoch");
    let mut machine = machine_of(&was);
    let took = if other == OtherProposal::Own {
        let own = promise(&format!("{slow}-3"));
        machine.propose(own)
    } else {
        machine.persist_promise_proposed(
            promise(&format!("{proposer}-0")),
            proposer,
            was.carrier.map(|c| c.node),
            node.view().epoch_held,
            None,
        )
    }
    .is_ok();
    note(format!(
        "node {slow} met the other proposal: took it: {took}"
    ));
    let shared = |n: NodeId| cluster.get(n).shared.epoch.lock().unwrap().clone();
    let now = if took {
        machine.close();
        super::node::SimEpoch {
            open: false,
            active: false,
            frozen: false,
            ..was
        }
    } else {
        machine.activate(&formed).expect("still promised");
        record_active(&node, &shared(proposer))
    };
    if !now.open {
        let _ = node.meta.promise_join_end();
    }
    *node.shared.epoch.lock().unwrap() = now;
    node.report_epoch();
}

/// How often `drive_epoch` tries to form an epoch.
const FORM_EVERY: Duration = Duration::from_millis(100);

/// Form an epoch among `cut` (after a grace, every [`FORM_EVERY`]) and
/// keep its liveness (freeze and thaw) until `for_ms` has passed.
async fn drive_epoch(
    cluster: &Arc<Cluster>,
    at_ms: u64,
    cut: &[NodeId],
    for_ms: u64,
    note: &impl Fn(String),
) {
    let grace = 300u64;
    let mut elapsed = 0u64;
    // The member whose epoch the liveness watch follows: the one formed
    // here, or the open one it continues.
    let mut follow: Option<NodeId> = None;
    // The followed epoch is a continued one: formation is tried again
    // (every closed member keeps proposing, `maybe_propose`), and the
    // carrier's fresh epoch replaces it once the carrier has closed
    // (`try_form`).
    let mut continuing = false;
    let mut frozen = false;
    while elapsed < for_ms {
        tokio::time::sleep(FORM_EVERY).await;
        elapsed += FORM_EVERY.as_millis() as u64;
        if elapsed < grace {
            continue;
        }
        if follow.is_none() || continuing {
            match try_form(cluster, cut, &[], None, None, None) {
                Formation::Formed(members, replaced) => {
                    let how = if replaced {
                        // It met an open epoch, as a continued one did.
                        if !continuing {
                            *cluster.epochs_continued.lock().unwrap() += 1;
                        }
                        *cluster.epochs_superseded.lock().unwrap() += 1;
                        " (the closed carrier's, in place of the open one)"
                    } else {
                        ""
                    };
                    follow = Some(cut[0]);
                    continuing = false;
                    frozen = false;
                    note(format!(
                        "t={} epoch formed{how}: {members:?}",
                        at_ms + elapsed
                    ));
                    continue;
                }
                Formation::Continues(node, members) => {
                    if follow.is_none() {
                        *cluster.epochs_continued.lock().unwrap() += 1;
                        note(format!(
                            "t={} epoch still open, continues: {members:?}",
                            at_ms + elapsed
                        ));
                        follow = Some(node);
                        continuing = true;
                        continue;
                    }
                }
                Formation::Refused => {}
            }
        }
        let Some(followed) = follow else {
            continue;
        };
        resolve_promised(cluster, cut);
        // Liveness: a member that died, or cannot reach another member,
        // freezes the epoch (`EpochMachine::note_live_members`).
        let members = cluster
            .get(followed)
            .shared
            .epoch
            .lock()
            .unwrap()
            .members
            .clone();
        let all_live = members.iter().all(|m| {
            cluster.get(*m).alive()
                && members
                    .iter()
                    .all(|o| o == m || cluster.env.bus.linked(*m, *o))
        });
        if all_live == frozen {
            frozen = !all_live;
            set_frozen(cluster, &members, frozen);
        }
    }
}

/// The daemon's machine in the state `epoch` is in.
fn machine_of(epoch: &SimEpoch) -> EpochMachine {
    let id = epoch.id.as_deref().expect("in an epoch");
    let mut machine = EpochMachine::new();
    machine
        .persist_promise(EpochPromise::new(
            id,
            epoch.members.clone(),
            Default::default(),
            0,
        ))
        .expect("acked");
    if epoch.active || epoch.frozen {
        machine.activate(id).expect("activated");
    }
    if epoch.frozen {
        machine.note_live_members(&[]);
    }
    machine
}

/// Every open member's liveness check: the epoch freezes, or thaws. What
/// becomes of each is the daemon's machine's answer
/// (`EpochMachine::note_live_members`): a merely promised one stays so.
fn set_frozen(cluster: &Cluster, members: &[NodeId], frozen: bool) {
    for m in members {
        let node = cluster.get(*m);
        if !node.alive() {
            continue;
        }
        let changed = {
            let mut e = node.shared.epoch.lock().unwrap();
            if e.open {
                let mut machine = machine_of(&e);
                let live: &[NodeId] = if frozen { &[] } else { &e.members };
                machine.note_live_members(live);
                e.frozen = machine.is_frozen();
                e.active = machine.is_active();
            }
            e.open && (e.active || e.frozen)
        };
        if changed {
            node.report_epoch();
        }
    }
}

/// After the heal: a frozen epoch unfreezes once every member is back
/// (the daemon's `note_live_members`), so its non-holders can close
/// after the flush.
async fn unfreeze_after_heal(cluster: &Arc<Cluster>, cut: &[NodeId]) {
    for _ in 0..600 {
        let open: Vec<NodeId> = cut
            .iter()
            .copied()
            .filter(|n| cluster.get(*n).shared.epoch.lock().unwrap().open)
            .collect();
        if open.is_empty() {
            break;
        }
        resolve_promised(cluster, cut);
        for n in open {
            let node = cluster.get(n);
            if !node.alive() {
                continue;
            }
            let changed = {
                let mut e = node.shared.epoch.lock().unwrap();
                let all_live = e.members.iter().all(|m| cluster.get(*m).alive());
                if e.frozen && all_live {
                    e.frozen = false;
                    e.active = true;
                    true
                } else {
                    false
                }
            };
            if changed {
                node.report_epoch();
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// `node`, promised to `epoch`, takes its activation: the row first
/// (`EpochManager::activate`).
fn record_active(node: &NodeHandle, epoch: &SimEpoch) -> SimEpoch {
    let base = node.shared.epoch.lock().unwrap().base;
    node.meta
        .activate_epoch(
            epoch.id.as_deref().expect("an epoch"),
            epoch.carrier.map(|c| (c.node, c.epoch)),
            ("epoch_carrier", ""),
        )
        .expect("persist the activation");
    SimEpoch {
        open: true,
        active: true,
        frozen: false,
        flushing: false,
        base,
        ..epoch.clone()
    }
}

/// ADR-99: every member that has not heard its epoch's activation asks the
/// others (`EpochManager::resolve_promised`; nobody is retired here).
fn resolve_promised(cluster: &Cluster, ids: &[NodeId]) {
    for id in ids {
        let node = cluster.get(*id);
        let was = node.shared.epoch.lock().unwrap().clone();
        let promised = was.open && !was.active && !was.frozen;
        let (Some(epoch), true) = (&was.id, promised && node.alive() && !node.paused()) else {
            continue;
        };
        let answers = was
            .members
            .iter()
            .filter(|m| *m != id)
            .map(|m| {
                let other = cluster.get(*m);
                let up = other.alive() && !other.paused() && cluster.env.bus.linked(*id, *m);
                (*m, up.then(|| verdict(&other, epoch)))
            })
            .collect();
        let now = match resolve_promise(epoch, false, answers) {
            EpochResolved::Wait(_) => continue,
            EpochResolved::Active(a) => {
                let active = SimEpoch {
                    carrier: a.carrier.map(|c| constellation_authority::Carrier {
                        node: c.node,
                        epoch: c.epoch,
                        expires_unix_ms: c.expires_unix_ms,
                    }),
                    stale_below: a.stale_below,
                    ..was
                };
                record_active(&node, &active)
            }
            ended => {
                let end = match ended {
                    EpochResolved::Over(carrier) => EpochEnd::Over(carrier),
                    _ => EpochEnd::Void,
                };
                node.meta.end_epoch(epoch, end).expect("epoch row");
                let _ = node.meta.promise_join_end();
                SimEpoch { open: false, ..was }
            }
        };
        *node.shared.epoch.lock().unwrap() = now;
        node.report_epoch();
    }
}

/// `node`'s answer about `epoch` (`EpochManager::handle_query`).
fn verdict(node: &NodeHandle, epoch: &str) -> EpochVerdict {
    let mine = proposer_of(epoch) == Some(node.id);
    match node.meta.epoch_fate(epoch).expect("epoch row") {
        EpochFate::Unknown if mine => EpochVerdict::Forgotten,
        EpochFate::Unknown => EpochVerdict::Unknown,
        EpochFate::Refused => EpochVerdict::Unheard { barred: true },
        EpochFate::Void => EpochVerdict::Never,
        EpochFate::Promised { .. } if mine => EpochVerdict::Never,
        EpochFate::Promised { barred, .. } => EpochVerdict::Unheard { barred },
        EpochFate::Over { carrier } => EpochVerdict::Over { carrier },
        EpochFate::Active => {
            let e = node.shared.epoch.lock().unwrap().clone();
            if e.id.as_deref() != Some(epoch) {
                return EpochVerdict::Unknown;
            }
            EpochVerdict::Active {
                members: e.members,
                base: Vec::new(),
                carrier: e.carrier.map(|c| EpochCarrier {
                    node: c.node,
                    epoch: c.epoch,
                    expires_unix_ms: c.expires_unix_ms,
                }),
                stale_below: e.stale_below,
            }
        }
    }
}

/// What one formation attempt found.
enum Formation {
    /// A new epoch of these members activated; `true`: in place of the
    /// open one of its closed carrier.
    Formed(Vec<NodeId>, bool),
    /// This member's epoch (of these members) is still open: no epoch
    /// forms, and that one goes on.
    Continues(NodeId, Vec<NodeId>),
    /// No epoch formed.
    Refused,
}

/// One formation attempt among the nodes cut from S3.
///
/// A node whose own epoch is still open (promised, active or frozen: not
/// yet closed by its core's `EpochClose`) neither proposes
/// (`EpochManager::maybe_propose` returns while `is_open`) nor joins
/// another (`Machine::persist_promise` refuses a different open epoch,
/// so its ack is not accepted). Back-to-back outages (`locks-blips-tight`)
/// reach the next one before the last epoch closed: re-forming over it
/// replaced its carrier with the new resolution's, `None` (the hold's
/// owner claims nothing while it holds), and its other members, seeing
/// an epoch that carries no lease, closed on S3's return and took the
/// lease over beside the owner's hold (seeds 200 and 8398).
///
/// Except a proposal from the open epoch's carrier once it has closed
/// (`Machine::persist_promise_proposed`, chunk epoch-liveness-gap): every
/// open member that does not own the hold takes it in place of the open
/// epoch. The carrier closed as the hold's owner and was cut from S3
/// again before its re-claim landed; it claims the lease its close let
/// go, so the new epoch carries that lease again and the carrier holds
/// it. Without this, no epoch could form until the re-claim, and the
/// lease and the lock grants it kept lapsed at its expiry.
///
/// `unheard`: a member that acks and has not had the activation yet: it is
/// promised to the epoch, beside the carrier it knew before.
///
/// The `unheard` members, and one paused right now, ack it and do not hear
/// its activation: they stay promised (`resolve_promised`). `by`: its
/// proposer, else a member that hears it. `untold`: a member whose core has
/// not heard of its ack yet. `busy`: a member with a reconfiguration of its
/// lease under way.
fn try_form(
    cluster: &Cluster,
    cut: &[NodeId],
    unheard: &[NodeId],
    by: Option<NodeId>,
    untold: Option<NodeId>,
    busy: Option<NodeId>,
) -> Formation {
    let roster = cluster.ids();
    let f = cluster.slack as usize;
    // A paused node answers no ping and acks no proposal (the daemon's
    // `maybe_propose` counts the nodes whose ping answered): it is no
    // member, like a dead one (`locks-blips-tight-faults` seed 5379: an
    // epoch formed with node 1 paused for 1.9 s carried its held lease,
    // acked in its name; it resumed past that lease's expiry, adopted no
    // hold, and the epoch never closed). Except one paused since the last
    // attempt (`FORM_EVERY`): it may have acked a proposal just before it
    // stopped, and handles the activation when it resumes (flex-crash
    // seed 30908: such a member crashed and restarted into the epoch).
    let members: Vec<NodeId> = cut
        .iter()
        .copied()
        .filter(|n| {
            let n = cluster.get(*n);
            n.alive() && !n.paused_for(FORM_EVERY)
        })
        .collect();
    let open: Vec<NodeId> = members
        .iter()
        .copied()
        .filter(|n| cluster.get(*n).shared.epoch.lock().unwrap().open)
        .collect();
    let mut by = by;
    if let Some(&node) = open.first() {
        // The daemon's member rule, at every open member: an activated
        // epoch whose carrier is the
        // proposer, a closed member, and whose hold is not its own.
        // One merely promised takes none.
        let takes = |n: NodeId, proposer: NodeId| {
            let node = cluster.get(n);
            let e = node.shared.epoch.lock().unwrap().clone();
            (e.active || e.frozen)
                && e.carrier.map(|c| c.node) == Some(proposer)
                && e.members.contains(&proposer)
                && !node.view().epoch_held
        };
        // The proposer is the carrier's daemon itself (`maybe_propose`),
        // so not a paused one (`locks-blips-tight-faults` seed 945: the
        // epoch replaced in the carrier's name 450 ms into a 4.8 s pause).
        let proposer = members
            .iter()
            .copied()
            .filter(|p| !open.contains(p) && !cluster.get(*p).paused())
            .find(|p| open.iter().all(|n| takes(*n, *p)));
        by = proposer.or(by);
        if proposer.is_none() {
            let members = cluster
                .get(node)
                .shared
                .epoch
                .lock()
                .unwrap()
                .members
                .clone();
            return Formation::Continues(node, members);
        }
    }
    let Some(quorum) = roster.len().checked_sub(f).map(|q| q.max(1)) else {
        return Formation::Refused;
    };
    if members.len() < quorum {
        return Formation::Refused;
    }
    let pairwise = members.iter().all(|a| {
        members
            .iter()
            .all(|b| a == b || cluster.env.bus.linked(*a, *b))
    });
    if !pairwise {
        return Formation::Refused;
    }
    let nodes: Vec<_> = members.iter().map(|m| cluster.get(*m)).collect();
    if f > 0
        && !nodes
            .iter()
            .all(|n| n.view().claim.advertised_slack == Some(f as u32))
    {
        return Formation::Refused;
    }
    // The join gates: every member's own promise has expired in its own
    // clock; a member that is not ready undoes the others' gates. An open
    // member holds its gate already, and keeps it.
    let mut gated = Vec::new();
    for n in &nodes {
        if open.contains(&n.id) {
            continue;
        }
        if n.meta.promise_join_begin(n.clock.now()).unwrap_or(false) {
            gated.push(n.clone());
        } else {
            for g in &gated {
                let _ = g.meta.promise_join_end();
            }
            return Formation::Refused;
        }
    }
    let acks: Vec<_> = nodes
        .iter()
        .map(|n| {
            let mut v = n.view();
            v.claim.reconfig_busy |= busy == Some(n.id);
            EpochAckClaim {
                node: n.id,
                claim: v.claim.claim(&members),
                known: v.claim.known,
                sealed: n.meta.sealed_bodies().expect("read the seals"),
            }
        })
        .collect();
    let (carrier, stale_below) = resolve_epoch_claims(&acks);
    // An open member is promised to the new epoch before its activation:
    // open, neither active nor frozen, still with the carrier it knows
    // (the daemon's `EpochManager` between `persist_promise_proposed` and
    // `handle_activate`).
    for n in nodes.iter().filter(|n| open.contains(&n.id)) {
        {
            let mut e = n.shared.epoch.lock().unwrap();
            e.active = false;
            e.frozen = false;
        }
        n.report_epoch();
    }
    // ADR-51: the daemon's epoch row (`EpochManager::sync_flags`): the
    // members and, once activated, the carrier the claims resolved. Each
    // member persists it before it acts on the epoch.
    let hears = |n: &NodeId| !unheard.contains(n) && !cluster.get(*n).paused();
    let Some(proposer) = by.or_else(|| members.iter().copied().find(hears)) else {
        for g in &gated {
            let _ = g.meta.promise_join_end();
        }
        return Formation::Refused;
    };
    let epoch_id = format!("{proposer}-{}", cluster.epochs.lock().unwrap().len() + 1);
    for n in &nodes {
        let old = n.shared.epoch.lock().unwrap().id.clone();
        let replaced = old
            .as_deref()
            .filter(|_| open.contains(&n.id))
            .map(|id| (id, EpochEnd::Closed));
        n.meta
            .join_epoch(&epoch_id, &members, &Default::default(), 0, replaced)
            .expect("persist the epoch row");
    }
    let formed = SimEpoch {
        id: Some(epoch_id),
        open: true,
        active: true,
        members: members.clone(),
        carrier,
        stale_below,
        ..Default::default()
    };
    for n in &nodes {
        let was = n.shared.epoch.lock().unwrap().clone();
        // The driver keeps an open epoch's base (`report_epoch`).
        let base = if was.open {
            was.base
        } else {
            n.view().applied_seq
        };
        let promised = SimEpoch {
            active: false,
            base,
            carrier: was.carrier,
            stale_below: was.stale_below,
            ..formed.clone()
        };
        *n.shared.epoch.lock().unwrap() = promised;
        if n.id == proposer || hears(&n.id) {
            let now = record_active(n, &formed);
            *n.shared.epoch.lock().unwrap() = now;
        }
        if untold != Some(n.id) {
            n.report_epoch();
        }
    }
    tracing::info!(
        ?members,
        ?carrier,
        stale_below,
        "sim: continuation epoch formed"
    );
    cluster.epochs.lock().unwrap().push(members.clone());
    Formation::Formed(members, !open.is_empty())
}

/// `LeaseView::usable` as the checker sees it: the honour end against the
/// node's honour clock (plan 43 C7-H1; the one checker that reads a node
/// clock on purpose), read with `peek_honour`, which moves nothing. A
/// recording read here, every 25 ms, straddled every suspend of the node's
/// host and counted each 25 ms of it as a suspend of its own, a second of
/// `SUSPEND_PAD_MS` apiece: a 389 ms suspend left the holder's honour clock
/// 16 s ahead, and its lease, 4 s from its end, lapsed in its own eyes
/// (`flex-backup` seed 1373: the outage's epoch then carried no lease and
/// refused every write for the rest of it).
fn s3_lease_usable(clock: &super::clock::Clock, honour_end: i64, margin: i64) -> bool {
    honour_end != 0 && clock.peek_honour().0 < honour_end - margin
}

/// How the sampler counts one node's usable-or-not S3 lease.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum S3Auth {
    /// The node could acknowledge a write now.
    Counted,
    /// The lease is not usable on the node's own clock.
    NotAuthority,
    /// The release CAS is out and the node reports itself closed to new
    /// mutations: S3 may already have let go, and the node acknowledges
    /// nothing. Left out of the count, and counted in
    /// `Report::fenced_release_samples`.
    FencedRelease,
    /// The release CAS is out yet the published view says the node admits new
    /// mutations: a split brain on its own. A consistency check of the
    /// published flags (on the real core the fence makes it unreachable), not
    /// a judgement of what the node does.
    Breach,
}

/// The sampler's verdict on one node holding an S3 lease. `usable` is the
/// lease on the node's honour clock, `release_cas_out` is
/// `Core::release_cas_out`, `admits` is `LeaseView::open_for_new_mutation`.
///
/// The oracle's definition of an authority is "could acknowledge a write
/// now" (the model's `single_authority`, `crates/model/src/flex.rs`). An S3
/// holder could while its lease is usable, except from the moment its
/// release CAS is out: only then can S3 let go without a TTL wait, so a
/// successor may claim at once (ADR-22) and the releaser, fenced, can ack
/// nothing. A flush or `PersistRelease` (CAS not yet sent) still counts.
/// Paused nodes count like any other: a paused holder with a usable lease is
/// the classic GC-pause authority.
pub fn s3_authority(usable: bool, release_cas_out: bool, admits: bool) -> S3Auth {
    match (usable, release_cas_out, admits) {
        (false, _, _) => S3Auth::NotAuthority,
        (true, false, _) => S3Auth::Counted,
        (true, true, false) => S3Auth::FencedRelease,
        (true, true, true) => S3Auth::Breach,
    }
}

/// Every 25 ms: no continuation-epoch hold alongside another node's
/// usable S3 lease or another hold (plan 30 §M10's `single_authority`).
/// A node's S3 lease is usable while its own clock reads before
/// `expires - margin` (`LeaseView::usable`). See [`s3_authority`] for what
/// counts as an authority.
pub async fn sample_authority(cluster: Arc<Cluster>) {
    SAMPLES.with(|s| s.set(0));
    FENCED_RELEASE.with(|s| s.set(0));
    loop {
        tokio::time::sleep(Duration::from_millis(25)).await;
        SAMPLES.with(|s| s.set(s.get() + 1));
        let mut holds = Vec::new();
        let mut leases = Vec::new();
        for id in cluster.ids() {
            let node = cluster.get(id);
            if !node.alive() {
                continue;
            }
            let v = node.view();
            if v.epoch_held {
                holds.push(id);
            }
            if let Some((epoch, honour_end, _)) = v.s3_held {
                let margin = (cluster.env.config)(id, 1).expiry_margin_ms as i64;
                let usable = s3_lease_usable(&node.clock, honour_end, margin);
                match s3_authority(usable, v.release_cas_out, v.admits) {
                    S3Auth::Counted => leases.push((id, epoch)),
                    S3Auth::NotAuthority => {}
                    S3Auth::FencedRelease => FENCED_RELEASE.with(|s| s.set(s.get() + 1)),
                    S3Auth::Breach => {
                        let what = format!(
                            "t={} node {id} S3 lease epoch {epoch}: release CAS out yet open \
                             for new mutation",
                            cluster.env.clock.elapsed_ms()
                        );
                        tracing::error!("{what}");
                        cluster.split_brains.lock().unwrap().push(what);
                    }
                }
            }
        }
        let two = !holds.is_empty() && holds.len() + leases.len() > 1;
        if two && !SAMPLER_SILENT.with(Cell::get) {
            let what = format!(
                "t={} epoch holds on {holds:?}, usable S3 leases {leases:?}",
                cluster.env.clock.elapsed_ms()
            );
            tracing::error!("{what}");
            cluster.split_brains.lock().unwrap().push(what);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::clock::{Clock, NodeClockState};
    use super::*;

    /// The single-authority sampler reads a node's lease against its honour
    /// clock every 25 ms, also while the node's host is suspended. Its reads
    /// must not move that clock: after a 400 ms suspend the node's honour
    /// clock is ahead of its wall by the one suspend pad HONOUR adds, not by
    /// a pad per sample.
    #[tokio::test(start_paused = true)]
    async fn the_sampler_moves_no_node_clock_through_a_suspend() {
        let state = NodeClockState::new(1, 0, false);
        let node = Clock::start().for_node(0, state.clone(), 1, 0);
        // A lease far from its end, read the way the sampler reads it.
        let end = node.honour().0 + 60_000;
        tokio::time::sleep(Duration::from_millis(100)).await;
        let from = tokio::time::Instant::now();
        state.suspend(node.elapsed_ns(), 400);
        while from.elapsed() < Duration::from_millis(450) {
            assert!(s3_lease_usable(&node, end, 500));
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let ahead = node.honour().0 - node.wall().0;
        assert!(
            ahead <= constellation_types::clock::SUSPEND_PAD_MS + 5,
            "honour {ahead} ms ahead of wall after one suspend"
        );
    }

    /// The classifier's four cases (and the unusable lease).
    #[test]
    fn s3_authority_classifies_the_release_states() {
        // Not releasing: an authority, whatever `admits` says.
        assert_eq!(s3_authority(true, false, true), S3Auth::Counted);
        assert_eq!(s3_authority(true, false, false), S3Auth::Counted);
        // Releasing with no CAS out yet (flush, `PersistRelease`): still
        // counted, `release_cas_out` is false there.
        assert_eq!(s3_authority(true, false, false), S3Auth::Counted);
        // CAS out and fenced: left out.
        assert_eq!(s3_authority(true, true, false), S3Auth::FencedRelease);
        // CAS out yet admitting: a split brain on its own.
        assert_eq!(s3_authority(true, true, true), S3Auth::Breach);
        // An unusable lease is no authority in any state.
        assert_eq!(s3_authority(false, true, true), S3Auth::NotAuthority);
    }
}
