//! The FUSE-facing lease view (plan 30 M5 phase 2).
//!
//! Every lease *decision* — classify, CAS, renew, deposition, dwell,
//! grace, the handoff pause, the releasing flag, the takeover gate —
//! lives in `constellation_authority::core::lease::LeaseState`, owned by
//! the core and driven by `crate::authority_driver`. What stays here is
//! the lock-free snapshot the FUSE threads read on every mutating op:
//! the driver mirrors the core's state into it after every event
//! ([`LeaseView::mirror`]), and the FUSE fast path admits a local write
//! through it ([`LeaseView::admit`]) exactly as before.
//!
//! # The releasing flag, with the core
//!
//! A release or handoff's final section — the flush of the journal and
//! the release CAS — is a job in the core's slot; nothing the core
//! executes can interleave with it. The FUSE fast path is the one writer
//! outside the core, so the flag is still what fences it: the core sets
//! `releasing` when the section begins, the driver mirrors it here
//! *before* dispatching the section's IO, `admit` refuses new writes
//! while it is up, and the driver waits for the writes admitted before it
//! ([`LeaseView::wait_quiescent`]) and re-reads the journal before the
//! release CAS — a write that landed after the flush fails the release
//! (the next round ships it) rather than being stranded behind it.

use constellation_authority::core::LeaseState;
use constellation_authority::{Config, HonourMs, Now, WaitMs};
use constellation_platform::clock::protocol;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU32, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

pub use replicix_objcas::lease::lease_ttl_ms;

/// Bound on [`LeaseView::wait_quiescent`]: a FUSE mutation that stays
/// admitted this long is stuck in the metadata store, not in flight.
const QUIESCE_MAX: std::time::Duration = std::time::Duration::from_secs(5);

/// How long a control command or a snapshot batch waits for the lease view to open for
/// new mutations (a takeover gate right after an acquisition, a handoff pause).
pub(crate) const ADMIT_WAIT: std::time::Duration = std::time::Duration::from_secs(5);

/// Default for `CONSTELLATION_LEASE_IDLE_RELEASE_MS`.
pub const DEFAULT_IDLE_RELEASE_MS: u64 = 30_000;
/// A lease handed over cannot be handed back before this (plan 26).
pub const LEASE_MIN_DWELL_MS: u64 = 5_000;
/// A registered waiter is answered within this, busy holder or not.
pub const LEASE_WANTED_GRACE_MS: u64 = 5_000;
/// How long a handoff closes this node's own fast path (plan 29 M3c).
pub const HANDOFF_PAUSE_MS: i64 = 2_000;
/// A lease is usable only with this much left before expiry.
const EXPIRY_MARGIN_MS: i64 = 1_000;

/// [`EXPIRY_MARGIN_MS`], clamped to a quarter of the configured TTL (a
/// fixed 1 s margin is wider than a 200 ms TTL). Read once: this is on
/// every gated FUSE mutation.
pub fn expiry_margin_ms() -> i64 {
    static MARGIN: std::sync::OnceLock<i64> = std::sync::OnceLock::new();
    *MARGIN.get_or_init(|| EXPIRY_MARGIN_MS.min(lease_ttl_ms() as i64 / 4))
}

pub fn idle_release_ms() -> u64 {
    std::env::var("CONSTELLATION_LEASE_IDLE_RELEASE_MS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(DEFAULT_IDLE_RELEASE_MS)
}

/// Lock-free lease snapshot shared with the FUSE threads and the
/// control API.
#[derive(Debug, Default)]
pub struct LeaseView {
    /// The end of this node's own lease on its **honour** clock
    /// (`ProtocolClock::honour`; plan 43 C7-H1, from the body's
    /// `holder_expires_ms`: `LeaseState::honour_until`); 0 = not held, or
    /// no honour end (a body of an earlier incarnation: not usable until
    /// the next own CAS). Every judgement of it reads the same clock.
    valid_until_honour: AtomicI64,
    holder: AtomicU64,
    epoch: AtomicU64,
    lost: AtomicBool,
    /// Wait-clock ms of the last gated mutation, for idle release.
    last_write_ms: AtomicI64,
    /// Gated local mutations since start (`status.inbox.local_ops`).
    touches: AtomicU64,
    /// Continuation-epoch local authority (no S3 lease object).
    epoch_held: AtomicBool,
    /// Unix ms until which the handoff pause has closed the ordinary
    /// (non-epoch) fast path; 0 or past means open.
    handoff_pause_until_ms: AtomicI64,
    /// A release/handoff's final flush + CAS is in progress.
    releasing: AtomicBool,
    /// This node won the lease but its takeover gate has not completed.
    gate_pending: AtomicBool,
    /// Mutations admitted by [`Self::admit`] and still executing.
    inflight: AtomicU32,
    /// Plan 30 §M9: acknowledgements are gated by durability (a backup,
    /// `ack=s3`, or a backup being brought up): a fast-path mutation is
    /// acknowledged only once the core's durable watermark covers its
    /// journal row.
    ack_gated: AtomicBool,
    /// Plan 30 §M9: the tenure may be taken over before its lease
    /// expires, and the send time (honour clock) of the latest S3 request
    /// that proved this node still holds; a strict read on this node is
    /// local only while that is within `fresh_window_ms`.
    fast_tenure: AtomicBool,
    last_s3_fresh_honour: AtomicI64,
    fresh_window_ms: AtomicI64,
    /// Plan 43 C7-H2: where the takeover floor ends (this node's wait clock;
    /// 0: none) and
    /// whether a fast takeover's gate is pending: releasing the lease now
    /// would hand it on without them (`release_hold`).
    floor_until_wait: AtomicI64,
    fast_gate: AtomicBool,
    /// Holds the mounts' mutations back while this node leaves.
    pub leave_gate: crate::leave::LeaveGate,
}

/// Why releasing the lease now would be held back (`LeaseView::release_hold`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReleaseHold {
    /// A fast takeover's gate is pending; it ends when the gate's work
    /// does (bounded by the caller).
    Gate,
    /// The takeover floor ends in this long (on its own: never given up
    /// on).
    Floor(std::time::Duration),
}

/// Why [`LeaseView::admit_command`] admitted nothing.
#[derive(Debug, thiserror::Error)]
pub(crate) enum NoLease {
    /// Not now; a later request may get it.
    #[error("{0}")]
    Refused(String),
    /// Never again in this process.
    #[error("the sync task has stopped")]
    Stopped,
}

/// A new mutation admitted through [`LeaseView::admit`]: counted in
/// flight until dropped, so a release that raised its flag after the
/// admission waits for this mutation's journal row before its CAS.
pub struct AdmitGuard<'a> {
    view: &'a LeaseView,
    /// The tenure that admitted it.
    epoch: u64,
}

impl AdmitGuard<'_> {
    /// For the write itself, which is judged again once it holds the store's writer
    /// lock. `view` is the one that admitted it.
    pub fn admission(&self, view: &Arc<LeaseView>) -> constellation_meta::WriteAdmission {
        let view = view.clone();
        constellation_meta::WriteAdmission::lease(self.epoch, Box::new(move || view.usable()))
    }
}

impl Drop for AdmitGuard<'_> {
    fn drop(&mut self) {
        self.view.inflight.fetch_sub(1, Ordering::SeqCst);
    }
}

impl LeaseView {
    /// Copy the core's lease state in (the driver, after every event).
    /// `ack_gated`: plan 30 §M9's durability gate is in force.
    pub fn mirror(&self, lease: &LeaseState, now: Now, cfg: &Config, ack_gated: bool) {
        self.ack_gated.store(ack_gated, Ordering::Relaxed);
        self.fresh_window_ms
            .store(cfg.backup_takeover_ms as i64, Ordering::Relaxed);
        self.lost.store(lease.lost, Ordering::Relaxed);
        self.gate_pending
            .store(lease.gate.is_some(), Ordering::SeqCst);
        self.handoff_pause_until_ms
            .store(lease.pause_until.0, Ordering::Relaxed);
        if lease.epoch_held() {
            self.holder.store(cfg.node_id, Ordering::Relaxed);
            self.epoch
                .store(lease.epoch().unwrap_or(1), Ordering::Release);
            self.valid_until_honour
                .store(now.honour.plus(365 * 24 * 3600 * 1000).0, Ordering::Relaxed);
            self.epoch_held.store(true, Ordering::Release);
        } else {
            self.epoch_held.store(false, Ordering::Relaxed);
            match &lease.held {
                Some((held, _)) if !lease.lost => {
                    self.holder.store(held.holder, Ordering::Relaxed);
                    self.epoch.store(held.epoch, Ordering::Release);
                    self.valid_until_honour.store(
                        lease.honour_until(cfg).map_or(0, |h| h.0),
                        Ordering::Release,
                    );
                }
                _ => {
                    self.valid_until_honour.store(0, Ordering::Relaxed);
                    if let Some(holder) = lease.cached_holder {
                        self.holder.store(holder, Ordering::Relaxed);
                    }
                    if let Some(seen) = &lease.last_seen {
                        self.epoch.store(seen.epoch, Ordering::Relaxed);
                    }
                }
            }
        }
        // Last: the flag the fast path checks first.
        self.releasing.store(lease.releasing, Ordering::SeqCst);
    }

    #[cfg(test)]
    pub(crate) fn next_epoch_for_tests(&self) {
        self.epoch.fetch_add(1, Ordering::SeqCst);
    }

    /// Usable right now, with enough margin to finish an op. Blind to the
    /// handoff pause (that is [`Self::open_for_new_mutation`]'s).
    pub fn usable(&self) -> bool {
        self.usable_at(protocol().honour())
    }

    /// [`Self::usable`] at an honour reading already taken (one reading per
    /// request, plan 43 C7-H1 §12).
    pub fn usable_at(&self, honour: HonourMs) -> bool {
        if self.lost.load(Ordering::Relaxed) {
            return false;
        }
        if self.epoch_held.load(Ordering::Relaxed) {
            return true;
        }
        self.valid_until_honour.load(Ordering::Relaxed) - honour.0 > expiry_margin_ms()
    }

    /// Plan 30 §M8: this node is the sequencer for reads — a usable
    /// lease, no takeover gate, no release in progress — so its replica
    /// is authoritative and a `cto=strict` read needs no ReadIndex. The
    /// handoff pause does not matter (it closes this node's own new
    /// writes, not its authority). Plan 30 §M9: on a tenure that may be
    /// taken over before its lease expires, only with fresh S3 liveness;
    /// otherwise the read goes through the core, which probes first.
    pub fn reads_locally(&self) -> bool {
        self.reads_locally_at(protocol().honour())
    }

    /// [`Self::reads_locally`] at an honour reading already taken: one
    /// reading for the lease and the liveness check, both judged on the
    /// honour clock (plan 43 C7-H1).
    pub fn reads_locally_at(&self, honour: HonourMs) -> bool {
        if self.releasing.load(Ordering::SeqCst)
            || self.gate_pending.load(Ordering::SeqCst)
            || !self.usable_at(honour)
        {
            return false;
        }
        // The core's rule (`Core::renew_fresh`), one definition.
        constellation_authority::core::liveness_fresh(
            self.fast_tenure.load(Ordering::Relaxed),
            honour,
            HonourMs(self.last_s3_fresh_honour.load(Ordering::Relaxed)),
            self.fresh_window_ms.load(Ordering::Relaxed),
        )
    }

    /// Plan 43 C7-H2: the driver mirrors what holds a release back.
    ///
    /// `floor_until`: the takeover floor's end on this node's wait clock
    /// (plan 43 C7-H1: a forward wall step must not release early).
    pub fn set_release_hold(&self, floor_until: WaitMs, fast_gate: bool) {
        self.floor_until_wait
            .store(floor_until.0, Ordering::Relaxed);
        self.fast_gate.store(fast_gate, Ordering::Relaxed);
    }

    /// What would hold back a release of the lease now, if anything: a
    /// fast takeover's pending gate, or the takeover floor.
    pub fn release_hold(&self) -> Option<ReleaseHold> {
        if self.fast_gate.load(Ordering::Relaxed) {
            return Some(ReleaseHold::Gate);
        }
        let left = self.floor_until_wait.load(Ordering::Relaxed) - crate::locks::now().wait.0;
        (left > 0).then(|| ReleaseHold::Floor(std::time::Duration::from_millis(left as u64)))
    }

    /// Plan 30 §M9: the driver mirrors the core's liveness bookkeeping
    /// (`last_s3_fresh` on the honour clock).
    pub fn set_liveness(&self, fast_tenure: bool, last_s3_fresh: HonourMs) {
        self.fast_tenure.store(fast_tenure, Ordering::Relaxed);
        self.last_s3_fresh_honour
            .store(last_s3_fresh.0, Ordering::Relaxed);
    }

    /// As [`Self::usable`], but also closed by the releasing flag, a
    /// pending takeover gate and the handoff pause.
    pub fn open_for_new_mutation(&self) -> bool {
        self.open_for_new_mutation_at(protocol().now())
    }

    /// [`Self::open_for_new_mutation`] at a reading already taken: the
    /// lease on its honour clock, the handoff pause on the wait clock
    /// (liveness: a forward step must not end the pause early).
    pub fn open_for_new_mutation_at(&self, now: Now) -> bool {
        if self.releasing.load(Ordering::SeqCst) || self.gate_pending.load(Ordering::SeqCst) {
            return false;
        }
        if self.epoch_held.load(Ordering::Relaxed) {
            return self.usable_at(now.honour);
        }
        if self.handoff_pause_until_ms.load(Ordering::Relaxed) > now.wait.0 {
            return false;
        }
        self.usable_at(now.honour)
    }

    /// Admit one new mutation, atomically with respect to a release (see
    /// the module doc): `None` when [`Self::open_for_new_mutation`] is
    /// closed. Hold the guard across the mutation's metadata write, and
    /// no longer.
    pub fn admit(&self) -> Option<AdmitGuard<'_>> {
        self.admit_at(protocol().now())
    }

    /// [`Self::admit`] at the request's one reading (`View`'s fast path
    /// takes a single `Now` for everything it decides at admission).
    pub fn admit_at(&self, now: Now) -> Option<AdmitGuard<'_>> {
        // Plan 30 §M9: under a durability gate the fast path still
        // executes here; its acknowledgement then waits for the core's
        // durable watermark (`View::ack_when_durable`).
        //
        // Nor while this node leaves: a close, a snapshot or a prune that
        // commits here does not pass `View`'s wait at the gate first. The
        // close then goes the way that waits there.
        self.inflight.fetch_add(1, Ordering::SeqCst);
        // Before the flags: once the epoch of a new tenure is seen here, its takeover
        // gate is too (`Self::mirror` stores the gate first).
        let epoch = self.epoch.load(Ordering::Acquire);
        if !self.leave_gate.is_shut() && self.open_for_new_mutation_at(now) {
            Some(AdmitGuard { view: self, epoch })
        } else {
            self.inflight.fetch_sub(1, Ordering::SeqCst);
            None
        }
    }

    /// [`Self::admit`] for a control command that journals its change here: take the
    /// lease if it is not held, and wait (at most [`ADMIT_WAIT`]) until it is open for
    /// new writes, which a takeover gate or a handoff can delay.
    pub(crate) async fn admit_command(
        &self,
        sync: &tokio::sync::mpsc::UnboundedSender<crate::sync::SyncRequest>,
    ) -> Result<AdmitGuard<'_>, NoLease> {
        if let Some(admitted) = self.admit() {
            return Ok(admitted);
        }
        let (reply, receive) = tokio::sync::oneshot::channel();
        sync.send(crate::sync::SyncRequest::Acquire { reply })
            .map_err(|_| NoLease::Stopped)?;
        let progress = receive
            .await
            .map_err(|_| NoLease::Stopped)?
            .map_err(NoLease::Refused)?;
        if !progress.acquired {
            let holder = match progress.holder {
                0 => String::new(),
                node => format!(" (node {node})"),
            };
            return Err(NoLease::Refused(format!(
                "subtree write lease is held by another node{holder}"
            )));
        }
        let deadline = tokio::time::Instant::now() + ADMIT_WAIT;
        loop {
            if let Some(admitted) = self.admit() {
                return Ok(admitted);
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(NoLease::Refused(
                    "the write lease is not open for changes yet; try again".into(),
                ));
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }

    /// The mutations running here: past the leave gate, or admitted.
    pub fn running(&self) -> u64 {
        self.leave_gate.running() + u64::from(self.inflight.load(Ordering::SeqCst))
    }

    /// Wait for every mutation admitted before the releasing flag went
    /// up to finish (bounded by [`QUIESCE_MAX`]). The driver calls this
    /// before a release CAS.
    pub async fn wait_quiescent(&self) {
        let deadline = Instant::now() + QUIESCE_MAX;
        while self.inflight.load(Ordering::SeqCst) > 0 {
            if Instant::now() >= deadline {
                tracing::warn!(
                    inflight = self.inflight.load(Ordering::SeqCst),
                    "a release waited {QUIESCE_MAX:?} for admitted mutations to finish; proceeding"
                );
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    }

    /// Plan 30 §M9: whether a fast-path acknowledgement waits for
    /// durability.
    pub fn ack_gated(&self) -> bool {
        self.ack_gated.load(Ordering::Relaxed)
    }

    /// Whether the takeover gate is still pending (`status`).
    pub fn gate_pending(&self) -> bool {
        self.gate_pending.load(Ordering::SeqCst)
    }

    pub fn is_lost(&self) -> bool {
        self.lost.load(Ordering::Relaxed)
    }

    /// Record write activity; keeps the idle-release timer from firing
    /// under a running workload.
    pub fn touch(&self, now: WaitMs) {
        self.last_write_ms.store(now.0, Ordering::Relaxed);
        self.touches.fetch_add(1, Ordering::Relaxed);
    }

    /// Gated local mutations since start (see `touches`).
    pub fn touches(&self) -> u64 {
        self.touches.load(Ordering::Relaxed)
    }

    /// Wait-clock ms of the last fast-path write (0 if none).
    pub fn last_write_ms(&self) -> i64 {
        self.last_write_ms.load(Ordering::Relaxed)
    }

    pub fn status(&self) -> constellation_control::proto::types::LeaseStatus {
        // On the honour clock, the one the lease is judged on (plan 43
        // C7-H1): what is left is what this node will honour.
        let now = protocol().honour().0;
        let until = self.valid_until_honour.load(Ordering::Relaxed);
        constellation_control::proto::types::LeaseStatus {
            held: until > now,
            holder: self.holder.load(Ordering::Relaxed),
            epoch: self.epoch.load(Ordering::Relaxed),
            expires_in_ms: if until > 0 { until - now } else { 0 },
            lost: self.lost.load(Ordering::Relaxed),
            waiting_for_group: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use constellation_authority::{Ms, Now};
    use replicix_objcas::lease::now_unix_ms;
    use replicix_objcas::{Lease, LeaseMode, LeaseStore};

    fn tag() -> replicix_objcas::LeaseTag {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        rt.block_on(async {
            let store = std::sync::Arc::new(object_store::memory::InMemory::new());
            LeaseStore::new(store, "p0", LeaseMode::Cas)
                .try_create(&Lease::granted("p0", 1, 1, 1000))
                .await
                .unwrap()
        })
    }

    /// Plan 43 C7-H1 (2/4): the view judges the lease the core mirrored, and
    /// the liveness proof a strict read needs, on the honour clock: a
    /// backward wall step of 3 s, a hundred milliseconds before either ends,
    /// does not give it 3 s more (`step_test_wall` moves this thread's test
    /// clock as a wall step does). Fails on the parent: both were wall
    /// values compared with the stepped-back wall clock.
    #[test]
    fn usable_ends_at_the_honour_end_after_a_backward_step() {
        let cfg = Config::defaults(7, 1);
        let start = crate::locks::now();
        let mut state = LeaseState::default();
        let lease = state.granted_lease(start, &cfg, None, false, false);
        state.adopt(start, lease, tag(), None);
        let view = LeaseView::default();
        view.mirror(&state, start, &cfg, false);
        let margin = expiry_margin_ms();
        let ttl = cfg.ttl_ms as i64;
        crate::locks::advance_test_clock(ttl - margin - 100);
        crate::locks::step_test_wall(-3_000);
        let at = crate::locks::now();
        assert!(view.usable_at(at.honour));
        crate::locks::advance_test_clock(101);
        let at = crate::locks::now();
        assert!(
            !view.usable_at(at.honour),
            "usable past its honour end because the wall clock stepped back"
        );
        // What the parent judged: the wall expiry against the wall clock.
        let wall_expiry = start.wall.0 + ttl;
        assert!(wall_expiry - at.wall.0 > margin, "the old rule says usable");
        // The liveness proof: fresh within the window of its send.
        let view = LeaseView::default();
        let renewed = crate::locks::now();
        let mut state = LeaseState::default();
        let lease = state.granted_lease(renewed, &cfg, None, false, false);
        state.adopt(renewed, lease, tag(), None);
        view.mirror(&state, renewed, &cfg, false);
        let sent = renewed.honour;
        view.set_liveness(true, sent);
        let w = cfg.backup_takeover_ms as i64;
        let waited = (crate::locks::now().honour.since(sent) + w - 100) as u64;
        crate::locks::advance_test_clock(waited as i64);
        crate::locks::step_test_wall(-3_000);
        assert!(
            view.reads_locally_at(crate::locks::now().honour),
            "inside the window"
        );
        crate::locks::advance_test_clock(200);
        assert!(
            !view.reads_locally_at(crate::locks::now().honour),
            "fresh past its window because the wall clock stepped back"
        );
    }

    /// Plan 43 C7-H2: what holds back a release, as the upgrade's handover
    /// waits on it: nothing, a fast takeover's pending gate, or the floor
    /// with its remainder (the gate first: it has no end of its own).
    #[test]
    fn the_release_hold_names_the_gate_or_the_floors_remainder() {
        use std::time::Duration;
        let view = LeaseView::default();
        assert_eq!(view.release_hold(), None);
        let wait = |d: i64| WaitMs(crate::locks::now().wait.0 + d);
        view.set_release_hold(wait(-1), false);
        assert_eq!(view.release_hold(), None, "a floor in the past holds");
        view.set_release_hold(wait(5_000), false);
        match view.release_hold() {
            Some(ReleaseHold::Floor(left)) => {
                assert!(left > Duration::from_millis(4_000) && left <= Duration::from_secs(5))
            }
            other => panic!("{other:?}"),
        }
        view.set_release_hold(wait(5_000), true);
        assert_eq!(view.release_hold(), Some(ReleaseHold::Gate));
        view.set_release_hold(WaitMs(0), false);
        assert_eq!(view.release_hold(), None);
    }

    /// Plan 43 C7-H1: the floor's remainder is on the wait clock, which a
    /// forward wall step does not move: the handover that waits for the floor
    /// is not released early by one. Fails on the parent (a wall deadline
    /// read against the stepped wall clock: the remainder drops by the step).
    #[test]
    fn release_hold_is_not_shortened_by_a_forward_step() {
        use std::time::Duration;
        let view = LeaseView::default();
        let wait = crate::locks::now().wait;
        view.set_release_hold(WaitMs(wait.0 + 5_000), false);
        crate::locks::advance_test_clock(1_000);
        crate::locks::step_test_wall(4_500);
        match view.release_hold() {
            Some(ReleaseHold::Floor(left)) => assert!(
                left > Duration::from_millis(3_900) && left <= Duration::from_millis(4_000),
                "the floor's remainder moved with the wall step: {left:?}"
            ),
            other => panic!("the floor ended with the wall step: {other:?}"),
        }
        crate::locks::step_test_wall(-30_000);
        match view.release_hold() {
            Some(ReleaseHold::Floor(left)) => assert!(left <= Duration::from_millis(4_000)),
            other => panic!("a backward step ended or lengthened the floor: {other:?}"),
        }
    }

    /// The mirror follows the core's state: held opens the fast path;
    /// the releasing flag, a pending gate and the handoff pause close it
    /// (a pause leaves `usable` alone, so shipping still drains); a
    /// continuation-epoch hold opens it without an S3 lease.
    #[test]
    fn the_mirror_tracks_the_core_gates() {
        let cfg = Config::defaults(7, 1);
        let now = Ms(now_unix_ms());
        let view = LeaseView::default();
        let mut state = LeaseState::default();
        view.mirror(&state, Now::same(now.0), &cfg, false);
        assert!(!view.usable());
        assert!(view.admit().is_none());

        let lease = state.granted_lease(Now::same(now.0), &cfg, None, false, false);
        state.adopt(Now::same(now.0), lease, tag(), None);
        view.mirror(&state, Now::same(now.0), &cfg, false);
        assert!(view.usable());
        assert!(view.open_for_new_mutation());
        assert_eq!(view.status().holder, 7);

        state.releasing = true;
        view.mirror(&state, Now::same(now.0), &cfg, false);
        assert!(view.usable());
        assert!(view.admit().is_none(), "releasing closes new mutations");
        state.releasing = false;

        state.pause_until = WaitMs(now.0 + cfg.handoff_pause_ms as i64);
        view.mirror(&state, Now::same(now.0), &cfg, false);
        assert!(view.usable());
        assert!(!view.open_for_new_mutation(), "paused for a handoff");
        state.pause_until = WaitMs(0);

        state.gate = Some(constellation_authority::core::PendingGate {
            epoch: 1,
            takeover: true,
            marker_shipped: false,
            drained: true,
            fast_prev: false,
            backup_tail_epoch: None,
            shippable: false,
            fence_only: false,
        });
        view.mirror(&state, Now::same(now.0), &cfg, false);
        assert!(view.gate_pending());
        assert!(view.admit().is_none());
        state.gate = None;

        state.released();
        state.adopt_epoch_hold(Now::same(now.0), 3);
        view.mirror(&state, Now::same(now.0), &cfg, false);
        assert!(view.usable() && view.open_for_new_mutation());
        assert_eq!(view.status().epoch, 3);
    }

    /// An admitted mutation is counted until its guard drops, and the
    /// quiescence wait returns once none is in flight.
    #[test]
    fn admitted_mutations_are_waited_for() {
        let cfg = Config::defaults(7, 1);
        let now = Ms(now_unix_ms());
        let view = std::sync::Arc::new(LeaseView::default());
        let mut state = LeaseState::default();
        let lease = state.granted_lease(Now::same(now.0), &cfg, None, false, false);
        state.adopt(Now::same(now.0), lease, tag(), None);
        view.mirror(&state, Now::same(now.0), &cfg, false);
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_time()
            .build()
            .unwrap();
        rt.block_on(async {
            let guard = view.admit().expect("open");
            assert_eq!(view.inflight.load(Ordering::SeqCst), 1);
            let waiter = {
                let view = view.clone();
                tokio::spawn(async move {
                    view.wait_quiescent().await;
                })
            };
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            assert!(!waiter.is_finished());
            drop(guard);
            tokio::time::timeout(std::time::Duration::from_secs(2), waiter)
                .await
                .expect("quiescent")
                .unwrap();
        });
    }

    /// The delegate's fast path admits an op only when its delegation
    /// owns everything the op changes. An unlink of a second link, in the
    /// subtree, of a file whose primary link is the root's changes the
    /// file's `nlink` and `ctime`, which the root's read delegations on the
    /// file cover: the op goes through the core (to the root, which
    /// recalls them), not through the delegate, whose writes recall only
    /// its own table. Fails on the parent: admitted.
    #[test]
    fn the_delegates_fast_path_leaves_an_unlink_of_a_root_owned_files_link_to_the_core() {
        use constellation_fs_core::types::ROOT_INO;
        use constellation_meta::{execute_mutate, LogRecord, Meta, MutateOp};
        let meta = Meta::open_in_memory().unwrap();
        let dir = meta.allocate_ino(ROOT_INO).unwrap();
        meta.apply_records(&[
            LogRecord::Mkdir {
                parent: ROOT_INO,
                name: "d".into(),
                ino: dir,
                mode: 0o755,
                uid: 0,
                gid: 0,
                time_ns: 1,
            },
            LogRecord::delegate_one(3, 7, dir, constellation_meta::SubtreeKind::Placed),
        ])
        .unwrap();
        let x = meta.allocate_ino(ROOT_INO).unwrap();
        let y = meta.allocate_ino(dir).unwrap();
        for op in [
            MutateOp::Create {
                parent: ROOT_INO,
                name: "x".into(),
                ino: x,
                mode: 0o644,
                uid: 0,
                gid: 0,
            },
            MutateOp::Link {
                ino: x,
                parent: dir,
                name: "hl".into(),
            },
            MutateOp::Create {
                parent: dir,
                name: "y".into(),
                ino: y,
                mode: 0o644,
                uid: 0,
                gid: 0,
            },
        ] {
            execute_mutate(&meta, &op, None).unwrap();
        }
        let view = DelegateView::default();
        view.mirror(&constellation_authority::core::DelegView {
            mine: vec![(vec![dir], 7, i64::MAX / 2, false, 0, 0, 0, String::new())],
            ..Default::default()
        });
        let now = Now::same(0);
        let unlink = |name: &str| MutateOp::Unlink {
            parent: dir,
            name: name.into(),
        };
        assert_eq!(
            view.admit_for(&meta, &unlink("y"), now).map(|a| a.gen),
            Some(7),
            "the subtree's own file"
        );
        assert!(
            view.admit_for(&meta, &unlink("hl"), now).is_none(),
            "admitted an unlink that changes a root-owned file"
        );
    }

    /// Plan 46 M1.3 step 9 (ADR-55), test 17: the root's own sticky grant is
    /// an entry of the same view as any holder's: its fast path admits an op
    /// the stream owns at local speed once the core publishes the stream as
    /// not stopped (honoured: the record is archived), and admits nothing
    /// while the core publishes it stopped (the record is not carried yet:
    /// the op goes through the core, which parks it). The root's own fast
    /// path (`root_fast_path`) never executes a name the stream owns.
    #[test]
    fn the_root_fast_path_uses_the_delegate_entry_for_its_own_grant() {
        use constellation_fs_core::types::ROOT_INO;
        use constellation_meta::{LogRecord, Meta, MutateOp};
        let meta = Meta::open_in_memory().unwrap();
        // (Node 1 is this node, the root, and the stream's holder.)
        meta.set_node_prefix(1).unwrap();
        let dir = meta.allocate_ino(ROOT_INO).unwrap();
        meta.apply_records(&[
            LogRecord::Mkdir {
                parent: ROOT_INO,
                name: "d".into(),
                ino: dir,
                mode: 0o755,
                uid: 0,
                gid: 0,
                time_ns: 1,
            },
            LogRecord::delegate_one(1, 7, dir, constellation_meta::SubtreeKind::Sticky),
        ])
        .unwrap();
        let create = MutateOp::Create {
            parent: dir,
            name: "f".into(),
            ino: meta.allocate_ino(dir).unwrap(),
            mode: 0o644,
            uid: 0,
            gid: 0,
        };
        let view = DelegateView::default();
        let now = Now::same(0);
        let publish = |stopped: bool| {
            view.mirror(&constellation_authority::core::DelegView {
                mine: vec![(vec![dir], 7, i64::MAX / 2, stopped, 0, 0, 0, String::new())],
                ..Default::default()
            })
        };
        publish(true);
        assert!(
            view.admit_for(&meta, &create, now).is_none(),
            "admitted under a grant whose record the archive has not carried"
        );
        publish(false);
        assert_eq!(
            view.admit_for(&meta, &create, now).map(|a| a.gen),
            Some(7),
            "the root's own grant is not an entry of the delegate view"
        );
        // And the root's own fast path leaves the name to the stream.
        assert!(
            meta.root_fast_path(&create).is_none(),
            "the root's fast path executes a name its own stream owns"
        );
    }

    /// The admission's keys name the inode an unlink takes a name of: `/d/g`
    /// is also `/f`, the root's, so the stream alone does not own the unlink.
    /// A read that fails refuses the admission at once, on the clock it was
    /// given: it waits for nothing while its grant runs out.
    #[test]
    fn the_admission_refuses_on_a_failed_read() {
        use constellation_fs_core::types::ROOT_INO;
        use constellation_meta::{LogRecord, Meta, MutateOp};
        let meta = Meta::open_in_memory().unwrap();
        let dir = meta.allocate_ino(ROOT_INO).unwrap();
        let own_ino = meta.allocate_ino(dir).unwrap();
        let f = meta.allocate_ino(ROOT_INO).unwrap();
        meta.apply_records(&[
            LogRecord::Mkdir {
                parent: ROOT_INO,
                name: "d".into(),
                ino: dir,
                mode: 0o755,
                uid: 0,
                gid: 0,
                time_ns: 1,
            },
            LogRecord::Create {
                parent: ROOT_INO,
                name: "f".into(),
                ino: f,
                mode: 0o644,
                uid: 0,
                gid: 0,
                time_ns: 1,
            },
            LogRecord::Link {
                parent: dir,
                name: "g".into(),
                ino: f,
                time_ns: 1,
            },
            LogRecord::Create {
                parent: dir,
                name: "own".into(),
                ino: own_ino,
                mode: 0o644,
                uid: 0,
                gid: 0,
                time_ns: 1,
            },
            LogRecord::delegate_one(3, 7, dir, constellation_meta::SubtreeKind::Sticky),
        ])
        .unwrap();
        let view = DelegateView::default();
        view.mirror(&constellation_authority::core::DelegView {
            mine: vec![(vec![dir], 7, i64::MAX / 2, false, 0, 0, 0, String::new())],
            ..Default::default()
        });
        let op = MutateOp::Unlink {
            parent: dir,
            name: "g".into(),
        };
        let now = Now::same(0);
        assert!(view.admit_for(&meta, &op, now).is_none());
        // The stream's own file: admitted while every row can be read.
        let own = MutateOp::Unlink {
            parent: dir,
            name: "own".into(),
        };
        drop(view.admit_for(&meta, &own, now).expect("the stream's own"));
        let errors = || meta.read_fault_stats().errors;
        // Each read of the admission in turn, until none is left to fail.
        let mut reads = 0;
        loop {
            let before = errors();
            meta.fail_ownership_reads_for_tests(reads, 1);
            let admitted = view.admit_for(&meta, &own, now).is_some();
            if errors() == before {
                assert!(admitted, "no read failed");
                break;
            }
            assert!(!admitted, "admitted over failed read {reads}");
            assert_eq!(errors(), before + 1, "it read again");
            assert_eq!(view.in_flight.load(std::sync::atomic::Ordering::Acquire), 0);
            reads += 1;
        }
        assert!(reads >= 3, "the name, the table and the walk: {reads}");
        meta.fail_ownership_reads_for_tests(0, 0);
        assert!(view.admit_for(&meta, &own, now).is_some());
        assert!(!meta.store_fenced());
    }

    /// ADR-56 review P1 (`cargo test --release -p constellation-engine --lib
    /// admit_for_threads -- --ignored --nocapture`): the delegate fast path's
    /// admission under 1, 16 and 64 threads of one view, a create in a
    /// delegated directory admitted and dropped in a loop. The cost of the
    /// handover's per-subtree activity record (kept under the entries lock the
    /// admission takes anyway) shows as the ns per admission; compare two builds
    /// with the same test.
    #[test]
    #[ignore = "a microbenchmark"]
    fn admit_for_threads() {
        use constellation_fs_core::types::ROOT_INO;
        use constellation_meta::{LogRecord, Meta, MutateOp};
        let meta = Meta::open_in_memory().unwrap();
        let dir = meta.allocate_ino(ROOT_INO).unwrap();
        meta.apply_records(&[
            LogRecord::Mkdir {
                parent: ROOT_INO,
                name: "d".into(),
                ino: dir,
                mode: 0o755,
                uid: 0,
                gid: 0,
                time_ns: 1,
            },
            LogRecord::delegate_one(3, 7, dir, constellation_meta::SubtreeKind::Sticky),
        ])
        .unwrap();
        let view = DelegateView::default();
        view.mirror(&constellation_authority::core::DelegView {
            mine: vec![(vec![dir], 7, i64::MAX / 2, false, 0, 0, 0, String::new())],
            ..Default::default()
        });
        let op = MutateOp::Create {
            parent: dir,
            name: "f".into(),
            ino: meta.allocate_ino(dir).unwrap(),
            mode: 0o644,
            uid: 0,
            gid: 0,
        };
        let now = Now::same(0);
        const PER_THREAD: u64 = 200_000;
        for threads in [1u64, 16, 64] {
            let t0 = std::time::Instant::now();
            std::thread::scope(|sc| {
                for _ in 0..threads {
                    sc.spawn(|| {
                        for _ in 0..PER_THREAD {
                            let a = view.admit_for(&meta, &op, now);
                            std::hint::black_box(&a);
                        }
                    });
                }
            });
            let ns = t0.elapsed().as_nanos() as u64;
            eprintln!(
                "ADMIT threads {threads}: {} ns per admission per thread, {:.0} k admissions/s",
                ns / PER_THREAD,
                (threads * PER_THREAD) as f64 / (ns as f64 / 1e9) / 1e3
            );
        }
    }

    /// ADR-56: the engine does not stop the fast path on a handover request
    /// (nor ask the caller to wait for it); a recall does.
    #[test]
    fn the_engine_does_not_stop_the_fast_path_on_a_handover_request() {
        use constellation_authority::ReleaseWhy;
        let view = DelegateView::default();
        view.mirror(&constellation_authority::core::DelegView {
            mine: vec![(vec![5, 6], 7, i64::MAX / 2, false, 0, 0, 0, String::new())],
            ..Default::default()
        });
        assert!(!view.release_requested(7, &[5], ReleaseWhy::Handover));
        assert_eq!(
            view.entries.lock().unwrap().list,
            vec![(vec![5, 6], 7, i64::MAX / 2, false)],
            "a handover request left the subtree admitted"
        );
        assert!(view.stopped_dirs.lock().unwrap().is_empty());
        assert!(view.release_requested(7, &[5], ReleaseWhy::Recall));
        assert_eq!(
            view.entries.lock().unwrap().list,
            vec![(vec![6], 7, i64::MAX / 2, false)],
            "a recall stops the subtree it names"
        );
    }
}

/// Plan 30 §M11: the delegations this node holds, mirrored from the
/// core after every event for the FUSE fast path's sibling check
/// (`view::View::mutate_op_rebasable_with_rid`): a write whose keys fall
/// under one of them, while its grant is honoured, executes on the FUSE
/// thread as the delegate (`Meta::delegate_execute`) with no channel
/// round trip, and the core streams it from the journal.
#[derive(Debug, Default)]
pub struct DelegateView {
    /// `(dirs, gen, honoured until, stopped)`: `dirs` the subtrees this node
    /// honours under the stream (plan 46 M1.2 step 9: one the stream grew by
    /// and this node does not honour yet is the core's); `until` on this
    /// node's honour clock (plan 43 C7-H1).
    entries: std::sync::Mutex<Entries>,
    /// Ops the FUSE fast path executed here as the delegate (the core's
    /// `deleg_executed` counts the ones that went through it).
    executed: std::sync::atomic::AtomicU64,
    /// Generations the driver stopped ahead of the core (a recall came
    /// in): the fast path admits nothing under them from that instant,
    /// so the `through` the core answers the recall with is final.
    stopped: std::sync::Mutex<std::collections::HashSet<u64>>,
    /// Subtrees of a generation the driver released ahead of the core (a
    /// release request came in): the mirror leaves them out until the core's
    /// view no longer lists them.
    stopped_dirs: std::sync::Mutex<std::collections::HashSet<(u64, u64)>>,
    /// Fast-path executions admitted and not yet journaled.
    in_flight: std::sync::atomic::AtomicU64,
    /// Plan 30 §M12: the keys of the ops the root's fast path executed
    /// since the driver last drained them, for the placement's
    /// histogram (`Core::place_note_local`).
    fast_path_notes: std::sync::Mutex<Vec<constellation_meta::TouchSet>>,
    /// M16: how many writes the root's fast path executed since the
    /// driver last drained this, for the root lease's placement
    /// (`crate::placement::Placement::note_ops`), exact even when
    /// `fast_path_notes` drops its oldest entries.
    fast_path_ops: std::sync::atomic::AtomicU64,
    /// Plan 30 §M12: ops the root's fast path sent through the core
    /// because a live delegation owned their keys (`status`).
    routed: std::sync::atomic::AtomicU64,
    /// Ops the delegate's fast path sent through the core because its
    /// generation ended at this node's takeover gate while the op waited
    /// for the store's writer lock (`Meta::begin_local`).
    fenced: std::sync::atomic::AtomicU64,
}

/// One stream this node holds, as the fast path reads it: its honoured
/// subtrees, generation, honoured-until and stopped flag.
type DelegateEntry = (Vec<u64>, u64, i64, bool);

/// What [`DelegateView::take_local_notes`] reports: the `(stream, subtree)`
/// pairs admitted under, and the `(stream, subtree, count)` in flight.
pub type LocalNotes = (Vec<(u64, u64)>, Vec<(u64, u64, u64)>);

/// What the delegate fast path reads and writes under the one lock it takes
/// per admission: the streams ([`DelegateEntry`]) and, per (stream,
/// subtree), the activity ADR-56's handover needs.
#[derive(Debug, Default)]
struct Entries {
    list: Vec<DelegateEntry>,
    acts: std::collections::BTreeMap<(u64, u64), std::sync::Arc<DirActivity>>,
}

/// ADR-56: the fast path's admissions under one (stream, subtree): how many
/// are in flight (admitted, not yet journaled), and whether any was admitted
/// since the driver last drained it. Created under the entries lock;
/// counted without one.
#[derive(Debug, Default)]
struct DirActivity {
    in_flight: std::sync::atomic::AtomicU64,
    noted: std::sync::atomic::AtomicBool,
}

/// A fast-path execution admitted under a grant; dropped once the op is
/// journaled (or refused), so a recall can wait for every admitted op.
pub struct DelegateAdmission<'a> {
    pub gen: u64,
    view: &'a DelegateView,
    act: std::sync::Arc<DirActivity>,
}

impl Drop for DelegateAdmission<'_> {
    fn drop(&mut self) {
        self.act
            .in_flight
            .fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
        self.view
            .in_flight
            .fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
    }
}

impl DelegateView {
    /// A recall of `gen` arrived: admit nothing more under it. The
    /// caller waits for `in_flight` to drain before the core answers.
    pub fn stop(&self, gen: u64) {
        self.stopped.lock().unwrap().insert(gen);
        let mut g = self.entries.lock().unwrap();
        for e in g.list.iter_mut() {
            if e.1 == gen {
                e.3 = true;
            }
        }
    }

    /// Plan 46 M1.2 step 10: a release request for the subtrees `dirs` of
    /// `gen` arrived: admit nothing more under them. The rest of the stream
    /// stays admitted. The caller waits for `in_flight` to drain before the
    /// core journals the release.
    pub fn stop_dirs(&self, gen: u64, dirs: &[u64]) {
        let mut g = self.entries.lock().unwrap();
        let mut gone = self.stopped_dirs.lock().unwrap();
        for e in g.list.iter_mut() {
            if e.1 == gen {
                e.0.retain(|d| !dirs.contains(d));
                if e.0.is_empty() {
                    e.3 = true;
                }
            }
        }
        gone.extend(dirs.iter().map(|d| (gen, *d)));
    }

    /// A release request for the subtrees `dirs` of `gen` arrived. A recall
    /// stops the fast path under them (`stop_dirs`) and the caller waits for
    /// its admitted ops to drain (`true`); a handover (ADR-56) stops nothing
    /// and waits for nothing (`false`): the core decides when the holder
    /// lets go, and its own release path stops the fast path then.
    pub fn release_requested(
        &self,
        gen: u64,
        dirs: &[u64],
        why: constellation_authority::ReleaseWhy,
    ) -> bool {
        match why {
            constellation_authority::ReleaseWhy::Recall => {
                self.stop_dirs(gen, dirs);
                true
            }
            constellation_authority::ReleaseWhy::Handover => false,
        }
    }

    /// F1/F9: whether this node still honours its delegation `gen` now
    /// (an admission's re-check once its op holds the store's writer
    /// lock): live, not past its window. A stop (a recall) waits for the
    /// admissions in flight, so it is not looked at.
    pub fn honours(&self, gen: u64) -> bool {
        // The clock the lock and fence decisions read (a unit test's
        // `advance_test_clock` included), as the check at the write does:
        // read afresh, F1 is "judged at the write".
        let now = crate::locks::now().honour.0;
        self.entries
            .lock()
            .unwrap()
            .list
            .iter()
            .any(|(_, g, until, _)| *g == gen && now < *until)
    }

    /// Fast-path executions admitted and not yet journaled.
    pub fn in_flight(&self) -> u64 {
        self.in_flight.load(std::sync::atomic::Ordering::Acquire)
    }

    /// ADR-56: what the delegate's fast path did since the last call, for the
    /// core's handover grace and release: the `(stream, subtree)` pairs it
    /// admitted ops under, and, per `(stream, subtree)`, how many admitted
    /// ops are still in flight. Called after the core's view was mirrored:
    /// an admission under a subtree that left the view is either counted
    /// here or was journaled before.
    pub fn take_local_notes(&self) -> LocalNotes {
        let mut g = self.entries.lock().unwrap();
        let (mut notes, mut inflight) = (Vec::new(), Vec::new());
        for ((gen, dir), a) in g.acts.iter() {
            if a.noted.swap(false, std::sync::atomic::Ordering::Relaxed) {
                notes.push((*gen, *dir));
            }
            let n = a.in_flight.load(std::sync::atomic::Ordering::Acquire);
            if n > 0 {
                inflight.push((*gen, *dir, n));
            }
        }
        // (No admission holds it, and the lock keeps a new one out.)
        g.acts.retain(|_, a| std::sync::Arc::strong_count(a) > 1);
        (notes, inflight)
    }

    /// The fast path executed one op as the delegate.
    pub fn note_executed(&self) {
        self.executed
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    /// Ops the fast path executed as the delegate so far.
    pub fn executed(&self) -> u64 {
        self.executed.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Plan 30 §M12: the root's fast path executed an op with `keys`.
    pub fn note_fast_path(&self, keys: constellation_meta::TouchSet) {
        self.fast_path_ops
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let mut g = self.fast_path_notes.lock().unwrap();
        // Bounded: the driver drains after every event; a long stall
        // keeps the latest instead of growing without bound.
        if g.len() >= 4096 {
            g.remove(0);
        }
        g.push(keys);
    }

    /// The notes since the last drain.
    pub fn take_fast_path_notes(&self) -> Vec<constellation_meta::TouchSet> {
        std::mem::take(&mut *self.fast_path_notes.lock().unwrap())
    }

    /// The fast-path write count since the last drain.
    pub fn take_fast_path_ops(&self) -> u64 {
        self.fast_path_ops
            .swap(0, std::sync::atomic::Ordering::Relaxed)
    }

    /// Plan 30 §M12: the root's fast path sent an op through the core
    /// (a live delegation owned its keys).
    pub fn note_routed(&self) {
        self.routed
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    pub fn routed(&self) -> u64 {
        self.routed.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// The delegate's fast path was refused at the write under a
    /// generation its own takeover gate ended, and sent the op through the
    /// core.
    pub fn note_fenced(&self) {
        self.fenced
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    pub fn fenced(&self) -> u64 {
        self.fenced.load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn mirror(&self, view: &constellation_authority::core::DelegView) {
        let mut stopped = self.stopped.lock().unwrap();
        let mut gone = self.stopped_dirs.lock().unwrap();
        let mut g = self.entries.lock().unwrap();
        g.list.clear();
        for (dirs, gen, until, is_stopped, _, _, _, _) in &view.mine {
            let kept: Vec<u64> = dirs
                .iter()
                .copied()
                .filter(|d| !gone.contains(&(*gen, *d)))
                .collect();
            let all_gone = kept.is_empty() && !dirs.is_empty();
            g.list.push((
                kept,
                *gen,
                *until,
                *is_stopped || stopped.contains(gen) || all_gone,
            ));
        }
        // A generation the core dropped is over: forget the stop. A subtree
        // the core no longer honours is released: forget the stop of it.
        stopped.retain(|gen| view.mine.iter().any(|m| m.1 == *gen));
        gone.retain(|(gen, dir)| view.mine.iter().any(|m| m.1 == *gen && m.0.contains(dir)));
    }

    /// The generation this node executes `op` under right now, if any:
    /// its keys' owner is one of this node's live, honoured delegations.
    /// The admission is in flight until dropped.
    pub fn admit_for(
        &self,
        meta: &constellation_meta::Meta,
        op: &constellation_meta::MutateOp,
        now: Now,
    ) -> Option<DelegateAdmission<'_>> {
        let g = self.entries.lock().unwrap();
        if g.list.is_empty() {
            return None;
        }
        drop(g);
        let now = now.honour.0;
        // The keys (with the inodes the op takes away or moves, as at the
        // core: `keys_of_op_in`; an unlink or a rename of a link in the
        // subtree to a file the root owns changes that file), the table and
        // the walks in one snapshot. It never waits: `now` and the entries
        // would be old by then, so a read that fails sends the op to the core.
        meta.ownership_read(|rows| {
            let keys = rows.keys_of(op);
            // One read of the table serves the owner and the honoured check.
            let table = rows.table();
            let constellation_meta::delegation::Ownership::Delegated(d) =
                table.resolve(rows, &keys)
            else {
                return None;
            };
            self.admit_owned(rows, &table, &keys, d, now)
        })
        .ok()
        .flatten()
    }

    fn admit_owned(
        &self,
        rows: &constellation_meta::delegation::OwnershipView<'_>,
        table: &constellation_meta::delegation::DelegationTable,
        keys: &constellation_meta::TouchSet,
        d: constellation_meta::delegation::Delegation,
        now: i64,
    ) -> Option<DelegateAdmission<'_>> {
        // Counted before the check under the same lock a `stop` takes:
        // once `stop` returns, no new admission of that generation
        // exists and every earlier one is counted.
        let mut g = self.entries.lock().unwrap();
        let Entries { list, acts } = &mut *g;
        let (dirs, gen) = list
            .iter()
            .find(|(_, gen, until, stopped)| *gen == d.gen && !*stopped && now < *until)
            .map(|(dirs, gen, _, _)| (dirs, *gen))?;
        // A subtree the stream grew by and this node does not honour yet is
        // the core's (parked until the record is committed and the root's
        // answer is here).
        if table.touches_unhonoured(rows, keys, gen, dirs) {
            return None;
        }
        self.in_flight
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        // The holder's own activity in the subtree, for a handover's grace
        // and release (ADR-56), counted under the lock this admission holds
        // anyway (the driver drains it after every step).
        let act = acts.entry((gen, d.dir)).or_default().clone();
        act.in_flight
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        // (Written only when it is not set: the line is shared by every thread
        // that admits under the subtree.)
        if !act.noted.load(std::sync::atomic::Ordering::Relaxed) {
            act.noted.store(true, std::sync::atomic::Ordering::Relaxed);
        }
        drop(g);
        Some(DelegateAdmission {
            gen,
            view: self,
            act,
        })
    }
}
