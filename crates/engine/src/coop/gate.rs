//! The requester's own limit on chunk requests in flight to one peer.
//!
//! The holder serves at most a byte budget per requesting key (see
//! `Coop::try_serve_slot`), so a requester that keeps more than that in
//! flight is answered `Busy`. [`peer_budget_bytes`] says how many bytes
//! to keep in flight, and [`PeerGate`] hands them out as request slots:
//! first by class (a fetch with no S3 alternative before a demand read
//! before a prefetch), then first come first served. Prefetch is not
//! served strictly last: while demand reads keep the window full, one
//! prefetch is admitted after every `limit` demand admissions (a window's
//! worth), so readahead keeps overlapping the reads it serves; with no
//! demand waiting it is admitted at once. A fetch with no S3 alternative is
//! always first and never waits behind either.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// The most bytes a requester keeps in flight to one holder: the holder's
/// per-key serving budget, so the requester's slots never exceed what the
/// holder admits.
pub(crate) use super::PER_KEY_SERVE_BYTES as MAX_PEER_BUDGET_BYTES;
/// The most request slots to one peer.
pub(crate) const MAX_PEER_SLOTS: u32 = 16;
/// Chunks in flight to a peer before its rate and round trip are known.
pub(crate) const COLD_SLOTS: u64 = 4;

/// What a waiting chunk request is for. The order is the order they are
/// served in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum FetchClass {
    /// No S3 alternative: another member's epoch write (not in S3 before
    /// the epoch closes) or a chunk handed off for upload.
    NoAlternative,
    /// A read someone is waiting on.
    Demand,
    /// Readahead nobody waits on yet.
    Prefetch,
}

/// Bytes to keep in flight to one peer: twice the bandwidth-delay product
/// of its aggregate rate, no less than four chunks (one chunk, if that is
/// 64 MiB or more), no more than the holder's per-key budget, and no
/// more than half the bytes the rate moves in `timeout` (a fetch queued
/// behind a full window must still finish inside its own timeout), but
/// always at least one chunk. With no rate or round trip yet, or one that
/// is zero, negative, infinite or not a number, the four-chunk floor.
pub(crate) fn peer_budget_bytes(
    chunk: u64,
    rate_bps: f64,
    rtt_ms: Option<f64>,
    timeout: Duration,
) -> u64 {
    let chunk = chunk.clamp(1, MAX_PEER_BUDGET_BYTES);
    let lo = chunk.saturating_mul(COLD_SLOTS).min(MAX_PEER_BUDGET_BYTES);
    let usable = |x: f64| x.is_finite() && x > 0.0;
    let Some(rtt_ms) = rtt_ms.filter(|r| usable(*r)) else {
        return lo;
    };
    if !usable(rate_bps) {
        return lo;
    }
    let to_bytes = |x: f64| -> u64 {
        // Both operands are finite and positive, so the product is finite
        // or infinite, never negative or NaN; `as` saturates.
        if x >= MAX_PEER_BUDGET_BYTES as f64 {
            MAX_PEER_BUDGET_BYTES
        } else {
            x as u64
        }
    };
    let wanted = to_bytes(2.0 * rate_bps * rtt_ms / 1000.0).clamp(lo, MAX_PEER_BUDGET_BYTES);
    let finishes = to_bytes(rate_bps * timeout.as_secs_f64() / 2.0).max(chunk);
    wanted.min(finishes)
}

/// Request slots for `budget` bytes of `chunk`-byte requests.
pub(crate) fn slots_for(chunk: u64, budget: u64) -> u32 {
    let n = budget / chunk.clamp(1, MAX_PEER_BUDGET_BYTES);
    u32::try_from(n)
        .unwrap_or(u32::MAX)
        .clamp(1, MAX_PEER_SLOTS)
}

#[derive(Debug)]
struct GateState {
    limit: u32,
    in_flight: u32,
    next_ticket: u64,
    /// Demand admissions since the last prefetch one.
    demand_since_prefetch: u32,
    /// Keyed (class, ticket): the first entry is the next to be served.
    waiting: BTreeMap<(FetchClass, u64), tokio::sync::oneshot::Sender<()>>,
    /// The chunk a queued prefetch is for, to the ticket it waits under, so
    /// a demand read that starts waiting for that prefetch can move it up
    /// ([`PeerGate::promote`]).
    tags: std::collections::HashMap<[u8; 32], u64>,
}

impl GateState {
    /// Take the waiter with `ticket` out of the queue, whatever its class.
    fn remove_ticket(&mut self, ticket: u64) -> Option<tokio::sync::oneshot::Sender<()>> {
        let removed = [
            FetchClass::NoAlternative,
            FetchClass::Demand,
            FetchClass::Prefetch,
        ]
        .into_iter()
        .find_map(|class| self.waiting.remove(&(class, ticket)));
        if removed.is_some() {
            self.tags.retain(|_, t| *t != ticket);
        }
        removed
    }

    /// The waiter to admit next: a fetch with no alternative first; then
    /// the oldest prefetch if demand has had its `limit` admissions since the
    /// last one; else the oldest of the best class.
    fn next_waiter(&self) -> Option<(FetchClass, u64)> {
        let best = *self.waiting.keys().next()?;
        if best.0 == FetchClass::NoAlternative {
            return Some(best);
        }
        let oldest_prefetch = self
            .waiting
            .range((FetchClass::Prefetch, 0)..)
            .next()
            .map(|(k, _)| *k);
        match oldest_prefetch {
            Some(p) if self.demand_since_prefetch >= self.limit => Some(p),
            _ => Some(best),
        }
    }

    /// Hand free slots to the waiters, best first. A waiter that has gone
    /// (its receiver dropped) takes none.
    fn grant(&mut self) {
        while self.in_flight < self.limit {
            let Some(key) = self.next_waiter() else {
                break;
            };
            let Some(tx) = self.remove_ticket(key.1) else {
                break;
            };
            if tx.send(()).is_ok() {
                self.in_flight += 1;
                match key.0 {
                    FetchClass::Demand => {
                        self.demand_since_prefetch = self.demand_since_prefetch.saturating_add(1);
                    }
                    FetchClass::Prefetch => self.demand_since_prefetch = 0,
                    FetchClass::NoAlternative => {}
                }
            }
        }
    }
}

/// The request slots to one peer.
#[derive(Debug)]
pub(crate) struct PeerGate {
    state: Mutex<GateState>,
    /// Acquires that had to queue, by class ([`FetchClass`] order).
    waits: [std::sync::atomic::AtomicU64; 3],
}

/// One slot; released when dropped.
#[derive(Debug)]
#[must_use]
pub(crate) struct GatePermit {
    gate: Arc<PeerGate>,
}

impl Drop for GatePermit {
    fn drop(&mut self) {
        self.gate.release();
    }
}

/// A queued waiter: leaves the queue however the wait ends, and gives
/// back a slot that was granted but never claimed (the waiting future
/// was dropped, or timed out, between the grant and the wake-up). It owns
/// the receiver, so a grant is either delivered or the entry is still
/// queued: the two cannot be mistaken for one another.
struct Waiting<'a> {
    gate: &'a Arc<PeerGate>,
    ticket: u64,
    rx: tokio::sync::oneshot::Receiver<()>,
    claimed: bool,
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        if self.claimed {
            return;
        }
        let queued = self
            .gate
            .state
            .lock()
            .expect("gate lock")
            .remove_ticket(self.ticket)
            .is_some();
        if !queued && self.rx.try_recv().is_ok() {
            self.gate.release();
        }
    }
}

impl PeerGate {
    pub(crate) fn new(limit: u32) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(GateState {
                limit: limit.max(1),
                in_flight: 0,
                next_ticket: 0,
                demand_since_prefetch: 0,
                waiting: BTreeMap::new(),
                tags: Default::default(),
            }),
            waits: Default::default(),
        })
    }

    /// Change the number of slots. Waiters are served at once if it rose;
    /// requests already in flight keep theirs if it fell.
    pub(crate) fn set_limit(&self, limit: u32) {
        let mut state = self.state.lock().expect("gate lock");
        state.limit = limit.max(1);
        state.grant();
    }

    /// How many acquires of `class` had to queue.
    pub(crate) fn waits(&self, class: FetchClass) -> u64 {
        self.waits[class as usize].load(std::sync::atomic::Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) fn in_flight(&self) -> u32 {
        self.state.lock().expect("gate lock").in_flight
    }

    #[cfg(test)]
    pub(crate) fn waiting_in(&self, class: FetchClass) -> usize {
        self.state
            .lock()
            .expect("gate lock")
            .waiting
            .keys()
            .filter(|(c, _)| *c == class)
            .count()
    }

    #[cfg(test)]
    pub(crate) fn waiting(&self) -> usize {
        self.state.lock().expect("gate lock").waiting.len()
    }

    fn release(&self) {
        let mut state = self.state.lock().expect("gate lock");
        state.in_flight = state.in_flight.saturating_sub(1);
        state.grant();
    }

    /// Move the queued prefetch waiting for chunk `tag` up to the demand
    /// class, keeping its place in line (its ticket): a demand read is now
    /// waiting for that chunk, and must not be served at a prefetch's
    /// priority. `false` if no prefetch for it is queued here.
    pub(crate) fn promote(&self, tag: &[u8; 32]) -> bool {
        let mut state = self.state.lock().expect("gate lock");
        let Some(&ticket) = state.tags.get(tag) else {
            return false;
        };
        let Some(tx) = state.waiting.remove(&(FetchClass::Prefetch, ticket)) else {
            return false;
        };
        state.waiting.insert((FetchClass::Demand, ticket), tx);
        state.grant();
        true
    }

    /// A slot, or `None` if none frees up before `until`.
    #[cfg(test)]
    pub(crate) async fn acquire(
        self: &Arc<Self>,
        class: FetchClass,
        until: std::time::Instant,
    ) -> Option<GatePermit> {
        self.acquire_for(class, None, until).await
    }

    /// [`Self::acquire`] for a queued request that is for chunk `tag`.
    pub(crate) async fn acquire_for(
        self: &Arc<Self>,
        class: FetchClass,
        tag: Option<[u8; 32]>,
        until: std::time::Instant,
    ) -> Option<GatePermit> {
        let (rx, ticket) = {
            let mut state = self.state.lock().expect("gate lock");
            if state.waiting.is_empty() && state.in_flight < state.limit {
                state.in_flight += 1;
                return Some(GatePermit { gate: self.clone() });
            }
            self.waits[class as usize].fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let ticket = state.next_ticket;
            state.next_ticket = state.next_ticket.wrapping_add(1);
            let (tx, rx) = tokio::sync::oneshot::channel();
            state.waiting.insert((class, ticket), tx);
            if let Some(tag) = tag {
                state.tags.insert(tag, ticket);
            }
            (rx, ticket)
        };
        let mut waiting = Waiting {
            gate: self,
            ticket,
            rx,
            claimed: false,
        };
        match tokio::time::timeout_at(tokio::time::Instant::from_std(until), &mut waiting.rx).await
        {
            Ok(Ok(())) => {
                waiting.claimed = true;
                Some(GatePermit { gate: self.clone() })
            }
            // Timed out (the guard leaves the queue, or gives back a slot
            // granted at the last moment), or the gate went away.
            Ok(Err(_)) | Err(_) => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    const MIB: u64 = 1024 * 1024;
    const T: Duration = Duration::from_secs(5);

    fn far() -> Instant {
        Instant::now() + Duration::from_secs(60)
    }

    /// The budget table: cold start, a slow link, the aggregate rate,
    /// and a rate or round trip that is zero, infinite or missing.
    #[test]
    fn the_budget_table() {
        // No sample yet: four chunks, whatever the size (one at 64 MiB).
        for (chunk, want) in [
            (MIB, 4 * MIB),
            (4 * MIB, 16 * MIB),
            (16 * MIB, 64 * MIB),
            (32 * MIB, 64 * MIB),
            (64 * MIB, 64 * MIB),
        ] {
            assert_eq!(peer_budget_bytes(chunk, 0.0, None, T), want, "cold {chunk}");
            assert_eq!(slots_for(chunk, want), (want / chunk).max(1) as u32);
        }
        // Cold start is four slots for every size up to 16 MiB.
        assert_eq!(slots_for(MIB, peer_budget_bytes(MIB, 0.0, None, T)), 4);
        assert_eq!(
            slots_for(4 * MIB, peer_budget_bytes(4 * MIB, 0.0, None, T)),
            4
        );
        assert_eq!(
            slots_for(64 * MIB, peer_budget_bytes(64 * MIB, 0.0, None, T)),
            1
        );
        // 1 GiB/s at 20 ms: 2 x 1 GiB/s x 20 ms = ~41 MiB.
        let gib = 1024.0 * 1024.0 * 1024.0;
        let b = peer_budget_bytes(MIB, gib, Some(20.0), T);
        assert!((40 * MIB..=42 * MIB).contains(&b), "{b}");
        assert_eq!(slots_for(MIB, b), 16, "capped at the slot limit");
        // A LAN round trip stays at the floor.
        assert_eq!(peer_budget_bytes(4 * MIB, gib, Some(0.1), T), 16 * MIB);
        // Slow link: 1 MiB/s at 200 ms wants ~0.4 MiB, the floor says 4
        // MiB, but only 2.5 MiB move in half a timeout: that wins, never
        // below one chunk.
        assert_eq!(
            peer_budget_bytes(MIB, MIB as f64, Some(200.0), T),
            MIB * 5 / 2
        );
        assert_eq!(
            peer_budget_bytes(4 * MIB, MIB as f64, Some(200.0), T),
            4 * MIB,
            "floored at one chunk"
        );
        // The aggregate rate, not a per-stream rate, is what is passed:
        // a higher rate never lowers the budget.
        let mut last = 0;
        for rate in [1e6, 1e7, 1e8, 1e9, 1e10] {
            let b = peer_budget_bytes(4 * MIB, rate, Some(20.0), T);
            assert!(b >= last, "budget fell at {rate}: {b} < {last}");
            last = b;
        }
        // Unusable inputs give the floor.
        for (rate, rtt) in [
            (0.0, Some(20.0)),
            (-1.0, Some(20.0)),
            (f64::NAN, Some(20.0)),
            (f64::INFINITY, Some(20.0)),
            (gib, None),
            (gib, Some(0.0)),
            (gib, Some(-5.0)),
            (gib, Some(f64::NAN)),
            (gib, Some(f64::INFINITY)),
        ] {
            assert_eq!(
                peer_budget_bytes(4 * MIB, rate, rtt, T),
                16 * MIB,
                "{rate} {rtt:?}"
            );
        }
        // Never above what the holder admits per key.
        assert_eq!(peer_budget_bytes(MIB, 1e12, Some(1000.0), T), 64 * MIB);
    }

    #[test]
    fn slots_follow_the_budget_and_stay_in_bounds() {
        for chunk in [MIB, 2 * MIB, 4 * MIB, 8 * MIB, 16 * MIB, 32 * MIB, 64 * MIB] {
            for rate in [0.0, 1e6, 1e8, 1e10] {
                for rtt in [None, Some(0.2), Some(20.0), Some(300.0)] {
                    let b = peer_budget_bytes(chunk, rate, rtt, T);
                    let n = slots_for(chunk, b);
                    assert!((1..=MAX_PEER_SLOTS).contains(&n));
                    assert!(
                        u64::from(n) * chunk <= MAX_PEER_BUDGET_BYTES,
                        "{chunk} x {n} passes the holder's per-key budget"
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn a_gate_hands_out_its_limit_and_no_more() {
        let gate = PeerGate::new(2);
        let a = gate.acquire(FetchClass::Demand, far()).await.unwrap();
        let _b = gate.acquire(FetchClass::Demand, far()).await.unwrap();
        assert_eq!(gate.in_flight(), 2);
        let until = Instant::now() + Duration::from_millis(50);
        assert!(gate.acquire(FetchClass::Demand, until).await.is_none());
        assert_eq!(gate.waiting(), 0, "a timed-out waiter left the queue");
        drop(a);
        assert_eq!(gate.in_flight(), 1);
        assert!(gate.acquire(FetchClass::Demand, far()).await.is_some());
    }

    /// With the gate saturated by prefetches, the next free slot goes to
    /// a no-alternative fetch, then a demand, then the earliest prefetch.
    #[tokio::test]
    async fn waiters_are_served_by_class_then_arrival() {
        let gate = PeerGate::new(1);
        let held = gate.acquire(FetchClass::Prefetch, far()).await.unwrap();
        let order = Arc::new(Mutex::new(Vec::new()));
        let mut tasks = Vec::new();
        for (name, class) in [
            ("prefetch-1", FetchClass::Prefetch),
            ("prefetch-2", FetchClass::Prefetch),
            ("demand", FetchClass::Demand),
            ("member", FetchClass::NoAlternative),
        ] {
            let (g, o) = (gate.clone(), order.clone());
            tasks.push(tokio::spawn(async move {
                let permit = g.acquire(class, far()).await.unwrap();
                o.lock().unwrap().push(name);
                drop(permit);
            }));
            while gate.waiting() < tasks.len() {
                tokio::task::yield_now().await;
            }
        }
        drop(held);
        for t in tasks {
            t.await.unwrap();
        }
        assert_eq!(
            *order.lock().unwrap(),
            ["member", "demand", "prefetch-1", "prefetch-2"]
        );
    }

    /// A waiter whose future is dropped, whether or not a slot had just
    /// been granted to it, leaves no slot behind.
    #[tokio::test]
    async fn a_dropped_waiter_gives_its_slot_back() {
        let gate = PeerGate::new(1);
        let held = gate.acquire(FetchClass::Demand, far()).await.unwrap();
        let waiter = {
            let gate = gate.clone();
            tokio::spawn(async move { gate.acquire(FetchClass::Demand, far()).await })
        };
        while gate.waiting() < 1 {
            tokio::task::yield_now().await;
        }
        // Grant, then drop the waiter before it runs: abort cancels it at
        // its next poll point.
        drop(held);
        waiter.abort();
        let _ = waiter.await;
        for _ in 0..50 {
            tokio::task::yield_now().await;
        }
        assert_eq!(gate.in_flight(), 0, "a granted slot was lost");
        assert_eq!(gate.waiting(), 0);
        assert!(gate.acquire(FetchClass::Demand, far()).await.is_some());
    }

    #[tokio::test]
    async fn a_higher_limit_serves_the_waiters_at_once() {
        let gate = PeerGate::new(1);
        let _held = gate.acquire(FetchClass::Demand, far()).await.unwrap();
        let waiter = {
            let gate = gate.clone();
            tokio::spawn(async move { gate.acquire(FetchClass::Demand, far()).await.is_some() })
        };
        while gate.waiting() < 1 {
            tokio::task::yield_now().await;
        }
        gate.set_limit(2);
        assert!(waiter.await.unwrap());
    }

    /// Admission order with `limit` slots all held and everything queued:
    /// release the held slots and record who is admitted, one at a time.
    async fn admission_order(
        limit: u32,
        queued: &[(&'static str, FetchClass)],
    ) -> Vec<&'static str> {
        let gate = PeerGate::new(limit);
        let held: Vec<_> = {
            let mut v = Vec::new();
            for _ in 0..limit {
                v.push(gate.acquire(FetchClass::Demand, far()).await.unwrap());
            }
            v
        };
        let order = Arc::new(Mutex::new(Vec::new()));
        let mut tasks = Vec::new();
        for &(name, class) in queued {
            let (g, o) = (gate.clone(), order.clone());
            tasks.push(tokio::spawn(async move {
                let permit = g.acquire(class, far()).await.unwrap();
                o.lock().unwrap().push(name);
                // Held until the test lets go, so admissions are one by one.
                tokio::time::sleep(Duration::from_millis(30)).await;
                drop(permit);
            }));
            while gate.waiting() < tasks.len() {
                tokio::task::yield_now().await;
            }
        }
        drop(held);
        for t in tasks {
            t.await.unwrap();
        }
        let got = order.lock().unwrap().clone();
        got
    }

    /// Demand does not starve readahead: one prefetch is admitted after
    /// every `limit` demand admissions, while demand keeps the window full.
    #[tokio::test]
    async fn prefetch_gets_a_bounded_share_behind_a_full_demand_queue() {
        let queued = [
            ("d1", FetchClass::Demand),
            ("d2", FetchClass::Demand),
            ("d3", FetchClass::Demand),
            ("d4", FetchClass::Demand),
            ("d5", FetchClass::Demand),
            ("d6", FetchClass::Demand),
            ("p1", FetchClass::Prefetch),
            ("p2", FetchClass::Prefetch),
        ];
        let got = admission_order(2, &queued).await;
        assert_eq!(
            got,
            ["d1", "d2", "p1", "d3", "d4", "p2", "d5", "d6"],
            "one prefetch per window of demand admissions, oldest first"
        );
    }

    /// With no demand waiting, readahead is admitted at once (it is not
    /// held back for a share it does not need).
    #[tokio::test]
    async fn prefetch_is_admitted_when_demand_leaves_the_budget_unused() {
        let got = admission_order(
            2,
            &[("p1", FetchClass::Prefetch), ("p2", FetchClass::Prefetch)],
        )
        .await;
        assert_eq!(got, ["p1", "p2"]);
    }

    /// A fetch with no S3 alternative is first, also when it arrives while
    /// it is the prefetch's turn (demand has had its window's worth of
    /// admissions), and then it does not wait behind prefetch or demand.
    #[tokio::test]
    async fn a_fetch_with_no_alternative_never_waits_behind_the_others() {
        let gate = PeerGate::new(1);
        let held = gate.acquire(FetchClass::Demand, far()).await.unwrap();
        let order = Arc::new(Mutex::new(Vec::new()));
        let mut tasks = Vec::new();
        for (name, class) in [
            ("d1", FetchClass::Demand),
            ("d2", FetchClass::Demand),
            ("p1", FetchClass::Prefetch),
        ] {
            let (g, o) = (gate.clone(), order.clone());
            tasks.push(tokio::spawn(async move {
                let permit = g.acquire(class, far()).await.unwrap();
                o.lock().unwrap().push(name);
                tokio::time::sleep(Duration::from_millis(100)).await;
                drop(permit);
            }));
            while gate.waiting() < tasks.len() {
                tokio::task::yield_now().await;
            }
        }
        drop(held);
        // d1 is admitted and holds; it is now the prefetch's turn.
        while order.lock().unwrap().is_empty() {
            tokio::task::yield_now().await;
        }
        let (g, o) = (gate.clone(), order.clone());
        tasks.push(tokio::spawn(async move {
            let permit = g.acquire(FetchClass::NoAlternative, far()).await.unwrap();
            o.lock().unwrap().push("m1");
            drop(permit);
        }));
        for t in tasks {
            t.await.unwrap();
        }
        assert_eq!(
            *order.lock().unwrap(),
            ["d1", "m1", "p1", "d2"],
            "the no-alternative fetch goes before the prefetch's turn"
        );
    }

    /// The waits are counted by class, for the acquires that queued only.
    #[tokio::test]
    async fn queued_acquires_are_counted_by_class() {
        let gate = PeerGate::new(1);
        let held = gate.acquire(FetchClass::Prefetch, far()).await.unwrap();
        assert_eq!(
            gate.waits(FetchClass::Prefetch),
            0,
            "an immediate grant is no wait"
        );
        let mut tasks = Vec::new();
        for class in [
            FetchClass::Demand,
            FetchClass::Demand,
            FetchClass::Prefetch,
            FetchClass::NoAlternative,
        ] {
            let g = gate.clone();
            tasks.push(tokio::spawn(async move {
                let _p = g.acquire(class, far()).await.unwrap();
            }));
            while gate.waiting() < tasks.len() {
                tokio::task::yield_now().await;
            }
        }
        drop(held);
        for t in tasks {
            t.await.unwrap();
        }
        assert_eq!(gate.waits(FetchClass::Demand), 2);
        assert_eq!(gate.waits(FetchClass::Prefetch), 1);
        assert_eq!(gate.waits(FetchClass::NoAlternative), 1);
    }

    /// A demand read that starts waiting for a chunk whose prefetch is
    /// queued moves that prefetch up to demand: it keeps its place in line
    /// and is served before the demand reads that queued after it, and
    /// before the prefetch share would have reached it.
    #[tokio::test]
    async fn a_prefetch_a_demand_read_waits_for_is_served_as_demand() {
        let gate = PeerGate::new(2);
        let held = (
            gate.acquire(FetchClass::Demand, far()).await.unwrap(),
            gate.acquire(FetchClass::Demand, far()).await.unwrap(),
        );
        let order = Arc::new(Mutex::new(Vec::new()));
        let mut tasks = Vec::new();
        let x = [7u8; 32];
        for (name, class, tag) in [
            ("d1", FetchClass::Demand, None),
            ("px", FetchClass::Prefetch, Some(x)),
            ("d2", FetchClass::Demand, None),
            ("d3", FetchClass::Demand, None),
        ] {
            let (g, o) = (gate.clone(), order.clone());
            tasks.push(tokio::spawn(async move {
                let permit = g.acquire_for(class, tag, far()).await.unwrap();
                o.lock().unwrap().push(name);
                tokio::time::sleep(Duration::from_millis(20)).await;
                drop(permit);
            }));
            while gate.waiting() < tasks.len() {
                tokio::task::yield_now().await;
            }
        }
        assert!(gate.promote(&x), "the queued prefetch for X moves up");
        assert!(
            !gate.promote(&x),
            "a second promotion finds nothing to move"
        );
        assert!(!gate.promote(&[9u8; 32]), "no prefetch queued for Y");
        drop(held);
        for t in tasks {
            t.await.unwrap();
        }
        assert_eq!(
            *order.lock().unwrap(),
            ["d1", "px", "d2", "d3"],
            "the promoted prefetch keeps its place among the demand reads"
        );
    }
}
