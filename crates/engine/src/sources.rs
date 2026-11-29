//! Latency-adaptive source selection (DESIGN.md §7).
//!
//! Pure scoring: no I/O. The fetch path feeds every real transfer back
//! in through [`Selector::record_ok`] / [`Selector::record_miss`] /
//! [`Selector::record_err`] and asks [`Selector::pick`] /
//! [`Selector::hedge_deadline_ms`] for the next decision.
//!
//! Score is predicted `ETA = TTFB_ewma + size/goodput_ewma + penalties`
//! (recent misses, hard errors, in-flight queue). A challenger must beat
//! the incumbent by more than [`HYSTERESIS`] (~20%) before we switch.
//! Hedging fires when a fetch outlives its predicted P95 first byte
//! *plus* its predicted body time *plus* this node's own cache write per
//! chunk (at most one S3 ETA of it, see [`Selector::hedge_deadline_ms`]);
//! at most one hedge per fetch (the caller enforces the cap).
//!
//! Rendezvous hashing is a composable alternative for "which peer
//! should hold this chunk" — this module only ranks sources that already
//! claim to have it.

use constellation_net::PathKind;
use std::collections::HashMap;
use std::time::{Duration, Instant};

/// Switch only when the challenger is this much faster than the incumbent.
pub const HYSTERESIS: f64 = 0.20;
/// Headroom on the hedge deadline over the predicted transfer, so
/// ordinary jitter does not fire a second request on every fetch.
const HEDGE_SLACK: f64 = 1.5;
const ALPHA: f64 = 0.25;
/// A transfer smaller than this teaches nothing about goodput: its body
/// time is a few packets of latency and scheduling noise. A 10-byte
/// chunk read in 0.5 ms "measured" 20 KB/s, which priced the next 4 MiB
/// ETA at minutes, so the first small file read from a LAN peer handed
/// every later read to S3 (EC2 campaign 6, D2 on OVH: 0.2 s per read of
/// a small file another node had in cache).
pub const GOODPUT_MIN_SAMPLE_BYTES: u64 = 64 * 1024;
/// Prior for a **peer** we have never timed: LAN-ish 2 ms TTFB and
/// 100 MiB/s. Real samples replace this within a handful of fetches.
const PEER_PRIOR_TTFB_MS: f64 = 2.0;
const PEER_PRIOR_GOODPUT_BPS: f64 = 100.0 * 1024.0 * 1024.0;
const PEER_PRIOR_P95_MS: f64 = 8.0;
/// Unsampled S3 is the correctness anchor, not a LAN peer. A 50 ms
/// TTFB prior keeps it behind a healthy peer (DESIGN.md §7 last
/// resort) while still beating a peer that just errored (~50 ms of
/// `err_rate` penalty on top of that peer's TTFB).
const S3_PRIOR_TTFB_MS: f64 = 50.0;
const S3_PRIOR_GOODPUT_BPS: f64 = 50.0 * 1024.0 * 1024.0;
const S3_PRIOR_P95_MS: f64 = 80.0;
/// ETA penalty weight for bloom/busy declines (expected negatives).
const MISS_PENALTY_MS: f64 = 100.0;
/// ETA penalty weight for transport/hash failures (unexpected).
const ERR_PENALTY_MS: f64 = 200.0;
/// Wall-clock window over which concurrent-stream completions are summed
/// into [`SourceStats::aggregate_bps`]. Short enough to track a burst,
/// long enough that a single chunk finishing does not spike the reading.
const AGGREGATE_WINDOW: Duration = Duration::from_millis(500);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SourceId {
    S3,
    Peer(u64),
}

impl SourceId {
    pub fn label(self) -> String {
        match self {
            Self::S3 => "s3".into(),
            Self::Peer(id) => format!("peer-{id}"),
        }
    }
}

#[derive(Debug, Clone)]
pub struct SourceStats {
    pub ttfb_ewma_ms: f64,
    /// Per-stream body goodput (bytes / (total − TTFB)). The selector's ETA
    /// uses this: one GET's expected body time is `size / goodput_bps`.
    pub goodput_bps: f64,
    /// Aggregate path throughput across concurrent streams: bytes completed
    /// in recent wall-clock windows. This is what an operator reading "S3 BW"
    /// expects (matches `fs_read_bench` rates); `goodput_bps` alone under-reports
    /// by roughly the concurrency factor on a saturated WAN path.
    pub aggregate_bps: f64,
    /// Successful fetches (EWMA; rises on ok, decays on miss/err).
    pub hit_rate: f64,
    /// Soft negatives: peer said "no" / busy (bloom FP, admission decline).
    pub miss_rate: f64,
    /// Hard negatives: transport, hash mismatch, S3 errors.
    pub err_rate: f64,
    pub ttfb_p95_ms: f64,
    pub in_flight: u32,
    /// Outcomes recorded (ok + miss + err). Cancelled races do not count.
    pub samples: u64,
    /// Successful transfers only — the TTFB EWMA is a prior until this
    /// is > 0.
    pub ok_samples: u64,
    /// Successful transfers of at least [`GOODPUT_MIN_SAMPLE_BYTES`]:
    /// `goodput_bps` is a prior until this is > 0.
    pub goodput_samples: u64,
    pub transport_rtt_ms: Option<f64>,
    pub path: PathKind,
    /// Open wall-clock window for [`aggregate_bps`].
    window_started: Instant,
    window_bytes: u64,
}

impl Default for SourceStats {
    fn default() -> Self {
        Self::peer_prior()
    }
}

impl SourceStats {
    fn peer_prior() -> Self {
        Self {
            ttfb_ewma_ms: PEER_PRIOR_TTFB_MS,
            goodput_bps: PEER_PRIOR_GOODPUT_BPS,
            aggregate_bps: 0.0,
            hit_rate: 0.0,
            miss_rate: 0.0,
            err_rate: 0.0,
            ttfb_p95_ms: PEER_PRIOR_P95_MS,
            in_flight: 0,
            samples: 0,
            ok_samples: 0,
            goodput_samples: 0,
            transport_rtt_ms: None,
            path: PathKind::Unknown,
            window_started: Instant::now(),
            window_bytes: 0,
        }
    }

    fn s3_prior() -> Self {
        Self {
            ttfb_ewma_ms: S3_PRIOR_TTFB_MS,
            goodput_bps: S3_PRIOR_GOODPUT_BPS,
            aggregate_bps: 0.0,
            hit_rate: 0.0,
            miss_rate: 0.0,
            err_rate: 0.0,
            ttfb_p95_ms: S3_PRIOR_P95_MS,
            in_flight: 0,
            samples: 0,
            ok_samples: 0,
            goodput_samples: 0,
            transport_rtt_ms: None,
            path: PathKind::Unknown,
            window_started: Instant::now(),
            window_bytes: 0,
        }
    }

    /// Aggregate path throughput including the open window, so a status poll
    /// mid-burst does not report only the previous closed window's rate.
    pub fn aggregate_bps_live(&self) -> f64 {
        let elapsed = self.window_started.elapsed();
        let live = if self.window_bytes > 0 && elapsed.as_millis() >= 100 {
            self.window_bytes as f64 / elapsed.as_secs_f64().max(1e-6)
        } else {
            0.0
        };
        if live > 0.0 && self.aggregate_bps > 0.0 {
            ALPHA * live + (1.0 - ALPHA) * self.aggregate_bps
        } else if live > 0.0 {
            live
        } else {
            self.aggregate_bps
        }
    }

    fn prior(id: SourceId) -> Self {
        match id {
            SourceId::S3 => Self::s3_prior(),
            SourceId::Peer(_) => Self::peer_prior(),
        }
    }

    pub fn eta_ms(&self, size: u64) -> f64 {
        // Until a real transfer lands, do not claim LAN goodput. A known
        // probe RTT means we are likely on a WAN path — budget a slow
        // body so S3 can compete; otherwise keep the cold prior.
        let goodput = if self.goodput_samples == 0 {
            match self.transport_rtt_ms {
                Some(rtt) if rtt >= 50.0 => S3_PRIOR_GOODPUT_BPS,
                _ => self.goodput_bps,
            }
        } else {
            self.goodput_bps
        };
        let xfer = if goodput > 1.0 {
            (size as f64) / goodput * 1000.0
        } else {
            1_000.0
        };
        let miss_pen = self.miss_rate * MISS_PENALTY_MS;
        let err_pen = self.err_rate * ERR_PENALTY_MS;
        let q_pen = f64::from(self.in_flight)
            * self.ttfb_ewma_ms.max(self.transport_rtt_ms.unwrap_or(0.0))
            * 0.5;
        let transport_floor = self.transport_rtt_ms.unwrap_or(0.0);
        let path_penalty = if self.path == PathKind::Relay {
            20.0
        } else {
            0.0
        };
        self.ttfb_ewma_ms.max(transport_floor) + xfer + miss_pen + err_pen + q_pen + path_penalty
    }
}

#[derive(Debug, Default)]
pub struct Selector {
    stats: HashMap<SourceId, SourceStats>,
    incumbent: Option<SourceId>,
    /// What this node's own cache write (create, write, fdatasync, rename)
    /// costs per fetched chunk: high-EWMA like [`SourceStats::ttfb_p95_ms`],
    /// 0 until the first write. A fetch races the hedge deadline while the
    /// workers that poll it also run these writes, so a slow local disk
    /// stretches a healthy fetch as much as a slow peer does.
    local_write_ewma_ms: f64,
    local_write_p95_ms: f64,
}

impl Selector {
    pub fn stats(&self, id: SourceId) -> SourceStats {
        self.stats
            .get(&id)
            .cloned()
            .unwrap_or_else(|| SourceStats::prior(id))
    }

    pub fn all_stats(&self) -> Vec<(SourceId, SourceStats)> {
        let mut v: Vec<_> = self.stats.iter().map(|(k, v)| (*k, v.clone())).collect();
        if !v.iter().any(|(id, _)| *id == SourceId::S3) {
            v.push((SourceId::S3, SourceStats::prior(SourceId::S3)));
        }
        v.sort_by_key(|(id, _)| match id {
            SourceId::S3 => 0,
            SourceId::Peer(n) => *n + 1,
        });
        v
    }

    pub fn eta_ms(&self, id: SourceId, size: u64) -> f64 {
        self.stats(id).eta_ms(size)
    }

    /// Best source among `candidates`. S3 is always a legal last resort
    /// even if it was not listed — the caller usually includes it.
    pub fn pick(&mut self, candidates: &[SourceId], size: u64) -> SourceId {
        if candidates.is_empty() {
            return SourceId::S3;
        }
        let mut best = candidates[0];
        let mut best_eta = self.eta_ms(best, size);
        for &c in &candidates[1..] {
            let eta = self.eta_ms(c, size);
            if eta < best_eta {
                best = c;
                best_eta = eta;
            }
        }
        if let Some(inc) = self.incumbent {
            if candidates.contains(&inc) {
                let inc_eta = self.eta_ms(inc, size);
                // Challenger must be >20% faster.
                if best != inc && best_eta * (1.0 + HYSTERESIS) >= inc_eta {
                    return inc;
                }
            }
        }
        self.incumbent = Some(best);
        best
    }

    /// Ranked remaining sources for a hedge (excludes `primary`).
    pub fn next_best(
        &self,
        candidates: &[SourceId],
        primary: SourceId,
        size: u64,
    ) -> Option<SourceId> {
        candidates
            .iter()
            .copied()
            .filter(|c| *c != primary)
            .min_by(|a, b| {
                self.eta_ms(*a, size)
                    .partial_cmp(&self.eta_ms(*b, size))
                    .unwrap_or(std::cmp::Ordering::Equal)
            })
    }

    /// A chunk fetched from any source has been written to the local cache
    /// in `ms` milliseconds.
    pub fn record_local_write(&mut self, ms: f64) {
        if self.local_write_p95_ms <= 0.0 {
            self.local_write_ewma_ms = ms;
            self.local_write_p95_ms = ms;
            return;
        }
        self.local_write_ewma_ms = ALPHA * ms + (1.0 - ALPHA) * self.local_write_ewma_ms;
        let high = ms.max(self.local_write_ewma_ms);
        self.local_write_p95_ms = ALPHA * high * 1.5 + (1.0 - ALPHA) * self.local_write_p95_ms;
    }

    /// Wait this long for the *whole* chunk before firing a hedge.
    ///
    /// The caller races this against a fetch that only resolves once the
    /// last byte has landed, so a bare P95-first-byte deadline would
    /// expire on every healthy transfer — it compares a first-byte
    /// estimate against an end-to-end outcome. Budgeting the expected
    /// body time too, plus [`HEDGE_SLACK`], makes the hedge mean what
    /// DESIGN.md §7 intends: this source is running late, not merely
    /// still running. The node's own write time per chunk is part of the
    /// budget too (`record_local_write`): on a disk-bound node the fetches
    /// share their workers with those writes, and a deadline that only
    /// knew the network fired on the writer's own stalls. It counts for a
    /// peer only (an S3 fetch's own write is inside its fetch time) and at
    /// most one S3 ETA for the chunk, the bound the peer-slot wait uses:
    /// past that, waiting on our own disk does not beat asking S3, and one
    /// long stall must not push the deadline past the request timeout.
    pub fn hedge_deadline_ms(&self, id: SourceId, size: u64) -> u64 {
        let s = self.stats(id);
        let goodput = if s.goodput_samples == 0 {
            match s.transport_rtt_ms {
                Some(rtt) if rtt >= 50.0 => S3_PRIOR_GOODPUT_BPS,
                _ => s.goodput_bps,
            }
        } else {
            s.goodput_bps
        };
        let xfer = if goodput > 1.0 {
            (size as f64) / goodput * 1000.0
        } else {
            1_000.0
        };
        let first = s.ttfb_p95_ms.max(s.transport_rtt_ms.unwrap_or(0.0));
        let own_write = match id {
            SourceId::Peer(_) => self.local_write_p95_ms.min(self.eta_ms(SourceId::S3, size)),
            SourceId::S3 => 0.0,
        };
        ((first + xfer + own_write) * HEDGE_SLACK).max(1.0).ceil() as u64
    }

    pub fn begin(&mut self, id: SourceId) {
        self.stats
            .entry(id)
            .or_insert_with(|| SourceStats::prior(id))
            .in_flight += 1;
    }

    pub fn end(&mut self, id: SourceId) {
        if let Some(s) = self.stats.get_mut(&id) {
            s.in_flight = s.in_flight.saturating_sub(1);
        }
    }

    /// A raced request was canceled because another source completed.
    /// This is not a sample and not an error; only release its queue slot.
    pub fn record_cancelled(&mut self, id: SourceId) {
        self.end(id);
    }

    pub fn record_transport(
        &mut self,
        id: SourceId,
        rtt: Option<std::time::Duration>,
        path: PathKind,
    ) {
        let stats = self
            .stats
            .entry(id)
            .or_insert_with(|| SourceStats::prior(id));
        stats.transport_rtt_ms = rtt.map(|value| value.as_secs_f64() * 1000.0);
        // Do not wipe a known direct/relay observation with Unknown.
        if path != PathKind::Unknown || stats.path == PathKind::Unknown {
            stats.path = path;
        }
    }

    pub fn record_ok(&mut self, id: SourceId, ttfb_ms: f64, bytes: u64, total_ms: f64) {
        let s = self
            .stats
            .entry(id)
            .or_insert_with(|| SourceStats::prior(id));
        if s.ok_samples == 0 {
            s.ttfb_ewma_ms = ttfb_ms.max(0.1);
            s.ttfb_p95_ms = (ttfb_ms * 2.0).max(ttfb_ms + 1.0);
        } else {
            s.ttfb_ewma_ms = ALPHA * ttfb_ms + (1.0 - ALPHA) * s.ttfb_ewma_ms;
            // Cheap P95 stand-in: track a high EWMA of observed TTFB.
            let high = ttfb_ms.max(s.ttfb_ewma_ms);
            s.ttfb_p95_ms = ALPHA * high * 1.5 + (1.0 - ALPHA) * s.ttfb_p95_ms;
        }
        if total_ms > ttfb_ms && bytes >= GOODPUT_MIN_SAMPLE_BYTES {
            let body_s = ((total_ms - ttfb_ms) / 1000.0).max(0.000_001);
            let gp = bytes as f64 / body_s;
            s.goodput_bps = if s.goodput_samples == 0 {
                gp
            } else {
                ALPHA * gp + (1.0 - ALPHA) * s.goodput_bps
            };
            s.goodput_samples += 1;
        }
        // Aggregate path rate: sum bytes across concurrent completions in a
        // wall-clock window. Per-stream `goodput_bps` alone looks like a few
        // Mbps under high concurrency even while the path carries hundreds.
        s.window_bytes = s.window_bytes.saturating_add(bytes);
        let elapsed = s.window_started.elapsed();
        if elapsed >= AGGREGATE_WINDOW {
            let rate = s.window_bytes as f64 / elapsed.as_secs_f64().max(1e-6);
            s.aggregate_bps = if s.aggregate_bps <= 0.0 {
                rate
            } else {
                ALPHA * rate + (1.0 - ALPHA) * s.aggregate_bps
            };
            s.window_bytes = 0;
            s.window_started = Instant::now();
        }
        s.hit_rate = ALPHA * 1.0 + (1.0 - ALPHA) * s.hit_rate;
        s.miss_rate *= 1.0 - ALPHA;
        s.err_rate *= 1.0 - ALPHA;
        s.samples += 1;
        s.ok_samples += 1;
        s.in_flight = s.in_flight.saturating_sub(1);
    }

    /// Peer declined (bloom false positive, busy, not present). Expected;
    /// soft ETA penalty only — does not clear the incumbent.
    pub fn record_miss(&mut self, id: SourceId) {
        let s = self
            .stats
            .entry(id)
            .or_insert_with(|| SourceStats::prior(id));
        s.hit_rate *= 1.0 - ALPHA;
        s.miss_rate = ALPHA * 1.0 + (1.0 - ALPHA) * s.miss_rate;
        s.samples += 1;
        s.in_flight = s.in_flight.saturating_sub(1);
    }

    /// Transport/hash/S3 failure. Unexpected; clears incumbent so the
    /// next pick can leave a dead peer.
    pub fn record_err(&mut self, id: SourceId) {
        let s = self
            .stats
            .entry(id)
            .or_insert_with(|| SourceStats::prior(id));
        s.hit_rate *= 1.0 - ALPHA;
        s.err_rate = ALPHA * 1.0 + (1.0 - ALPHA) * s.err_rate;
        s.samples += 1;
        s.in_flight = s.in_flight.saturating_sub(1);
        // A dead peer should lose the incumbent slot so the next pick
        // can leave it.
        if self.incumbent == Some(id) {
            self.incumbent = None;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_candidates_fall_back_to_s3() {
        let mut s = Selector::default();
        assert_eq!(s.pick(&[], 1000), SourceId::S3);
    }

    #[test]
    fn faster_peer_wins_on_a_cold_selector() {
        let mut s = Selector::default();
        // Seed S3 as slow, peer 2 as fast.
        s.record_ok(SourceId::S3, 200.0, 1_000_000, 400.0);
        s.record_ok(SourceId::Peer(2), 1.0, 1_000_000, 10.0);
        let pick = s.pick(&[SourceId::S3, SourceId::Peer(2)], 1_000_000);
        assert_eq!(pick, SourceId::Peer(2));
    }

    #[test]
    fn hysteresis_keeps_the_incumbent_for_a_small_gap() {
        let mut s = Selector::default();
        s.record_ok(SourceId::Peer(1), 10.0, 1_000_000, 20.0);
        s.record_ok(SourceId::Peer(2), 11.0, 1_000_000, 21.0);
        let first = s.pick(&[SourceId::Peer(1), SourceId::Peer(2)], 1_000_000);
        assert_eq!(first, SourceId::Peer(1));
        // Peer 2 is slightly faster now but not 20% faster.
        s.record_ok(SourceId::Peer(2), 9.5, 1_000_000, 19.0);
        let second = s.pick(&[SourceId::Peer(1), SourceId::Peer(2)], 1_000_000);
        assert_eq!(second, SourceId::Peer(1), "must hold the incumbent");
    }

    #[test]
    fn hysteresis_yields_when_the_challenger_is_clearly_faster() {
        let mut s = Selector::default();
        s.record_ok(SourceId::S3, 200.0, 1_000_000, 400.0);
        s.pick(&[SourceId::S3], 1000); // incumbent = S3
        s.record_ok(SourceId::Peer(1), 2.0, 1_000_000, 5.0);
        let pick = s.pick(&[SourceId::S3, SourceId::Peer(1)], 1_000_000);
        assert_eq!(pick, SourceId::Peer(1));
    }

    const MIB: u64 = 1024 * 1024;

    /// The bug this encodes: the deadline used to be a P95 *first byte*
    /// while the caller races it against a fetch that resolves on the
    /// *last* byte, so every healthy transfer tripped a hedge and the
    /// fleet issued two requests for every chunk.
    #[test]
    fn a_healthy_transfer_finishes_inside_its_own_hedge_deadline() {
        let mut s = Selector::default();
        // 1 MiB, first byte at 100 ms, done at 200 ms.
        s.record_ok(SourceId::S3, 100.0, MIB, 200.0);
        let deadline = s.hedge_deadline_ms(SourceId::S3, MIB);
        assert!(
            deadline > 200,
            "an identical repeat would hedge: deadline {deadline} ms vs a 200 ms transfer"
        );
        assert!(
            deadline < 1_000,
            "deadline {deadline} ms is too loose to catch a stalled source"
        );
    }

    /// A cold source must not hedge on the mere fact that a large chunk
    /// takes longer than a small one to arrive.
    #[test]
    fn hedge_deadline_grows_with_the_chunk_size() {
        let s = Selector::default();
        let small = s.hedge_deadline_ms(SourceId::Peer(1), MIB);
        let large = s.hedge_deadline_ms(SourceId::Peer(1), 8 * MIB);
        assert!(large > small, "{large} ms is not later than {small} ms");
    }

    /// The deadline is 1.5 x (TTFB p95 + body time + this node's own write
    /// time per chunk). A peer timed at 10 ms TTFB and 4 ms for 4 MiB has a
    /// 20 ms TTFB stand-in and a 4 ms body, so 36 ms with no writes seen.
    fn timed_peer() -> Selector {
        let mut s = Selector::default();
        s.record_ok(SourceId::Peer(1), 10.0, 4 * MIB, 14.0);
        s
    }

    fn near(deadline: u64, expected_ms: f64) -> bool {
        (deadline as f64 - expected_ms).abs() <= 1.0
    }

    #[test]
    fn hedge_deadline_is_the_slack_times_first_byte_body_and_local_write() {
        let mut s = timed_peer();
        let none = s.hedge_deadline_ms(SourceId::Peer(1), 4 * MIB);
        assert!(near(none, 36.0), "no write seen: {none} ms, expected 36");
        s.record_local_write(40.0);
        let with = s.hedge_deadline_ms(SourceId::Peer(1), 4 * MIB);
        assert!(
            near(with, 96.0),
            "a 40 ms local write: {with} ms, expected (20 + 4 + 40) x 1.5 = 96"
        );
    }

    /// The write term is the same high-EWMA as the TTFB one: a spike lifts
    /// it, steady writes settle it, and fast writes bring it back down.
    #[test]
    fn local_write_p95_follows_the_writes() {
        let mut s = timed_peer();
        s.record_local_write(40.0);
        s.record_local_write(40.0);
        let steady = s.hedge_deadline_ms(SourceId::Peer(1), 4 * MIB);
        assert!(near(steady, 103.5), "steady 40 ms writes: {steady} ms");
        s.record_local_write(400.0);
        let spiked = s.hedge_deadline_ms(SourceId::Peer(1), 4 * MIB);
        assert!(spiked > steady + 100, "{spiked} ms after a 400 ms write");
        for _ in 0..40 {
            s.record_local_write(1.0);
        }
        let quiet = s.hedge_deadline_ms(SourceId::Peer(1), 4 * MIB);
        assert!(quiet < steady, "{quiet} ms after 40 fast writes");
    }

    /// One long stall (a 10 s fdatasync) must not push the deadline out of
    /// reach: the write term adds at most one S3 ETA for the chunk. The S3
    /// prior is above the 40 ms the other tests feed, so they stay uncapped.
    #[test]
    fn the_write_term_is_capped_at_one_s3_eta() {
        let s3_eta = Selector::default().eta_ms(SourceId::S3, 4 * MIB);
        assert!(s3_eta > 40.0, "S3 prior ETA {s3_eta} ms for 4 MiB");
        assert!(Selector::default().eta_ms(SourceId::S3, MIB) > 15.0);
        let mut s = timed_peer();
        s.record_local_write(10_000.0);
        let capped = s.hedge_deadline_ms(SourceId::Peer(1), 4 * MIB);
        let ceiling = 1.5 * (24.0 + s3_eta);
        assert!(
            (capped as f64) <= ceiling + 1.0,
            "{capped} ms after a 10 s write, ceiling {ceiling}"
        );
        assert!(capped as f64 >= ceiling - 1.0, "{capped} ms, cap {ceiling}");
    }

    /// An S3 fetch's own write is inside its fetch time already.
    #[test]
    fn the_write_term_is_not_added_to_an_s3_deadline() {
        let mut s = Selector::default();
        let before = s.hedge_deadline_ms(SourceId::S3, 4 * MIB);
        s.record_local_write(40.0);
        assert_eq!(s.hedge_deadline_ms(SourceId::S3, 4 * MIB), before);
    }

    /// Goodput has to move off its prior, or the transfer term of the
    /// ETA is a constant and selection degenerates to TTFB-only.
    #[test]
    fn goodput_is_learned_from_the_body_time() {
        let mut s = Selector::default();
        let prior = s.stats(SourceId::S3).goodput_bps;
        s.record_ok(SourceId::S3, 100.0, MIB, 200.0);
        let learned = s.stats(SourceId::S3).goodput_bps;
        let expected = MIB as f64 / 0.1; // 1 MiB body in 100 ms
        assert!(
            (learned - expected).abs() / expected < 0.01,
            "learned {learned} B/s, expected ~{expected} B/s (prior was {prior})"
        );
    }

    /// Concurrent completions in one wall-clock window must sum into
    /// `aggregate_bps`, not stay at per-stream fair-share. Otherwise the
    /// Peers "BW" column reports ~2 Mbps while a bench measures ~170 Mbps.
    #[test]
    fn aggregate_sums_concurrent_completions_over_wall_clock() {
        let mut s = Selector::default();
        // Fifty 1 MiB completions whose per-stream body time is 100 ms each.
        // Dumped into one aggregate window they look like ~50× the stream rate.
        for _ in 0..50 {
            s.record_ok(SourceId::S3, 100.0, MIB, 200.0);
        }
        std::thread::sleep(AGGREGATE_WINDOW + Duration::from_millis(50));
        s.record_ok(SourceId::S3, 100.0, MIB, 200.0);
        let agg = s.stats(SourceId::S3).aggregate_bps;
        let per_stream = s.stats(SourceId::S3).goodput_bps;
        assert!(
            agg > per_stream * 5.0,
            "aggregate {agg} B/s should far exceed per-stream {per_stream} B/s when many complete together"
        );
    }

    /// Why the fetch path must measure the two halves separately: one
    /// combined duration carries no body time and teaches nothing.
    #[test]
    fn a_sample_with_no_body_time_leaves_goodput_untouched() {
        let mut s = Selector::default();
        let prior = s.stats(SourceId::S3).goodput_bps;
        s.record_ok(SourceId::S3, 200.0, MIB, 200.0);
        assert_eq!(s.stats(SourceId::S3).goodput_bps, prior);
    }

    /// Campaign 6 D2-OVH: small files read from a LAN peer must not
    /// price the peer out against S3. A tiny transfer's "goodput" is
    /// latency noise; it leaves the estimate (and the cold-peer rule)
    /// alone, while its first byte still counts.
    #[test]
    fn a_tiny_transfer_does_not_teach_goodput() {
        let mut s = Selector::default();
        let peer = SourceId::Peer(2);
        let prior = s.stats(peer).goodput_bps;
        // A 10-byte chunk: first byte at 1 ms, done 0.5 ms later.
        s.record_ok(peer, 1.0, 10, 1.5);
        assert_eq!(s.stats(peer).goodput_bps, prior);
        assert_eq!(s.stats(peer).goodput_samples, 0);
        assert_eq!(s.stats(peer).ok_samples, 1);
        assert_eq!(s.stats(peer).ttfb_ewma_ms, 1.0);
        // S3 answered the same way at WAN latency: the peer still wins.
        s.record_ok(SourceId::S3, 150.0, 10, 150.5);
        for _ in 0..5 {
            assert_eq!(s.pick(&[peer, SourceId::S3], 4 * MIB), peer);
            s.record_ok(peer, 1.0, 10, 1.5);
        }
        // A real transfer is still learned.
        s.record_ok(peer, 1.0, MIB, 11.0);
        assert_eq!(s.stats(peer).goodput_samples, 1);
        assert!((s.stats(peer).goodput_bps - MIB as f64 / 0.01).abs() < 1.0);
    }

    #[test]
    fn error_evicts_the_incumbent() {
        let mut s = Selector::default();
        s.record_ok(SourceId::Peer(3), 2.0, 1000, 4.0);
        assert_eq!(
            s.pick(&[SourceId::Peer(3), SourceId::S3], 1000),
            SourceId::Peer(3)
        );
        s.record_err(SourceId::Peer(3));
        assert!(s.stats(SourceId::Peer(3)).err_rate > 0.0);
        assert_eq!(s.stats(SourceId::Peer(3)).miss_rate, 0.0);
        assert!(s.stats(SourceId::Peer(3)).hit_rate < 1.0);
        // After eviction, a slow-but-reliable S3 can win against a
        // high-error peer on the next pick.
        let pick = s.pick(&[SourceId::Peer(3), SourceId::S3], 1000);
        assert_eq!(pick, SourceId::S3);
    }

    #[test]
    fn miss_does_not_evict_the_incumbent() {
        let mut s = Selector::default();
        s.record_ok(SourceId::Peer(3), 2.0, 1000, 4.0);
        assert_eq!(
            s.pick(&[SourceId::Peer(3), SourceId::S3], 1000),
            SourceId::Peer(3)
        );
        s.record_miss(SourceId::Peer(3));
        assert!(s.stats(SourceId::Peer(3)).miss_rate > 0.0);
        assert_eq!(s.stats(SourceId::Peer(3)).err_rate, 0.0);
        assert!(s.stats(SourceId::Peer(3)).hit_rate < 1.0);
        // One soft miss is not enough to lose the incumbent against cold S3.
        let pick = s.pick(&[SourceId::Peer(3), SourceId::S3], 1000);
        assert_eq!(pick, SourceId::Peer(3));
    }

    #[test]
    fn many_misses_can_hand_the_pick_to_s3() {
        let mut s = Selector::default();
        s.record_ok(SourceId::Peer(3), 2.0, 1000, 4.0);
        s.pick(&[SourceId::Peer(3), SourceId::S3], 1000);
        for _ in 0..12 {
            s.record_miss(SourceId::Peer(3));
        }
        let pick = s.pick(&[SourceId::Peer(3), SourceId::S3], 1000);
        assert_eq!(pick, SourceId::S3);
    }

    #[test]
    fn a_cancelled_race_loser_is_not_an_error_sample() {
        let mut s = Selector::default();
        let id = SourceId::Peer(3);
        s.begin(id);
        s.record_cancelled(id);
        let stats = s.stats(id);
        assert_eq!(stats.in_flight, 0);
        assert_eq!(stats.samples, 0);
        assert_eq!(stats.ok_samples, 0);
        assert_eq!(stats.hit_rate, 0.0);
        assert_eq!(stats.miss_rate, 0.0);
        assert_eq!(stats.err_rate, 0.0);
    }

    #[test]
    fn hit_rate_rises_on_ok_and_falls_on_miss() {
        let mut s = Selector::default();
        let id = SourceId::Peer(1);
        s.record_ok(id, 2.0, 1000, 4.0);
        assert!(s.stats(id).hit_rate > 0.0);
        assert_eq!(s.stats(id).ok_samples, 1);
        let after_hit = s.stats(id).hit_rate;
        s.record_miss(id);
        assert!(s.stats(id).hit_rate < after_hit);
    }

    #[test]
    fn probe_rtt_displaces_lan_prior_on_a_cold_peer() {
        let mut s = Selector::default();
        let peer = SourceId::Peer(2);
        s.record_transport(
            peer,
            Some(std::time::Duration::from_millis(181)),
            PathKind::Unknown,
        );
        // Never transferred: ETA must not look like a LAN peer.
        let eta = s.eta_ms(peer, 4 * MIB);
        let s3_eta = s.eta_ms(SourceId::S3, 4 * MIB);
        assert!(eta > 200.0, "cold WAN peer ETA {eta} still looks LAN-local");
        assert!(
            eta > s3_eta * 0.5,
            "cold WAN peer should not dominate cold S3 (peer={eta} s3={s3_eta})"
        );
        assert_eq!(s.stats(peer).ok_samples, 0);
    }

    #[test]
    fn transport_rtt_and_relay_path_break_a_cold_peer_tie() {
        let mut s = Selector::default();
        let direct = SourceId::Peer(1);
        let relay = SourceId::Peer(2);
        s.record_transport(
            direct,
            Some(std::time::Duration::from_millis(3)),
            PathKind::Direct,
        );
        s.record_transport(
            relay,
            Some(std::time::Duration::from_millis(3)),
            PathKind::Relay,
        );
        assert_eq!(s.pick(&[relay, direct], 1 << 20), direct);
    }

    #[test]
    fn measured_transfer_data_can_override_a_path_penalty() {
        let mut s = Selector::default();
        let direct = SourceId::Peer(1);
        let relay = SourceId::Peer(2);
        s.record_transport(
            direct,
            Some(std::time::Duration::from_millis(50)),
            PathKind::Direct,
        );
        s.record_ok(direct, 50.0, 1 << 20, 150.0);
        s.record_transport(
            relay,
            Some(std::time::Duration::from_millis(2)),
            PathKind::Relay,
        );
        s.record_ok(relay, 2.0, 1 << 20, 8.0);
        assert_eq!(s.pick(&[direct, relay], 1 << 20), relay);
    }

    #[test]
    fn next_best_skips_the_primary() {
        let mut s = Selector::default();
        s.record_ok(SourceId::Peer(1), 5.0, 1000, 10.0);
        s.record_ok(SourceId::Peer(2), 50.0, 1000, 80.0);
        s.record_ok(SourceId::S3, 200.0, 1000, 400.0);
        let c = [SourceId::Peer(1), SourceId::Peer(2), SourceId::S3];
        assert_eq!(
            s.next_best(&c, SourceId::Peer(1), 1000),
            Some(SourceId::Peer(2))
        );
    }
}
