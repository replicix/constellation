//! What is left of the forwarding module after plan 30 M5 phase 2: the
//! knobs, the system-rid allocator and the status counters. The
//! forwarding *decisions* — routing, retries, the redirect, the
//! speculation installs, the holder-side dedup and execution — are the
//! core's (`constellation_authority::core::client` and `::holder`); the
//! wire round trip is `crate::authority_driver`'s.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Env: forwarded-mutation reply deadline (default 500 ms).
pub fn forward_timeout_ms() -> u64 {
    std::env::var("CONSTELLATION_FORWARD_TIMEOUT_MS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(500)
}

/// Env: `CONSTELLATION_FORWARD=off|0|false` disables requester-side
/// forwarding. Non-holder mutations then fall back to ordinary lease
/// acquisition (P2P handoff, then S3 CAS) — the pre-forwarding
/// behavior. Exists for operators who want writer-follows-lease
/// placement, and for the harness to exercise the takeover path
/// deliberately (`p2p-handover`).
pub fn forwarding_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| match std::env::var("CONSTELLATION_FORWARD") {
        Ok(v) => !matches!(
            v.trim().to_ascii_lowercase().as_str(),
            "off" | "0" | "false"
        ),
        Err(_) => true,
    })
}

pub use constellation_meta::SYSTEM_RID_FLAG;

/// The conflict copies made since start, for `status`.
#[derive(Clone, Default)]
pub struct ConflictCopies {
    pub made: u64,
    /// The paths of the last [`COPIES_NAMED`], the newest at the end.
    pub last: VecDeque<String>,
}

const COPIES_NAMED: usize = 20;

/// Forward round-trip counters for `status`, and the system-rid allocator.
pub struct ForwardState {
    pub ok: AtomicU64,
    pub err: AtomicU64,
    /// Conflict copy attempts that failed on an error (`recovery`).
    pub copy_errors: AtomicU64,
    copies: Mutex<ConflictCopies>,
    pub latencies_us: Mutex<Vec<u64>>,
    /// This mount's incarnation (`Meta::adopt_mount`), folded into every
    /// [`ForwardState::next_system_rid`] so system rids never repeat across
    /// mounts.
    mount_incarnation: u32,
    /// Per-mount counter behind [`ForwardState::next_system_rid`];
    /// restarts at 0 on every mount.
    system_rid_seq: AtomicU64,
}

impl ForwardState {
    /// `mount_incarnation` is the value this mount adopted
    /// (`Meta::adopt_mount`), at most `constellation_meta::INC_LIMIT`.
    pub fn new(mount_incarnation: u32) -> Arc<Self> {
        debug_assert!(mount_incarnation <= constellation_meta::INC_LIMIT);
        Arc::new(Self {
            ok: AtomicU64::new(0),
            err: AtomicU64::new(0),
            copy_errors: AtomicU64::new(0),
            copies: Mutex::default(),
            latencies_us: Mutex::new(Vec::new()),
            mount_incarnation,
            system_rid_seq: AtomicU64::new(0),
        })
    }

    /// A conflict copy is there, at `path`.
    pub fn note_copy(&self, path: String) {
        let mut copies = self.copies.lock().unwrap();
        copies.made += 1;
        if copies.last.len() == COPIES_NAMED {
            copies.last.pop_front();
        }
        copies.last.push_back(path);
    }

    pub fn copies(&self) -> ConflictCopies {
        self.copies.lock().unwrap().clone()
    }

    /// A rid for a mutation not issued through the FUSE write path's own
    /// allocator (`view::SyncHandle::next_rid_seq`) — retention
    /// pruning's forwarded unlinks, conflict-copy steps and best-effort
    /// atime batches.
    ///
    /// `incarnation` is this mount's incarnation with [`SYSTEM_RID_FLAG`]
    /// set: a namespace no genuine FUSE-issued rid of the node reaches, so
    /// these never collide with — or share a holder `recent` bucket with —
    /// one, and one per mount, so a restart cannot reissue them (a `completed`
    /// row or a holder's `recent` entry the previous mount left would answer
    /// them as already done). `seq` is the mount's counter, all 64 bits of
    /// it: it restarts at 0 every mount, and the incarnation (the registry's,
    /// never repeated, `constellation_store_s3::mount`) keeps the pair
    /// unique. (It was `mount_incarnation << 32 | counter & u32::MAX`, which
    /// repeated its first rid after 2^32 system ops in one mount.)
    pub fn next_system_rid(&self, node: u64) -> constellation_meta::Rid {
        constellation_meta::Rid {
            node,
            incarnation: SYSTEM_RID_FLAG | self.mount_incarnation,
            seq: self.system_rid_seq.fetch_add(1, Ordering::Relaxed),
        }
    }

    /// Tests only: where this mount's system-rid counter stands.
    #[cfg(test)]
    pub fn set_system_rid_counter_for_tests(&self, value: u64) {
        self.system_rid_seq.store(value, Ordering::Relaxed);
    }

    pub fn record_ok(&self, took: Duration) {
        self.ok.fetch_add(1, Ordering::Relaxed);
        let mut v = self.latencies_us.lock().unwrap();
        v.push(took.as_micros() as u64);
        if v.len() > 256 {
            let drain = v.len() - 256;
            v.drain(0..drain);
        }
    }

    pub fn record_err(&self) {
        self.err.fetch_add(1, Ordering::Relaxed);
    }

    pub fn p50_ms(&self) -> Option<u64> {
        let mut v = self.latencies_us.lock().unwrap().clone();
        if v.is_empty() {
            return None;
        }
        v.sort_unstable();
        Some(v[v.len() / 2] / 1000)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Two mounts of one state dir must never reissue the same system rid
    /// (a `completed` row from the previous mount would answer it).
    #[test]
    fn system_rids_differ_across_mounts() {
        let first = ForwardState::new(1);
        let second = ForwardState::new(2);
        let a = first.next_system_rid(9);
        let b = second.next_system_rid(9);
        assert_ne!(a.incarnation & SYSTEM_RID_FLAG, 0);
        assert_eq!(a.incarnation & !SYSTEM_RID_FLAG, 1);
        assert_ne!(a, b);
        assert_ne!(first.next_system_rid(9), a);
    }

    /// T6 (W): the counter of one mount does not wrap onto the mount's first
    /// rid, past 2^32. Red before: `& u32::MAX` issued the first rid again
    /// after 2^32 ids.
    #[test]
    fn system_rids_never_repeat_within_a_mount() {
        let state = ForwardState::new(5);
        let first = state.next_system_rid(9);
        state.set_system_rid_counter_for_tests(u64::from(u32::MAX));
        let at_u32 = state.next_system_rid(9);
        let past_u32 = state.next_system_rid(9);
        assert_ne!(first, past_u32, "2^32 ids on, the first rid came again");
        assert_ne!(at_u32, past_u32);
        assert_eq!(first.node, 9);
        assert_eq!(
            first.incarnation, past_u32.incarnation,
            "one namespace per mount"
        );
        assert!(past_u32.seq > at_u32.seq, "ids keep rising");
    }

    /// Rids of two mounts never meet, wherever their counters are.
    #[test]
    fn system_rids_of_two_mounts_never_meet() {
        let a = ForwardState::new(5);
        let b = ForwardState::new(6);
        b.set_system_rid_counter_for_tests(1 << 33);
        let ra: Vec<_> = (0..4).map(|_| a.next_system_rid(9)).collect();
        let rb: Vec<_> = (0..4).map(|_| b.next_system_rid(9)).collect();
        for x in &ra {
            assert!(!rb.contains(x));
        }
    }
}
