//! The daemon's own driver and a proposal that comes while a renewal of the
//! lease goes out (ADR-99): a real engine on a `file://` backend.
use super::fsync_drain_tests::{node, view, write_and_close};
use constellation_net::Payload;
use constellation_vfs::Caller;
use replicix_objcas::{LeaseMode, LeaseStore};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// How long a step of the test may take on a host loaded with builds: a
/// bound on liveness, not on speed.
const DEADLINE: Duration = Duration::from_secs(120);

/// What the test saw of the claims the driver published.
#[derive(Default)]
struct Seen {
    /// The end of the lease when it was first held.
    held: Option<i64>,
    /// The end of the renewal at which the epoch was acked, and that ack.
    acked: Option<(i64, Payload)>,
    /// The end claimed last.
    last: Option<i64>,
}

/// The driver has published the claim with a renewal's end in it, and an epoch
/// is acked before it sends the renewal. The core has not heard of the epoch,
/// so only the driver can hold the CAS back; the claim is as before then.
/// Without its check the lease object gets the renewal's end.
#[test]
fn the_driver_sends_no_renewal_once_an_epoch_is_acked() {
    let node = node(false, crate::writeback::WriteMode::Back);
    let seen = Arc::new(Mutex::new(Seen::default()));
    let me = node.engine.node_id();
    let of_hook = seen.clone();
    *node.engine.epochs().on_claim.lock().unwrap() = Some(Box::new(move |epochs, claim| {
        let mut seen = of_hook.lock().unwrap();
        let end = claim.held.as_ref().map(|l| l.expires_unix_ms);
        seen.last = end;
        let Some(end) = end else {
            // (Let go: the next claim of it is a new one.)
            if seen.acked.is_none() {
                seen.held = None;
            }
            return;
        };
        let held = *seen.held.get_or_insert(end);
        if end > held && seen.acked.is_none() {
            let (id, all) = (format!("{}-1", me + 1), vec![me, me + 1, me + 2]);
            let ack = epochs.handle_propose_checked(id, all, vec![], me + 1, 0, false, None);
            seen.acked = Some((end, ack));
        }
    }));
    let view = view(&node);
    write_and_close(&view, &Caller::new(0, 0, Some(1001)), "f", b"rows to ship");

    let leases = LeaseStore::new(node.engine.store().inner().clone(), "p0", LeaseMode::Cas);
    let object_end = || {
        let read = node.rt.block_on(leases.get()).expect("the lease is read");
        read.map(|(l, _)| l.expires_unix_ms)
    };
    let started = Instant::now();
    let (held, renewed) = loop {
        assert!(started.elapsed() < DEADLINE, "no renewal went by");
        std::thread::sleep(Duration::from_millis(20));
        let seen = seen.lock().unwrap();
        let (Some(held), Some((renewed, ack))) = (seen.held, &seen.acked) else {
            continue;
        };
        let Payload::EpochAck {
            accepted: true,
            claim: Some(claim),
            ..
        } = ack
        else {
            panic!("{ack:?}");
        };
        assert_eq!(claim.expires_unix_ms, *renewed, "the ack covers it");
        if seen.last == Some(held) || object_end() == Some(*renewed) {
            break (held, *renewed);
        }
    };
    assert_ne!(object_end(), Some(renewed), "the renewal was sent");
    assert_eq!(object_end(), Some(held));
}
