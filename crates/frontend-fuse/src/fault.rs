//! Test-only fault points of the FUSE adapter (`CONSTELLATION_FAULT_*`,
//! as the engine's `fault` module): unset, each is one cached
//! environment lookup and changes nothing.

use std::sync::OnceLock;
use std::time::Duration;

/// Plan 42 K1: `CONSTELLATION_FAULT_FUSE_WRITE_DELAY_US=N`: the adapter's
/// `write` sleeps `N` µs before anything else — before it hands the
/// request on — as a worker preempted between reading a `WRITE` and
/// serving it: the part of race 1's window the daemon cannot see.
pub(crate) fn write_delay() -> Option<Duration> {
    static DELAY: OnceLock<Option<Duration>> = OnceLock::new();
    *DELAY.get_or_init(|| {
        amount("CONSTELLATION_FAULT_FUSE_WRITE_DELAY_US").map(Duration::from_micros)
    })
}

/// `CONSTELLATION_FAULT_FUSE_REPAIR_DELAY_MS=N`: as many of a session's first write
/// repairs as it has lane threads (`crate::repair`) take `N` ms longer, as with
/// notifications that wait in the kernel.
pub(crate) fn repair_delay() -> Option<Duration> {
    static DELAY: OnceLock<Option<Duration>> = OnceLock::new();
    *DELAY.get_or_init(|| {
        amount("CONSTELLATION_FAULT_FUSE_REPAIR_DELAY_MS").map(Duration::from_millis)
    })
}

fn amount(name: &str) -> Option<u64> {
    let value = std::env::var(name).ok()?;
    value.trim().parse().ok().filter(|n| *n > 0)
}
