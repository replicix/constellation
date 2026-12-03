//! ADR-76: the echo and the stamp between the core's types and the wire's
//! (`constellation_net` keeps clear of the authority crate). One place, so
//! the three drivers that carry them (a forward out, a forward in, a reply
//! in) cannot drop or reshape a field; a dropped field would fail closed
//! (every forward challenged) but cost the availability the echo exists for.

use constellation_authority::{Echo, HonourMs, Stamp};
use constellation_net::{WireEcho, WireStamp};

pub(crate) fn stamp_to_wire(s: Stamp) -> WireStamp {
    WireStamp {
        node: s.node,
        clock: s.clock,
        honour: s.honour.0,
    }
}

pub(crate) fn stamp_from_wire(s: WireStamp) -> Stamp {
    Stamp {
        node: s.node,
        clock: s.clock,
        honour: HonourMs(s.honour),
    }
}

pub(crate) fn echo_to_wire(e: Echo) -> WireEcho {
    WireEcho {
        stamp: stamp_to_wire(e.stamp),
        elapsed_ms: e.elapsed_ms,
        budget_ms: e.budget_ms,
    }
}

pub(crate) fn echo_from_wire(e: WireEcho) -> Echo {
    Echo {
        stamp: stamp_from_wire(e.stamp),
        elapsed_ms: e.elapsed_ms,
        budget_ms: e.budget_ms,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// K5: every field of the echo and the stamp survives the trip to the
    /// wire and back, each with a value no other field shares.
    #[test]
    fn the_echo_and_the_stamp_cross_the_wire_unchanged() {
        let stamp = Stamp {
            node: 3,
            clock: 0x0003_0000_0007,
            honour: HonourMs(1_700_000_123_456),
        };
        assert_eq!(stamp_from_wire(stamp_to_wire(stamp)), stamp);
        let echo = Echo {
            stamp,
            elapsed_ms: 1_234,
            budget_ms: 30_000,
        };
        let wire = echo_to_wire(echo);
        assert_eq!(wire.elapsed_ms, 1_234);
        assert_eq!(wire.budget_ms, 30_000);
        assert_eq!(echo_from_wire(wire), echo);
    }
}
