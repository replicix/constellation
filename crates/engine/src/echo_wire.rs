//! ADR-76: the echo and the stamp between the core's types and the wire's
//! (`constellation_net` keeps clear of the authority crate). One place, so
//! the three drivers that carry them (a forward out, a forward in, a reply
//! in) cannot drop or reshape a field; a dropped field would fail closed
//! (every forward challenged) but cost the availability the echo exists for.

use constellation_authority::{DoubtFence, Echo, HonourMs, Stamp};
use constellation_net::{WireDoubtFence, WireEcho, WireStamp};

pub(crate) fn df_to_wire(d: DoubtFence) -> WireDoubtFence {
    WireDoubtFence {
        pins: d.pins,
        from_journal: d.from_journal,
        rests_on: d.rests_on.map(|at| (at.epoch, at.jseq)),
    }
}

pub(crate) fn df_from_wire(d: WireDoubtFence) -> DoubtFence {
    DoubtFence {
        pins: d.pins,
        from_journal: d.from_journal,
        rests_on: (d.rests_on).map(|(epoch, jseq)| constellation_meta::JournalPos { epoch, jseq }),
    }
}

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

    /// S2 of the ADR-88 code review: the most pins a requester publishes
    /// (`MAX_PIN_RANGES` ranges, each at the largest seqs) take at most an
    /// eighth of a frame on a forward, so a forward that fit before ADR-88
    /// still fits.
    #[test]
    fn the_most_pins_a_forward_carries_fit_an_eighth_of_a_frame() {
        use constellation_net::message::{encode_payload, Payload, MAX_FRAME};
        let pins = vec![(u64::MAX - 1, u64::MAX); constellation_meta::MAX_PIN_RANGES];
        let df = df_to_wire(DoubtFence {
            pins,
            from_journal: true,
            rests_on: None,
        });
        assert_eq!(df.pins.len(), constellation_meta::MAX_PIN_RANGES);
        let payload = Payload::MutateRequest {
            part: String::new(),
            requester: u64::MAX,
            req_id: u64::MAX,
            epoch_seen: u64::MAX,
            op: Vec::new(),
            rid: (u64::MAX, u32::MAX, u64::MAX),
            acked_through: u64::MAX,
            deps: Vec::new(),
            pending: Vec::new(),
            proven_under: Some((u64::MAX, i64::MIN)),
            applied: u64::MAX,
            lock_tag: Vec::new(),
            settle: true,
            routed_gen: u64::MAX,
            touched_gen: u64::MAX,
            inbox_ever: true,
            echo: None,
            df,
        };
        let n = encode_payload(&payload)
            .expect("the most pins exceed MAX_FRAME")
            .len();
        assert!(n <= MAX_FRAME / 8, "{n}");
    }

    /// ADR-88 (stamps before the first forward): a stamp survives the wire in
    /// each of the five places that carry one besides a reply's and an
    /// echo's, each with a value no other field shares; a frame with the
    /// most relayed stamps fits the stream frame limit; and the two crates'
    /// cap is one number.
    #[test]
    fn the_carrier_stamps_cross_the_wire_unchanged_and_a_full_frame_fits() {
        use constellation_net::message::{encode_payload, Payload, MAX_FRAME};
        assert_eq!(
            constellation_authority::MAX_RELAYED_STAMPS,
            constellation_net::message::MAX_RELAYED_STAMPS
        );
        let stamp = |node: u64| Stamp {
            node,
            clock: (node << 32) | 7,
            honour: HonourMs(
                i64::MAX - i64::from(u16::try_from(node % 60_000).expect("below 60000")),
            ),
        };
        for node in [0, 1, u64::MAX >> 1] {
            assert_eq!(stamp_from_wire(stamp_to_wire(stamp(node))), stamp(node));
        }
        let relayed: Vec<WireStamp> = (0..constellation_authority::MAX_RELAYED_STAMPS as u64)
            .map(|n| stamp_to_wire(stamp(u64::MAX - n)))
            .collect();
        let frame = Payload::LogFrame {
            req_id: u64::MAX,
            n: u64::MAX,
            epoch: u64::MAX,
            head: u64::MAX,
            segment: Some((u64::MAX, u64::MAX, [0xff; 32])),
            stamp: Some(stamp_to_wire(stamp(u64::MAX))),
            relayed,
        };
        let n = encode_payload(&frame)
            .expect("a full frame exceeds MAX_FRAME")
            .len();
        assert!(n <= MAX_FRAME / 8, "{n}");
        let sub = Payload::LogSubscribe {
            part: "p0".into(),
            requester: u64::MAX,
            req_id: u64::MAX,
            from: u64::MAX,
            stamp: Some(stamp_to_wire(stamp(u64::MAX))),
        };
        assert!(encode_payload(&sub).expect("subscribe").len() <= MAX_FRAME / 8);
    }
}
