//! ADR-88 (doubtfence) DF0: a requester's published floor and pins, the
//! facts that say which copies of its rids can still run.
//!
//! The floor of `(node, incarnation)` is the highest seq with every seq at
//! or below it decided at the requester (or never sent, or run locally),
//! except the *pinned* seqs: rids a copy of which may still run (in flight,
//! or decided less than one echo budget past their last forward, or with a
//! batch still in an inbox). A rid at or below the floor and not pinned is
//! dead: nothing of it runs anywhere, so its outcome row may age out and a
//! late copy of it is discarded.

use crate::rid::Rid;

/// The most pinned seqs one incarnation publishes (an encoding bound, as in
/// the spec: it also bounds the storage the pins keep alive). Past it the
/// requester holds its floor back instead of listing more.
pub const MAX_PINS: usize = 4096;

/// The most pin ranges one publication lists: the bound of their encoding.
/// A forward carries them in one frame (`constellation_net::MAX_FRAME`,
/// 64 KiB) beside its op, and a range is two varint `u64`s (a system rid's
/// seq takes five bytes or more), so at most about 5 KiB, under a tenth of
/// the frame. Past it the requester holds its floor back, as at
/// [`MAX_PINS`].
pub const MAX_PIN_RANGES: usize = 256;

/// A requester's floor with its pins, the pins as sorted, disjoint,
/// inclusive `(first, last)` ranges: pinned seqs are the few most recently
/// decided, so a steady stream is one range, however many seqs it covers.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FloorPins {
    pub floor: u64,
    pub pins: Vec<(u64, u64)>,
}

impl FloorPins {
    /// Whether `seq` is pinned.
    pub fn pinned(&self, seq: u64) -> bool {
        self.pins.iter().any(|&(a, b)| a <= seq && seq <= b)
    }

    /// Whether a rid of seq `seq` is dead under this floor: at or below it
    /// and not pinned.
    pub fn kills(&self, seq: u64) -> bool {
        seq <= self.floor && !self.pinned(seq)
    }

    /// How many seqs the pins cover.
    pub fn pinned_count(&self) -> u64 {
        self.pins
            .iter()
            .map(|&(a, b)| b.saturating_sub(a).saturating_add(1))
            .fold(0u64, u64::saturating_add)
    }

    /// Builds the floor and pins of `floor` and the pinned `seqs` (any
    /// order, duplicates allowed): the pins at or below the floor, as
    /// ranges. When more than [`MAX_PINS`] seqs are pinned, or they make
    /// more than [`MAX_PIN_RANGES`] ranges, the floor is held back below the
    /// lowest one that does not fit, so every seq the floor then covers is
    /// either dead or listed.
    pub fn from_seqs(floor: u64, seqs: impl IntoIterator<Item = u64>) -> Self {
        let mut sorted: Vec<u64> = seqs.into_iter().filter(|s| *s <= floor).collect();
        sorted.sort_unstable();
        sorted.dedup();
        let mut floor = floor;
        if let Some(first_out) = sorted.get(MAX_PINS).copied() {
            floor = floor.min(first_out.saturating_sub(1));
            sorted.truncate(MAX_PINS);
            sorted.retain(|s| *s <= floor);
        }
        let mut pins: Vec<(u64, u64)> = Vec::new();
        for s in sorted {
            if let Some((_, last)) = pins.last_mut() {
                if last.checked_add(1) == Some(s) {
                    *last = s;
                    continue;
                }
            }
            if pins.len() == MAX_PIN_RANGES {
                floor = floor.min(s.saturating_sub(1));
                break;
            }
            pins.push((s, s));
        }
        Self { floor, pins }
    }

    /// The persisted text of this value: `floor:first-last,first-last`.
    pub(crate) fn encode(&self) -> String {
        let pins: Vec<String> = self.pins.iter().map(|(a, b)| format!("{a}-{b}")).collect();
        format!("{}:{}", self.floor, pins.join(","))
    }

    /// [`Self::encode`]'s inverse; `None` for anything that is not one.
    pub(crate) fn decode(s: &str) -> Option<Self> {
        let (floor, pins) = s.split_once(':')?;
        let floor = floor.parse().ok()?;
        let mut out = Vec::new();
        if !pins.is_empty() {
            for r in pins.split(',') {
                let (a, b) = r.split_once('-')?;
                out.push((a.parse().ok()?, b.parse().ok()?));
            }
        }
        Some(Self { floor, pins: out })
    }

    /// What a replica knows once it has heard both publications of one
    /// incarnation: a seq is dead if either killed it. Deadness is
    /// monotone: a rid some publication killed (at or below its floor and
    /// not pinned) is never live again, whatever a later or reordered
    /// publication pins. The result is the higher floor with the pins that
    /// the lower publication did not kill: of the higher one's pins, the
    /// seqs above the lower floor (the lower one said nothing of them) and
    /// those the lower one pins too. Commutative and associative, so a
    /// reordered or re-tailed publication changes nothing, and every
    /// replica that heard the same set agrees.
    ///
    /// A client's retry of a rid it heard in doubt pins the rid again at the
    /// requester; where an earlier publication killed it, that pin is
    /// ignored here, so the copy is discarded as dead, runs nothing, and the
    /// retry ends in doubt again (its row, if one is left, answers it
    /// first). A journal replay is fenced by no floor, so it needs no pin.
    /// The retention of a row is the age rule's at least (dropped only past
    /// the retention *and* dead), and a copy that outlives its row is
    /// discarded, not run.
    pub fn merge(&self, other: &Self) -> Self {
        let (hi, lo) = if self.floor >= other.floor {
            (self, other)
        } else {
            (other, self)
        };
        let mut pins: Vec<(u64, u64)> = Vec::new();
        let mut push = |a: u64, b: u64| match pins.last_mut() {
            Some((_, last)) if last.checked_add(1) == Some(a) => *last = b,
            _ => pins.push((a, b)),
        };
        for &(a, b) in &hi.pins {
            // A pin above its own floor (wire input; `from_seqs` never makes
            // one) says nothing: clipped, so a merge that changes nothing
            // equals the stored value.
            let b = b.min(hi.floor);
            if a > b {
                continue;
            }
            // At or below the lower floor: live only if that pins it too.
            let below_end = b.min(lo.floor);
            if a <= below_end {
                for &(c, d) in &lo.pins {
                    let (from, to) = (a.max(c), below_end.min(d));
                    if from <= to {
                        push(from, to);
                    }
                }
            }
            // Above it: the lower publication killed nothing there.
            if let Some(first_above) = lo.floor.checked_add(1) {
                let from = a.max(first_above);
                if from <= b {
                    push(from, b);
                }
            }
        }
        Self {
            floor: hi.floor,
            pins,
        }
    }

    /// Whether `self` tells no less than `old` about which rids are dead:
    /// a higher floor, or the same floor with no more pins. Out-of-order
    /// publications (a reordered forward, a re-tailed segment) then never
    /// make a replica forget what it knew. A decided rid is pinned again
    /// only by a journal replay of its row (a node deposed in a live
    /// process replays its own stranded rows under the incarnation that
    /// decided them) or by a client's retry by rid (a resubmission of a rid
    /// it heard in doubt, a retry of an answered one); every other published
    /// value stays true, so keeping the more informative one is safe:
    /// - no floor fences a journal replay (the forward's and the inbox
    ///   op's `from_journal`): it runs, or dedups to its row;
    /// - a retry dedups to the rid's row first (every final answer has
    ///   one); with no row (the rid ended in doubt) a copy discarded as
    ///   dead runs nothing, and the retry ends in doubt again;
    /// - the retention of their rows is the age rule's at least (a row is
    ///   dropped only past the retention *and* dead), never shorter than
    ///   before ADR-88, and a copy that outlives its row is discarded, not
    ///   run.
    pub fn supersedes(&self, old: &Self) -> bool {
        self.floor > old.floor
            || (self.floor == old.floor && self.pinned_count() <= old.pinned_count())
    }

    /// Whether `rid` is dead under this floor.
    pub fn kills_rid(&self, rid: Rid) -> bool {
        self.kills(rid.seq)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ranges_collapse_and_kill() {
        let f = FloorPins::from_seqs(10, [3, 4, 5, 9, 4]);
        assert_eq!(f.floor, 10);
        assert_eq!(f.pins, vec![(3, 5), (9, 9)]);
        assert!(f.kills(2) && f.kills(6) && f.kills(10));
        assert!(!f.kills(4) && !f.kills(9) && !f.kills(11));
        assert_eq!(FloorPins::decode(&f.encode()), Some(f));
        let e = FloorPins::from_seqs(0, []);
        assert_eq!(FloorPins::decode(&e.encode()), Some(e));
    }

    #[test]
    fn past_the_cap_the_floor_is_held_back() {
        // Runs of 20 seqs with a gap after each: past MAX_PINS seqs in
        // fewer than MAX_PIN_RANGES ranges.
        let n = MAX_PINS as u64 + 5;
        let seq = |s: u64| s + s / 20;
        let f = FloorPins::from_seqs(100_000, (1..=n).map(seq));
        assert!(f.pins.len() < MAX_PIN_RANGES, "{}", f.pins.len());
        assert_eq!(f.pinned_count(), MAX_PINS as u64);
        // Every seq the floor covers is dead or listed.
        for s in 0..=f.floor {
            assert!(f.pinned(s) || f.kills(s));
        }
        assert!(f.floor < seq(MAX_PINS as u64 + 1));
        // No pin above the floor is listed.
        assert!(f.pins.iter().all(|&(_, b)| b <= f.floor));
    }

    /// S2 of the code review (mutation m52): past [`MAX_PIN_RANGES`]
    /// disjoint ranges the floor is held back below the first seq that
    /// would open one more, so the encoding stays bounded and every seq the
    /// floor covers is still dead or listed. At the cap itself nothing is
    /// held back.
    #[test]
    fn past_the_range_cap_the_floor_is_held_back() {
        let r = MAX_PIN_RANGES as u64;
        let at = FloorPins::from_seqs(10 * r, (1..=r).map(|i| i * 3));
        assert_eq!((at.floor, at.pins.len()), (10 * r, MAX_PIN_RANGES));
        let over = FloorPins::from_seqs(10 * r, (1..=r + 2).map(|i| i * 3));
        assert_eq!(over.pins.len(), MAX_PIN_RANGES);
        assert_eq!(over.floor, (r + 1) * 3 - 1, "{over:?}");
        for s in 0..=over.floor {
            assert!(over.pinned(s) || over.kills(s), "{s}");
        }
        assert!(over.pins.iter().all(|&(_, b)| b <= over.floor));
        // Contiguous seqs make one range, however many (within MAX_PINS).
        let run = FloorPins::from_seqs(10_000, 100..=3_000);
        assert_eq!((run.floor, run.pins), (10_000, vec![(100, 3_000)]));
    }

    #[test]
    fn the_more_informative_value_wins() {
        let a = FloorPins::from_seqs(10, [4]);
        let b = FloorPins::from_seqs(10, []);
        let c = FloorPins::from_seqs(8, []);
        assert!(b.supersedes(&a) && !a.supersedes(&b));
        assert!(a.supersedes(&c) && !c.supersedes(&a));
    }

    /// Deadness is monotone and order-free (ADR-88 review MUST-2, SHOULD-1):
    /// a seq a publication killed stays dead whatever another pins, a
    /// reordered older publication never revives or loses a kill, and the
    /// tie of equal floors keeps what both agree is live (a pin that ended
    /// plus a new pin make no value that replaces the newer one).
    #[test]
    fn a_killed_seq_is_never_revived_whatever_the_order() {
        let p = |floor, pins: &[u64]| FloorPins::from_seqs(floor, pins.iter().copied());
        let cases = [
            // The review's retry: 6 killed by floor 10, pinned again by 12.
            (p(10, &[]), p(12, &[6]), p(12, &[])),
            // Equal floors: the pin that ended (5) and the new one (6).
            (p(10, &[5]), p(10, &[6]), p(10, &[])),
            // A pin of the higher publication above the lower floor stays.
            (p(10, &[]), p(12, &[11]), p(12, &[11])),
            // Both pin the same seq: live.
            (p(10, &[4]), p(12, &[4, 11]), p(12, &[4, 11])),
            // A lower floor never lowers the higher.
            (p(12, &[3]), p(4, &[]), p(12, &[])),
            (p(12, &[3, 4]), p(5, &[4]), p(12, &[4])),
        ];
        for (a, b, want) in cases {
            assert_eq!(a.merge(&b), want, "{a:?} + {b:?}");
            assert_eq!(b.merge(&a), want, "{b:?} + {a:?}");
            for s in 0..=want.floor + 1 {
                assert_eq!(
                    want.kills(s),
                    a.kills(s) || b.kills(s),
                    "seq {s} of {a:?} + {b:?}"
                );
            }
        }
        // Ranges: a pinned run is cut where the lower floor killed part of it.
        let hi = FloorPins::from_seqs(20, 5..=15);
        let lo = FloorPins::from_seqs(9, [7, 8]);
        let m = hi.merge(&lo);
        assert_eq!((m.floor, m.pins), (20, vec![(7, 8), (10, 15)]));
        // Associative over three.
        let (x, y, z) = (p(10, &[2]), p(14, &[2, 12]), p(11, &[12, 3]));
        assert_eq!(x.merge(&y).merge(&z), x.merge(&y.merge(&z)));
    }

    /// Every floor up to 5 with every subset of pins, three at a time: the
    /// merge kills exactly what either side kills (so it is commutative,
    /// associative and idempotent as to which seqs are dead), and for
    /// canonical inputs its value is order-free and canonical itself.
    #[test]
    fn merge_kills_what_either_side_kills_for_every_small_input() {
        let mut all = Vec::new();
        for floor in 0..=5u64 {
            for mask in 0..(1u32 << floor) {
                let pins = (1..=floor).filter(|s| mask & (1 << (s - 1)) != 0);
                all.push(FloorPins::from_seqs(floor, pins));
            }
        }
        assert_eq!(all.len(), 63, "the inputs exist");
        let dead = |f: &FloorPins| (0..=8).map(|s| f.kills(s)).collect::<Vec<_>>();
        for a in &all {
            assert_eq!(&a.merge(a), a, "idempotent: {a:?}");
            for b in &all {
                let m = a.merge(b);
                assert_eq!(m, b.merge(a), "commutative: {a:?} {b:?}");
                for s in 0..=8 {
                    assert_eq!(m.kills(s), a.kills(s) || b.kills(s), "{s}: {a:?} {b:?}");
                }
                let canonical =
                    FloorPins::from_seqs(m.floor, m.pins.iter().flat_map(|&(x, y)| x..=y));
                assert_eq!(m, canonical, "canonical: {a:?} {b:?}");
                for c in &all {
                    let (l, r) = (m.merge(c), a.merge(&b.merge(c)));
                    assert_eq!(dead(&l), dead(&r), "associative: {a:?} {b:?} {c:?}");
                    assert_eq!(l, r, "associative value: {a:?} {b:?} {c:?}");
                }
            }
        }
        // A pin above its own floor (wire input) is clipped, not carried.
        let wire = FloorPins {
            floor: 5,
            pins: vec![(3, 9)],
        };
        let m = wire.merge(&FloorPins::from_seqs(2, []));
        assert_eq!(m.pins, vec![(3, 5)]);
    }
}
