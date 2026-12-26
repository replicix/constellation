//! One tail out of the copies that several sources kept of a journal epoch
//! (ADR-51).
//!
//! A transaction without records is a *hole*: its source has no row there, and
//! says nothing more. The holder may have shipped the row or rolled it back, or
//! it is a row of a delegation that its holder streams again. So a copy with
//! records always wins over a hole, whichever source it comes from. That a row is
//! done, only the log says.
//!
//! (A hole can have a `TailOf` as its only record: the identity under which the
//! log knows the row.)

use crate::NodeId;
use constellation_meta::{BackupTx, LogRecord};
use std::cmp::Reverse;
use std::collections::BTreeMap;

pub(crate) fn is_hole(tx: &BackupTx) -> bool {
    let names = |r: &LogRecord| matches!(r, LogRecord::TailOf { .. });
    tx.records.iter().all(names)
}

/// Two sources have different transactions, both with records, at one place.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Diverged {
    pub first: u64,
    pub sources: [NodeId; 2],
}

/// [`merge_copies`].
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct MergedCopies {
    /// In journal order, none over another. A hole that lay partly over a row has
    /// what is left of it.
    pub txs: Vec<BackupTx>,
    /// Pairs that differ, of which the longer was taken (`force`).
    pub forced: u64,
}

/// Whether two copies are of one transaction by its place and its identity.
pub(crate) fn same_place(a: &BackupTx, b: &BackupTx) -> bool {
    let id = |t: &BackupTx| {
        let named = constellation_meta::tail_identity(&t.records);
        (t.first, t.last, t.origin, named)
    };
    id(a) == id(b)
}

/// The copies of one epoch, each with its source. The result does not depend on
/// their order. Of two that lie over one another and are the `same`, the one that tells more
/// is taken ([`BackupTx::tells_more_than`]); with `force`, the longer one of two that differ.
pub(crate) fn merge_copies(
    copies: impl IntoIterator<Item = (NodeId, BackupTx)>,
    same: impl Fn(&BackupTx, &BackupTx) -> bool,
    force: bool,
) -> Result<MergedCopies, Diverged> {
    let mut merged = MergedCopies::default();
    let (holes, mut rows): (Vec<_>, Vec<_>) = copies.into_iter().partition(|(_, tx)| is_hole(tx));

    let mut by_first: BTreeMap<u64, (NodeId, BackupTx)> = BTreeMap::new();
    rows.sort_by(|(a_from, a), (b_from, b)| {
        let more = b.tells_more_than(a).cmp(&a.tells_more_than(b));
        (a.first, Reverse(a.last))
            .cmp(&(b.first, Reverse(b.last)))
            .then(more)
            .then(a_from.cmp(b_from))
    });
    for (from, tx) in rows {
        // (Sorted so, the last one taken is the only one that can lie over it.)
        match by_first.last_key_value() {
            Some((_, (other, old))) if old.last >= tx.first => {
                if same(old, &tx) {
                    continue;
                }
                if !force {
                    return Err(Diverged {
                        first: tx.first,
                        sources: [*other, from],
                    });
                }
                merged.forced += 1;
            }
            _ => {
                by_first.insert(tx.first, (from, tx));
            }
        }
    }

    fill_with_holes(&mut by_first, holes);
    merged.txs = by_first.into_values().map(|(_, tx)| tx).collect();
    Ok(merged)
}

/// Holes only where there is no row.
fn fill_with_holes(
    by_first: &mut BTreeMap<u64, (NodeId, BackupTx)>,
    mut holes: Vec<(NodeId, BackupTx)>,
) {
    // Of two holes the one that says more of its row.
    holes.sort_by_key(|(from, tx)| {
        let named = !tx.records.is_empty();
        (Reverse((named, tx.origin, tx.last)), tx.first, *from)
    });
    for (from, tx) in holes {
        for (first, last) in uncovered(by_first, tx.first, tx.last) {
            let part = BackupTx {
                first,
                last,
                ..tx.clone()
            };
            by_first.insert(first, (from, part));
        }
    }
}

/// The parts of `first..=last` that none of `taken` lies over.
fn uncovered(taken: &BTreeMap<u64, (NodeId, BackupTx)>, first: u64, last: u64) -> Vec<(u64, u64)> {
    let mut parts = Vec::new();
    let mut from = first;
    let below = taken.range(..first).next_back();
    for (_, (_, tx)) in below.into_iter().chain(taken.range(first..=last)) {
        if tx.first > from {
            parts.push((from, tx.first - 1));
        }
        from = from.max(tx.last + 1);
    }
    if from <= last {
        parts.push((from, last));
    }
    parts
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::rngs::StdRng;
    use rand::{Rng, SeedableRng};

    fn row(first: u64, last: u64, what: u64) -> BackupTx {
        BackupTx {
            first,
            last,
            records: vec![LogRecord::TailFollows { prev_epoch: what }],
            origin: (0, 0),
        }
    }

    fn hole(first: u64, last: u64) -> BackupTx {
        BackupTx {
            first,
            last,
            records: Vec::new(),
            origin: (0, 0),
        }
    }

    fn merge(copies: &[(NodeId, BackupTx)]) -> Result<Vec<BackupTx>, Diverged> {
        let merge = |copies: Vec<_>| merge_copies(copies, BackupTx::same_change, false);
        let one = merge(copies.to_vec()).map(|m| m.txs);
        let other = merge(copies.iter().rev().cloned().collect()).map(|m| m.txs);
        assert_eq!(one, other, "the order of the sources counts");
        one
    }

    #[test]
    fn a_row_wins_over_a_hole() {
        let copies = [(2, hole(1, 1)), (3, row(1, 1, 7)), (4, hole(1, 1))];
        assert_eq!(merge(&copies), Ok(vec![row(1, 1, 7)]));
        // (Also over one that names the row.)
        let named = BackupTx {
            records: vec![LogRecord::TailOf {
                epoch: 1,
                jseq: 1,
                last: 1,
            }],
            ..hole(1, 1)
        };
        let copies = [(2, named.clone()), (3, row(1, 1, 7))];
        assert_eq!(merge(&copies), Ok(vec![row(1, 1, 7)]));
        assert_eq!(
            merge(&[(2, hole(1, 1)), (3, named.clone())]),
            Ok(vec![named])
        );
    }

    #[test]
    fn a_hole_keeps_what_no_row_lies_over() {
        let copies = [(2, hole(2, 9)), (3, row(1, 2, 7)), (4, row(5, 6, 8))];
        let want = vec![row(1, 2, 7), hole(3, 4), row(5, 6, 8), hole(7, 9)];
        assert_eq!(merge(&copies), Ok(want));
        let of_stream = BackupTx {
            origin: (5, 1),
            ..hole(3, 4)
        };
        let want = vec![hole(2, 2), of_stream.clone(), hole(5, 9)];
        assert_eq!(merge(&[(2, hole(2, 9)), (3, of_stream)]), Ok(want));
    }

    /// Rows with the same content one after another are different transactions. For each
    /// comparison that a caller gives.
    #[test]
    fn like_rows_at_different_places_all_stay() {
        let rows = vec![row(1, 1, 7), row(2, 2, 7), row(3, 4, 7), row(6, 6, 7)];
        for same in [BackupTx::same_change, same_place] {
            let of = |node: NodeId| rows.iter().map(move |t| (node, t.clone()));
            let merged = merge_copies(of(2).chain(of(3)), same, false).unwrap();
            assert_eq!(merged.txs, rows);
        }
    }

    /// Whatever the caller takes for the same, two rows at two places are both there.
    #[test]
    fn rows_that_do_not_overlap_are_not_compared() {
        let copies = [(2, row(1, 2, 7)), (2, row(3, 3, 8))];
        let merged = merge_copies(copies, |_, _| true, false).unwrap();
        assert_eq!(merged.txs, vec![row(1, 2, 7), row(3, 3, 8)]);
    }

    /// Copies of one journal, each from some number to another, with rows, holes (also one over
    /// several transactions), and transactions it lacks.
    fn random_copies(rng: &mut StdRng) -> Vec<(NodeId, BackupTx)> {
        let mut journal = Vec::new();
        let mut first = 1;
        for _ in 0..rng.random_range(1..30) {
            let last = first + rng.random_range(0..3);
            // (Few different contents, so that neighbours are often alike.)
            journal.push(row(first, last, rng.random_range(0..3)));
            first = last + 1;
        }
        let mut copies: Vec<(NodeId, BackupTx)> = Vec::new();
        for node in 1..=rng.random_range(1..6) {
            let from = rng.random_range(0..journal.len());
            let to = rng.random_range(from..journal.len());
            for tx in &journal[from..=to] {
                match (rng.random_range(0..10), copies.last_mut()) {
                    (0..=4, _) => copies.push((node, tx.clone())),
                    (5, _) => {}
                    (6..=8, Some((of, before)))
                        if *of == node && is_hole(before) && before.last + 1 == tx.first =>
                    {
                        before.last = tx.last;
                    }
                    _ => copies.push((node, hole(tx.first, tx.last))),
                }
            }
        }
        copies
    }

    /// The merge has the row wherever a copy has it, a hole where copies only have holes, and
    /// nothing else.
    #[test]
    fn a_merge_has_what_any_of_the_copies_has() {
        for seed in 0..3000 {
            let copies = random_copies(&mut StdRng::seed_from_u64(seed));
            // What each number has: the row over it, or a hole.
            let mut want: BTreeMap<u64, Option<&BackupTx>> = BTreeMap::new();
            for (_, tx) in &copies {
                for n in tx.first..=tx.last {
                    let there = want.entry(n).or_default();
                    if !is_hole(tx) {
                        *there = Some(tx);
                    }
                }
            }
            let check = |txs: &[BackupTx], which: &str| {
                let mut got = BTreeMap::new();
                for tx in txs {
                    for n in tx.first..=tx.last {
                        let twice = got.insert(n, (!is_hole(tx)).then_some(tx));
                        assert_eq!(twice, None, "{which}, seed {seed}: {n} is there twice");
                    }
                }
                assert_eq!(got, want, "{which}, seed {seed}");
                assert!(txs.is_sorted_by_key(|t| t.first), "{which}, seed {seed}");
            };
            for same in [BackupTx::same_change, same_place] {
                let merged = merge_copies(copies.iter().cloned(), same, false).unwrap();
                check(&merged.txs, "of several nodes");
            }
        }
    }

    #[test]
    fn rows_that_differ_are_refused() {
        let diverged = |first| {
            Err(Diverged {
                first,
                sources: [2, 3],
            })
        };
        assert_eq!(
            merge(&[(2, row(1, 1, 7)), (3, row(1, 1, 7))]),
            Ok(vec![row(1, 1, 7)])
        );
        assert_eq!(merge(&[(2, row(1, 1, 7)), (3, row(1, 1, 8))]), diverged(1));
        assert_eq!(merge(&[(2, row(1, 3, 7)), (3, row(1, 2, 7))]), diverged(1));
        assert_eq!(merge(&[(2, row(1, 3, 7)), (3, row(2, 4, 7))]), diverged(2));
        let moved = BackupTx {
            origin: (5, 1),
            ..row(1, 1, 7)
        };
        assert_eq!(merge(&[(2, row(1, 1, 7)), (3, moved)]), diverged(1));

        let copies = [(3, row(1, 2, 7)), (2, row(1, 3, 7))];
        let forced = merge_copies(copies, BackupTx::same_change, true).unwrap();
        assert_eq!((forced.txs, forced.forced), (vec![row(1, 3, 7)], 1));
    }
}
