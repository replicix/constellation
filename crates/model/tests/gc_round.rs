//! The acknowledgement of a garbage collection round (plan 46, A-13), and for
//! each of its steps a run that shows what it is for.

use constellation_model::exhaustive::{assert_exhausted, Caps};
use constellation_model::gc_round::{Knobs, RoundModel};
use stateright::{Checker, HasDiscoveries, Model};
use std::time::{Duration, Instant};

const CAPS: Caps = Caps::time(Duration::from_secs(600));

const SAFE: &str = "no_durable_change_misses_its_chunk";

fn assert_clean(label: &str, m: RoundModel) {
    let started = Instant::now();
    let checker = m
        .checker()
        .threads(4)
        .finish_when(HasDiscoveries::AnyFailures)
        .timeout(CAPS.timeout)
        .spawn_bfs()
        .join();
    assert_exhausted(label, &checker, started, CAPS);
    let failed = checker.discovery(SAFE).map(|path| path.into_actions());
    assert!(failed.is_none(), "{label}: {failed:?}");
    checker.assert_properties();
}

/// `len` is the length of the path found; with `RECORD_TRACES` set it is only
/// printed.
fn assert_found(label: &str, m: RoundModel, len: usize) {
    let checker = m
        .checker()
        .finish_when(HasDiscoveries::AnyFailures)
        // One thread, for a path of fixed length, does not look at the clock.
        .target_state_count(40_000_000)
        .spawn_bfs()
        .join();
    let path = checker.discovery(SAFE);
    let actions = path.map(|path| path.into_actions());
    let found = actions.as_ref().map(Vec::len);
    println!("TRACE {label}|{SAFE}|{found:?}|{actions:?}");
    if std::env::var_os("RECORD_TRACES").is_none() {
        assert_eq!(found, Some(len), "{label}: another path, or none");
    }
}

/// One change, or two; one round, or one that gives up and another.
#[test]
fn one_change() {
    let m = RoundModel {
        max_changes: 1,
        ..RoundModel::new()
    };
    assert_clean("one_change", m);
}

#[test]
#[ignore = "12 M states, about 40 s with 4 threads"]
fn two_changes() {
    assert_clean("two_changes", RoundModel::new());
}

#[test]
#[ignore = "about 30 s with 4 threads"]
fn two_rounds() {
    let m = RoundModel {
        max_changes: 1,
        max_rounds: 2,
        ..RoundModel::new()
    };
    assert_clean("two_rounds", m);
}

/// What the other node holds for a change's origin is in the origin's `keep`
/// too, so leaving it out of the holder's harms nothing in this model.
#[test]
fn copies_are_covered_by_their_origin() {
    let mut m = RoundModel {
        max_changes: 1,
        ..RoundModel::new()
    };
    m.knobs.copies_left_out = true;
    assert_clean("copies_left_out", m);
}

macro_rules! knob {
    ($knob:ident, $rounds:literal, $len:literal) => {
        #[test]
        fn $knob() {
            let m = RoundModel {
                knobs: Knobs {
                    $knob: true,
                    ..Knobs::default()
                },
                max_rounds: $rounds,
                max_starts: 3,
                ..RoundModel::new()
            };
            assert_found(stringify!($knob), m, $len);
        }
    };
}

mod knobs {
    use super::*;

    knob!(no_acknowledgement, 1, 10);
    knob!(old_acknowledgement, 2, 17);
    knob!(keep_ignored, 1, 15);
    knob!(no_second_listing, 1, 18);
    knob!(tail_before_listing, 1, 18);
    knob!(collect_before_in_force, 1, 15);
    knob!(no_drain, 1, 15);
    knob!(journal_left_out, 1, 15);
    knob!(forwards_left_out, 1, 15);
    knob!(pointer_before_marker, 1, 10);
    knob!(clean_with_changes, 1, 11);
}
