//! Which state directory of a node id may mount: the runs of plan 46 for A-14,
//! exhaustive, and for every rule a run that shows what it is for.

use constellation_model::admit::{Admission, AdmitModel, Knobs};
use constellation_model::exhaustive::{assert_exhausted, Caps};
use stateright::{Checker, Expectation, HasDiscoveries, Model};
use std::collections::BTreeSet;
use std::time::{Duration, Instant};

/// `(label, property, length of the path found)`. A change here is a change
/// of the model; regenerate with `RECORD_TRACES=1 ... -- --nocapture`.
const CAPS: Caps = Caps::time(Duration::from_secs(600));

const TRACES: &[(&str, &str, usize)] = &[
    ("behind_without_work", "answered_row_has_a_home", 13),
    ("behind_without_work", "position_names_one_row", 15),
    ("behind_without_work_lone", "answered_row_has_a_home", 14),
    ("clean_before_release", "active_while_it_matters", 14),
    ("clean_with_rows", "active_while_it_matters", 14),
    ("confirmed_dropped_early", "node_is_not_shut_out", 14),
    ("core_before_marker", "active_while_it_matters", 13),
    ("core_before_record", "one_directory_runs", 8),
    ("counter_from_log", "no_claim_behind_the_mark", 18),
    ("hot_copy", "active_while_it_matters", 15),
    ("hot_copy", "answered_row_has_a_home", 14),
    ("hot_copy", "node_is_not_shut_out", 15),
    ("hot_copy", "one_directory_runs", 13),
    ("hot_copy", "position_names_one_row", 17),
    ("lease_writer", "answered_row_has_a_home", 13),
    ("lease_writer", "position_names_one_row", 15),
    ("marker_deleted", "marker_never_goes_back", 15),
    ("marker_without_cas", "active_while_it_matters", 14),
    ("no_counter_test", "no_claim_behind_the_mark", 17),
    ("nonce_reused", "one_directory_runs", 16),
    ("nonce_synced_late", "node_is_not_shut_out", 14),
    ("nonceless_admitted", "one_directory_runs", 13),
    ("one_pending", "node_is_not_shut_out", 14),
    ("record_without_cas", "node_is_not_shut_out", 13),
    ("reenroll_keeps_lease", "active_while_it_matters", 15),
    ("reenroll_leaves_marker", "moved_node_leaves_no_marker", 13),
    ("superseded_goes_on", "replaced_process_stops", 13),
];

fn assert_found(label: &str, m: &AdmitModel, prop: &'static str) {
    let checker = m
        .clone()
        .checker()
        .finish_when(HasDiscoveries::AnyOf(BTreeSet::from([prop])))
        // One thread, for a path of fixed length, does not look at the clock.
        .target_state_count(40_000_000)
        .spawn_bfs()
        .join();
    let Some(path) = checker.discovery(prop) else {
        panic!("{label}: no counterexample for `{prop}`");
    };
    let actions = path.into_actions();
    println!("TRACE {label}|{prop}|{}|{actions:?}", actions.len());
    if std::env::var_os("RECORD_TRACES").is_some() {
        return;
    }
    let want = TRACES.iter().find(|t| t.0 == label && t.1 == prop);
    assert_eq!(
        Some(actions.len()),
        want.map(|t| t.2),
        "{label}: the counterexample for `{prop}` is not the one in TRACES"
    );
}

/// Every state is visited, no property but those of `limits` fails, and the
/// run does reach the witnesses.
fn assert_clean(label: &str, m: &AdmitModel, witnesses: &[&str], limits: &[&str]) {
    let started = Instant::now();
    let checker = m
        .clone()
        .checker()
        .threads(4)
        .finish_when(HasDiscoveries::All)
        .timeout(CAPS.timeout)
        .spawn_bfs()
        .join();
    assert_exhausted(label, &checker, started, CAPS);
    for p in m.properties() {
        let found = checker.discovery(p.name);
        match p.expectation {
            Expectation::Sometimes => {
                let want = witnesses.contains(&p.name);
                assert!(!want || found.is_some(), "{label}: `{}` not seen", p.name);
            }
            Expectation::Always | Expectation::Eventually => {
                let failed = found.map(|path| path.into_actions());
                let known = limits.contains(&p.name);
                assert!(known || failed.is_none(), "{label}: {} {failed:?}", p.name);
            }
        }
    }
}

fn base() -> AdmitModel {
    AdmitModel::new(Admission::LastMounted)
}

/// Runs 1 and 2: one copy, taken whenever no process uses the directory, and
/// both may mount at the same time.
fn one_copy() -> AdmitModel {
    AdmitModel {
        max_copies: 1,
        ..base()
    }
}

/// Run 3: the record's PUTs, those of a running process included.
fn record_puts() -> AdmitModel {
    AdmitModel {
        max_extensions: 1,
        ..base()
    }
}

/// Run 4: the marker's PUTs.
fn marker_puts() -> AdmitModel {
    AdmitModel {
        max_acks: 1,
        ..base()
    }
}

/// Run 5: another node is the root; the node answers in its sticky generation.
fn sticky() -> AdmitModel {
    AdmitModel {
        max_answers: 2,
        sticky: true,
        other_root: true,
        ..one_copy()
    }
}

/// Run 6: abandon, a new directory, and the original comes back.
fn gone_for_good() -> AdmitModel {
    AdmitModel {
        max_answers: 2,
        operator: true,
        ..base()
    }
}

/// Run 7: a copy of a directory in use.
fn hot_copy() -> AdmitModel {
    AdmitModel {
        max_acks: 1,
        knobs: Knobs {
            hot_copy: true,
            ..Knobs::default()
        },
        ..one_copy()
    }
}

/// Run 8: the directory moves to a new node id.
fn reenrolled() -> AdmitModel {
    AdmitModel {
        max_attempts: 4,
        reenroll: true,
        ..base()
    }
}

const AGAIN: &str = "mounts_again_and_ships";

#[test]
fn run1_and_run2_one_copy() {
    let seen = [AGAIN, "copy_runs", "original_refused"];
    assert_clean("one_copy", &one_copy(), &seen, &[]);
}

#[test]
#[ignore = "4.6 M states, about 30 s with 4 threads"]
fn run1_and_run2_four_mounts() {
    let m = AdmitModel {
        max_attempts: 4,
        max_answers: 2,
        ..one_copy()
    };
    let seen = [AGAIN, "copy_runs", "original_refused"];
    assert_clean("one_copy_deep", &m, &seen, &[]);
}

#[test]
fn run3_true_directory_is_never_refused() {
    assert_clean("record_puts", &record_puts(), &[AGAIN], &[]);
}

#[test]
fn run4_marker_is_active_while_it_matters() {
    assert_clean("marker_puts", &marker_puts(), &[AGAIN], &[]);
    let both = AdmitModel {
        max_puts: 3,
        max_extensions: 1,
        ..marker_puts()
    };
    assert_clean("both_puts", &both, &[AGAIN], &[]);
}

#[test]
fn run5_sticky_generation() {
    let seen = [AGAIN, "copy_runs", "original_refused"];
    assert_clean("sticky", &sticky(), &seen, &[]);
    let with_lease = AdmitModel {
        other_root: false,
        ..sticky()
    };
    assert_clean("sticky_and_lone", &with_lease, &seen, &[]);
}

#[test]
fn run6_original_gone_for_good() {
    let seen = [
        AGAIN,
        "new_directory_answers",
        "original_exports",
        "original_refused_as_retired",
    ];
    assert_clean("gone_for_good", &gone_for_good(), &seen, &[]);
}

/// The known limit: the copy holds the record's nonce. The counter test and the
/// end of a replaced process hold even so.
#[test]
fn run7_copy_of_a_running_directory() {
    let limits = [
        "node_is_not_shut_out",
        "answered_row_has_a_home",
        "position_names_one_row",
        "one_directory_runs",
        "active_while_it_matters",
    ];
    assert_clean("hot_copy", &hot_copy(), &["copy_runs"], &limits);
    let two = AdmitModel {
        max_answers: 2,
        ..hot_copy()
    };
    for prop in limits {
        assert_found("hot_copy", &two, prop);
    }
}

#[test]
fn run8_reenrollment() {
    assert_clean("reenrolled", &reenrolled(), &["node_moved"], &[]);
}

/// Traces A and B, and a position used twice, with the rules before A-14.
#[test]
fn weaker_admission_rules_lose_rows() {
    for (name, rule) in [
        ("behind_without_work", Admission::BehindWithoutWork),
        ("lease_writer", Admission::LeaseWriter),
    ] {
        let sticky = AdmitModel { rule, ..sticky() };
        assert_found(name, &sticky, "position_names_one_row");
        assert_found(name, &sticky, "answered_row_has_a_home");
    }
    let lone = AdmitModel {
        rule: Admission::BehindWithoutWork,
        ..one_copy()
    };
    assert_found("behind_without_work_lone", &lone, "answered_row_has_a_home");
}

macro_rules! knob {
    ($knob:ident, $model:expr, $prop:literal) => {
        #[test]
        fn $knob() {
            let mut m = $model;
            m.knobs.$knob = true;
            assert_found(stringify!($knob), &m, $prop);
        }
    };
}

mod knobs {
    use super::*;

    knob!(record_without_cas, record_puts(), "node_is_not_shut_out");
    knob!(nonceless_admitted, one_copy(), "one_directory_runs");
    knob!(nonce_synced_late, record_puts(), "node_is_not_shut_out");
    knob!(
        confirmed_dropped_early,
        record_puts(),
        "node_is_not_shut_out"
    );
    knob!(one_pending, record_puts(), "node_is_not_shut_out");
    knob!(nonce_reused, one_copy(), "one_directory_runs");
    knob!(core_before_record, one_copy(), "one_directory_runs");
    knob!(core_before_marker, marker_puts(), "active_while_it_matters");
    knob!(marker_without_cas, marker_puts(), "active_while_it_matters");
    knob!(marker_deleted, marker_puts(), "marker_never_goes_back");
    knob!(
        clean_with_rows,
        AdmitModel {
            sticky: true,
            other_root: true,
            ..marker_puts()
        },
        "active_while_it_matters"
    );
    knob!(
        clean_before_release,
        marker_puts(),
        "active_while_it_matters"
    );
    knob!(superseded_goes_on, hot_copy(), "replaced_process_stops");
    knob!(
        reenroll_keeps_lease,
        reenrolled(),
        "active_while_it_matters"
    );
    knob!(
        reenroll_leaves_marker,
        reenrolled(),
        "moved_node_leaves_no_marker"
    );
    knob!(no_counter_test, hot_copy(), "no_claim_behind_the_mark");
    knob!(counter_from_log, hot_copy(), "no_claim_behind_the_mark");
}
