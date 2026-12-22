//! The lone mark, the forced abandon and the export (plan 46): the rules as
//! they stand, exhaustive over small configurations, the revisions they
//! replaced, and for every rule a run that shows what it is for.

use constellation_model::exhaustive::{assert_exhausted, Caps};
use constellation_model::lone::{GcRule, LoneModel, Rates, Rules, Start, A7};
use stateright::{Checker, Expectation, HasDiscoveries, Model};
use std::collections::BTreeSet;
use std::time::{Duration, Instant};

/// `(label, property, length of the path found)`. A change here is a change of
/// the model; regenerate with `RECORD_TRACES=1 ... -- --nocapture`.
const CAPS: Caps = Caps::time(Duration::from_secs(2400));

const TRACES: &[(&str, &str, usize)] = &[
    ("clears_alone", "only_registered_node_keeps_its_mark", 6),
    ("a7", "acked_row_has_a_home", 11),
    ("abandon_any_tag", "no_answer_after_tenure", 10),
    ("abandon_without_wait", "no_answer_after_tenure", 5),
    ("answer_unconfirmed", "lone_answers_only_under_a_mark", 5),
    ("answers_check_expiry", "no_answer_after_tenure", 12),
    ("claim_any_tag", "marked_lease_not_claimed", 9),
    ("claim_marks", "lone_answers_only_under_a_mark", 11),
    ("clear_procedure", "lone_answers_only_under_a_mark", 8),
    ("clear_waits_for_exports", "mark_covers_the_outbox", 18),
    ("clear_without_chunks", "lone_answers_only_under_a_mark", 10),
    (
        "confirmed_deleted_late",
        "lone_answers_only_under_a_mark",
        9,
    ),
    ("core_uses_flag", "lone_answers_only_under_a_mark", 7),
    ("epoch_needs_confirmed", "lone_answers_only_under_a_mark", 9),
    ("export_skipped", "abandoned_row_has_a_home", 13),
    ("exposure", "no_epoch_answer_after_abandon", 12),
    ("foreign_ignores_mark", "marked_lease_not_claimed", 9),
    ("gc", "no_logged_row_names_a_deleted_chunk", 11),
    ("hot_copy", "return_has_every_acked_row", 11),
    ("legacy_unmarked", "takeover_has_every_acked_row", 10),
    ("long_chain", "return_has_every_acked_row", 16),
    (
        "marker_dropped_with_work",
        "chunk_of_an_acked_row_is_kept",
        7,
    ),
    ("margin_1_of_8", "no_answer_after_tenure", 13),
    ("no_base_no_chain", "no_row_over_a_later_change", 16),
    ("no_restore_check", "last_mounted_can_mount", 13),
    ("own_claim_drops_mark", "lone_answers_only_under_a_mark", 9),
    ("r2_core", "lone_answers_only_under_a_mark", 8),
    ("r3_copies", "acked_row_has_a_home", 13),
    ("r3_legacy", "lone_answers_only_under_a_mark", 11),
    ("r4_chunks", "no_logged_row_names_a_deleted_chunk", 11),
    ("r4_copies", "acked_row_has_a_home", 11),
    ("read_confirms", "lone_answers_only_under_a_mark", 8),
    ("rejournal_ignores_log", "return_has_every_acked_row", 12),
    ("release_with_work", "lone_answers_only_under_a_mark", 6),
    ("renewal_drops_mark", "lone_answers_only_under_a_mark", 5),
    ("single_clock", "no_answer_after_tenure", 13),
    ("through_unsynced", "last_mounted_can_mount", 5),
    ("tip_before_flag", "lone_answers_only_under_a_mark", 7),
];

const ANSWER: &str = "lone_answers_only_under_a_mark";
const HOME: &str = "acked_row_has_a_home";
const RETURN: &str = "return_has_every_acked_row";
/// A node cut off from S3 in an epoch of one goes on answering after a forced
/// abandon (A-12). Nothing can prevent it; the command says so.
const EXPOSURE: &str = "no_epoch_answer_after_abandon";

fn assert_found(label: &str, m: LoneModel, prop: &'static str) {
    let checker = m
        .checker()
        .finish_when(HasDiscoveries::AnyOf(BTreeSet::from([prop])))
        // One thread, for a path of fixed length, does not look at the clock.
        .target_state_count(40_000_000)
        .spawn_bfs()
        .join();
    let Some(path) = checker.discovery(prop) else {
        let states = checker.state_count();
        panic!("{label}: no counterexample for `{prop}` in {states} states");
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

/// Every state is visited, and no property but those of `limits` fails.
fn assert_clean(label: &str, m: LoneModel, witnesses: &[&str], limits: &[&str]) {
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
        if p.expectation == Expectation::Sometimes {
            let want = witnesses.contains(&p.name);
            assert!(!want || found.is_some(), "{label}: `{}` not seen", p.name);
        } else {
            let failed = found.map(|path| path.into_actions());
            let known = limits.contains(&p.name);
            assert!(known || failed.is_none(), "{label}: {} {failed:?}", p.name);
        }
    }
}

// ------------------------------------------------------- the configurations

/// Two processes of the node, two rows, two PUTs of the lease under way.
fn core(rules: Rules) -> LoneModel {
    LoneModel {
        max_net: 2,
        max_tag: 4,
        ..LoneModel::new(rules)
    }
}

/// S3 away, and the epoch of one member.
fn cuts(rules: Rules) -> LoneModel {
    LoneModel {
        cuts: true,
        max_incs: 1,
        ..core(rules)
    }
}

/// A copy of the directory, taken while no process uses it, that may mount
/// while the original runs.
fn copies(rules: Rules) -> LoneModel {
    LoneModel {
        max_net: 1,
        max_copies: 1,
        live_mounts: true,
        max_incs: 3,
        max_rows: 1,
        ..core(rules)
    }
}

/// Chunks, uploads and garbage collection.
fn chunks(rules: Rules) -> LoneModel {
    LoneModel {
        chunks: true,
        max_net: 1,
        ..core(rules)
    }
}

/// Clocks: the lease ends, another node watches, claims or abandons.
fn timed(rules: Rules) -> LoneModel {
    LoneModel {
        max_t: 6,
        max_b_rows: 1,
        max_rows: 1,
        max_net: 1,
        ..core(rules)
    }
}

fn timed_cuts(rules: Rules) -> LoneModel {
    LoneModel {
        cuts: true,
        max_b_rows: 0,
        ..timed(rules)
    }
}

fn timed_copies(rules: Rules) -> LoneModel {
    LoneModel {
        max_copies: 1,
        max_b_rows: 0,
        ..timed(rules)
    }
}

fn timed_chunks(rules: Rules) -> LoneModel {
    LoneModel {
        chunks: true,
        max_b_rows: 0,
        ..timed(rules)
    }
}

/// The holder's clock as slow and the other's as fast as the budget allows.
/// `clk` counts whole ticks, so the margin pays for the rounding of both.
fn drift(rules: Rules) -> LoneModel {
    LoneModel {
        rates: Rates::SlowHolder,
        ttl: 8,
        margin: 2,
        max_t: 12,
        max_tag: 3,
        max_b_rows: 0,
        max_incs: 1,
        ..timed(rules)
    }
}

/// The lease body of the version before, with unshipped rows behind it.
fn legacy(rules: Rules) -> LoneModel {
    LoneModel {
        start: Start::LegacyWork,
        ..timed(rules)
    }
}

/// 3.2: the mark is cleared whenever the node is idle, not only when it stops
/// being alone. This only adds occasions, so its runs contain the others'.
fn idle(m: LoneModel) -> LoneModel {
    LoneModel {
        idle_clear: true,
        ..m
    }
}

/// The clear of an idle node as it was decided: only a node that knows of
/// another registered one clears. Node 1 registers at any time.
fn idle_with_peer(m: LoneModel) -> LoneModel {
    LoneModel {
        idle_clear_needs_peer: true,
        peer_joins: true,
        ..idle(m)
    }
}

// --------------------------------------------------------------- the design

#[test]
fn life_of_the_mark() {
    assert_clean("core", core(Rules::FIXED), &["return_rejournals"], &[]);
}

#[test]
fn epoch_of_one_member() {
    assert_clean("cuts", cuts(Rules::FIXED), &[], &[]);
}

#[test]
fn cold_copy() {
    let m = copies(Rules::FIXED);
    assert_clean("copies", m, &["return_rejournals"], &[]);
}

#[test]
fn legacy_lease() {
    let seen = ["abandoned_row_exported", "abandon_misses_uncounted_rows"];
    assert_clean("legacy", legacy(Rules::FIXED), &seen, &[]);
}

#[test]
fn chunks_of_an_absent_node() {
    let m = chunks(Rules::FIXED);
    assert_clean("chunks", m, &["return_rejournals"], &[]);
}

#[test]
#[ignore = "13 M states in five runs, about 3 min with 4 threads"]
fn clear_when_idle() {
    for (label, m) in [
        ("core", core(Rules::FIXED)),
        ("cuts", cuts(Rules::FIXED)),
        ("copies", copies(Rules::FIXED)),
        ("legacy", legacy(Rules::FIXED)),
        ("chunks", chunks(Rules::FIXED)),
    ] {
        assert_clean(label, idle(m), &[], &[]);
    }
}

#[test]
#[ignore = "17 M states, about 2 min with 4 threads"]
fn abandon_and_takeover_clear_when_idle() {
    assert_clean("idle_timed", idle(timed(Rules::FIXED)), &[], &[]);
}

/// The only registered node keeps its mark
/// (`only_registered_node_keeps_its_mark`), and one that knows of another still
/// clears it.
#[test]
#[ignore = "the five runs of `clear_when_idle`, with a node that registers"]
fn clear_when_idle_with_a_peer() {
    let cleared = &["idle_mark_cleared_with_a_peer"];
    for (label, m) in [
        ("peer_core", core(Rules::FIXED)),
        ("peer_cuts", cuts(Rules::FIXED)),
        ("peer_copies", copies(Rules::FIXED)),
        ("peer_legacy", legacy(Rules::FIXED)),
        ("peer_chunks", chunks(Rules::FIXED)),
    ] {
        assert_clean(label, idle_with_peer(m), cleared, &[]);
    }
}

#[test]
#[ignore = "`abandon_and_takeover_clear_when_idle`, with a node that registers"]
fn abandon_and_takeover_clear_when_idle_with_a_peer() {
    let m = idle_with_peer(timed(Rules::FIXED));
    assert_clean(
        "peer_idle_timed",
        m,
        &["idle_mark_cleared_with_a_peer"],
        &[],
    );
}

/// The control: an idle node that clears whoever is registered.
#[test]
fn idle_clear_of_the_only_registered_node() {
    let m = LoneModel {
        peer_joins: true,
        ..idle(core(Rules::FIXED))
    };
    assert_found("clears_alone", m, "only_registered_node_keeps_its_mark");
}

#[test]
#[ignore = "10 M states, about 2 min with 4 threads"]
fn abandon_and_takeover() {
    let seen = [
        "shipped_then_taken_over",
        "return_rejournals",
        "abandoned_row_exported",
    ];
    assert_clean("timed", timed(Rules::FIXED), &seen, &[]);
}

#[test]
#[ignore = "36 M states, about 4 min with 4 threads"]
fn abandon_with_s3_away() {
    let m = timed_cuts(Rules::FIXED);
    assert_clean("timed_cuts", m, &["abandoned_row_exported"], &[EXPOSURE]);
}

#[test]
#[ignore = "36 M states, about 2 min with 4 threads"]
fn abandon_and_a_cold_copy() {
    let m = timed_copies(Rules::FIXED);
    assert_clean("timed_copies", m, &["abandoned_row_exported"], &[]);
}

#[test]
#[ignore = "16 M states, about 1 min with 4 threads"]
fn abandon_and_chunks() {
    let m = timed_chunks(Rules::FIXED);
    assert_clean("timed_chunks", m, &["abandoned_row_exported"], &[]);
}

#[test]
#[ignore = "10 M states, about 1 min with 4 threads"]
fn clocks_that_drift() {
    let seen = ["acked_row_abandoned"];
    assert_clean("drift", drift(Rules::FIXED), &seen, &[]);
}

#[test]
#[ignore = "too long for a gate: every pair of rates"]
fn clocks_that_drift_every_rate() {
    let m = LoneModel {
        rates: Rates::Every,
        ..drift(Rules::FIXED)
    };
    assert_clean("drift_every_rate", m, &["acked_row_abandoned"], &[]);
}

/// The margin 1 at a TTL of 8 is too small only because the ticks are coarse:
/// the waiter counts one tick too many and the holder one too few. With ticks
/// half as long the same margin (one eighth of the TTL) holds, and one raw clock
/// per node still does not.
fn finer(ticks: i16) -> LoneModel {
    LoneModel {
        ttl: 8 * ticks,
        margin: ticks,
        max_t: 8 * ticks as u8 + 4,
        ..drift(Rules::FIXED)
    }
}

#[test]
fn margin_below_the_rounding() {
    assert_found("margin_1_of_8", finer(1), "no_answer_after_tenure");
}

#[test]
#[ignore = "73 M states, about 5 min with 4 threads"]
fn finer_ticks_keep_the_margin() {
    assert_clean("ttl_16", finer(2), &["acked_row_abandoned"], &[]);
}

#[test]
#[ignore = "too long for a gate"]
fn finer_ticks_do_not_save_one_raw_clock() {
    let prop = "no_answer_after_tenure";
    let mut m = finer(2);
    m.knobs.single_clock = true;
    // Too deep for one thread, so the path's length is not fixed.
    let checker = m
        .checker()
        .threads(4)
        .finish_when(HasDiscoveries::AnyOf(BTreeSet::from([prop])))
        .timeout(CAPS.timeout)
        .spawn_bfs()
        .join();
    let path = checker.discovery(prop).map(|path| path.into_actions());
    println!("raw_ttl_16: {path:?}");
    assert!(path.is_some(), "no counterexample for `{prop}`");
}

/// E-2 compares the before-images and follows the lease chain. Either alone
/// keeps an old row from landing on a later change here; without both it does.
#[test]
#[ignore = "20 M states in two runs, about 2 min with 4 threads"]
fn base_check_or_chain() {
    for (label, base, chain) in [("no_base", true, false), ("no_chain", false, true)] {
        let mut m = timed(Rules::FIXED);
        (m.knobs.no_base_check, m.knobs.no_chain) = (base, chain);
        assert_clean(label, m, &[], &[]);
    }
}

#[test]
fn neither_base_check_nor_chain() {
    let mut m = timed(Rules::FIXED);
    (m.knobs.no_base_check, m.knobs.no_chain) = (true, true);
    assert_found("no_base_no_chain", m, "no_row_over_a_later_change");
}

/// The exposure of A-12, for the record: it is there, and it is the only one.
#[test]
fn epoch_of_one_answers_after_an_abandon() {
    assert_found("exposure", timed_cuts(Rules::FIXED), EXPOSURE);
}

/// The documented limit: a copy of a running directory is taken for the node.
#[test]
fn copy_of_a_running_directory() {
    let mut m = copies(Rules::FIXED);
    m.knobs.hot_copy = true;
    assert_found("hot_copy", m, RETURN);
}

// ----------------------------------------------- the revisions it replaced

#[test]
fn earlier_revisions() {
    assert_found("r2_core", core(Rules::R2), ANSWER);
    assert_found("r3_copies", copies(Rules::R3), HOME);
    assert_found("r3_legacy", legacy(Rules::R3), ANSWER);
    assert_found("r4_copies", copies(Rules::R4), HOME);
    let deleted = "no_logged_row_names_a_deleted_chunk";
    assert_found("r4_chunks", chunks(Rules::R4), deleted);
}

// ------------------------------------------------- one rule at a time

macro_rules! without {
    ($rule:ident: $value:expr, $model:expr, $prop:expr) => {
        #[test]
        fn $rule() {
            let rules = Rules {
                $rule: $value,
                ..Rules::FIXED
            };
            let model: fn(Rules) -> LoneModel = $model;
            assert_found(stringify!($rule), model(rules), $prop);
        }
    };
}

mod without {
    use super::*;

    without!(clear_procedure: false, core, ANSWER);
    without!(core_uses_flag: false, |r| idle(core(r)), ANSWER);
    without!(clear_waits_for_exports: false, legacy, "mark_covers_the_outbox");
    without!(epoch_needs_confirmed: false, |r| idle(cuts(r)), ANSWER);
    without!(answers_check_expiry: false, timed, "no_answer_after_tenure");
    without!(claim_marks: false, legacy, ANSWER);
    without!(long_chain: false, copies, RETURN);
    without!(gc: GcRule::LoggedLoss, chunks, "no_logged_row_names_a_deleted_chunk");
    without!(a7: A7::AtClaim, copies, HOME);
}

macro_rules! knob {
    ($knob:ident, $model:expr, $prop:expr) => {
        #[test]
        fn $knob() {
            let mut m: LoneModel = $model;
            m.knobs.$knob = true;
            assert_found(stringify!($knob), m, $prop);
        }
    };
}

mod knobs {
    use super::*;

    const FIXED: Rules = Rules::FIXED;

    knob!(answer_unconfirmed, core(FIXED), ANSWER);
    knob!(tip_before_flag, idle(core(FIXED)), ANSWER);
    knob!(confirmed_deleted_late, idle(cuts(FIXED)), ANSWER);
    knob!(read_confirms, idle(core(FIXED)), ANSWER);
    knob!(clear_without_chunks, chunks(FIXED), ANSWER);
    knob!(renewal_drops_mark, core(FIXED), ANSWER);
    knob!(own_claim_drops_mark, core(FIXED), ANSWER);
    knob!(release_with_work, core(FIXED), ANSWER);
    knob!(
        foreign_ignores_mark,
        timed(FIXED),
        "marked_lease_not_claimed"
    );
    knob!(claim_any_tag, timed(FIXED), "marked_lease_not_claimed");
    knob!(
        legacy_unmarked,
        legacy(FIXED),
        "takeover_has_every_acked_row"
    );
    knob!(through_unsynced, core(FIXED), "last_mounted_can_mount");
    knob!(abandon_without_wait, core(FIXED), "no_answer_after_tenure");
    knob!(abandon_any_tag, timed(FIXED), "no_answer_after_tenure");
    knob!(single_clock, drift(FIXED), "no_answer_after_tenure");
    knob!(export_skipped, legacy(FIXED), "abandoned_row_has_a_home");
    knob!(rejournal_ignores_log, core(FIXED), RETURN);
    knob!(
        marker_dropped_with_work,
        chunks(FIXED),
        "chunk_of_an_acked_row_is_kept"
    );
    knob!(no_restore_check, copies(FIXED), "last_mounted_can_mount");
}
