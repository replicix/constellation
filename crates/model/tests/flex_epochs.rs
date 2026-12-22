//! Plan 30 §M10: continuation epochs with flexible quorums
//! (`constellation_model::flex::FlexEpochs`).
//!
//! First the naive variants, each asserted *found* by the checker with
//! the path printed: `f > 0` without the takeover's promise check; a node
//! joining an epoch before its own promise expired; an epoch formed with
//! fewer than `N − f` members; and the extra rules this model found
//! load-bearing (persist the promise before the PUT, read the heartbeats
//! after the expiry, stay silent while a member, the lease margin under
//! drift). Then plan 30 §M9's fast takeovers against an epoch that
//! claims every lease (what M9 as built plus a naive M10 would do), and
//! the claim rule that keeps them apart. Then the full rule, clean, with
//! honest clocks and under drift, and `f = 0` (today's rule) clean.
//!
//! `cargo test -p constellation-model --release --test flex_epochs -- --nocapture`

use constellation_model::clk::ClaimRule;
use constellation_model::exhaustive::{assert_exhausted, Caps};
use constellation_model::flex::{FlexEpochs, Policy, PromiseRule};
use constellation_model::namespace::NsOp;
use stateright::{Checker, HasDiscoveries, Model};
use std::time::{Duration, Instant};

const CAP: (usize, Duration) = (30_000_000, Duration::from_secs(600));
/// The `#[ignore]`d runs' budget.
const BIG_CAP: (usize, Duration) = (400_000_000, Duration::from_secs(3600));
const ALWAYS: [&str; 3] = [
    "single_authority",
    "linearizable",
    "converged_at_quiescence",
];

fn run(label: &str, model: &FlexEpochs, stop_at_failure: bool) -> impl Checker<FlexEpochs> {
    run_capped(label, model, stop_at_failure, CAP)
}

fn run_capped(
    label: &str,
    model: &FlexEpochs,
    stop_at_failure: bool,
    cap: (usize, Duration),
) -> impl Checker<FlexEpochs> {
    let started = Instant::now();
    let finish = if stop_at_failure {
        HasDiscoveries::AnyFailures
    } else {
        HasDiscoveries::All
    };
    let checker = model
        .clone()
        .checker()
        .finish_when(finish)
        .target_state_count(cap.0)
        .timeout(cap.1)
        .spawn_bfs()
        .join();
    println!(
        "{label}: {} states ({} unique), max depth {}, is_done={}, {:?}",
        checker.state_count(),
        checker.unique_state_count(),
        checker.max_depth(),
        checker.is_done(),
        started.elapsed()
    );
    checker
}

/// Returns the length of the printed counterexample path.
fn assert_violates(label: &str, model: &FlexEpochs, property: &'static str) -> usize {
    let checker = run(label, model, true);
    let d = checker
        .discovery(property)
        .unwrap_or_else(|| panic!("{label}: expected a `{property}` counterexample"));
    println!("{label}: counterexample for `{property}`:");
    let s0 = d.clone().into_states();
    println!("  offsets {:?}", s0[0].off);
    for (k, a) in d.clone().into_actions().into_iter().enumerate() {
        println!("  {k:2}: {a:?}");
    }
    let last = d.last_state();
    println!(
        "  final: t={} reg={:?} authorities={:?} epochs={:?} history={:?}",
        last.t,
        last.reg,
        last.authorities(model),
        last.epochs,
        last.history
    );
    d.into_actions().len()
}

fn assert_clean(label: &str, model: &FlexEpochs, sometimes: &[&'static str]) {
    assert_clean_capped(label, model, sometimes, CAP)
}

fn assert_clean_capped(
    label: &str,
    model: &FlexEpochs,
    sometimes: &[&'static str],
    cap: (usize, Duration),
) {
    assert_clean_checking(label, model, sometimes, cap, &[]);
}

/// [`assert_clean_capped`], also asserting `extra` always-properties that
/// are not in the shared [`ALWAYS`] list.
fn assert_clean_checking(
    label: &str,
    model: &FlexEpochs,
    sometimes: &[&'static str],
    cap: (usize, Duration),
    extra: &[&'static str],
) {
    let started = Instant::now();
    let checker = run_capped(label, model, false, cap);
    let caps = Caps {
        states: cap.0,
        depth: None,
        timeout: cap.1,
    };
    assert_exhausted(label, &checker, started, caps);
    for p in ALWAYS.iter().chain(extra.iter()) {
        if let Some(d) = checker.discovery(p) {
            let last = d.last_state();
            panic!(
                "{label}: `{p}` violated (authorities {:?}):\n{:#?}",
                last.authorities(model),
                d.clone().into_actions()
            );
        }
    }
    for p in sometimes {
        assert!(
            checker.discovery(p).is_some(),
            "{label}: `{p}` never witnessed (vacuous?)"
        );
    }
}

fn full() -> FlexEpochs {
    let m = FlexEpochs::new(3, 1);
    assert!(m.ttl_rule_holds());
    m
}

/// Drift `D = 1` with the lease's margin `M = 3 > 2D`; the initial
/// lease and promises placed so an epoch can still form inside the
/// holder's margin.
fn drifting(m: FlexEpochs) -> FlexEpochs {
    FlexEpochs {
        initial_expiry: 4,
        initial_promise: 0,
        max_tick: 6,
        ..m.with_drift(1, 3)
    }
}

// ---- the naive variants the plan names ----

/// `f = 1` without the takeover check: A and B form an epoch holding A's
/// lease while C is away; C comes back with S3 after the expiry and
/// takes the lease.
#[test]
fn naive_no_takeover_check_splits_brain() {
    let m = FlexEpochs {
        takeover_promise_check: false,
        ..full()
    };
    assert_violates("no-takeover-check", &m, "single_authority");
}

/// A node joins while its own promise is still out: C reads B's
/// unexpired promise after the expiry, counts it, and takes over the
/// lease the epoch holds.
#[test]
fn naive_join_before_own_promise_expired_splits_brain() {
    let m = FlexEpochs {
        join_after_own_promise: false,
        ..full()
    };
    assert_violates("join-early", &m, "single_authority");
}

/// An epoch of one (`< N − f`): B's live promise satisfies C's check.
#[test]
fn naive_fewer_than_n_minus_f_splits_brain() {
    let m = FlexEpochs {
        min_members: 1,
        ..full()
    };
    assert_violates("small-epoch", &m, "single_authority");
}

// ---- rules the model shows load-bearing beyond the plan's list ----

/// Persisting the promise only once its PUT acknowledged: a node joins
/// while a PUT it issued is still in flight, and the PUT lands after.
#[test]
fn naive_persist_after_publish_splits_brain() {
    let m = FlexEpochs {
        persist_before_publish: false,
        ..full()
    };
    assert_violates("persist-after-put", &m, "single_authority");
}

/// A heartbeat read taken before the lease expired, used for the CAS
/// after it.
#[test]
fn naive_heartbeat_read_before_expiry_splits_brain() {
    let m = FlexEpochs {
        read_after_expiry: false,
        ..full()
    };
    assert_violates("early-read", &m, "single_authority");
}

/// A member that keeps publishing promises while its epoch is open.
#[test]
fn naive_member_keeps_promising_splits_brain() {
    let m = FlexEpochs {
        silent_in_epoch: false,
        ..full()
    };
    assert_violates("chatty-member", &m, "single_authority");
}

/// Under drift `D = 1`, a lease margin `M = 1 < 2D` lets a taker in
/// while the old holder still uses its lease (the lease's own rule; the
/// promise check adds no margin requirement of its own — see
/// `full_rule_is_clean_under_drift`).
#[test]
fn margin_below_twice_the_drift_splits_brain() {
    let m = full().with_drift(1, 1);
    assert_violates("margin<2D", &m, "single_authority");
}

// ---- plan 30 §M9's fast takeovers ----

/// M9 as built: the epoch holder acknowledges `Local` whatever the
/// lease's policy. The listed backup C is the missing node; it seals and
/// takes over (no TTL, no promise check) while the epoch writes.
#[test]
fn m9_seal_takeover_against_an_unguarded_epoch_splits_brain() {
    let m = FlexEpochs {
        policy: Policy::Backup(2),
        fast_takeover: true,
        claim_rule: false,
        ..full()
    };
    assert_violates("seal-vs-epoch", &m, "single_authority");
}

/// M9 as built under `ack=s3`: anyone takes the silent holder's lease
/// over at once.
#[test]
fn m9_ack_s3_fast_takeover_against_an_unguarded_epoch_splits_brain() {
    let m = FlexEpochs {
        policy: Policy::S3,
        fast_takeover: true,
        claim_rule: false,
        ..full()
    };
    assert_violates("ack-s3-vs-epoch", &m, "single_authority");
}

/// The claim rule: a `Backup` lease is carried only by an epoch its
/// backup is a member of, so the backup (a member) never takes over
/// while it is open, and an epoch without it holds nothing.
#[test]
fn m9_seal_takeover_with_the_claim_rule_is_clean() {
    let m = FlexEpochs {
        policy: Policy::Backup(2),
        fast_takeover: true,
        ..full()
    };
    assert_clean(
        "seal+claim-rule",
        &m,
        &[
            "seal_takeover",
            "epoch_flushed",
            "all_ops_done",
            "checked_takeover",
        ],
    );
}

/// A member may believe it holds a lease that is gone: the old holder
/// whose listed backup sealed and took it over (M9, no TTL). An epoch
/// that takes the first claim it sees — ignoring the backup's own newer
/// claim, or, after the backup restarted without S3, its persisted seal
/// — carries the stale one; its holder executes on a replica missing the
/// new holder's writes.
#[test]
fn m9_stale_claim_without_epoch_resolution_breaks() {
    let m = FlexEpochs {
        policy: Policy::Backup(2),
        fast_takeover: true,
        resolve_by_epoch: false,
        ..full()
    };
    assert_violates("stale-claim", &m, "linearizable");
}

/// The claim rule: an `ack=s3` lease is never carried by an epoch.
#[test]
fn m9_ack_s3_with_the_claim_rule_is_clean() {
    let m = FlexEpochs {
        policy: Policy::S3,
        fast_takeover: true,
        ..full()
    };
    assert_clean(
        "ack-s3+claim-rule",
        &m,
        &["fast_s3_takeover", "all_ops_done"],
    );
}

// ---- the full rule ----

/// `N = 3`, `f = 1`, honest clocks, a crash with restart: never two
/// authorities; an epoch forms with a node missing, a takeover passes
/// the promise check, an epoch flushes its journal.
#[test]
fn full_rule_is_clean() {
    // Plan 43 C0 (§11 Q3): also the hold owner is never deposed (the model
    // has no operator retire, and every epoch carries a lease).
    assert_clean_checking(
        "full",
        &FlexEpochs {
            check_hold_owner: true,
            ..full()
        },
        &[
            "epoch_with_missing_node",
            "checked_takeover",
            "epoch_flushed",
            "all_ops_done",
        ],
        CAP,
        &["hold_owner_never_deposed_except_by_retire"],
    );
}

/// The same under drift `D = 1` with the lease's margin `M = 3 > 2D`,
/// every clock at `±D` (`full_rule_is_clean_under_every_drift` takes
/// every offset).
#[test]
fn full_rule_is_clean_under_drift() {
    let m = FlexEpochs {
        inflight_puts: false,
        ..drifting(full())
    };
    assert_clean(
        "full+drift",
        &m,
        &[
            "epoch_with_missing_node",
            "checked_takeover",
            "epoch_flushed",
            "all_ops_done",
        ],
    );
}

/// A simpler check: count a promise when its `no_epoch_until` outlasts
/// the lease's recorded `expires` — no read-time clock involved, so the
/// heartbeats may be read at any time (here: even before the expiry).
#[test]
fn expiry_based_check_is_clean_under_drift() {
    let m = FlexEpochs {
        compare_to_expiry: true,
        read_after_expiry: false,
        inflight_puts: false,
        ..drifting(full())
    };
    assert_clean(
        "expiry-check+drift",
        &m,
        &[
            "epoch_with_missing_node",
            "checked_takeover",
            "epoch_flushed",
            "all_ops_done",
        ],
    );
}

/// The expiry-based check is no substitute for the join rule: a holder
/// that joins while its own promise (published past its expiry) is out
/// is counted by the taker.
#[test]
fn expiry_based_check_still_needs_the_join_rule() {
    let m = FlexEpochs {
        compare_to_expiry: true,
        read_after_expiry: false,
        join_after_own_promise: false,
        ..full()
    };
    assert_violates("expiry-check+join-early", &m, "single_authority");
}

/// The same with honest clocks, heartbeat PUTs in flight and a crash.
#[test]
fn expiry_based_check_is_clean() {
    let m = FlexEpochs {
        compare_to_expiry: true,
        read_after_expiry: false,
        ..full()
    };
    assert_clean(
        "expiry-check",
        &m,
        &[
            "epoch_with_missing_node",
            "checked_takeover",
            "epoch_flushed",
            "all_ops_done",
        ],
    );
}

/// Plan 30 §M10 phase 2: promises published only on demand — after the
/// lease's expiry was observed (by the promiser, or by a taker asking
/// it) — with the expiry-based check, the heartbeats read at any time.
/// Safety never depended on the cadence; this checks it.
#[test]
fn on_demand_promises_are_clean() {
    let m = FlexEpochs {
        on_demand: true,
        compare_to_expiry: true,
        read_after_expiry: false,
        ..full()
    };
    assert_clean(
        "on-demand",
        &m,
        &[
            "epoch_with_missing_node",
            "checked_takeover",
            "epoch_flushed",
            "all_ops_done",
        ],
    );
}

/// The same under drift (every clock at `±D`, PUTs landing at once, no
/// crash: the stale-observation field makes more too big for CI;
/// `on_demand_promises_are_clean_under_every_drift` adds PUTs in
/// flight).
#[test]
fn on_demand_promises_are_clean_under_drift() {
    let m = FlexEpochs {
        on_demand: true,
        compare_to_expiry: true,
        read_after_expiry: false,
        inflight_puts: false,
        extreme_offsets: true,
        max_crashes: 0,
        ..drifting(full())
    };
    assert_clean(
        "on-demand+drift",
        &m,
        &[
            "epoch_with_missing_node",
            "checked_takeover",
            "epoch_flushed",
            "all_ops_done",
        ],
    );
}

/// Clocks at `±D` with PUTs in flight (with a crash as well it does not
/// fit 16 GB; the honest-clock run has the crash).
#[test]
#[ignore]
fn on_demand_promises_are_clean_under_every_drift() {
    let m = FlexEpochs {
        on_demand: true,
        compare_to_expiry: true,
        read_after_expiry: false,
        extreme_offsets: true,
        max_crashes: 0,
        ..drifting(full())
    };
    assert_clean_capped(
        "on-demand+every-drift",
        &m,
        &[
            "epoch_with_missing_node",
            "checked_takeover",
            "epoch_flushed",
            "all_ops_done",
        ],
        BIG_CAP,
    );
}

/// On demand still needs the join rule, because an observation can be
/// stale: B saw an expiry, the holder renewed since, and B's clock passes
/// the old expiry just before the new one — its promise then outlasts the
/// current expiry while the holder still uses its lease. (A lease TTL of
/// 4 against a promise TTL of 2 — outside the TTL rule, which is a
/// liveness rule — keeps the renewal inside the tick horizon.)
#[test]
fn on_demand_promises_still_need_the_join_rule() {
    let m = FlexEpochs {
        on_demand: true,
        compare_to_expiry: true,
        read_after_expiry: false,
        join_after_own_promise: false,
        lease_ttl: 4,
        max_tick: 7,
        max_crashes: 0,
        ..full()
    };
    assert_violates("on-demand+join-early", &m, "single_authority");
}

/// `f = 0`: today's rule (every roster node a member, no promises, no
/// check) is clean.
#[test]
fn slack_zero_is_todays_rule_and_clean() {
    let m = FlexEpochs::new(3, 0);
    assert_clean("f=0", &m, &["epoch_flushed", "all_ops_done"]);
}

/// Four nodes, `f = 1`, honest clocks: bigger than the CI budget.
#[test]
#[ignore]
fn full_rule_four_nodes() {
    let m = FlexEpochs::new(4, 1);
    assert!(m.ttl_rule_holds());
    assert_clean_capped(
        "full-4",
        &m,
        &[
            "epoch_with_missing_node",
            "checked_takeover",
            "epoch_flushed",
            "all_ops_done",
        ],
        BIG_CAP,
    );
}

/// Drift with heartbeat PUTs in flight across steps and crashes, every
/// clock at `±D` (the CI drift run lands each PUT at once instead).
#[test]
#[ignore]
fn full_rule_is_clean_under_drift_with_inflight_puts() {
    let m = FlexEpochs {
        extreme_offsets: true,
        ..drifting(full())
    };
    assert_clean_capped(
        "full+drift+inflight",
        &m,
        &[
            "epoch_with_missing_node",
            "checked_takeover",
            "epoch_flushed",
            "all_ops_done",
        ],
        BIG_CAP,
    );
}

/// Plan 43 C0 (non-vacuity of `hold_owner_never_deposed_except_by_retire`):
/// with the claim rule off, a listed backup seals and takes the register
/// over while an epoch writes; the hold owner's close finds the register
/// moved and loses its epoch journal — the bit the property is about is
/// reachable, so its being clean under the full rule means something.
#[test]
fn an_unguarded_seal_takeover_deposes_the_hold_owner() {
    let m = FlexEpochs {
        policy: Policy::Backup(2),
        fast_takeover: true,
        claim_rule: false,
        check_hold_owner: true,
        ..full()
    };
    let checker = run_capped("hold-owner-deposed", &m, false, CAP);
    let d = checker
        .discovery("hold_owner_never_deposed_except_by_retire")
        .expect("expected the hold owner to be deposed without the claim rule");
    println!("hold owner deposed:");
    for (k, a) in d.clone().into_actions().into_iter().enumerate() {
        println!("  {k:2}: {a:?}");
    }
}

// ---- plan 46 M1.0 C10: the epoch hold as a group {owner, one member} ----
//
// §5.7: the hold's rows are answered once one member holds them
// (`StreamAheadAck`); a one-member epoch's hold is `Final`. Today's hold
// answers on the owner's disk in every epoch (`NonStealable` to members).

const HOLD: &str = "hold_answer_committed_or_final";

fn hold_group(m: FlexEpochs) -> FlexEpochs {
    FlexEpochs {
        check_hold_owner: true,
        check_hold_answers: true,
        ..m
    }
}

/// `N = 3`, `f = 1` (epochs of two or three members), a crash with
/// restart: every answered hold row is held by a member; a member
/// answered, an epoch flushed, the owner is never deposed.
#[test]
fn c10_design_hold_group_is_clean() {
    assert_clean_checking(
        "c10-hold-group",
        &hold_group(full()),
        &[
            "epoch_with_missing_node",
            "epoch_flushed",
            "all_ops_done",
            "hold_answered_by_member",
        ],
        CAP,
        &["hold_owner_never_deposed_except_by_retire", HOLD],
    );
}

/// The same under drift `D = 1`, margin 3.
#[test]
fn c10_design_hold_group_is_clean_under_drift() {
    // The smaller promise variant (`expiry_based_check_is_clean_under_drift`):
    // the hold's rule does not depend on how a taker counts promises.
    let m = FlexEpochs {
        compare_to_expiry: true,
        read_after_expiry: false,
        inflight_puts: false,
        extreme_offsets: true,
        ..drifting(hold_group(full()))
    };
    assert_clean_checking(
        "c10-hold-group-drift",
        &m,
        &["hold_answered_by_member"],
        CAP,
        &["hold_owner_never_deposed_except_by_retire", HOLD],
    );
}

/// `N = 2`, `f = 1`: an epoch may have one member, whose hold is `Final`:
/// it answers without a member's copy and the property holds.
#[test]
fn c10_design_one_member_hold_is_final() {
    assert_clean_checking(
        "c10-one-member",
        &hold_group(FlexEpochs::new(2, 1)),
        &[
            "hold_final_answer",
            "hold_answered_by_member",
            "epoch_with_missing_node",
        ],
        CAP,
        &["hold_owner_never_deposed_except_by_retire", HOLD],
    );
}

/// Today's behaviour: the hold answers on its owner's disk in a
/// multi-member epoch, before a member holds the row. Found by
/// `hold_answer_committed_or_final`, path printed.
#[test]
fn c10_knob_hold_answers_uncommitted_is_found() {
    let m = FlexEpochs {
        hold_answers_uncommitted: true,
        ..hold_group(full())
    };
    // Checked in (plan 46 M1.0 C11): a crash, a two-member epoch, two ops
    // answered on the owner's disk.
    assert_eq!(assert_violates("c10-knob", &m, HOLD), 6);
}

// ---- plan 46 M1.4 step 4: the operator's retire of a hold's owner (Q4) ----
//
// The owner's epoch journal goes with it; the members abandon the epoch. A row
// the hold answered was held by a member (its `StreamAheadAck`), so the member
// keeps it as committed and ships it with its claim of the fenced lease.

const SURVIVE: &str = "hold_answered_rows_survive_retire";

fn with_retire(m: FlexEpochs) -> FlexEpochs {
    FlexEpochs {
        max_retires: 1,
        ..hold_group(m)
    }
}

/// With the rule: no answered row is lost at a retire, the owner is never
/// deposed except by it (the retire is not a deposition), the hold's answers
/// stay committed; a retire happens and a member's claim ships what it kept.
#[test]
fn m14_retire_keeps_what_a_member_acked() {
    assert_clean_checking(
        "m14-retire",
        &with_retire(full()),
        &[
            "retire_happens",
            "retired_rows_carried_by_a_claim",
            "hold_answered_by_member",
            "all_ops_done",
        ],
        CAP,
        &["hold_owner_never_deposed_except_by_retire", HOLD, SURVIVE],
    );
}

/// A one-member epoch's hold is `Final`: its owner's retire takes the rows
/// answered on its disk with it (the operator's loss, by the rule): the
/// property excuses exactly that.
#[test]
fn m14_retire_of_a_one_member_hold_is_the_operators_loss() {
    assert_clean_checking(
        "m14-retire-one-member",
        &with_retire(FlexEpochs::new(2, 1)),
        &["retire_happens", "hold_final_answer"],
        CAP,
        &["hold_owner_never_deposed_except_by_retire", HOLD, SURVIVE],
    );
}

/// The knob: a member drops the rows it acknowledged when the owner is
/// retired (the stream-ahead was speculation): an answered row is in no
/// store. Found by `hold_answered_rows_survive_retire`, path printed.
#[test]
fn m14_knob_member_drops_acked_rows_at_retire_is_found() {
    let m = FlexEpochs {
        retire_drops_acked: true,
        ..with_retire(full())
    };
    let n = assert_violates("m14-knob", &m, SURVIVE);
    println!("found in {n} actions");
}

// ---- plan 43 C7b: promises anchored to the claimed key (Appendix B row 3) ----
//
// A promise's `no_epoch_until` is an instant on the promiser's wall, which a
// taker compares with the lease's expiry (the holder's wall): the argument
// that no epoch can carry the lease the taker is replacing ends in a
// contradiction only if clocks are within `D` of each other with the margin
// above `2D`. The anchored rule names the lease key in the promise, makes it
// only once the promiser's own observation of that key has lasted a TTL, and
// counts it only for the key being claimed: no clock is compared across
// nodes. (Only the S3 path is modelled: the P2P request-anchored one gives
// the taker the same evidence with a fresher instant.)

/// `N = 3`, `f = 1`, a lease of 4 ticks, promises of 1, offsets at `±drift`
/// (extreme), margin `margin`.
fn beyond(promise: PromiseRule, claim: ClaimRule, drift: i16, margin: i16) -> FlexEpochs {
    FlexEpochs {
        lease_ttl: 4,
        promise_ttl: 1,
        initial_expiry: 2,
        initial_promise: 0,
        max_tick: 8,
        extreme_offsets: true,
        inflight_puts: false,
        max_crashes: 0,
        promise_rule: promise,
        lease_claim: claim,
        ..full().with_drift(drift, margin)
    }
}

/// Offsets of `2M` (the margin is below `2D`): a taker ahead of the holder
/// reads the live lease as expired, counts the promises that outlast the
/// expiry it reads, and takes the lease inside the holder's window.
#[test]
fn expiry_promises_split_brain_beyond_the_margin() {
    let m = beyond(PromiseRule::Expiry, ClaimRule::Wall, 2, 1);
    assert_violates("expiry+wall beyond the margin", &m, "single_authority");
}

/// With the claim by observation but the promises still compared by expiry,
/// offsets of a whole lease still split the brain: the promise rule is
/// needed in addition (row 3).
#[test]
fn expiry_promises_split_brain_beyond_the_margin_even_with_observed_claims() {
    let m = FlexEpochs {
        compare_to_expiry: true,
        read_after_expiry: false,
        ..beyond(PromiseRule::Expiry, ClaimRule::Observed, 4, 1)
    };
    assert_violates("expiry+observed beyond the margin", &m, "single_authority");
}

/// Anchored promises and claims by observation: clean with offsets of a whole
/// lease (the epoch formed with a node missing, the takeover that passed
/// the check, the flush and every op done all witnessed).
#[test]
fn anchored_promises_are_clean_beyond_the_margin() {
    let m = FlexEpochs {
        // One op keeps the search inside the budget.
        ops: vec![NsOp::CreateExcl(0)],
        ..beyond(PromiseRule::Anchored, ClaimRule::Observed, 4, 1)
    };
    assert_clean(
        "anchored+observed beyond the margin",
        &m,
        &[
            "epoch_with_missing_node",
            "checked_takeover",
            "all_ops_done",
        ],
    );
}

// ---- FX-5: the hold moves between members by transfer numbers ----
//
// Each give persists (key, n + 1, to) with its let-go and sends n + 1; a node
// takes a transfer answer only above its own highest n of the key, in its
// open epoch, from a member; the giver re-offers its record's n to its `to`
// only and nudges it at its round. `hold_recoverable` (always): an open
// epoch's hold is held, or a giver's record enables nudge, re-offer and take
// under the same guard functions as the actions.

const RECOVER: &str = "hold_recoverable";
const OWNER: &str = "hold_owner_never_deposed_except_by_retire";

fn xfer(m: FlexEpochs) -> FlexEpochs {
    FlexEpochs {
        max_transfers: 3,
        check_hold_owner: true,
        ops: vec![NsOp::CreateExcl(0)],
        max_tick: 3,
        ..m
    }
}

/// `N = 2`, `f = 1`: hand-backs, lost and late answers, crossing
/// re-offers, a crash at either end.
#[test]
#[ignore]
fn fx5_two_members_clean() {
    assert_clean_checking(
        "fx5-two",
        &xfer(FlexEpochs::new(2, 1)),
        &[
            "transfer_taken",
            "reoffer_taken",
            "transferee_flush",
            "nudge_ask",
        ],
        BIG_CAP,
        &[RECOVER, OWNER],
    );
}

/// `N = 3`, `f = 1`: G→R→Q chains and stale records at former holders.
/// No rows (they only block gives: the journal rule), two transfers and
/// three asks not prompted by a nudge (G→R's, R→Q's, and a stale one), to
/// stay in memory; the two-member run has three transfers, a row and
/// unbounded asks.
#[test]
#[ignore]
fn fx5_three_members_clean() {
    let m = FlexEpochs {
        max_transfers: 2,
        free_asks: Some(3),
        ops: vec![],
        ..xfer(full())
    };
    assert_clean_checking(
        "fx5-three",
        &m,
        &["transfer_taken", "reoffer_taken", "nudge_ask"],
        BIG_CAP,
        &[RECOVER, OWNER],
    );
}

/// `N = 3`, `f = 1`: two transfers, two unprompted asks (each transfer needs
/// its own ask: a nudge prompts only a re-offer), no crash and no rows. A
/// bounded run that finishes inside `CAP` (5.1 million states, 3.7 s in
/// release, one thread; the time cap is sized for release, so debug skips
/// it). It does not reach a third transfer or a stale ask: that is
/// `fx5_three_members_cycle_clean`.
#[test]
#[cfg_attr(debug_assertions, ignore = "the time cap is sized for release")]
fn fx5_three_members_two_transfers_clean() {
    let m = FlexEpochs {
        max_transfers: 2,
        free_asks: Some(2),
        max_crashes: 0,
        ops: vec![],
        ..xfer(full())
    };
    assert_clean_checking(
        "fx5-three-two-transfers",
        &m,
        &["transfer_taken", "reoffer_taken", "nudge_ask"],
        CAP,
        &[RECOVER, OWNER],
    );
}

/// `N = 3`, `f = 1`, three transfers (the G, R, Q cycle: a former giver
/// takes the hold back at number 3) and three unprompted asks, no crash and
/// no rows. Not in the gate (the gate runs lib tests only). Exhaustive:
/// 249 million states (31 million unique), 244 s in release on one thread,
/// `third_transfer` witnessed. Does not finish with four asks (400 million states in 336 s, still open).
/// `cargo test -p constellation-model --release --test flex_epochs -- --ignored fx5_three_members_cycle_clean --nocapture`
#[test]
#[ignore]
fn fx5_three_members_cycle_clean() {
    let m = FlexEpochs {
        max_transfers: 3,
        free_asks: Some(3),
        max_crashes: 0,
        ops: vec![],
        ..xfer(full())
    };
    assert_clean_checking(
        "fx5-three-cycle",
        &m,
        &[
            "transfer_taken",
            "reoffer_taken",
            "nudge_ask",
            "third_transfer",
        ],
        BIG_CAP,
        &[RECOVER, OWNER],
    );
}

/// An idle recipient (M2): members ask only when nudged.
#[test]
fn fx5_idle_recipient_clean() {
    let m = FlexEpochs {
        free_asks: Some(1),
        ..xfer(full())
    };
    assert_clean_checking(
        "fx5-idle",
        &m,
        &["transfer_taken", "reoffer_taken", "nudge_ask"],
        CAP,
        &[RECOVER, OWNER],
    );
}

/// Duplicated messages (late duplicates of offers and requests).
#[test]
fn fx5_duplicates_clean() {
    let m = FlexEpochs {
        dup_msgs: true,
        max_transfers: 2,
        ..xfer(FlexEpochs::new(2, 1))
    };
    assert_clean_checking(
        "fx5-dup",
        &m,
        &["transfer_taken", "reoffer_taken"],
        CAP,
        &[RECOVER, OWNER],
    );
}

/// The carrier's retire while the hold is in flight: the members abandon,
/// no late answer is taken.
#[test]
#[ignore]
fn fx5_retire_in_flight_clean() {
    let m = FlexEpochs {
        max_retires: 1,
        max_transfers: 1,
        // No rows: what a retire loses is `m14_*`'s subject.
        ops: vec![],
        ..xfer(full())
    };
    assert_clean_checking(
        "fx5-retire",
        &m,
        &["transfer_taken", "retire_happens"],
        BIG_CAP,
        &[RECOVER],
    );
}

#[test]
fn fx5_knob_no_reoffer_is_found() {
    let m = FlexEpochs {
        no_reoffer: true,
        ..xfer(FlexEpochs::new(2, 1))
    };
    let n = assert_violates("fx5-no-reoffer", &m, RECOVER);
    println!("found in {n} actions");
}

#[test]
fn fx5_knob_no_nudge_is_found() {
    let m = FlexEpochs {
        no_nudge: true,
        free_asks: Some(1),
        ..xfer(FlexEpochs::new(2, 1))
    };
    let n = assert_violates("fx5-no-nudge", &m, RECOVER);
    println!("found in {n} actions");
}

#[test]
fn fx5_knob_v1_guard_is_found() {
    let m = FlexEpochs {
        v1_guard: true,
        ..xfer(FlexEpochs::new(2, 1))
    };
    let n = assert_violates("fx5-v1-guard", &m, RECOVER);
    println!("found in {n} actions");
}

#[test]
fn fx5_knob_reoffer_ignores_held_is_found() {
    let m = FlexEpochs {
        reoffer_ignores_held: true,
        ..xfer(full())
    };
    let n = assert_violates("fx5-ignores-held", &m, "single_authority");
    println!("found in {n} actions");
}

/// Two members reach it too, with a give in flight: G→R (1), R→G (2) in
/// flight, R asks G, G's stale record re-offers 1, R takes it, then 2 lands
/// at G.
#[test]
fn fx5_knob_reoffer_ignores_held_two_members_is_found() {
    let m = FlexEpochs {
        reoffer_ignores_held: true,
        ..xfer(FlexEpochs::new(2, 1))
    };
    let n = assert_violates("fx5-ignores-held-two", &m, "single_authority");
    println!("found in {n} actions");
}

#[test]
fn fx5_knob_reoffer_to_anyone_is_found() {
    let m = FlexEpochs {
        reoffer_to_anyone: true,
        ..xfer(full())
    };
    let n = assert_violates("fx5-to-anyone", &m, "single_authority");
    println!("found in {n} actions");
}

#[test]
fn fx5_knob_record_not_persisted_is_found() {
    let m = FlexEpochs {
        record_not_persisted: true,
        ..xfer(FlexEpochs::new(2, 1))
    };
    let n = assert_violates("fx5-not-persisted", &m, "single_authority");
    println!("found in {n} actions");
}

#[test]
fn fx5_knob_take_after_close_is_found() {
    let m = FlexEpochs {
        take_after_close: true,
        max_retires: 1,
        // No rows: what a retire loses is `m14_*`'s subject.
        ops: vec![],
        ..xfer(full())
    };
    let n = assert_violates("fx5-after-close", &m, "single_authority");
    println!("found in {n} actions");
}
