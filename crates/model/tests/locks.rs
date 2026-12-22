//! Plan 30 §M14: leased cross-node locks (see `constellation_model::locks`).
//!
//! The counterexamples first — no fencing, a grant before expiry plus
//! margin under drift, a fast takeover without replication or grace, a
//! delegation move that loses lock state, a delegate outwaited without
//! the cap — each asserted *found* by the checker, with the discovered
//! path printed. Then the design, clean: recall and release, recall by
//! expiry, cached re-locks, drift within the margin, TTL and fast
//! takeovers with reclaim, and delegation moves both ways.
//!
//! `cargo test -p constellation-model --release --test locks -- --nocapture`

use constellation_model::exhaustive::{assert_exhausted, Caps};
use constellation_model::locks::{
    Action, LateProof, LockModel, Mode, MoveStamp, Msg, Op, ReleasedTable, State, NONE,
    SAW_LATE_ADMITTED,
};
use stateright::{Checker, HasDiscoveries, Model};
use std::time::{Duration, Instant};

// `drift-margin-3` is the largest clean run: 43.7M states (13.9M unique)
// since parked requests carry their arrival time (PROGRESS.md "Fix: M14
// follow-ups"); 16.9M before.
const CAP: (usize, Duration) = (60_000_000, Duration::from_secs(900));

/// Clean runs go breadth-first (exhaustive, shortest paths); violation
/// runs go depth-first, which reaches the deep counterexamples (a
/// renewal chain past a grace period) within the budget.
fn run(label: &str, model: &LockModel) -> impl Checker<LockModel> {
    run_within(label, model, CAP)
}

fn run_within(label: &str, model: &LockModel, cap: (usize, Duration)) -> impl Checker<LockModel> {
    let started = Instant::now();
    let checker = model
        .clone()
        .checker()
        .target_state_count(cap.0)
        .timeout(cap.1)
        .spawn_bfs()
        .join();
    report(label, &checker, started);
    checker
}

/// As `run_within`, depth-first: exhaustive too, with a stack for a
/// frontier instead of a queue of whole states (a breadth-first run of
/// the F-c configurations holds tens of gigabytes), but counterexamples
/// are not shortest.
fn run_within_dfs(
    label: &str,
    model: &LockModel,
    cap: (usize, Duration),
) -> impl Checker<LockModel> {
    let started = Instant::now();
    let checker = model
        .clone()
        .checker()
        .target_state_count(cap.0)
        .timeout(cap.1)
        .spawn_dfs()
        .join();
    report(label, &checker, started);
    checker
}

fn run_dfs(label: &str, model: &LockModel) -> impl Checker<LockModel> {
    let started = Instant::now();
    let checker = model
        .clone()
        .checker()
        .target_state_count(CAP.0)
        .timeout(CAP.1)
        .spawn_dfs()
        .join();
    report(label, &checker, started);
    checker
}

fn report(label: &str, checker: &impl Checker<LockModel>, started: Instant) {
    println!(
        "{label}: {} states ({} unique), max depth {}, is_done={}, {:?}",
        checker.state_count(),
        checker.unique_state_count(),
        checker.max_depth(),
        checker.is_done(),
        started.elapsed()
    );
}

fn assert_violates(label: &str, model: &LockModel) {
    let checker = run_dfs(label, model);
    let d = checker
        .discovery("mutual_exclusion")
        .unwrap_or_else(|| panic!("{label}: expected a mutual-exclusion counterexample"));
    println!("{label}: counterexample (t = {}):", d.last_state().t);
    for (s, a) in d.clone().into_actions().into_iter().enumerate() {
        println!("  {s:2}: {a:?}");
    }
    println!("  final: {:?}", d.last_state().violation);
}

/// As `assert_violates`, but the search stops at the first failure: for
/// a state space whose counterexample a depth-first search may otherwise
/// reach only near the shared budget.
fn assert_violates_soon(label: &str, model: &LockModel) {
    let started = Instant::now();
    let checker = model
        .clone()
        .checker()
        .finish_when(HasDiscoveries::AnyFailures)
        .target_state_count(CAP.0)
        .timeout(CAP.1)
        .spawn_dfs()
        .join();
    report(label, &checker, started);
    let d = checker
        .discovery("mutual_exclusion")
        .unwrap_or_else(|| panic!("{label}: expected a mutual-exclusion counterexample"));
    println!("{label}: counterexample (t = {}):", d.last_state().t);
    for (s, a) in d.clone().into_actions().into_iter().enumerate() {
        println!("  {s:2}: {a:?}");
    }
    println!("  final: {:?}", d.last_state().violation);
}

/// As [`assert_violates_soon`], breadth first: the shortest counterexample,
/// for a state space a depth-first search wanders in.
fn assert_violates_bfs(label: &str, model: &LockModel) {
    let started = Instant::now();
    let checker = model
        .clone()
        .checker()
        .finish_when(HasDiscoveries::AnyFailures)
        .target_state_count(CAP.0)
        .timeout(CAP.1)
        .spawn_bfs()
        .join();
    report(label, &checker, started);
    let d = checker
        .discovery("mutual_exclusion")
        .unwrap_or_else(|| panic!("{label}: expected a mutual-exclusion counterexample"));
    println!("{label}: counterexample (t = {}):", d.last_state().t);
    for (s, a) in d.clone().into_actions().into_iter().enumerate() {
        println!("  {s:2}: {a:?}");
    }
    println!("  final: {:?}", d.last_state().violation);
}

fn assert_clean(label: &str, model: &LockModel, sometimes: &[&'static str]) {
    assert_clean_within(label, model, sometimes, CAP);
}

fn assert_clean_within(
    label: &str,
    model: &LockModel,
    sometimes: &[&'static str],
    cap: (usize, Duration),
) {
    let started = Instant::now();
    let checker = run_within(label, model, cap);
    check_clean(label, model, sometimes, cap, started, checker);
}

fn assert_clean_dfs(label: &str, model: &LockModel, sometimes: &[&'static str]) {
    assert_clean_dfs_within(label, model, sometimes, CAP);
}

fn assert_clean_dfs_within(
    label: &str,
    model: &LockModel,
    sometimes: &[&'static str],
    cap: (usize, Duration),
) {
    let started = Instant::now();
    let checker = run_within_dfs(label, model, cap);
    check_clean(label, model, sometimes, cap, started, checker);
}

fn check_clean(
    label: &str,
    _model: &LockModel,
    sometimes: &[&'static str],
    cap: (usize, Duration),
    started: Instant,
    checker: impl Checker<LockModel>,
) {
    let caps = Caps {
        states: cap.0,
        depth: None,
        timeout: cap.1,
    };
    assert_exhausted(label, &checker, started, caps);
    if let Some(d) = checker.discovery("table_consistent") {
        for a in d.clone().into_actions() {
            println!("  {a:?}");
        }
        panic!("{label}: an owner's table holds conflicting live grants");
    }
    if let Some(d) = checker.discovery("mutual_exclusion") {
        for (i, (a, st)) in d
            .clone()
            .into_actions()
            .into_iter()
            .zip(d.clone().into_states().into_iter().skip(1))
            .enumerate()
        {
            println!(
                "  {i:2}: {a:?} -> t={} owner={:?} net={:?}",
                st.t, st.owner, st.net
            );
            for (k, n) in st.nodes.iter().enumerate() {
                println!(
                    "        n{k}: cache={:?} held={:?} table={:?} floor={:?}",
                    n.cache, n.held, n.table, n.floor
                );
            }
        }
        panic!(
            "{label}: mutual exclusion violated: {:?}",
            d.last_state().violation
        );
    }
    for p in sometimes {
        assert!(
            checker.discovery(p).is_some(),
            "{label}: `{p}` never witnessed (vacuous?)"
        );
    }
}

use Mode::{Exclusive as X, Shared as S};
use Op::{Io, Lock, Unlock};

/// Root 0 never locks; 1 and 2 contend for `X`.
fn contend() -> Vec<Vec<Op>> {
    vec![vec![], vec![Lock(X), Io, Unlock], vec![Lock(X), Io]]
}

// ---- the naive variants ----

/// The application keeps going after its lease lapsed: the owner
/// outwaits the unanswered recall (a lost message) and grants the other
/// node, whose grant the first node's I/O then lands under.
#[test]
fn no_fencing_violates() {
    let m = LockModel {
        fencing: false,
        ..LockModel::design(contend())
    };
    assert_violates("no-fencing", &m);
}

/// F1 (`cst-load-review` §2): node 1's write is admitted while its grant
/// is honoured and lands at the owner later — it passed its fencing-token
/// check, then waited for the store's writer lock behind a slow writer.
/// Meanwhile its grant lapses, the owner outwaits it and grants node 2.
fn delayed_io(token_check_at_write: bool) -> LockModel {
    LockModel {
        delayed_io: true,
        token_check_at_write,
        ..LockModel::design(contend())
    }
}

/// Checked only at admission (the code before), the write lands under
/// node 2's grant: mutual exclusion violated (a lost update).
#[test]
fn delayed_io_without_the_write_check_violates() {
    assert_violates("delayed-io-no-write-check", &delayed_io(false));
}

/// Checked where it lands, against the owner's table: refused once the
/// grant is gone there, so it lands only before any conflicting grant.
#[test]
fn delayed_io_with_the_write_check_is_clean() {
    assert_clean(
        "delayed-io-write-check",
        &delayed_io(true),
        &["all_ops_done", "recall_expired", "recall_released"],
    );
}

/// Clocks within `D = 1` that may each step once: with margins of 1 on
/// both sides (`M_n + M_s < 4D`) the owner's outwait ends before the
/// holder's honoured window does.
fn drifting(margin: i16, lock_ttl: i16, max_tick: u8) -> LockModel {
    LockModel {
        seq_margin: margin,
        node_margin: margin,
        lease_margin: 3,
        lease_ttl: 30,
        lock_ttl,
        max_offset: 1,
        init_offsets: Some(vec![-1, 1, -1]),
        max_jumps: 2,
        max_drops: 1,
        max_tick,
        max_renews: 0,
        ..LockModel::design(contend())
    }
}

#[test]
fn granting_before_expiry_plus_margin_violates_under_drift() {
    assert_violates("drift-margin-1", &drifting(1, 3, 6));
}

#[test]
#[ignore = "heavy (~61 s release): cargo test -p constellation-model --release -- --include-ignored"]
fn the_lease_margin_is_clean_under_drift() {
    assert_clean(
        "drift-margin-3",
        &drifting(3, 4, 8),
        &["all_ops_done", "recall_expired"],
    );
}

/// A sealed backup (node 2) takes the live lease over without the
/// mirror and without the grace: it grants itself while node 1 still
/// honours the old root's grant.
#[test]
fn fast_takeover_without_replication_or_grace_violates() {
    let m = LockModel {
        backup: 2,
        replicate: false,
        grace: false,
        max_drops: 0,
        max_tick: 6,
        ..LockModel::design(contend())
    };
    assert_violates("fast-no-repl-no-grace", &m);
}

/// The mirror alone is not enough: it is asynchronous, so a grant made
/// after the last mirror is unknown to the successor.
#[test]
#[ignore = "heavy (~45 s release): cargo test -p constellation-model --release -- --include-ignored"]
fn fast_takeover_with_only_the_async_mirror_violates() {
    let m = LockModel {
        backup: 2,
        replicate: true,
        grace: false,
        max_drops: 1,
        max_tick: 6,
        ..LockModel::design(contend())
    };
    assert_violates("fast-mirror-no-grace", &m);
}

/// The grace period alone is the safety argument; the mirror is an
/// availability optimisation (a known grant needs no reclaim).
#[test]
fn fast_takeover_with_grace_is_clean() {
    let m = LockModel {
        backup: 2,
        replicate: false,
        grace: true,
        lease_ttl: 6,
        lock_ttl: 3,
        max_drops: 0,
        max_tick: 6,
        ..LockModel::design(contend())
    };
    assert_clean(
        "fast-grace",
        &m,
        &["all_ops_done", "fast_takeover", "reclaimed"],
    );
}

/// Plan 43 C7-H2: the backup's clock is ahead of the old root's by more
/// than the lease (9 against 6), so it reads the lease as expired; its
/// takeover, a permitted one, is a fast one with the grace all the same.
/// (Classified by its clock against the old expiry, as the model did, it
/// counted as a TTL takeover: no grace, a grant over a honoured one.)
#[test]
fn fast_takeover_with_grace_is_clean_with_a_backup_far_ahead() {
    let m = LockModel {
        backup: 2,
        replicate: false,
        grace: true,
        lease_ttl: 6,
        lock_ttl: 3,
        init_offsets: Some(vec![0, 0, 9]),
        max_drops: 0,
        max_tick: 6,
        ..LockModel::design(contend())
    };
    assert_clean("fast-grace-far-ahead", &m, &["fast_takeover", "reclaimed"]);
}

/// Plan 43 C7-F F-a: the root beats to the backup (`beat_cap`); the
/// backup's grace ends where its own clock puts the root's lease, plus a
/// margin, when that is before the bound. Clean with the backup's clock
/// level with, far ahead of and far behind the root's; the cap witnessed
/// where it can be (level).
#[test]
#[ignore = "heavy (~128 s release): cargo test -p constellation-model --release -- --include-ignored"]
fn fast_takeover_with_beat_cap_is_clean() {
    for (label, offsets) in [
        ("level", vec![0, 0, 0]),
        ("far-ahead", vec![0, 0, 9]),
        ("far-behind", vec![0, 0, -9]),
    ] {
        let m = LockModel {
            backup: 2,
            replicate: false,
            grace: true,
            beat_cap: true,
            lease_ttl: 6,
            lock_ttl: 3,
            init_offsets: Some(offsets),
            max_drops: 0,
            max_tick: 6,
            ..LockModel::design(contend())
        };
        let expect: &[&'static str] = if label == "level" {
            &["fast_takeover", "reclaimed", "grace_capped"]
        } else {
            &["fast_takeover", "reclaimed"]
        };
        assert_clean(&format!("fast-beat-cap-{label}"), &m, expect);
    }
}

/// One locker on the old root, one on the backup, neither unlocking: the
/// smallest scripts that can show a grant honoured past a grace.
fn two_lockers() -> Vec<Vec<Op>> {
    vec![vec![], vec![Lock(X), Io], vec![Lock(X), Io]]
}

/// The same under clocks within `D = 1` that step once, margins of 3.
#[test]
#[ignore = "heavy (~64 s release): cargo test -p constellation-model --release -- --include-ignored"]
fn fast_takeover_with_beat_cap_is_clean_under_drift() {
    let m = LockModel {
        backup: 2,
        replicate: false,
        grace: true,
        beat_cap: true,
        seq_margin: 3,
        node_margin: 3,
        lease_margin: 3,
        lease_ttl: 12,
        lock_ttl: 4,
        max_offset: 1,
        init_offsets: Some(vec![-1, 1, -1]),
        max_jumps: 1,
        max_drops: 0,
        max_tick: 5,
        ..LockModel::design(two_lockers())
    };
    assert_clean("fast-beat-cap-drift", &m, &["fast_takeover"]);
}

/// Executes `a` in `s`, which must be enabled there.
fn step(m: &LockModel, s: &State, a: Action) -> State {
    let mut enabled = Vec::new();
    m.actions(s, &mut enabled);
    assert!(
        enabled.contains(&a),
        "{a:?} is not enabled at t={}: {enabled:?}",
        s.t
    );
    m.next_state(s, a).expect("a state")
}

/// Delivers the first message in flight that `is` matches.
fn deliver(m: &LockModel, s: &State, is: impl Fn(&Msg) -> bool) -> State {
    let k = s.net.iter().position(is).expect("the message is in flight");
    step(m, s, Action::Deliver(k))
}

/// The scenario the naive cap gets wrong, as a trace (the checker's
/// search for it exceeds the budget): the root (node 0, lease to 6) beats
/// to the backup (node 2) at t = 0, renews at t = 4 (to 10), grants node 1
/// an exclusive lock honoured until 8, and node 2 takes the lease over at
/// t = 4. Returns the state after the takeover.
fn renewal_after_the_beat(m: &LockModel) -> State {
    let mut s = m.init_states().remove(0);
    s = step(m, &s, Action::Beat(0));
    for _ in 0..4 {
        s = step(m, &s, Action::Tick);
    }
    s = step(m, &s, Action::RenewLease(0));
    s = step(m, &s, Action::Start(1));
    s = deliver(m, &s, |x| matches!(x, Msg::LockReq { .. }));
    s = deliver(m, &s, |x| matches!(x, Msg::LockReply { .. }));
    assert_eq!(s.nodes[1].cache.map(|c| c.until), Some(8));
    step(m, &s, Action::Takeover(2))
}

fn renewing_root(naive: bool) -> LockModel {
    LockModel {
        backup: 2,
        replicate: false,
        grace: true,
        beat_cap: true,
        beat_cap_from_named_expiry: naive,
        allow_renew: true,
        lease_ttl: 6,
        lock_ttl: 5,
        max_drops: 0,
        max_tick: 8,
        ..LockModel::design(two_lockers())
    }
}

/// The naive cap (`X` = what the beats named) with a root that renews its
/// lease after the last beat: the grace ends (named 6 + lag 0 + margin 1
/// = 7) while the renewed lease still backs a grant honoured until 8, and
/// the backup grants over it.
#[test]
fn naive_beat_cap_with_a_renewal_after_the_beat_violates() {
    let m = renewing_root(true);
    let mut s = renewal_after_the_beat(&m);
    assert_eq!(s.nodes[2].floor, Some(7));
    s = step(&m, &s, Action::Start(2));
    s = deliver(&m, &s, |x| matches!(x, Msg::LockReq { .. }));
    for _ in 0..3 {
        s = step(&m, &s, Action::Tick);
    }
    // The new root probes the register (it answers within a window of a
    // probe), then its grace is over and its parked request is served.
    s = step(&m, &s, Action::Probe(2));
    s = step(&m, &s, Action::FloorPassed(2));
    s = step(&m, &s, Action::Start(1));
    println!("naive cap: mutual exclusion violated: {:?}", s.violation);
    assert!(
        s.violation.is_some(),
        "node 1 wrote under a superseded grant"
    );
}

/// The same trace under the real cap: the grace counts the renewed lease
/// the takeover replaced (10), so the backup grants nothing before 11.
#[test]
fn the_beat_cap_counts_the_lease_the_takeover_replaced() {
    let m = renewing_root(false);
    let mut s = renewal_after_the_beat(&m);
    assert_eq!(s.nodes[2].floor, Some(11));
    s = step(&m, &s, Action::Start(2));
    s = deliver(&m, &s, |x| matches!(x, Msg::LockReq { .. }));
    for _ in 0..3 {
        s = step(&m, &s, Action::Tick);
    }
    let mut enabled = Vec::new();
    m.actions(&s, &mut enabled);
    assert!(
        !enabled.contains(&Action::FloorPassed(2)),
        "the grace ended inside the old root's renewed lease"
    );
}

#[test]
#[ignore = "heavy (~22 s release): cargo test -p constellation-model --release -- --include-ignored"]
fn fast_takeover_with_grace_and_mirror_is_clean() {
    let m = LockModel {
        backup: 2,
        replicate: true,
        grace: true,
        lease_ttl: 6,
        lock_ttl: 3,
        max_drops: 1,
        max_tick: 3,
        ..LockModel::design(contend())
    };
    // Too few ticks for the grace to pass (`fast-grace` above covers
    // completion); what this adds is the mirror's delivery, loss and
    // reordering against the takeover.
    assert_clean("fast-grace-mirror", &m, &["fast_takeover", "mirror_used"]);
}

/// Without probe freshness the deposed root (its own lease is long)
/// grants itself after the successor's grace, which grants node 1. (The
/// old root has granted before, so its lease is marked and it needs no CAS
/// to answer: a root that never granted is fenced by its first mark CAS,
/// which finds the lease replaced.)
#[test]
fn fast_takeover_without_the_probe_violates() {
    let m = LockModel {
        backup: 2,
        replicate: false,
        grace: true,
        probe_freshness: false,
        marked_start: true,
        lease_ttl: 30,
        lock_ttl: 3,
        max_drops: 0,
        max_tick: 7,
        max_renews: 0,
        ..LockModel::design(vec![vec![Lock(X), Io], vec![Lock(X), Io], vec![]])
    };
    assert_violates("fast-no-probe", &m);
}

/// The same with the probe: the deposed root grants itself only within
/// `takeover_window` of its last probe, and its next probe deposes it.
#[test]
fn fast_takeover_with_the_probe_is_clean_for_the_old_root() {
    let m = LockModel {
        backup: 2,
        replicate: false,
        grace: true,
        lease_ttl: 30,
        lock_ttl: 3,
        max_drops: 0,
        max_tick: 7,
        max_renews: 0,
        ..LockModel::design(vec![vec![Lock(X), Io], vec![Lock(X), Io], vec![]])
    };
    assert_clean("fast-probe", &m, &["all_ops_done", "fast_takeover"]);
}

/// Plan 41 L0: the deposed root's renewals. Node 2 (the backup) takes
/// the lease over before it expires; root 0 has not probed since, still
/// believes it holds (its lease is long) and renews its **own** grant —
/// the `Route::Me` path of `on_lock_renew_tick` — until the successor's
/// grace has passed and the successor granted itself.
fn fast_takeover_renewals(renew_probe_freshness: bool, max_tick: u8, max_renews: u8) -> LockModel {
    LockModel {
        backup: 2,
        replicate: false,
        grace: true,
        renew_probe_freshness,
        lease_ttl: 30,
        lock_ttl: 3,
        max_drops: 0,
        max_tick,
        max_renews,
        ..LockModel::design(vec![vec![Lock(X), Io], vec![], vec![Lock(X)]])
    }
}

/// Renewal freshness off (the code before plan 41 L0: `lock_renew_one`
/// checked the lease's usability only, while new grants checked
/// `strict_answer_allowed`): violated. The checker's path: node 2 takes
/// over at t = 0 (grace to t = 6), root 0 renews its own grant at
/// t = 1..5, node 2 grants itself at t = 6, root 0 does `Io` under its
/// grant. Violated at the review's size (8 ticks, 6 renewals) too; this
/// is the size the fix is checked clean at below. The search stops at
/// the first failure (the whole space is 54.9M states).
#[test]
fn fast_takeover_renewals_without_the_probe_violate() {
    assert_violates_soon("fast-renew-no-probe", &fast_takeover_renewals(false, 7, 5));
}

/// The fix: a renewal at a fast root also needs a probe within
/// `takeover_window`, and the next probe deposes it. Exhaustive at 7
/// ticks and 5 renewals (30.1M states, 9.8M unique), a size at which the
/// old rule is violated.
#[test]
#[ignore = "heavy (~51 s release): cargo test -p constellation-model --release -- --include-ignored"]
fn fast_takeover_renewals_with_the_probe_are_clean() {
    // The shared state budget, a longer clock: 132 s in a debug build
    // on a loaded host.
    assert_clean_within(
        "fast-renew-probe",
        &fast_takeover_renewals(true, 7, 5),
        &["fast_takeover"],
        (CAP.0, Duration::from_secs(900)),
    );
}

/// The same at the review's size, 8 ticks and 6 renewals: 77.0M states
/// (23.9M unique), over the shared budget (release: about 2 minutes;
/// run nightly).
#[test]
#[ignore]
fn fast_takeover_renewals_with_the_probe_are_clean_at_the_violations_size() {
    assert_clean_within(
        "fast-renew-probe-8-6",
        &fast_takeover_renewals(true, 8, 6),
        &["fast_takeover"],
        RENEW_CAP,
    );
}

/// The budget of the renewal-freshness runs over the shared one.
const RENEW_CAP: (usize, Duration) = (150_000_000, Duration::from_secs(3600));

/// The remote holder's variant: node 1 holds a grant from root 0 and
/// renews where it was last answered (`cached_owner`, the code's
/// `lease.cached_holder`), not at the register's holder: the deposed
/// root renews its peer's grant past the successor's grace.
fn fast_takeover_remote_renewals(
    renew_probe_freshness: bool,
    max_tick: u8,
    max_renews: u8,
) -> LockModel {
    LockModel {
        backup: 2,
        replicate: false,
        grace: true,
        renew_probe_freshness,
        cached_owner: true,
        lease_ttl: 30,
        lock_ttl: 3,
        max_drops: 0,
        max_tick,
        max_renews,
        ..LockModel::design(vec![vec![], vec![Lock(X), Io], vec![Lock(X)]])
    }
}

#[test]
fn fast_takeover_remote_renewals_without_the_probe_violate() {
    assert_violates_soon(
        "fast-remote-renew-no-probe",
        &fast_takeover_remote_renewals(false, 7, 5),
    );
}

/// Clean at the size the old rule is violated at: 152.4M states (46.2M
/// unique), over the shared budget (release: about 4.5 minutes on a loaded
/// host; run nightly). Depth first: it holds 0.6 GB, not 8.
#[test]
#[ignore]
fn fast_takeover_remote_renewals_with_the_probe_are_clean() {
    assert_clean_dfs_within(
        "fast-remote-renew-probe",
        &fast_takeover_remote_renewals(true, 7, 5),
        &["fast_takeover"],
        (200_000_000, RENEW_CAP.1),
    );
}

/// A TTL takeover with grants that outlive the old lease.
#[test]
fn uncapped_grants_violate_across_a_ttl_takeover() {
    let m = LockModel {
        ttl_takeover: true,
        cap_by_lease: false,
        lease_ttl: 3,
        lock_ttl: 6,
        max_drops: 0,
        max_tick: 7,
        max_renews: 0,
        ..LockModel::design(contend())
    };
    assert_violates("ttl-uncapped", &m);
}

#[test]
fn capped_grants_are_clean_across_a_ttl_takeover() {
    let m = LockModel {
        ttl_takeover: true,
        lease_ttl: 3,
        lock_ttl: 6,
        max_drops: 0,
        max_tick: 7,
        max_renews: 0,
        ..LockModel::design(contend())
    };
    assert_clean(
        "ttl-capped",
        &m,
        &["all_ops_done", "ttl_takeover", "fenced"],
    );
}

/// The delegate (node 2) starts with an empty table and grants itself
/// while node 1 holds the root's grant.
#[test]
fn a_delegation_move_that_loses_state_violates() {
    let m = LockModel {
        delegate: 2,
        max_moves: 1,
        move_state: false,
        max_drops: 0,
        max_tick: 6,
        ..LockModel::design(contend())
    };
    assert_violates("move-no-state", &m);
}

/// The same on the way back: a recall whose answer carries no table.
#[test]
#[ignore = "heavy (~47 s release): cargo test -p constellation-model --release -- --include-ignored"]
fn a_recall_that_loses_state_violates() {
    let m = LockModel {
        delegate: 1,
        max_moves: 2,
        move_state: false,
        max_drops: 0,
        max_tick: 5,
        ..LockModel::design(vec![vec![], vec![], vec![Lock(X), Io, Unlock, Lock(X), Io]])
    };
    // Node 2 locks at the root, the root delegates to 1 (state moves or
    // not), then recalls; a recall that drops the table lets the root
    // grant a second time while node 2's first grant is still honoured.
    let m = LockModel {
        scripts: vec![
            vec![],
            vec![Lock(X), Io],
            vec![Lock(X), Io, Unlock, Lock(X), Io],
        ],
        ..m
    };
    assert_violates("recall-no-state", &m);
}

#[test]
#[ignore = "heavy (~58 s release): cargo test -p constellation-model --release -- --include-ignored"]
fn delegation_moves_with_state_are_clean() {
    let m = LockModel {
        delegate: 2,
        max_moves: 2,
        max_drops: 0,
        max_tick: 5,
        ..LockModel::design(contend())
    };
    assert_clean("move-state", &m, &["all_ops_done", "moved"]);
}

/// The handoff rides the delegate's first renewal reply, and the
/// generation's recall overtakes it: the delegate answers the recall
/// with nothing and drops the late handoff (it no longer serves the
/// generation). A root that forgets what it handed grants over node 1's
/// live grant at once (sim seed 196252's first form).
#[test]
fn a_handoff_overtaken_by_its_recall_violates_without_reinstatement() {
    let m = LockModel {
        delegate: 2,
        max_moves: 2,
        reinstate_handed: false,
        resend_handoff: false,
        max_deleg_renews: 0,
        max_drops: 0,
        max_tick: 2,
        max_renews: 0,
        ..LockModel::design(vec![vec![], vec![Lock(X), Io], vec![Lock(X), Io]])
    };
    assert_violates("handoff-overtaken", &m);
}

/// The design before this fix: that generation ends with a grace on the
/// subtree at the root, so the root grants nothing there — but it
/// delegates the subtree again, with an empty table, and the new
/// delegate grants over the live grant (the sim's `locks-delegated`
/// seeds 196102, 96425 and 96805).
#[test]
fn a_root_grace_that_stays_behind_violates_on_redelegation() {
    let m = LockModel {
        delegate: 2,
        max_moves: 3,
        reinstate_handed: false,
        resend_handoff: false,
        handoff_grace: true,
        // The design before this fix (a grace carried by the delegation
        // would cover this path too, less precisely than reinstatement).
        grace_follows_delegation: false,
        max_deleg_renews: 0,
        max_drops: 0,
        max_tick: 2,
        max_renews: 0,
        ..LockModel::design(vec![vec![], vec![Lock(X), Io], vec![Lock(X), Io]])
    };
    assert_violates("handoff-grace-stays", &m);
}

/// The handoff's reply is lost; the delegate renews again and serves
/// from that reply, which carries nothing: it grants over node 1's live
/// grant. Reinstating at the generation's end does not help (the
/// generation goes on); the root re-sends what it handed.
#[test]
fn a_lost_handoff_violates_without_the_resend() {
    let m = LockModel {
        delegate: 2,
        max_moves: 1,
        reinstate_handed: true,
        resend_handoff: false,
        max_deleg_renews: 1,
        max_drops: 1,
        max_tick: 2,
        max_renews: 0,
        ..LockModel::design(vec![vec![], vec![Lock(X), Io], vec![Lock(X), Io]])
    };
    assert_violates("handoff-lost", &m);
}

/// The design: handoffs overtaken by their recall, the subtree delegated
/// again, contention.
#[test]
fn overtaken_handoffs_and_redelegation_are_clean() {
    let m = LockModel {
        delegate: 2,
        max_moves: 3,
        max_deleg_renews: 0,
        max_drops: 0,
        max_tick: 4,
        ..LockModel::design(contend())
    };
    assert_clean(
        "handoff-overtaken-design",
        &m,
        &["all_ops_done", "moved", "reinstated"],
    );
}

/// Reinstating a copy next to a conflicting grant: the copy's grant was
/// released at the delegate, which then granted the other node; the
/// root's table ends up with both live (the owner would re-affirm the
/// stale one without a recall: sim seed 196004 against a first version
/// of the fix).
#[test]
fn reinstating_next_to_a_conflicting_grant_breaks_the_table() {
    let m = LockModel {
        delegate: 2,
        max_moves: 3,
        max_deleg_renews: 0,
        max_drops: 0,
        max_tick: 4,
        copies_check_conflicts: false,
        ..LockModel::design(contend())
    };
    let checker = run_dfs("copies-over-conflicts", &m);
    assert!(
        checker.discovery("table_consistent").is_some(),
        "expected a table with conflicting live grants"
    );
}

/// The design: a handoff lost, re-sent with the next renewal.
#[test]
#[ignore = "heavy (~22 s release): cargo test -p constellation-model --release -- --include-ignored"]
fn lost_handoffs_resent_are_clean() {
    let m = LockModel {
        delegate: 2,
        max_moves: 1,
        max_deleg_renews: 1,
        max_drops: 1,
        max_tick: 4,
        ..LockModel::design(contend())
    };
    assert_clean(
        "handoff-lost-design",
        &m,
        &["all_ops_done", "moved", "resent"],
    );
}

/// A released takeover (the root shuts down gracefully with node 1's
/// grant live), then the new root delegates the subtree inside its
/// grace. Left at the root, the grace does not bind the delegate, which
/// grants over node 1's grant.
#[test]
fn a_delegation_inside_a_released_takeovers_grace_violates_if_the_grace_stays() {
    let m = LockModel {
        delegate: 2,
        max_moves: 1,
        released_takeover: true,
        grace_follows_delegation: false,
        max_epoch: 1,
        max_deleg_renews: 0,
        max_drops: 0,
        max_tick: 2,
        max_renews: 0,
        ..LockModel::design(vec![vec![], vec![Lock(X), Io], vec![Lock(X), Io]])
    };
    assert_violates("released-grace-stays", &m);
}

/// The design: the grace rides the delegation's first renewal; reclaims
/// go to the delegate.
#[test]
#[ignore = "heavy (~45 s release): cargo test -p constellation-model --release -- --include-ignored"]
fn a_released_takeovers_grace_follows_the_delegation() {
    let m = LockModel {
        delegate: 2,
        max_moves: 1,
        released_takeover: true,
        max_epoch: 1,
        max_deleg_renews: 1,
        max_drops: 0,
        max_tick: 4,
        ..LockModel::design(contend())
    };
    assert_clean(
        "released-grace-follows",
        &m,
        &[
            "all_ops_done",
            "released_takeover",
            "grace_inherited",
            "moved",
        ],
    );
}

/// A delegate outwaited by the root: the grants moved to it at the
/// delegation carry the root's windows; without a grace the root grants
/// again while those are live.
#[test]
fn an_outwaited_delegate_without_grace_violates() {
    let m = LockModel {
        delegate: 2,
        max_moves: 1,
        recall_by_ttl: true,
        grace: false,
        reinstate_handed: false,
        deleg_ttl: 2,
        lock_ttl: 5,
        max_drops: 0,
        max_tick: 7,
        max_renews: 0,
        ..LockModel::design(vec![vec![Lock(X), Io], vec![Lock(X), Io, Unlock], vec![]])
    };
    assert_violates("deleg-ttl-no-grace", &m);
}

/// The same with the root's copies of the handoff reinstated when the
/// generation ends: clean without the grace — the copies are exactly
/// the grants the grace protected (the code keeps the grace anyway).
#[test]
fn an_outwaited_delegate_with_reinstatement_needs_no_grace() {
    let m = LockModel {
        delegate: 2,
        max_moves: 1,
        recall_by_ttl: true,
        grace: false,
        deleg_ttl: 2,
        lock_ttl: 5,
        max_drops: 0,
        max_tick: 7,
        max_renews: 0,
        ..LockModel::design(vec![vec![Lock(X), Io], vec![Lock(X), Io, Unlock], vec![]])
    };
    assert_clean(
        "deleg-ttl-reinstated",
        &m,
        &["all_ops_done", "recall_by_ttl", "moved", "reinstated"],
    );
}

#[test]
fn a_capped_delegate_outwaited_is_clean() {
    let m = LockModel {
        delegate: 2,
        max_moves: 1,
        recall_by_ttl: true,
        deleg_ttl: 2,
        lock_ttl: 5,
        max_drops: 0,
        max_tick: 7,
        max_renews: 0,
        ..LockModel::design(vec![vec![Lock(X), Io], vec![Lock(X), Io, Unlock], vec![]])
    };
    assert_clean(
        "deleg-ttl-capped",
        &m,
        &["all_ops_done", "recall_by_ttl", "moved"],
    );
}

// ---- a moved grant's window carried as a duration ----

/// Node 1 and the delegate (node 2) contend for `X` across delegation
/// moves. A grant goes unused when its reply is lost, or when a move
/// clears the parked request it answers and the node asks again (the
/// reply then answers a stale request).
fn carrying(
    stamp: MoveStamp,
    max_tick: u8,
    max_moves: u8,
    max_drops: u8,
    max_renews: u8,
    max_deleg_renews: u8,
) -> LockModel {
    LockModel {
        delegate: 2,
        max_moves,
        max_deleg_renews,
        max_drops,
        max_renews,
        max_tick,
        move_stamp: stamp,
        ..LockModel::design(contend())
    }
}

/// Delegated, recalled and delegated again (the sim's seed 15: a grant
/// carried delegate → root → delegate): unused and used grants and recalls
/// in flight at a move, records carried twice and outwaited.
fn across_three_moves(stamp: MoveStamp) -> LockModel {
    carrying(stamp, 5, 3, 0, 0, 0)
}

const ACROSS_THREE_MOVES: &[&str] = &[
    "all_ops_done",
    "moved",
    "reinstated",
    "carried",
    "carried_unused",
    "carried_used",
    "carried_recalling",
    "carried_outwaited",
    "carried_twice",
];

/// Delegated and recalled, with a renewal: renewals (and their answers)
/// in flight at a move.
fn with_a_renewal(stamp: MoveStamp) -> LockModel {
    carrying(stamp, 5, 2, 0, 1, 0)
}

const WITH_A_RENEWAL: &[&str] = &[
    "all_ops_done",
    "carried",
    "carried_unused",
    "carried_used",
    "carried_renewing",
    "carried_outwaited",
];

/// One delegation whose handoff may be lost: the copies re-sent with the
/// next renewal carry what is left at that send.
fn with_a_lost_handoff(stamp: MoveStamp) -> LockModel {
    carrying(stamp, 4, 1, 1, 0, 1)
}

const WITH_A_LOST_HANDOFF: &[&str] = &[
    "all_ops_done",
    "resent",
    "carried",
    "carried_unused",
    "carried_used",
    "carried_outwaited",
];

/// The rule: a grant never renewed carries what is left of its record,
/// plus the margin at the receipt.
#[test]
#[ignore = "heavy (~20 s release): cargo test -p constellation-model --release -- --include-ignored"]
fn carrying_unproven_grants_across_three_moves_is_clean() {
    assert_clean(
        "carry-unproven-3-moves",
        &across_three_moves(MoveStamp::CarryUnproven),
        ACROSS_THREE_MOVES,
    );
}

#[test]
#[ignore = "heavy (~30 s release): cargo test -p constellation-model --release -- --include-ignored"]
fn carrying_unproven_grants_with_a_renewal_is_clean() {
    assert_clean(
        "carry-unproven-renewal",
        &with_a_renewal(MoveStamp::CarryUnproven),
        WITH_A_RENEWAL,
    );
}

#[test]
fn carrying_unproven_grants_with_a_lost_handoff_is_clean() {
    assert_clean(
        "carry-unproven-lost-handoff",
        &with_a_lost_handoff(MoveStamp::CarryUnproven),
        WITH_A_LOST_HANDOFF,
    );
}

/// Renewed grants carried too ("carry every grant"): clean as well. The
/// moves give a grant up as they measure it (the root at the delegation,
/// the delegate at the recall), so a renewal the sender answered is in the
/// record it measures, and one that reaches it later is refused: whether
/// the grant was used is not what makes the carry safe.
#[test]
#[ignore = "heavy (~20 s release): cargo test -p constellation-model --release -- --include-ignored"]
fn carrying_all_grants_across_three_moves_is_clean() {
    assert_clean(
        "carry-all-3-moves",
        &across_three_moves(MoveStamp::CarryAll),
        ACROSS_THREE_MOVES,
    );
}

#[test]
#[ignore = "heavy (~35 s release): cargo test -p constellation-model --release -- --include-ignored"]
fn carrying_all_grants_with_a_renewal_is_clean() {
    assert_clean(
        "carry-all-renewal",
        &with_a_renewal(MoveStamp::CarryAll),
        WITH_A_RENEWAL,
    );
}

#[test]
fn carrying_all_grants_with_a_lost_handoff_is_clean() {
    assert_clean(
        "carry-all-lost-handoff",
        &with_a_lost_handoff(MoveStamp::CarryAll),
        WITH_A_LOST_HANDOFF,
    );
}

/// Clocks within `D = 1` that may step three times; margins of 2, the
/// least a grant made in place needs (`M_n + M_s ≥ 4D`: two clocks, a
/// step on each). One move (the handoff), so three clocks measure a
/// carried window: the holder's, the sender's (from the request's arrival
/// to the send) and the receiver's (from the receipt to the expiry). Each
/// is off by up to `2D`, which the margin at the receipt pays for. Two
/// ticks are enough for the counterexample without the margin and keep
/// the clean runs exhaustive (27.6M states, 8.8M unique).
fn carrying_under_drift(stamp: MoveStamp, max_tick: u8) -> LockModel {
    LockModel {
        delegate: 2,
        max_moves: 1,
        max_deleg_renews: 0,
        max_drops: 0,
        max_renews: 0,
        seq_margin: 2,
        node_margin: 2,
        lease_margin: 3,
        lease_ttl: 30,
        lock_ttl: 4,
        deleg_ttl: 8,
        max_offset: 1,
        init_offsets: Some(vec![-1, 1, -1]),
        max_jumps: 3,
        max_tick,
        move_stamp: stamp,
        ..LockModel::design(contend())
    }
}

#[test]
#[ignore = "heavy (~21 s release): cargo test -p constellation-model --release -- --include-ignored"]
fn restamping_is_clean_under_drift() {
    assert_clean(
        "carry-drift-restamp",
        &carrying_under_drift(MoveStamp::Restamp, 2),
        &["all_ops_done", "moved"],
    );
}

#[test]
#[ignore = "heavy (~38 s release): cargo test -p constellation-model --release -- --include-ignored"]
fn carrying_unproven_grants_is_clean_under_drift() {
    assert_clean(
        "carry-drift-unproven",
        &carrying_under_drift(MoveStamp::CarryUnproven, 2),
        &[
            "all_ops_done",
            "moved",
            "carried",
            "carried_unused",
            "carried_used",
            "carried_recalling",
        ],
    );
}

/// Without the margin at the receipt: the sender's clock steps forward
/// between the request's arrival and the send (less is left), the
/// receiver's while it counts that down, and the holder's back while it
/// honours the grant. The record ends inside the holder's window.
#[test]
fn carrying_without_the_margin_violates_under_drift() {
    assert_violates_soon(
        "carry-drift-no-margin",
        &carrying_under_drift(MoveStamp::CarryNoMargin, 2),
    );
}

/// The counterexample above as a trace, under both stamps: node 1 is
/// granted at the root (holder honours to 3 on its clock, the root's
/// record ends at 5 on the root's), the root's clock steps forward and it
/// delegates at once (4 left), the delegate (clock −1) records 3 without
/// the margin and its clock steps forward, node 1's steps back. At t = 2
/// the delegate's record has ended while node 1 still honours its grant.
fn carried_across_three_steps(m: &LockModel) -> State {
    let mut s = m.init_states().remove(0);
    s = step(m, &s, Action::Start(1));
    s = deliver(m, &s, |x| matches!(x, Msg::LockReq { .. }));
    s = deliver(m, &s, |x| matches!(x, Msg::LockReply { .. }));
    assert_eq!(s.nodes[1].cache.map(|c| c.until), Some(3));
    assert_eq!(s.nodes[0].table.first().map(|g| g.until), Some(5));
    s = step(m, &s, Action::Jump(0, 1));
    s = step(m, &s, Action::Delegate(2));
    s = deliver(m, &s, |x| matches!(x, Msg::Handoff { .. }));
    s = step(m, &s, Action::Jump(2, 1));
    s = step(m, &s, Action::Jump(1, -1));
    s = step(m, &s, Action::Tick);
    s = step(m, &s, Action::Tick);
    s = step(m, &s, Action::Start(2));
    deliver(m, &s, |x| matches!(x, Msg::LockReq { .. }))
}

#[test]
fn a_record_carried_without_the_margin_ends_inside_the_holders_window() {
    let m = carrying_under_drift(MoveStamp::CarryNoMargin, 2);
    let mut s = carried_across_three_steps(&m);
    assert_eq!(
        s.issued.len(),
        2,
        "the delegate granted itself over the carried record"
    );
    s = step(&m, &s, Action::Start(1));
    println!("no margin: mutual exclusion violated: {:?}", s.violation);
    assert!(
        s.violation.is_some(),
        "node 1 wrote under a superseded grant"
    );
}

#[test]
fn a_record_carried_with_the_margin_outlasts_the_holders_window() {
    let m = carrying_under_drift(MoveStamp::CarryUnproven, 2);
    let s = carried_across_three_steps(&m);
    assert_eq!(s.nodes[2].table.iter().map(|g| g.until).max(), Some(5));
    assert_eq!(
        s.issued.len(),
        1,
        "the delegate granted itself inside the carried record"
    );
}

/// Clocks `3` apart and steady (no step), margins of 2: any duration is
/// exact, so the rule is clean; the sender's `until` kept as is ends the
/// record `6` early on a receiver that far ahead.
fn offset_clocks(stamp: MoveStamp) -> LockModel {
    LockModel {
        max_jumps: 0,
        max_offset: 3,
        init_offsets: Some(vec![-3, 0, 3]),
        ..carrying_under_drift(stamp, 9)
    }
}

#[test]
fn keeping_the_senders_until_violates_under_offsets() {
    assert_violates_soon(
        "carry-keep-absolute",
        &offset_clocks(MoveStamp::KeepAbsolute),
    );
}

#[test]
fn carrying_unproven_grants_is_clean_under_offsets() {
    assert_clean(
        "carry-offsets-unproven",
        &offset_clocks(MoveStamp::CarryUnproven),
        &["all_ops_done", "moved", "carried"],
    );
}

// ---- the design ----

/// Contention on a live owner: recall answered by a release, or
/// outwaited after a lost message; the app is fenced when it lapses.
#[test]
fn contention_is_clean() {
    let m = LockModel::design(contend());
    assert_clean(
        "contend",
        &m,
        &[
            "all_ops_done",
            "recall_released",
            "recall_expired",
            "fenced",
        ],
    );
}

/// A node re-locks under its cached grant without a message, and a
/// shared pair coexists.
#[test]
fn cached_relock_and_shared_pairs_are_clean() {
    let m = LockModel {
        max_drops: 0,
        max_tick: 4,
        ..LockModel::design(vec![
            vec![],
            vec![Lock(X), Io, Unlock, Lock(S), Io],
            vec![Lock(S), Io, Unlock, Lock(X), Io],
        ])
    };
    assert_clean("relock", &m, &["all_ops_done", "local_relock"]);
}

/// The owner is itself a lock user.
#[test]
fn the_owner_as_a_lock_user_is_clean() {
    let m = LockModel {
        max_tick: 6,
        ..LockModel::design(vec![vec![Lock(X), Io, Unlock], vec![Lock(X), Io], vec![]])
    };
    assert_clean("owner-user", &m, &["all_ops_done"]);
}

/// Larger: three contenders, a fast takeover, drift and steps. Bounded
/// by the state cap.
#[test]
#[ignore]
fn deep_fast_takeover_under_drift() {
    let m = LockModel {
        backup: 2,
        replicate: true,
        grace: true,
        max_offset: 1,
        init_offsets: Some(vec![-1, 1, 0]),
        max_jumps: 2,
        seq_margin: 3,
        node_margin: 3,
        lease_margin: 3,
        lease_ttl: 30,
        lock_ttl: 5,
        max_drops: 1,
        max_tick: 12,
        max_renews: 2,
        ..LockModel::design(vec![
            vec![Lock(S), Io, Unlock],
            vec![Lock(X), Io, Unlock, Lock(X), Io],
            vec![Lock(X), Io, Unlock],
        ])
    };
    let checker = run("deep", &m);
    assert!(checker.discovery("mutual_exclusion").is_none());
}

// ---- plan 43 C7-F F-c: a lapsed grant is asked for back ----

/// Node 1 locks and does I/O twice (its grant can lapse between them);
/// node 2 contends at the same owner.
fn late_scripts() -> Vec<Vec<Op>> {
    vec![vec![], vec![Lock(X), Io, Io], vec![Lock(X), Io]]
}

/// The clean base: a lapse at a live owner, no failover.
fn late_lone(scripts: Vec<Vec<Op>>) -> LockModel {
    LockModel {
        late_reclaim: true,
        lease_ttl: 8,
        lock_ttl: 3,
        max_drops: 1,
        max_tick: 8,
        ..LockModel::design(scripts)
    }
}

#[test]
#[ignore = "heavy (~26 s release): cargo test -p constellation-model --release -- --include-ignored"]
fn late_reclaim_at_a_live_owner_is_clean() {
    assert_clean_dfs(
        "late-lone",
        &late_lone(late_scripts()),
        &["late_admitted", "late_io", "late_refused"],
    );
}

/// Node 1 locks and does I/O; node 2 (the backup) only asks for the lock:
/// what matters is whether it is *issued*.
fn late_issuers() -> Vec<Vec<Op>> {
    vec![vec![], vec![Lock(X), Io], vec![Lock(X)]]
}

/// A fast takeover of the root whose table the successor takes from the
/// old root's final mirror: the lapsed grant is admitted there.
fn late_failover(max_tick: u8, max_drops: u8) -> LockModel {
    LockModel {
        late_reclaim: true,
        backup: 2,
        replicate: true,
        grace: true,
        lease_ttl: 5,
        lock_ttl: 3,
        max_drops,
        max_tick,
        max_renews: 0,
        ..LockModel::design(late_issuers())
    }
}

#[test]
fn late_reclaim_across_a_fast_takeover_is_clean() {
    assert_clean_dfs(
        "late-failover",
        &late_failover(5, 0),
        &[
            "final_sent",
            "final_installed",
            "late_at_successor",
            "late_io",
        ],
    );
}

// The three naive variants, each found violating (the first is the
// counterexample the model recorded before F-c: "a late reclaim of a lapsed
// grant during a successor's grace": the old owner had outwaited the grant
// and granted another node, which the successor does not know).

/// (a) A late renewal of a grant the successor does not know is answered by
/// the grace's reclaim: node 1's grant lapsed and was outwaited at the old
/// root, which granted node 2 (the backup) before the takeover; the
/// successor has no table, reclaims node 1's grant, and node 1's I/O lands
/// after node 2's grant was issued.
#[test]
fn a_late_reclaim_of_an_unknown_grant_in_a_grace_violates() {
    let m = LockModel {
        late_reclaim: true,
        late_admit_unknown: true,
        backup: 2,
        replicate: false,
        grace: true,
        lease_ttl: 6,
        lock_ttl: 3,
        max_drops: 0,
        max_tick: 6,
        max_renews: 0,
        ..LockModel::design(vec![vec![], vec![Lock(X), Io], vec![Lock(X)]])
    };
    assert_violates_soon("late-unknown-in-grace", &m);
}

/// The same under the design: the unknown grant is refused (`Lost`), clean.
#[test]
fn a_late_renewal_of_an_unknown_grant_is_refused_even_in_a_grace() {
    let m = LockModel {
        late_admit_unknown: false,
        ..LockModel {
            late_reclaim: true,
            backup: 2,
            replicate: false,
            grace: true,
            lease_ttl: 5,
            lock_ttl: 3,
            max_drops: 0,
            max_tick: 5,
            max_renews: 0,
            ..LockModel::design(vec![vec![], vec![Lock(X), Io], vec![Lock(X)]])
        }
    };
    assert_clean_dfs("late-unknown-refused", &m, &["late_refused"]);
}

/// (b) The successor trusts a mirror that is not the old root's final one.
/// As a trace (the checker's search for it exceeds the budget): the backup
/// (node 2) holds the mirror that shows node 1's settled grant; the old
/// root (node 0) outwaits that grant and grants node 2, its later mirrors
/// still in flight when node 2 takes the lease over. Returns the state after
/// node 1's late renewal was answered.
fn late_after_a_stale_mirror(naive: bool) -> (LockModel, State) {
    let m = LockModel {
        late_reclaim: true,
        late_admit_nonfinal: naive,
        backup: 2,
        replicate: true,
        grace: true,
        lease_ttl: 6,
        lock_ttl: 3,
        max_drops: 0,
        max_tick: 6,
        max_renews: 0,
        ..LockModel::design(vec![vec![], vec![Lock(X), Io], vec![Lock(X)]])
    };
    let mut s = m.init_states().remove(0);
    s = step(&m, &s, Action::Start(1));
    s = deliver(&m, &s, |x| matches!(x, Msg::LockReq { .. }));
    s = deliver(&m, &s, |x| matches!(x, Msg::LockReply { .. }));
    // The first mirror (node 1's grant), the only one that arrives.
    s = deliver(&m, &s, |x| matches!(x, Msg::Mirror { ver: 1, .. }));
    for _ in 0..4 {
        s = step(&m, &s, Action::Tick);
    }
    // Node 1's window ended at 2; the owner's record, at 4, is outwaited.
    s = step(&m, &s, Action::Expire(0));
    s = step(&m, &s, Action::Probe(0));
    s = step(&m, &s, Action::Start(2));
    s = deliver(&m, &s, |x| matches!(x, Msg::LockReq { .. }));
    s = deliver(&m, &s, |x| matches!(x, Msg::LockReply { .. }));
    assert_eq!(s.issued.len(), 2, "node 2 was granted");
    s = step(&m, &s, Action::Takeover(2));
    s = step(&m, &s, Action::LateRenew(1));
    s = deliver(&m, &s, |x| matches!(x, Msg::Renew { .. }));
    s = deliver(&m, &s, |x| matches!(x, Msg::RenewAck { .. }));
    (m, s)
}

#[test]
fn trusting_a_non_final_mirror_violates() {
    let (m, mut s) = late_after_a_stale_mirror(true);
    assert!(s.nodes[1].cache.is_some(), "the late renewal was admitted");
    s = step(&m, &s, Action::Start(1));
    println!(
        "non-final mirror: mutual exclusion violated: {:?}",
        s.violation
    );
    assert!(s.violation.is_some(), "node 1 acted after node 2's grant");
}

/// The design: the stale mirror's record is unsettled at the successor, so
/// the late renewal is refused and node 1 never acts.
#[test]
fn a_late_renewal_after_a_non_final_mirror_is_refused() {
    let (m, s) = late_after_a_stale_mirror(false);
    assert!(s.nodes[1].cache.is_none(), "refused: Lost");
    let mut enabled = Vec::new();
    m.actions(&s, &mut enabled);
    assert!(
        !enabled.contains(&Action::Start(1)),
        "node 1 has no grant to do I/O under"
    );
    assert!(s.violation.is_none());
}

/// (c) The lapsed memory is not superseded by a conflicting grant: node 1's
/// lapsed grant is remembered, node 2 is granted over it, and node 1's late
/// renewal is admitted beside node 2's live grant.
#[test]
#[ignore = "heavy (~24 s release): cargo test -p constellation-model --release -- --include-ignored"]
fn a_lapsed_memory_not_superseded_by_a_conflicting_grant_violates() {
    let m = LockModel {
        late_lapsed_unsuperseded: true,
        ..late_lone(vec![vec![], vec![Lock(X), Io], vec![Lock(X)]])
    };
    assert_violates("late-unsuperseded", &m);
}

/// The late action composes with the rest of the design: a lost message
/// between the old root and its backup (the successor falls back to the
/// unsettled mirror), a TTL takeover (nothing carries over), and the
/// delegation moves (which hand settled records over in one piece).
/// 195M states (49M unique), about 2 minutes in release: run nightly.
#[test]
#[ignore]
fn late_reclaim_with_a_lost_mirror_is_clean() {
    assert_clean_dfs_within(
        "late-failover-drop",
        &late_failover(5, 1),
        &["late_refused"],
        (200_000_000, Duration::from_secs(3600)),
    );
}

#[test]
fn late_reclaim_across_a_ttl_takeover_is_clean() {
    let m = LockModel {
        late_reclaim: true,
        ttl_takeover: true,
        lease_ttl: 3,
        lock_ttl: 6,
        max_drops: 0,
        max_tick: 7,
        max_renews: 0,
        ..LockModel::design(contend())
    };
    assert_clean_dfs("late-ttl-takeover", &m, &["ttl_takeover"]);
}

#[test]
fn late_reclaim_across_delegation_moves_is_clean() {
    let m = LockModel {
        late_reclaim: true,
        delegate: 2,
        max_moves: 1,
        max_drops: 0,
        max_tick: 5,
        max_renews: 0,
        ..LockModel::design(late_issuers())
    };
    assert_clean_dfs("late-moves", &m, &["moved"]);
}

/// Plan 43 C7a × C7-F F-c (review): the late reclaim across a fast takeover
/// on the split clocks, the old root's oscillator slow by a quarter within
/// the budget (its honour reading of its lease, the final mirror's moment,
/// and its table's wait reading drift apart; the key the successor compares
/// is the lease's wait-clock end, `Reg::expires_w`): clean, and the final
/// mirror is still sent, installed and the late I/O witnessed.
#[test]
fn late_reclaim_across_a_fast_takeover_is_clean_on_rated_split_clocks() {
    let m = LockModel {
        rate_period: 4,
        max_rate: 1,
        init_rates: Some(vec![-1, 0, 0]),
        rate_budget: 1,
        clock_split: true,
        ..late_failover(5, 0)
    };
    assert_clean_dfs(
        "late-failover-rated",
        &m,
        &["final_sent", "final_installed", "late_io"],
    );
}

/// The same with the locker stepped back once on the split clocks (its
/// honour reading ignores it): clean.
#[test]
fn late_reclaim_at_a_live_owner_is_clean_with_a_locker_step_on_split_clocks() {
    let m = LockModel {
        clock_split: true,
        max_offset: 1,
        max_jumps: 1,
        step_node: Some(1),
        step_dir: -1,
        max_drops: 0,
        ..late_lone(late_scripts())
    };
    assert_clean_dfs("late-lone-step", &m, &["late_admitted", "late_io"]);
}

/// The base without any of them, the same scripts: clean, and the late
/// renewal is witnessed admitted (the saw-bits: non-vacuity).
#[test]
fn the_lapsed_memory_is_superseded_by_a_conflicting_grant() {
    assert_clean_dfs(
        "late-superseded",
        &late_lone(vec![vec![], vec![Lock(X), Io], vec![Lock(X)]]),
        &[
            "late_admitted",
            "late_from_lapsed",
            "late_io",
            "late_refused",
        ],
    );
}

// ---- plan 43 C7-F F-a0: the lease's mark ----
//
// A successor arms its grace (a fast takeover) or waits out the grants of
// the tenure it takes over (a released lease) only if the lease it replaced
// is marked: `Lease::granted_delegations`. A tenure marks when it grants,
// when a release leaves something behind, and — the inherited marks — when
// it takes over a tenure it waits out the grants of, or re-claims its own
// released lease over grants it let go. Each pair is a counterexample of a
// design without one of them, and the exhaustive clean run with it.

/// Node 2 holds `X` under root 0 (node 0 never locks); node 1 asks for it
/// later. Root 0's backup is 1, root 1's is 2: the chain of a double seal.
fn double_seal(inherit_mark: bool) -> LockModel {
    LockModel {
        backup_of: vec![1, 2, NONE],
        inherit_mark,
        max_epoch: 2,
        max_drops: 0,
        max_renews: 0,
        max_tick: 3,
        ..LockModel::design(vec![vec![], vec![Lock(X), Io], vec![Lock(X), Io]])
    }
}

/// The second seal inside the first's grace: root 0 granted, its backup 1
/// took over (the mirror may lack the grant, the grace covers it) and
/// granted nothing yet, so its lease says nothing; its own backup 2 seals
/// it, and, finding no mark, arms no grace: node 2 grants node 1 the lock
/// while node 2 honours the grant root 0 made it.
#[test]
fn a_tenure_sealed_inside_its_grace_leaves_no_grace_without_the_inherited_mark() {
    assert_violates("double-seal-unmarked", &double_seal(false));
}

#[test]
fn a_tenure_that_inherits_a_grace_marks_its_lease_and_the_double_seal_is_clean() {
    assert_clean(
        "double-seal-marked",
        &double_seal(true),
        &["double_takeover", "fast_takeover"],
    );
}

/// The chain of releases: root 0 shuts down with node 1's grant live, node
/// 2 takes the released lease over (a grace), and node 2's own backup 1
/// seals it before it has granted. A release that marks nothing leaves its
/// taker no grace at all.
fn released_chain(release_mark_duty: bool) -> LockModel {
    LockModel {
        backup_of: vec![NONE, 2, 1],
        released_takeover: true,
        release_mark_duty,
        max_epoch: 2,
        max_drops: 0,
        max_renews: 0,
        max_tick: 3,
        ..LockModel::design(vec![vec![], vec![Lock(X), Io], vec![Lock(X), Io]])
    }
}

#[test]
fn a_release_that_never_marks_leaves_its_taker_no_grace() {
    assert_violates("released-chain-unmarked", &released_chain(false));
}

#[test]
fn a_release_that_marks_what_it_leaves_and_the_inherited_mark_are_clean_along_a_chain() {
    assert_clean(
        "released-chain-marked",
        &released_chain(true),
        &["double_takeover", "released_takeover", "fast_takeover"],
    );
}

/// Plan 43 C7-F F-a0 L3a: root 0 releases with node 1's grant live and
/// re-claims its own released lease (no takeover: it inherits no mark and
/// waits out the grants it dropped), its backup 2, listed from the
/// re-claim on, then seals it. The re-claim's lease is unmarked unless the
/// tenure marks it when it becomes sealable with a duty live: node 2 arms
/// no grace, its mirror is fresh, and it grants itself the lock over node
/// 1's grant.
fn own_reclaim(mark_at_sealable: bool) -> LockModel {
    LockModel {
        backup_of: vec![2, NONE, NONE],
        released_takeover: true,
        mark_at_sealable,
        max_epoch: 2,
        max_drops: 0,
        max_renews: 0,
        max_tick: 3,
        ..LockModel::design(vec![vec![], vec![Lock(X), Io], vec![Lock(X), Io]])
    }
}

#[test]
fn re_claiming_its_own_released_lease_unmarked_leaves_its_sealer_no_grace() {
    assert_violates("own-reclaim-unmarked", &own_reclaim(false));
}

#[test]
fn re_claiming_its_own_released_lease_marked_leaves_its_sealer_a_grace() {
    assert_clean(
        "own-reclaim-marked",
        &own_reclaim(true),
        &["double_takeover", "released_takeover", "fast_takeover"],
    );
}

/// Root 0 releases its lease with node 1's grant live and claims it again,
/// at once or after node 2 had it. Node 1 renews late.
fn release_and_claim_again(released_table: ReleasedTable) -> LockModel {
    LockModel {
        released_takeover: true,
        released_table,
        late_reclaim: true,
        lease_ttl: 7,
        lock_ttl: 3,
        max_epoch: 2,
        max_drops: 0,
        max_renews: 0,
        max_tick: 5,
        ..LockModel::design(late_issuers())
    }
}

/// The table is served again only if the claim replaced the very body the
/// node released: nobody held the lease in between.
#[test]
#[ignore = "heavy (~45 s release): cargo test -p constellation-model --release -- --include-ignored"]
fn a_table_kept_for_the_released_body_admits_a_late_renewal() {
    assert_clean_dfs(
        "released-table-kept",
        &release_and_claim_again(ReleasedTable::KeptForItsBody),
        &["released_takeover", "late_after_release", "late_refused"],
    );
}

/// Served again after another node's tenure, it admits node 1 over the grant
/// that tenure made.
#[test]
#[ignore = "heavy (~35 s release): cargo test -p constellation-model --release -- --include-ignored"]
fn a_table_kept_whatever_the_claim_replaces_violates() {
    assert_violates_bfs(
        "released-table-kept-for-any",
        &release_and_claim_again(ReleasedTable::KeptForAny),
    );
}

#[test]
fn none_is_no_node() {
    assert_eq!(NONE, u8::MAX);
}

// ---- plan 43 C7a: rate, and the honour/wait/wall split ----
//
// The models' clocks (`constellation_model::clk`): a node's oscillator gains
// or loses `rate` ticks every `rate_period` real ticks; its wait reading
// runs slow, and its honour reading fast, by the design's `rate_budget`
// (the code's rho); `clock_split` puts each check on the reading the code
// takes it on. The budget covers the staircase's rounding up to a tick, so
// the clean variants keep a margin where the violating ones have none.

/// The owner (root, node 0) records and outwaits grants on its wait clock:
/// with every oscillator within a quarter of its rate and no budget, a fast
/// owner ends its outwait of a locker it cannot reach `(8 + 1) / 1.25 = 7.2`
/// ticks after the grant, while the locker honours its grant (margin 0) for 8:
/// the next node is granted the lock under the first one's I/O. One
/// message may be lost.
fn rated_owner(budget: i16) -> LockModel {
    LockModel {
        rate_period: 4,
        max_rate: 1,
        init_rates: Some(vec![1, 0, 0]),
        rate_budget: budget,
        clock_split: true,
        seq_margin: 1,
        node_margin: 0,
        lease_margin: 3,
        lease_ttl: 30,
        lock_ttl: 8,
        max_drops: 1,
        max_tick: 11,
        max_renews: 0,
        ..LockModel::design(contend())
    }
}

#[test]
fn locks_rate_beyond_the_budget_violates() {
    assert_violates("locks-rate-no-budget", &rated_owner(0));
}

/// The same with the budget: the owner's wait reading runs slow by it.
#[test]
fn locks_rate_within_the_budget_is_clean() {
    assert_clean(
        "locks-rate-within-budget",
        &rated_owner(1),
        &["all_ops_done", "recall_expired"],
    );
}

/// An undisciplined host: its wall follows its oscillator, so nothing
/// catches a slow oscillator up. The locker (node 1) is slow by a quarter,
/// its margin 1 and the owner's 0: with no budget its honour reading
/// under-counts and it honours its grant `(8 - 1) / 0.75 = 9.3` ticks, past the
/// owner's outwait of 8, and writes under the next grant. No takeover, so no
/// compare across nodes.
fn undisciplined_locker(budget: i16) -> LockModel {
    LockModel {
        rate_period: 4,
        max_rate: 1,
        init_rates: Some(vec![0, -1, 0]),
        rate_budget: budget,
        clock_split: true,
        wall_follows_rate: true,
        seq_margin: 0,
        node_margin: 1,
        lease_margin: 3,
        lease_ttl: 30,
        lock_ttl: 8,
        max_drops: 1,
        max_tick: 11,
        max_renews: 0,
        ..LockModel::design(contend())
    }
}

#[test]
fn locks_holder_rate_on_an_undisciplined_host_beyond_the_budget_violates() {
    assert_violates("locks-undisciplined-no-budget", &undisciplined_locker(0));
}

/// With the budget the honour reading runs fast by it: it never
/// under-counts, and the window ends in time.
#[test]
fn locks_holder_rate_on_an_undisciplined_host_within_the_budget_is_clean() {
    assert_clean(
        "locks-undisciplined-within-budget",
        &undisciplined_locker(1),
        &["all_ops_done", "recall_expired"],
    );
}

/// How many ticks before the old root stops using its lease the backup's
/// grace ends, when the root (node 0, slow oscillator) beat to the backup
/// (node 2, fast) at t = 0 and renewed its lease at tick `t_r`, and the
/// backup took the lease over two ticks before the root's own window ended.
/// Positive: the cap ended the grace inside the root's window (see
/// `cto.rs`'s `floor_shortfall`). `None` if the trace does not exist.
fn grace_shortfall(m: &LockModel, t_r: u8) -> Option<i16> {
    fn enabled(m: &LockModel, s: &State, a: &Action) -> bool {
        let mut e = Vec::new();
        m.actions(s, &mut e);
        e.contains(a)
    }
    fn to_tick(m: &LockModel, mut s: State, t: u8) -> Option<State> {
        while s.t < t {
            if !enabled(m, &s, &Action::Tick) {
                return None;
            }
            s = step(m, &s, Action::Tick);
        }
        Some(s)
    }
    let mut s = m.init_states().remove(0);
    s = step(m, &s, Action::Beat(0));
    s = to_tick(m, s, t_r)?;
    if !enabled(m, &s, &Action::RenewLease(0)) {
        return None;
    }
    s = step(m, &s, Action::RenewLease(0));
    // The root stops using its lease when `RenewLease` is no longer offered.
    let mut probe = s.clone();
    while enabled(m, &probe, &Action::RenewLease(0)) {
        probe = step(m, &probe, Action::Tick);
    }
    let root_end = probe.t;
    s = to_tick(m, s, root_end.saturating_sub(2))?;
    s = step(m, &s, Action::Takeover(2));
    s.nodes[2].floor?;
    while !enabled(m, &s, &Action::FloorPassed(2)) {
        if !enabled(m, &s, &Action::Tick) {
            return None;
        }
        s = step(m, &s, Action::Tick);
    }
    Some(root_end as i16 - s.t as i16)
}

fn capped_by_beats(span: Option<i16>) -> LockModel {
    LockModel {
        backup: 2,
        replicate: false,
        grace: true,
        beat_cap: true,
        allow_renew: true,
        rate_period: 4,
        max_rate: 1,
        init_rates: Some(vec![-1, 0, 1]),
        rate_budget: 1,
        clock_split: true,
        beat_span: span,
        lease_ttl: 10,
        lock_ttl: 4,
        takeover_window: 2,
        max_drops: 0,
        max_tick: 40,
        // The trace's root beats and renews but grants nothing before the
        // takeover: it stands for a root that granted (the grace's case,
        // the model before the mark). Unmarked, the takeover arms no grace
        // and the trace has nothing to measure.
        marked_start: true,
        ..LockModel::design(two_lockers())
    }
}

/// As `cto.rs`'s pair: a beat sent before the renewal that set `X` measures an
/// interval the root's slow wait clock under-counts; with no span the cap
/// (the least lag of all the beats) ends the grace before the root's renewed
/// window ends.
#[test]
fn beat_cap_rate_before_the_renewal_violates_without_the_span() {
    let m = capped_by_beats(None);
    let worst = (2..=9u8)
        .filter_map(|t_r| grace_shortfall(&m, t_r))
        .max()
        .expect("a trace");
    println!("beat cap, no span: the grace ends up to {worst} tick(s) before the root's window");
    assert!(
        worst > 0,
        "the cap never ended the grace inside the root's window (worst {worst})"
    );
}

/// With the span the early beats are left out: the grace is the bound.
#[test]
fn beat_cap_rate_with_the_span_is_clean() {
    let m = capped_by_beats(Some(1));
    let worst = (2..=9u8)
        .filter_map(|t_r| grace_shortfall(&m, t_r))
        .max()
        .expect("a trace");
    assert!(
        worst <= 0,
        "the grace ended {worst} tick(s) inside the root's window"
    );
}

/// One step of up to 3 ticks of one node's wall clock, the design's margins
/// of 1 and no takeover (no wall compare across nodes).
fn stepped(split: bool, node: u8, dir: i8) -> LockModel {
    LockModel {
        clock_split: split,
        max_offset: 3,
        max_jumps: 1,
        step_node: Some(node),
        step_dir: dir,
        seq_margin: 1,
        node_margin: 1,
        lease_margin: 3,
        lease_ttl: 30,
        lock_ttl: 4,
        max_drops: 1,
        max_tick: 9,
        max_renews: 0,
        ..LockModel::design(contend())
    }
}

/// The locker (node 1) stepped back: on the wall clock it honours its grant 3
/// ticks past the owner's outwait and writes under the next grant (the model
/// of `locks-locker-step-back`).
#[test]
fn a_locker_stepped_back_on_the_wall_clock_violates() {
    assert_violates("locker-step-back-wall", &stepped(false, 1, -1));
}

/// On its honour clock a backward step moves nothing: clean.
#[test]
fn a_locker_stepped_back_on_the_split_clocks_is_clean() {
    assert_clean(
        "locker-step-back-split",
        &stepped(true, 1, -1),
        &["all_ops_done", "recall_expired"],
    );
}

/// The root (node 0) stepped forward: on the wall clock it ends its outwait of
/// a grant 3 ticks early and grants the next node under the locker's I/O
/// (the model of `locks-root-step-forward`).
#[test]
fn a_root_stepped_forward_on_the_wall_clock_violates() {
    assert_violates("root-step-forward-wall", &stepped(false, 0, 1));
}

/// On its wait clock no step moves anything: clean.
#[test]
fn a_root_stepped_forward_on_the_split_clocks_is_clean() {
    assert_clean(
        "root-step-forward-split",
        &stepped(true, 0, 1),
        &["all_ops_done", "recall_expired"],
    );
}

// ---- plan 43 C7b: the claim rule by observation ----

/// A TTL takeover judged by a claimant 3 ticks ahead of the old root (a
/// whole lease): it reads the live lease as expired and becomes the root
/// while the old root's grants are honoured (a grant over a held lock).
fn ttl_claim(rule: constellation_model::clk::ClaimRule, offsets: Vec<i16>) -> LockModel {
    LockModel {
        ttl_takeover: true,
        claim_rule: rule,
        clock_split: true,
        init_offsets: Some(offsets),
        lease_ttl: 3,
        lock_ttl: 6,
        max_drops: 0,
        max_tick: 7,
        max_renews: 0,
        ..LockModel::design(contend())
    }
}

// ------------------------------------------- plan 41 L2: the renewal lane

/// A lane whose root core is stuck: the lane renews the root's own grant
/// from the certificate its core published, while node 2 (the backup) takes
/// the lease over before it expires. The design's lane stops when the
/// tenure's freshness (a probe within `takeover_window`) ends; with
/// `lane_ignores_freshness` it renews through the successor's grace.
fn lane_fast_takeover(ignores_freshness: bool, max_tick: u8, max_renews: u8) -> LockModel {
    LockModel {
        backup: 1,
        replicate: false,
        grace: true,
        lease_ttl: 30,
        lock_ttl: 3,
        max_drops: 0,
        max_tick,
        max_renews,
        // (The lane renews with the core running too: no stall is needed
        // for the counterexample, and one would multiply the space; the cap
        // configuration below has them.)
        max_stalls: 0,
        lane: true,
        lane_ignores_freshness: ignores_freshness,
        ..LockModel::design(vec![vec![Lock(X), Io], vec![Lock(X)]])
    }
}

#[test]
fn a_claimant_ahead_beyond_the_margin_violates() {
    assert_violates(
        "ttl-claimant-ahead-wall",
        &ttl_claim(constellation_model::clk::ClaimRule::Wall, vec![0, 3, 3]),
    );
}

/// The observation rule with the same offsets (and the holder behind, a
/// node far ahead and one far behind): clean, the takeover witnessed.
#[test]
#[ignore = "heavy (~47 s release): cargo test -p constellation-model --release -- --include-ignored"]
fn the_observed_claim_is_clean_with_offsets_up_to_a_ttl() {
    for (label, offsets) in [
        ("ahead", vec![0, 3, 3]),
        ("behind", vec![-3, 0, 0]),
        ("spread", vec![0, 5, -5]),
    ] {
        assert_clean(
            &format!("ttl-claimant-observed-{label}"),
            &ttl_claim(constellation_model::clk::ClaimRule::Observed, offsets),
            &["all_ops_done", "ttl_takeover"],
        );
    }
}

/// The same with oscillators within the rate budget.
#[test]
fn the_observed_claim_is_clean_with_offsets_and_rates_within_the_budget() {
    let m = LockModel {
        rate_period: 4,
        max_rate: 1,
        init_rates: Some(vec![1, -1, 0]),
        rate_budget: 1,
        lease_ttl: 4,
        max_tick: 9,
        ..ttl_claim(
            constellation_model::clk::ClaimRule::Observed,
            vec![0, 4, -4],
        )
    };
    assert_clean("ttl-claimant-observed-rates", &m, &["ttl_takeover"]);
}

#[test]
fn a_lane_ignoring_freshness_renews_through_a_fast_takeovers_grace() {
    assert_violates_bfs("lane-ignores-freshness", &lane_fast_takeover(true, 6, 5));
}

#[test]
#[ignore = "heavy (~36 s release): cargo test -p constellation-model --release -- --include-ignored"]
fn design_a_lane_on_a_fast_tenure_is_clean() {
    assert_clean(
        "lane-fast",
        &lane_fast_takeover(false, 6, 5),
        &["fast_takeover"],
    );
}

/// The lane past the lease's usable end: a TTL takeover (an empty table, no
/// grace) grants at once, and the stuck root's lane extended its own grant
/// beyond the lease.
fn lane_ttl_takeover(ignores_cap: bool) -> LockModel {
    LockModel {
        ttl_takeover: true,
        lease_ttl: 5,
        lock_ttl: 3,
        max_drops: 0,
        max_tick: 6,
        max_renews: 4,
        max_stalls: 1,
        lane: true,
        lane_ignores_cap: ignores_cap,
        ..LockModel::design(vec![vec![Lock(X), Io], vec![Lock(X)], vec![]])
    }
}

#[test]
fn a_lane_ignoring_the_cap_renews_past_the_lease_across_a_ttl_takeover() {
    assert_violates_soon("lane-ignores-cap", &lane_ttl_takeover(true));
}

#[test]
fn design_a_lane_under_the_cap_is_clean_across_a_ttl_takeover() {
    assert_clean(
        "lane-cap",
        &lane_ttl_takeover(false),
        &["lane_renewed_while_stalled", "ttl_takeover"],
    );
}

/// A released takeover (a graceful shutdown with grants live): the old
/// root's lane after its release. The model's `Release` is atomic and drops
/// the owner's table, so a lane that merely kept its certificate has no
/// record to extend (the code's gap between deciding a release and the CAS
/// landing is the certificate's, revoked by the step that decides it); with
/// the records revived as well (`lane_extends_expired_records`) the kept
/// certificate renews the old grant through the successor's grace.
fn lane_released_takeover(keeps_cert: bool, revives: bool) -> LockModel {
    LockModel {
        released_takeover: true,
        lease_ttl: 30,
        lock_ttl: 3,
        max_drops: 0,
        max_tick: 6,
        max_renews: 5,
        max_stalls: 0,
        lane: true,
        lane_keeps_cert_after_release: keeps_cert,
        lane_extends_expired_records: revives,
        ..LockModel::design(vec![vec![Lock(X), Io], vec![Lock(X)]])
    }
}

#[test]
fn a_lane_that_keeps_its_certificate_and_revives_records_renews_through_the_successors_grace() {
    assert_violates_bfs("lane-keeps-cert", &lane_released_takeover(true, true));
}

#[test]
#[ignore = "heavy (~30 s release): cargo test -p constellation-model --release -- --include-ignored"]
fn design_a_lane_after_a_release_is_clean() {
    assert_clean(
        "lane-release",
        &lane_released_takeover(false, false),
        &["released_takeover"],
    );
}

// ---- plan 46 stage 3 (C4): the lock state in the log ----
//
// The owner's decisions are rows (`LockModel::in_log`); a successor folds them
// and admits a late renewal only on the old root's final word (`LateProof`).
// Every rule has its naive variant, found violating at the size where the rule
// is clean.

fn ticks(m: &LockModel, s: State, n: usize) -> State {
    (0..n).fold(s, |s, _| step(m, &s, Action::Tick))
}

/// Node `i` asks and is granted.
fn locks(m: &LockModel, s: &State, i: u8) -> State {
    let s = step(m, s, Action::Start(i));
    let s = deliver(m, &s, |x| matches!(x, Msg::LockReq { .. }));
    deliver(m, &s, |x| matches!(x, Msg::LockReply { .. }))
}

/// Node 1 asks for its lapsed grant back, and does I/O if it is admitted.
fn late_io(m: &LockModel, s: &State) -> State {
    let s = step(m, s, Action::LateRenew(1));
    let s = deliver(m, &s, |x| matches!(x, Msg::Renew { .. }));
    let s = deliver(m, &s, |x| matches!(x, Msg::RenewAck { .. }));
    if s.nodes[1].cache.is_none() {
        return s;
    }
    step(m, &s, Action::Start(1))
}

/// Root 0 holds the stream of its own subtree (ADR-55) and says its final word
/// while node 1's grant there has just run out; it serves the stream on under
/// the next root, node 2, waits node 1 out and grants node 2, whose window
/// ends; the subtree goes back to the root.
fn own_stream_after_word(today: bool) -> (LockModel, State) {
    let m = LockModel {
        late_reclaim: true,
        replicate: true,
        backup: 2,
        own_stream: true,
        word_lists_own_stream: today,
        delegate: 0,
        deleg_ttl: 6,
        max_moves: 2,
        lease_ttl: 5,
        max_drops: 0,
        handoff_in_flight: false,
        reinstate_handed: false,
        resend_handoff: false,
        ..LockModel::design(late_issuers())
    };
    let s = m.init_states().remove(0);
    let s = locks(&m, &s, 1);
    let s = step(&m, &s, Action::Delegate(0));
    let s = ticks(&m, s, 4);
    let s = step(&m, &s, Action::FinalMirror(0));
    let s = deliver(&m, &s, |x| {
        matches!(
            x,
            Msg::Mirror {
                final_for: Some(_),
                ..
            }
        )
    });
    let s = step(&m, &s, Action::Takeover(2));
    let s = step(&m, &s, Action::Expire(0));
    let s = locks(&m, &s, 2);
    let s = ticks(&m, s, 2);
    let s = step(&m, &s, Action::Expire(0));
    let s = step(&m, &s, Action::RecallDelegation);
    let s = deliver(&m, &s, |x| matches!(x, Msg::DelegRecall { .. }));
    let s = deliver(&m, &s, |x| matches!(x, Msg::DelegRecalled { .. }));
    let s = step(&m, &s, Action::Probe(2));
    let s = late_io(&m, &s);
    (m, s)
}

/// The code at plan 46 stage 3's start: the final mirror vouches for the
/// stream's grants too.
#[test]
fn a_word_for_the_roots_own_stream_violates() {
    let (_, s) = own_stream_after_word(true);
    println!("own stream: {:?}, issued {:?}", s.violation, s.issued);
    assert_eq!(s.violation, Some((1, 1, 2)), "node 1 acted after node 2");
}

#[test]
fn a_word_for_generation_0_only_is_refused_after_the_streams_return() {
    let (_, s) = own_stream_after_word(false);
    assert!(s.nodes[1].cache.is_none(), "refused");
    assert!(s.violation.is_none());
}

// Directed traces: a capped search misses counterexamples this deep. A step
// that a rule closes is not enabled and is passed over, so one list of steps
// serves a rule and its naive variants; what it comes to is asserted.

/// A step of a directed trace.
#[derive(Clone, Copy, Debug)]
enum T {
    /// Time passes.
    Wait(usize),
    Do(Action1),
    /// Node `i` asks, and the request arrives.
    Ask(u8),
    /// The answer to node `i`'s request arrives.
    Reply(u8),
    /// Every message of the kind in flight arrives.
    Words,
    Recalls,
    /// Node `i` renews, and all of the exchange arrives.
    Renew(u8),
    /// Node 1 asks for its lapsed grant back, and the exchange arrives.
    Late,
}

type Action1 = fn() -> Action;

fn follow(m: &LockModel, steps: &[T]) -> State {
    let mut s = m.init_states().remove(0);
    let mut skipped = Vec::new();
    let act = |s: &mut State, a: Action, skipped: &mut Vec<String>| {
        let mut enabled = Vec::new();
        m.actions(s, &mut enabled);
        if !enabled.contains(&a) {
            skipped.push(format!("{a:?}@{}", s.t));
            return;
        }
        *s = m.next_state(s, a).expect("a state");
    };
    let arrive = |s: &mut State, is: &dyn Fn(&Msg) -> bool, skipped: &mut Vec<String>| {
        for _ in 0..8 {
            let Some(k) = s.net.iter().position(is) else {
                return;
            };
            act(s, Action::Deliver(k), skipped);
            if s.violation.is_some() {
                return;
            }
        }
    };
    for t in steps {
        let sk = &mut skipped;
        match *t {
            T::Wait(n) => (0..n).for_each(|_| act(&mut s, Action::Tick, sk)),
            T::Do(a) => act(&mut s, a(), sk),
            T::Ask(i) => {
                act(&mut s, Action::Start(i), sk);
                act(&mut s, Action::SendLock(i), sk);
                arrive(
                    &mut s,
                    &|x| matches!(x, Msg::LockReq { from, .. } if *from == i),
                    sk,
                );
            }
            T::Reply(i) => arrive(
                &mut s,
                &|x| matches!(x, Msg::LockReply { to, .. } if *to == i),
                sk,
            ),
            T::Words => arrive(&mut s, &|x| matches!(x, Msg::Mirror { .. }), sk),
            T::Recalls => arrive(
                &mut s,
                &|x| matches!(x, Msg::DelegRecall { .. } | Msg::DelegRecalled { .. }),
                sk,
            ),
            T::Renew(i) => {
                act(&mut s, Action::Renew(i), sk);
                arrive(&mut s, &|x| matches!(x, Msg::Renew { .. }), sk);
                arrive(&mut s, &|x| matches!(x, Msg::RenewAck { .. }), sk);
            }
            T::Late => {
                // The owner proves its tenure first, and a row that brings a
                // lapsed grant back commits before the answer.
                let root = s.reg.holder;
                act(&mut s, Action::Probe(root), &mut Vec::new());
                act(&mut s, Action::LateRenew(1), sk);
                arrive(&mut s, &|x| matches!(x, Msg::Renew { .. }), sk);
                act(&mut s, Action::Commit(root), &mut Vec::new());
                arrive(&mut s, &|x| matches!(x, Msg::RenewAck { .. }), sk);
            }
        }
        if s.violation.is_some() {
            break;
        }
    }
    println!(
        "  {:?}, issued {:?}, passed over {skipped:?}",
        s.violation, s.issued
    );
    s
}

macro_rules! act {
    ($a:expr) => {
        T::Do(|| $a)
    };
}

fn traced(scripts: Vec<Vec<Op>>, lease: i16) -> LockModel {
    LockModel {
        late_reclaim: true,
        lease_ttl: lease,
        lock_ttl: 3,
        deleg_ttl: 6,
        max_drops: 0,
        max_tick: 24,
        max_moves: 2,
        max_epoch: 3,
        ..LockModel::in_log(scripts)
    }
}

/// Node 0 locks once node 1's grant has gone.
fn owner_locks() -> Vec<Vec<Op>> {
    vec![vec![Lock(X)], vec![Lock(X), Io], vec![]]
}

fn worded(scripts: Vec<Vec<Op>>, lease: i16) -> LockModel {
    LockModel {
        late_proof: LateProof::FinalWord,
        backups: vec![2],
        listed_start: true,
        ..traced(scripts, lease)
    }
}

/// What a trace comes to: node 1 acts after a conflicting later grant; or its
/// late renewal is refused; or it is admitted and nothing is wrong.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Outcome {
    Violates,
    Refused,
    Admitted,
}
use Outcome::{Admitted, Refused, Violates};

#[track_caller]
fn comes_to(expect: Outcome, label: &str, m: LockModel, steps: &[T]) {
    println!("{label}:");
    let s = follow(&m, steps);
    let got = if s.violation.is_some() {
        Violates
    } else if s.nodes[1].cache.is_some_and(|c| c.until > i16::from(s.t)) {
        Admitted
    } else {
        Refused
    };
    assert_eq!(got, expect, "{label}");
}

/// Node 1 is granted, its row committed on every listed member.
const X_BY_GROUP: [T; 4] = [
    T::Ask(1),
    act!(Action::Append(1)),
    act!(Action::Append(2)),
    T::Reply(1),
];
/// Node 1 comes back, and acts if it may.
const IO: [T; 2] = [T::Late, act!(Action::Start(1))];

/// Its window and the root's lease run out; the root says its final word; node 2
/// takes over.
const SPOKEN: [T; 4] = [
    T::Wait(4),
    act!(Action::FinalMirror(0)),
    T::Words,
    act!(Action::Takeover(2)),
];

fn cat(parts: &[&[T]]) -> Vec<T> {
    parts.concat()
}

#[test]
fn late_admission_from_a_final_word_is_reached() {
    // The plain use of the word: node 1's grant ran out, nothing follows.
    comes_to(
        Admitted,
        "plain-live",
        worded(late_issuers(), 5),
        &cat(&[
            &X_BY_GROUP,
            &[
                T::Wait(4),
                act!(Action::FinalMirror(0)),
                T::Words,
                act!(Action::Takeover(2)),
            ],
            &IO,
        ]),
    );
    comes_to(
        Admitted,
        "plain-lapsed",
        worded(late_issuers(), 6),
        &cat(&[
            &X_BY_GROUP,
            &[
                T::Wait(4),
                act!(Action::Expire(0)),
                act!(Action::Append(2)),
                T::Wait(1),
                act!(Action::FinalMirror(0)),
                T::Words,
                act!(Action::Takeover(2)),
            ],
            &IO,
        ]),
    );
}

#[test]
fn a_word_said_during_a_move_proves_nothing_moved() {
    // 1. word_during_move
    let t1 = cat(&[
        &X_BY_GROUP,
        &[
            act!(Action::Delegate(1)),
            T::Wait(4),
            act!(Action::FinalMirror(0)),
            T::Words,
            act!(Action::Takeover(2)),
            act!(Action::Expire(1)),
            T::Ask(2),
            act!(Action::Commit(1)),
            T::Reply(2),
            T::Wait(2),
            act!(Action::Expire(1)),
            act!(Action::RecallDelegation),
            T::Recalls,
        ],
        &IO,
    ]);
    let word = cat(&[&X_BY_GROUP, &SPOKEN, &IO]);
    let m1 = LockModel {
        delegate: 1,
        ..worded(late_issuers(), 5)
    };
    comes_to(
        Violates,
        "move r3",
        LockModel {
            word_lists_moving: true,
            word_unplaced_is_memory: true,
            ..m1.clone()
        },
        &t1,
    );
    comes_to(
        Refused,
        "move lists only",
        LockModel {
            word_lists_moving: true,
            ..m1.clone()
        },
        &t1,
    );
    comes_to(
        Refused,
        "move memory only",
        LockModel {
            word_unplaced_is_memory: true,
            ..m1.clone()
        },
        &t1,
    );
    comes_to(Refused, "move r4", m1.clone(), &t1);
    comes_to(Admitted, "move r4, no move", m1.clone(), &word);
}

#[test]
fn a_delegation_drops_the_lapsed_memory() {
    // 2. delegate_over_lapsed_memory, at the root and at a successor
    let t2 = [
        T::Ask(1),
        act!(Action::Commit(0)),
        T::Reply(1),
        T::Wait(4),
        act!(Action::Expire(0)),
        act!(Action::Delegate(1)),
        T::Ask(2),
        act!(Action::Commit(1)),
        T::Reply(2),
        T::Wait(4),
        act!(Action::Expire(1)),
        act!(Action::RecallDelegation),
        T::Recalls,
        T::Late,
        act!(Action::Start(1)),
    ];
    let m2 = LockModel {
        delegate: 1,
        ..traced(late_issuers(), 20)
    };
    comes_to(
        Violates,
        "memory r3",
        LockModel {
            delegation_keeps_lapsed: true,
            ..m2.clone()
        },
        &t2,
    );
    comes_to(Refused, "memory r4", m2.clone(), &t2);
    let own = [
        T::Ask(1),
        act!(Action::Commit(0)),
        T::Reply(1),
        T::Wait(4),
        act!(Action::Expire(0)),
        T::Late,
    ];
    comes_to(Admitted, "memory r4, no delegation", m2.clone(), &own);
    let t2k = cat(&[
        &X_BY_GROUP,
        &[
            T::Wait(4),
            act!(Action::Expire(0)),
            act!(Action::Append(2)),
            T::Wait(1),
            act!(Action::FinalMirror(0)),
            T::Words,
            act!(Action::Takeover(2)),
            act!(Action::Delegate(1)),
            T::Wait(3),
            act!(Action::RenewLease(2)),
            T::Wait(4),
            act!(Action::FloorPassed(1)),
            act!(Action::RenewLease(2)),
            T::Ask(2),
            act!(Action::Commit(1)),
            T::Reply(2),
            T::Wait(4),
            act!(Action::RenewLease(2)),
            act!(Action::Expire(1)),
            act!(Action::RecallDelegation),
            T::Recalls,
        ],
        &IO,
    ]);
    let m2k = LockModel {
        delegate: 1,
        deleg_ttl: 14,
        allow_renew: true,
        ..worded(late_issuers(), 6)
    };
    comes_to(
        Violates,
        "memory at K r3",
        LockModel {
            delegation_keeps_lapsed: true,
            ..m2k.clone()
        },
        &t2k,
    );
    comes_to(Refused, "memory at K r4", m2k.clone(), &t2k);
    let word = cat(&[&X_BY_GROUP, &[T::Wait(1)], &SPOKEN, &IO]);
    comes_to(
        Admitted,
        "memory at K r4, no delegation",
        m2k.clone(),
        &word,
    );
}

#[test]
fn a_drained_end_returns_nothing_settled() {
    // 3. drained_end; and the live branch of an unproven record
    let head3 = [
        T::Ask(1),
        act!(Action::Commit(0)),
        T::Reply(1),
        T::Wait(4),
        act!(Action::Expire(0)),
        act!(Action::Probe(0)),
        T::Ask(0),
        T::Reply(0),
        act!(Action::Takeover(2)),
    ];
    let t3 = cat(&[
        &head3,
        &[
            act!(Action::Delegate(1)),
            act!(Action::RecallDelegation),
            T::Recalls,
        ],
        &IO,
    ]);
    let m3 = LockModel {
        backup: 2,
        delegate: 1,
        rowless_release: true,
        ..traced(owner_locks(), 9)
    };
    comes_to(
        Violates,
        "drained end r3",
        LockModel {
            drained_end_settles: true,
            ..m3.clone()
        },
        &t3,
    );
    comes_to(Refused, "drained end r4", m3.clone(), &t3);
    let t3l = cat(&[&head3, &IO]);
    comes_to(
        Violates,
        "unproven live, memory only",
        LockModel {
            unproven_refuses_memory_only: true,
            ..m3.clone()
        },
        &t3l,
    );
    comes_to(Refused, "unproven live", m3.clone(), &t3l);
}

#[test]
fn a_hold_after_the_word_adds_no_grant_a_successor_misses() {
    // 4. HoldAfterWord, R's own hold, then a transfer to node 3
    let t4 = cat(&[
        &X_BY_GROUP,
        &[
            T::Wait(3),
            act!(Action::EpochPropose),
            T::Wait(1),
            act!(Action::FinalMirror(0)),
            T::Words,
            act!(Action::EpochOpen(0)),
            act!(Action::Expire(0)),
            T::Ask(0),
            act!(Action::Append(1)),
            T::Reply(0),
            act!(Action::Crash(0)),
            act!(Action::Takeover(2)),
        ],
        &IO,
    ]);
    let m4 = LockModel {
        backups: vec![1, 2],
        max_holds: 1,
        max_crashes: 1,
        ..worded(owner_locks(), 5)
    };
    comes_to(
        Violates,
        "own hold, both off",
        LockModel {
            hold_lifts_block: true,
            accepted_epoch_ignored: true,
            ..m4.clone()
        },
        &t4,
    );
    comes_to(
        Refused,
        "own hold, block lifted",
        LockModel {
            hold_lifts_block: true,
            ..m4.clone()
        },
        &t4,
    );
    comes_to(
        Admitted,
        "own hold, K ignores",
        LockModel {
            accepted_epoch_ignored: true,
            ..m4.clone()
        },
        &t4,
    );
    comes_to(Refused, "own hold r4", m4.clone(), &t4);
    let word = cat(&[&X_BY_GROUP, &SPOKEN, &IO]);
    comes_to(Admitted, "own hold r4, no epoch", m4.clone(), &word);
    let t4m = cat(&[
        &[
            T::Ask(1),
            act!(Action::Append(2)),
            act!(Action::Append(3)),
            T::Reply(1),
            T::Wait(3),
            act!(Action::EpochPropose),
            T::Wait(1),
            act!(Action::FinalMirror(0)),
            T::Words,
            act!(Action::EpochOpen(3)),
            T::Wait(6),
            act!(Action::Expire(3)),
            act!(Action::FloorPassed(3)),
            T::Ask(3),
            act!(Action::Append(0)),
            T::Reply(3),
            act!(Action::Crash(3)),
            act!(Action::Takeover(2)),
        ],
        &IO,
    ]);
    let m4m = LockModel {
        backups: vec![2, 3],
        max_holds: 1,
        max_crashes: 1,
        hold_by_another: true,
        ..worded(vec![vec![], vec![Lock(X), Io], vec![], vec![Lock(X)]], 5)
    };
    comes_to(
        Violates,
        "transfer, both off",
        LockModel {
            transferee_names: true,
            accepted_epoch_ignored: true,
            ..m4m.clone()
        },
        &t4m,
    );
    comes_to(
        Refused,
        "transfer, M names",
        LockModel {
            transferee_names: true,
            ..m4m.clone()
        },
        &t4m,
    );
    comes_to(
        Admitted,
        "transfer, K ignores",
        LockModel {
            accepted_epoch_ignored: true,
            ..m4m.clone()
        },
        &t4m,
    );
    comes_to(Refused, "transfer r4", m4m.clone(), &t4m);
    let word = cat(&[
        &[
            T::Ask(1),
            act!(Action::Append(2)),
            act!(Action::Append(3)),
            T::Reply(1),
        ],
        &SPOKEN,
        &IO,
    ]);
    comes_to(Admitted, "transfer r4, no epoch", m4m.clone(), &word);
    // A root speaks after the hold of another.
    let t4s = cat(&[
        &[
            T::Ask(1),
            act!(Action::Append(2)),
            act!(Action::Append(3)),
            T::Reply(1),
            T::Wait(3),
            act!(Action::EpochPropose),
            act!(Action::EpochOpen(3)),
            T::Wait(6),
            act!(Action::Expire(3)),
            act!(Action::FloorPassed(3)),
            T::Ask(3),
            act!(Action::Append(0)),
            T::Reply(3),
            act!(Action::Crash(3)),
            act!(Action::FinalMirror(0)),
            T::Words,
            act!(Action::Takeover(2)),
        ],
        &IO,
    ]);
    comes_to(
        Violates,
        "speaks after a hold",
        LockModel {
            late_proof: LateProof::SpeakAfterHold,
            transferee_names: true,
            ..m4m.clone()
        },
        &t4s,
    );
    comes_to(
        Refused,
        "silent after a hold",
        LockModel {
            transferee_names: true,
            accepted_epoch_ignored: true,
            ..m4m.clone()
        },
        &t4s,
    );
}

#[test]
fn a_restart_after_the_word_names_nothing_under_its_body() {
    // 5. RestartAfterWord
    let t5 = cat(&[
        &X_BY_GROUP,
        &[
            T::Wait(4),
            act!(Action::FinalMirror(0)),
            T::Words,
            act!(Action::Crash(0)),
            act!(Action::Resume(0)),
            T::Wait(4),
            act!(Action::Expire(0)),
            T::Ask(0),
            act!(Action::Append(1)),
            T::Reply(0),
            act!(Action::Crash(0)),
            act!(Action::Takeover(2)),
        ],
        &IO,
    ]);
    // (A crash ends the script of node 0: the grant is node 3's.)
    let t5: Vec<T> = t5
        .into_iter()
        .map(|t| match t {
            T::Ask(0) => T::Ask(3),
            T::Reply(0) => T::Reply(3),
            t => t,
        })
        .collect();
    let m5 = LockModel {
        backups: vec![1, 2],
        max_holds: 1,
        max_crashes: 2,
        resume_in_hold: true,
        ..worded(vec![vec![], vec![Lock(X), Io], vec![], vec![Lock(X)]], 5)
    };
    comes_to(
        Violates,
        "restart, both off",
        LockModel {
            resumed_names: true,
            accepted_epoch_ignored: true,
            ..m5.clone()
        },
        &t5,
    );
    comes_to(
        Refused,
        "restart, names",
        LockModel {
            resumed_names: true,
            ..m5.clone()
        },
        &t5,
    );
    comes_to(
        Admitted,
        "restart, K ignores",
        LockModel {
            accepted_epoch_ignored: true,
            ..m5.clone()
        },
        &t5,
    );
    comes_to(Refused, "restart r4", m5.clone(), &t5);
    let word = cat(&[&X_BY_GROUP, &SPOKEN, &IO]);
    comes_to(Admitted, "restart r4, no restart", m5.clone(), &word);
}

#[test]
fn a_refused_upgrade_leaves_the_old_grant_in_the_fold() {
    // 6. drop_next_after_upgrade: D is node 1, the holder node 2
    let t6 = [
        act!(Action::Delegate(1)),
        T::Ask(2),
        act!(Action::Commit(1)),
        T::Reply(2),
        T::Wait(1),
        T::Renew(2),
        act!(Action::RefuseWait(1)),
        act!(Action::Commit(1)),
        act!(Action::Commit(1)),
        act!(Action::Crash(1)),
        act!(Action::StreamTakeover(0)),
        T::Ask(3),
        act!(Action::Commit(0)),
        T::Reply(3),
        act!(Action::Start(2)),
    ];
    let m6 = LockModel {
        rotate: true,
        wait_bound: true,
        grace: false,
        stream_backup: Some(0),
        max_crashes: 1,
        delegate: 1,
        ..traced(vec![vec![], vec![], vec![Lock(X), Io], vec![Lock(X)]], 14)
    };
    comes_to(
        Violates,
        "upgrade r3",
        LockModel {
            grant_row_ends_old: true,
            ..m6.clone()
        },
        &t6,
    );
    comes_to(Refused, "upgrade r4", m6.clone(), &t6);
}

#[test]
fn a_stream_that_ends_or_is_taken_over_proves_nothing() {
    // The stream's own end and takeover: D is node 2, with a lock of its own.
    let headd = [
        act!(Action::Delegate(2)),
        T::Ask(1),
        act!(Action::Commit(2)),
        T::Reply(1),
        T::Wait(4),
        act!(Action::Expire(2)),
        T::Ask(2),
        T::Reply(2),
    ];
    let md = LockModel {
        delegate: 2,
        recall_by_ttl: true,
        stream_backup: Some(0),
        ..traced(late_issuers(), 20)
    };
    let te = cat(&[&headd, &[T::Wait(3), act!(Action::RecallByTtl)], &IO]);
    comes_to(
        Violates,
        "undrained end settled",
        LockModel {
            end_trusts_undrained: true,
            ..md.clone()
        },
        &te,
    );
    comes_to(Refused, "undrained end", md.clone(), &te);
    let ts = cat(&[&headd, &[T::Wait(1), act!(Action::StreamTakeover(0))], &IO]);
    comes_to(
        Violates,
        "stream takeover settled",
        LockModel {
            stream_takeover_settles: true,
            ..md.clone()
        },
        &ts,
    );
    comes_to(Refused, "stream takeover", md.clone(), &ts);
}

#[test]
fn a_note_or_row_resent_to_a_successor_is_not_settled() {
    // A re-sent release note: today's, and the row's.
    let tn = [
        act!(Action::Delegate(1)),
        T::Ask(1),
        act!(Action::Commit(1)),
        T::Reply(1),
        act!(Action::RecallDelegation),
        T::Recalls,
        T::Wait(4),
        act!(Action::Expire(0)),
        act!(Action::Probe(0)),
        T::Ask(0),
        T::Reply(0),
        act!(Action::Takeover(2)),
        act!(Action::ResendNote),
        T::Late,
        act!(Action::Start(1)),
    ];
    let mn = LockModel {
        delegate: 1,
        backup: 2,
        resend_note_to_successor: true,
        ..traced(owner_locks(), 9)
    };
    let today = LockModel {
        late_reclaim: true,
        lock_ttl: 3,
        lease_ttl: 9,
        max_drops: 0,
        max_moves: 2,
        max_tick: 24,
        delegate: 1,
        backup: 2,
        deleg_ttl: 6,
        resend_note_to_successor: true,
        handoff_in_flight: false,
        reinstate_handed: false,
        resend_handoff: false,
        ..LockModel::design(owner_locks())
    };
    comes_to(
        Violates,
        "note today",
        LockModel {
            resent_note_settled: true,
            ..today.clone()
        },
        &tn,
    );
    comes_to(Refused, "note unsettled", today.clone(), &tn);
    comes_to(
        Violates,
        "row settled",
        LockModel {
            resent_note_settled: true,
            ..mn.clone()
        },
        &tn,
    );
    comes_to(Refused, "row", mn.clone(), &tn);
}

#[test]
fn late_admission_from_a_tail_violates() {
    // The naive tail (r2), and the words that are no last word.
    let tail = |b: Vec<u8>, scripts| LockModel {
        late_proof: LateProof::Tail,
        backups: b,
        max_lists: 1,
        max_unlists: 1,
        max_holds: 1,
        max_crashes: 1,
        ..worded(scripts, 12)
    };
    let same = |m: &LockModel| LockModel {
        late_proof: LateProof::FinalWord,
        ..m.clone()
    };
    let tb = cat(&[
        &X_BY_GROUP,
        &[
            T::Wait(4),
            act!(Action::Expire(0)),
            act!(Action::Probe(0)),
            T::Ask(2),
            T::Reply(2),
            act!(Action::Takeover(2)),
        ],
        &IO,
    ]);
    let mb = LockModel {
        journal_answers: true,
        ..tail(vec![2], late_issuers())
    };
    comes_to(Violates, "tail: option B", mb.clone(), &tb);
    comes_to(Refused, "tail: option B, word", same(&mb), &tb);
    let mb = LockModel {
        answer_before_commit: true,
        ..tail(vec![2], late_issuers())
    };
    comes_to(Violates, "tail: before commit", mb.clone(), &tb);
    let tr = cat(&[
        &X_BY_GROUP,
        &[
            T::Wait(4),
            act!(Action::Expire(0)),
            act!(Action::Unlist(2)),
            T::Ask(0),
            T::Reply(0),
            act!(Action::List(2)),
            act!(Action::Takeover(2)),
        ],
        &IO,
    ]);
    comes_to(Violates, "tail: relist", tail(vec![2], owner_locks()), &tr);
    comes_to(
        Refused,
        "tail: relist, word",
        same(&tail(vec![2], owner_locks())),
        &tr,
    );
    let tl = cat(&[
        &[
            T::Ask(1),
            act!(Action::Commit(0)),
            T::Reply(1),
            T::Wait(4),
            act!(Action::Candidate(2)),
            act!(Action::Expire(0)),
            T::Ask(0),
            T::Reply(0),
            act!(Action::List(2)),
            act!(Action::Takeover(2)),
        ],
        &IO,
    ]);
    comes_to(
        Violates,
        "tail: listing race",
        LockModel {
            listed_start: false,
            ..tail(vec![2], owner_locks())
        },
        &tl,
    );
    let to = cat(&[
        &X_BY_GROUP,
        &[
            T::Wait(4),
            act!(Action::Expire(0)),
            act!(Action::Probe(0)),
            T::Ask(0),
            act!(Action::Append(1)),
            T::Reply(0),
            act!(Action::Takeover(2)),
        ],
        &IO,
    ]);
    comes_to(
        Violates,
        "tail: one ack",
        LockModel {
            one_ack_commit: true,
            ..tail(vec![1, 2], owner_locks())
        },
        &to,
    );
    let th = cat(&[
        &X_BY_GROUP,
        &[
            act!(Action::Unlist(2)),
            act!(Action::EpochPropose),
            act!(Action::EpochOpen(0)),
            act!(Action::List(2)),
            T::Wait(4),
            act!(Action::Expire(0)),
            T::Ask(0),
            act!(Action::Append(1)),
            T::Reply(0),
            act!(Action::Crash(0)),
            act!(Action::Takeover(2)),
        ],
        &IO,
    ]);
    comes_to(
        Violates,
        "tail: listed in a hold",
        tail(vec![1, 2], owner_locks()),
        &th,
    );
}

#[test]
fn a_word_for_another_body_or_with_exits_open_violates() {
    let ta = cat(&[
        &X_BY_GROUP,
        &[
            T::Wait(4),
            act!(Action::FinalMirror(0)),
            T::Words,
            T::Wait(1),
            act!(Action::Takeover(0)),
            T::Ask(0),
            T::Reply(0),
            act!(Action::List(2)),
            act!(Action::Takeover(2)),
        ],
        &IO,
    ]);
    let ma = LockModel {
        ttl_takeover: true,
        max_lists: 1,
        ..worded(owner_locks(), 5)
    };
    comes_to(
        Violates,
        "any body, any entry",
        LockModel {
            late_proof: LateProof::AnyBody,
            word_unplaced_is_memory: true,
            ..ma.clone()
        },
        &ta,
    );
    comes_to(
        Refused,
        "any body",
        LockModel {
            late_proof: LateProof::AnyBody,
            ..ma.clone()
        },
        &ta,
    );
    comes_to(
        Refused,
        "this body, any entry",
        LockModel {
            word_unplaced_is_memory: true,
            ..ma.clone()
        },
        &ta,
    );
    let tw = cat(&[
        &X_BY_GROUP,
        &[
            act!(Action::FinalMirror(0)),
            T::Words,
            T::Wait(4),
            act!(Action::Expire(0)),
            act!(Action::Probe(0)),
            T::Ask(0),
            act!(Action::Append(2)),
            T::Reply(0),
            T::Wait(4),
            act!(Action::Expire(0)),
            act!(Action::Append(2)),
            act!(Action::Takeover(2)),
        ],
        &IO,
    ]);
    comes_to(
        Violates,
        "word, then answers",
        LockModel {
            late_proof: LateProof::WordThenAnswer,
            ..worded(owner_locks(), 12)
        },
        &tw,
    );
}

// ---- plan 46 stage 3: the searches ----
//
// Each configuration is exhausted with the rules on, and the same search,
// within the same cap, finds the violation with one rule off (a clean result
// no control backs proves little: a capped search missed
// `own_stream_after_word`). Most start in the middle of a trace
// (`starts_from`), where the word or the move is about to matter.

const JUDGED: [&str; 4] = [
    "mutual_exclusion",
    "table_consistent",
    "no_uncommitted_id_named",
    "table_matches_log",
];

/// What the searches below start with.
const CAPS: Caps = Caps {
    states: CAP.0,
    depth: None,
    timeout: CAP.1,
};

fn search(label: &str, m: &LockModel) -> (impl Checker<LockModel>, Instant) {
    search_within(label, m, CAP)
}

/// (With more than one thread the time limit does cut a search off, and
/// `is_done` still says it is done. With one, the default elsewhere in this
/// file, Stateright 0.31 never looks at the limit.)
fn search_within(
    label: &str,
    m: &LockModel,
    cap: (usize, Duration),
) -> (impl Checker<LockModel>, Instant) {
    let started = Instant::now();
    let checker = m
        .clone()
        .checker()
        .threads(4)
        .target_state_count(cap.0)
        .timeout(cap.1)
        .spawn_dfs()
        .join();
    report(label, &checker, started);
    (checker, started)
}

/// Every state is visited, no judged property fails but those in `but`, and
/// each of `reached` is.
#[track_caller]
fn exhausts(label: &str, m: &LockModel, but: &[&'static str], reached: &[&'static str]) {
    let (c, started) = search(label, m);
    assert_exhausted(label, &c, started, CAPS);
    for p in JUDGED.iter().filter(|p| !but.contains(p)) {
        if let Some(d) = c.discovery(p) {
            panic!("{label}: `{p}` fails: {:?}", d.into_actions());
        }
    }
    for w in but.iter().chain(reached) {
        assert!(c.discovery(w).is_some(), "{label}: `{w}` never reached");
    }
}

#[track_caller]
fn fails(label: &str, m: &LockModel, property: &'static str) {
    let d = search(label, m).0.discovery(property);
    let d = d.unwrap_or_else(|| panic!("{label}: `{property}` holds"));
    println!("{label}: {:?}", d.into_actions());
}

/// A search its time limit cut off calls itself done: `exhausts` must not
/// take it for a whole one.
#[test]
#[should_panic(expected = "not exhaust")]
fn a_search_cut_off_by_its_time_limit_is_not_exhausted() {
    let m = word(vec![2], late_issuers(), 6, 7);
    let timeout = Duration::from_millis(200);
    let (c, started) = search_within("cut-off", &m, (CAP.0, timeout));
    assert!(c.is_done(), "`is_done` tells now: the time check can go");
    assert_exhausted("cut-off", &c, started, Caps { timeout, ..CAPS });
}

/// `m`, its search starting where `steps` lead.
fn from(m: &LockModel, steps: &[T]) -> LockModel {
    LockModel {
        starts_from: Some(Box::new(follow(m, steps))),
        ..m.clone()
    }
}

/// The lock state in the log, no late proof, short windows.
fn logged(scripts: Vec<Vec<Op>>, tick: u8) -> LockModel {
    LockModel {
        lease_ttl: 6,
        lock_ttl: 3,
        max_drops: 0,
        max_renews: 0,
        max_tick: tick,
        ..LockModel::in_log(scripts)
    }
}

/// The word, no moves.
fn word(backups: Vec<u8>, scripts: Vec<Vec<Op>>, lease: i16, tick: u8) -> LockModel {
    LockModel {
        max_tick: tick,
        max_moves: 0,
        backups,
        ..worded(scripts, lease)
    }
}

fn tail(m: &LockModel) -> LockModel {
    LockModel {
        late_proof: LateProof::Tail,
        ..m.clone()
    }
}

/// Node 1 is granted; its window is about to end.
fn at3() -> Vec<T> {
    cat(&[&X_BY_GROUP, &[T::Wait(3)]])
}

const AT_SUCCESSOR: [&str; 3] = ["late_at_successor", "late_admitted", "late_refused"];

// ---- the rules without a late proof ----

#[test]
fn lock_state_in_log_is_clean() {
    let ends = vec![vec![], vec![Lock(X), Io], vec![Lock(X), Io]];
    let ttl = |grace| LockModel {
        delegate: 2,
        max_moves: 1,
        recall_by_ttl: true,
        deleg_ttl: 2,
        lock_ttl: 5,
        lease_ttl: 8,
        grace,
        ..logged(
            vec![vec![Lock(X), Io], vec![Lock(X), Io, Unlock], vec![]],
            7,
        )
    };
    exhausts(
        "log-move",
        &LockModel {
            delegate: 2,
            max_moves: 2,
            ..logged(contend(), 3)
        },
        &[],
        &["all_ops_done", "moved", "waited_for_commit"],
    );
    exhausts(
        "log-handoff",
        &LockModel {
            delegate: 2,
            max_moves: 2,
            ..logged(ends.clone(), 2)
        },
        &[],
        &["moved", "waited_for_commit"],
    );
    exhausts(
        "log-release",
        &LockModel {
            released_takeover: true,
            delegate: 2,
            max_moves: 1,
            ..logged(ends, 3)
        },
        &[],
        &["moved", "released_takeover", "grace_inherited"],
    );
    // An outwaited generation: its rows are in the log, so no grace is needed.
    exhausts(
        "log-outwait",
        &ttl(true),
        &[],
        &["all_ops_done", "recall_by_ttl", "tail_landed"],
    );
    exhausts(
        "log-outwait-no-grace",
        &ttl(false),
        &[],
        &["all_ops_done", "recall_by_ttl", "tail_landed"],
    );
    exhausts(
        "log-abandon",
        &LockModel {
            abandon: true,
            ..ttl(true)
        },
        &[],
        &["all_ops_done", "abandoned_honoured"],
    );
}

#[test]
#[ignore = "heavy (~30 s release): cargo test -p constellation-model --release -- --include-ignored"]
fn lock_state_in_log_across_a_takeover_needs_the_grace() {
    let own = vec![vec![Lock(X), Io], vec![Lock(X), Io], vec![]];
    exhausts(
        "log-fast",
        &LockModel {
            backup: 2,
            ..logged(contend(), 5)
        },
        &[],
        &["all_ops_done", "fast_takeover", "waited_for_commit"],
    );
    // (The root answers itself from its journal: only a grace covers that.)
    exhausts(
        "log-fast-own",
        &LockModel {
            backup: 2,
            ..logged(own.clone(), 5)
        },
        &[],
        &["answered_row_lost", "fast_takeover"],
    );
    fails(
        "log-fast-own/no-grace",
        &LockModel {
            backup: 2,
            grace: false,
            ..logged(own, 5)
        },
        "mutual_exclusion",
    );
}

#[test]
fn a_restarted_owner_waits_out_what_it_may_have_granted() {
    let m = LockModel {
        max_crashes: 1,
        crash_node: Some(0),
        ..logged(late_issuers(), 5)
    };
    exhausts("log-restart", &m, &[], &["crashed", "owner_restarted"]);
    fails(
        "log-restart/no-horizon",
        &LockModel {
            restart_ignores_horizon: true,
            ..m
        },
        "mutual_exclusion",
    );
}

#[test]
fn a_renewal_that_names_an_uncommitted_id_violates() {
    let m = LockModel {
        rotate: true,
        max_renews: 1,
        ..logged(late_issuers(), 4)
    };
    exhausts("rotation", &m, &[], &["rotated", "waited_for_commit"]);
    exhausts(
        "rotation-bounded-wait",
        &LockModel {
            wait_bound: true,
            ..m.clone()
        },
        &[],
        &["wait_refused"],
    );
    fails(
        "rotation/names-uncommitted",
        &LockModel {
            renewal_names_uncommitted: true,
            ..m
        },
        "no_uncommitted_id_named",
    );
}

#[test]
fn swap_at_mint_lapses_a_live_holder_when_commit_stalls() {
    let m = LockModel {
        rotate: true,
        max_renews: 1,
        ..logged(late_issuers(), 3)
    };
    let lapsed = "lapsed_by_a_stalled_commit";
    let (c, started) = search("swap-at-commit", &m);
    assert_exhausted("swap-at-commit", &c, started, CAPS);
    assert!(c.discovery(lapsed).is_none());
    exhausts(
        "swap-at-mint",
        &LockModel {
            swap_at_mint: true,
            ..m.clone()
        },
        &[],
        &[lapsed],
    );
    exhausts(
        "whole-renewal-held",
        &LockModel {
            hold_whole_renewal: true,
            ..m
        },
        &[],
        &[lapsed],
    );
}

#[test]
#[ignore = "heavy (~20 s release): cargo test -p constellation-model --release -- --include-ignored"]
fn a_request_sent_again_while_its_answer_waits_moves_the_records_end() {
    let m = LockModel {
        resend_waiting: true,
        lease_ttl: 12,
        ..logged(late_issuers(), 5)
    };
    exhausts("rebound", &m, &[], &["rebound", "waited_for_commit"]);
    fails(
        "rebound/without-until",
        &LockModel {
            rebind_without_until: true,
            ..m
        },
        "mutual_exclusion",
    );
}

#[test]
fn an_answer_whose_grant_ended_does_not_leave() {
    let m = logged(late_issuers(), 6);
    exhausts("ended", &m, &[], &["recall_expired", "waited_for_commit"]);
    fails(
        "ended/leaves",
        &LockModel {
            leave_after_end: true,
            ..m
        },
        "no_uncommitted_id_named",
    );
}

#[test]
#[ignore = "heavy (~55 s release): cargo test -p constellation-model --release -- --include-ignored"]
fn a_renewal_between_the_measure_and_the_move_violates() {
    let m = LockModel {
        split_moves: true,
        delegate: 0,
        own_stream: true,
        max_moves: 1,
        max_renews: 1,
        move_stamp: MoveStamp::CarryAll,
        lock_ttl: 7,
        lease_ttl: 24,
        deleg_ttl: 20,
        ..logged(late_issuers(), 10)
    };
    exhausts(
        "measured",
        &m,
        &[],
        &["carried", "carried_outwaited", "moved"],
    );
    fails(
        "measured/renewed",
        &LockModel {
            renew_while_moving: true,
            ..m
        },
        "mutual_exclusion",
    );
}

#[test]
#[ignore = "heavy (~70 s release): cargo test -p constellation-model --release -- --include-ignored"]
fn rows_after_a_generations_end_change_nothing() {
    let stale = LockModel {
        delegate: 2,
        max_moves: 1,
        recall_by_ttl: true,
        deleg_ttl: 2,
        late_reclaim: true,
        ..logged(vec![vec![Lock(X)], vec![Lock(X), Io], vec![]], 8)
    };
    exhausts(
        "late-rows",
        &stale,
        &[],
        &["recall_by_ttl", "late_admitted"],
    );
    fails(
        "late-rows/apply",
        &LockModel {
            late_generation_rows: true,
            ..stale
        },
        "table_matches_log",
    );
    let m = LockModel {
        abandon: true,
        delegate: 2,
        max_moves: 1,
        recall_by_ttl: true,
        deleg_ttl: 6,
        late_reclaim: true,
        lease_ttl: 14,
        ..logged(late_issuers(), 8)
    };
    exhausts("abandoned", &m, &[], &["recall_by_ttl", "late_admitted"]);
    fails(
        "abandoned/returns",
        &LockModel {
            abandon_returns_grants: true,
            ..m
        },
        "mutual_exclusion",
    );
}

#[test]
fn two_ops_per_node_with_a_move_are_clean() {
    let ops = vec![Lock(X), Io, Unlock, Lock(X), Io];
    let m = LockModel {
        delegate: 2,
        max_moves: 1,
        max_renews: 1,
        ..logged(vec![vec![], ops.clone(), ops], 2)
    };
    exhausts("two-ops", &m, &[], &["moved", "waited_for_commit"]);
    // Node 1 asks again as its window ends, learns the new id from its
    // renewal's answer, gives it up to node 2, and then gets the reply.
    fails(
        "two-ops/installs-released",
        &LockModel {
            installs_released_ids: true,
            ..m
        },
        "mutual_exclusion",
    );
}

// ---- the final word ----

#[test]
fn late_admission_from_a_final_word_is_clean() {
    let m = LockModel {
        answer_before_commit: true,
        ..word(vec![2], late_issuers(), 6, 7)
    };
    // (An answer before the commit names an uncommitted id, by definition.)
    exhausts(
        "word",
        &from(&m, &at3()),
        &["no_uncommitted_id_named"],
        &AT_SUCCESSOR,
    );
    fails("word/tail", &from(&tail(&m), &at3()), "mutual_exclusion");
    let far = LockModel {
        init_offsets: Some(vec![0, 0, 9]),
        ..m
    };
    exhausts(
        "word-offsets",
        &from(&far, &at3()),
        &["no_uncommitted_id_named"],
        &AT_SUCCESSOR,
    );
    fails(
        "word-offsets/tail",
        &from(&tail(&far), &at3()),
        "mutual_exclusion",
    );
}

#[test]
#[ignore = "heavy (~40 s release): cargo test -p constellation-model --release -- --include-ignored"]
fn late_admission_from_a_final_word_is_clean_in_a_group() {
    let two = LockModel {
        answer_before_commit: true,
        ..word(vec![1, 2], late_issuers(), 6, 7)
    };
    exhausts(
        "word-two",
        &from(&two, &at3()),
        &["no_uncommitted_id_named"],
        &AT_SUCCESSOR,
    );
    fails(
        "word-two/tail",
        &from(&tail(&two), &at3()),
        "mutual_exclusion",
    );
    let lists = LockModel {
        max_lists: 1,
        max_unlists: 1,
        ..word(vec![2], owner_locks(), 6, 7)
    };
    exhausts("word-relist", &from(&lists, &at3()), &[], &AT_SUCCESSOR);
    fails(
        "word-relist/tail",
        &from(&tail(&lists), &at3()),
        "mutual_exclusion",
    );
    // An answered grant the claimant's log lacks, or a live one there that
    // conflicts with the word: the entry is ignored.
    let one = LockModel {
        one_ack_commit: true,
        ..word(vec![1, 2], owner_locks(), 6, 7)
    };
    exhausts(
        "word-one-ack",
        &from(&one, &at3()),
        &[],
        &["late_at_successor", "late_admitted", "word_conflict"],
    );
    fails(
        "word-one-ack/tail",
        &from(&tail(&one), &at3()),
        "mutual_exclusion",
    );
}

#[test]
#[ignore = "heavy (~10 s release): cargo test -p constellation-model --release -- --include-ignored"]
fn a_root_that_answers_after_its_word_violates() {
    let m = word(vec![2], late_issuers(), 6, 8);
    exhausts("word-exits", &from(&m, &at3()), &[], &AT_SUCCESSOR);
    fails(
        "word-exits/open",
        &from(
            &LockModel {
                late_proof: LateProof::WordThenAnswer,
                ..m
            },
            &at3(),
        ),
        "mutual_exclusion",
    );
}

#[test]
fn an_unproven_live_record_refuses_a_late_renewal() {
    let m = LockModel {
        late_proof: LateProof::None,
        ..word(vec![2], owner_locks(), 6, 7)
    };
    let on = from(&m, &at3());
    exhausts("no-word", &on, &[], &["late_refused", "fast_takeover"]);
    assert!(search("no-word", &on)
        .0
        .discovery("late_at_successor")
        .is_none());
    let off = LockModel {
        unproven_refuses_memory_only: true,
        own_exempt_under_group: true,
        ..m
    };
    fails(
        "no-word/memory-only",
        &from(&off, &at3()),
        "mutual_exclusion",
    );
}

#[test]
#[ignore = "heavy (~25 s release): cargo test -p constellation-model --release -- --include-ignored"]
fn a_hold_after_the_word_is_clean() {
    let m = LockModel {
        max_holds: 1,
        max_crashes: 1,
        crash_node: Some(0),
        ..word(vec![1, 2], owner_locks(), 5, 5)
    };
    exhausts(
        "hold",
        &from(&m, &at3()),
        &[],
        &["late_at_successor", "late_admitted", "hold_answer"],
    );
    let off = LockModel {
        hold_lifts_block: true,
        accepted_epoch_ignored: true,
        ..m
    };
    fails("hold/off", &from(&off, &at3()), "mutual_exclusion");
}

fn node_3_locks() -> Vec<Vec<Op>> {
    vec![vec![], vec![Lock(X), Io], vec![], vec![Lock(X)]]
}

/// (The admission at the successor with these rules on is in the directed
/// traces: the searches start past it.)
#[test]
fn another_process_under_the_words_body_is_clean() {
    let m = LockModel {
        max_holds: 1,
        hold_by_another: true,
        max_crashes: 1,
        crash_node: Some(3),
        ..word(vec![2, 3], node_3_locks(), 5, 10)
    };
    let given = [
        T::Ask(1),
        act!(Action::Append(2)),
        act!(Action::Append(3)),
        T::Reply(1),
        T::Wait(3),
        act!(Action::EpochPropose),
        T::Wait(1),
        act!(Action::FinalMirror(0)),
        T::Words,
        act!(Action::EpochOpen(3)),
        T::Wait(4),
    ];
    exhausts(
        "transfer",
        &from(&m, &given),
        &[],
        &["held_by_another", "late_refused"],
    );
    let off = LockModel {
        transferee_names: true,
        accepted_epoch_ignored: true,
        ..m
    };
    fails("transfer/off", &from(&off, &given), "mutual_exclusion");
    let m = LockModel {
        max_holds: 1,
        resume_in_hold: true,
        max_crashes: 2,
        crash_node: Some(0),
        ..word(vec![1, 2], node_3_locks(), 5, 8)
    };
    let back = cat(&[
        &X_BY_GROUP,
        &[
            T::Wait(4),
            act!(Action::FinalMirror(0)),
            T::Words,
            act!(Action::Crash(0)),
            act!(Action::Resume(0)),
            T::Wait(3),
        ],
    ]);
    exhausts(
        "resumed",
        &from(&m, &back),
        &[],
        &["owner_restarted", "late_refused"],
    );
    let off = LockModel {
        resumed_names: true,
        accepted_epoch_ignored: true,
        ..m
    };
    fails("resumed/off", &from(&off, &back), "mutual_exclusion");
}

/// The word is said with the stream out, by `to`.
fn spoken_during(to: Action1) -> Vec<T> {
    cat(&[
        &X_BY_GROUP,
        &[
            T::Do(to),
            T::Wait(4),
            act!(Action::FinalMirror(0)),
            T::Words,
        ],
    ])
}

#[test]
fn a_word_during_a_move_is_clean() {
    let m = LockModel {
        delegate: 1,
        max_moves: 2,
        ..word(vec![2], late_issuers(), 5, 7)
    };
    let start = spoken_during(|| Action::Delegate(1));
    exhausts(
        "word-move",
        &from(&m, &start),
        &[],
        &["moved", "late_refused"],
    );
    let off = LockModel {
        word_lists_moving: true,
        word_unplaced_is_memory: true,
        ..m.clone()
    };
    fails("word-move/off", &from(&off, &start), "mutual_exclusion");
    let m = LockModel {
        delegate: 0,
        own_stream: true,
        ..m
    };
    let start = spoken_during(|| Action::Delegate(0));
    exhausts(
        "word-own-stream",
        &from(&m, &start),
        &[],
        &["moved", "late_refused"],
    );
    let off = LockModel {
        word_lists_own_stream: true,
        word_unplaced_is_memory: true,
        ..m
    };
    fails(
        "word-own-stream/off",
        &from(&off, &start),
        "mutual_exclusion",
    );
}

const X_BY_ROOT: [T; 4] = [T::Ask(1), act!(Action::Commit(0)), T::Reply(1), T::Wait(3)];

#[test]
#[ignore = "heavy (~30 s release): cargo test -p constellation-model --release -- --include-ignored"]
fn a_generations_start_and_end_carry_no_proof() {
    let m = LockModel {
        delegate: 1,
        max_tick: 8,
        ..traced(late_issuers(), 20)
    };
    exhausts(
        "memory",
        &from(&m, &X_BY_ROOT),
        &[],
        &["moved", "late_admitted", "late_refused"],
    );
    fails(
        "memory/kept",
        &from(
            &LockModel {
                delegation_keeps_lapsed: true,
                ..m
            },
            &X_BY_ROOT,
        ),
        "mutual_exclusion",
    );
    let m = LockModel {
        backup: 2,
        delegate: 1,
        max_tick: 5,
        max_epoch: 1,
        rowless_release: true,
        ..traced(owner_locks(), 9)
    };
    exhausts(
        "drained",
        &from(&m, &X_BY_ROOT),
        &[],
        &["moved", "late_admitted", "late_refused"],
    );
    fails(
        "drained/settles",
        &from(
            &LockModel {
                drained_end_settles: true,
                ..m.clone()
            },
            &X_BY_ROOT,
        ),
        "mutual_exclusion",
    );
    // By its own table the stream is out still.
    fails(
        "drained/deposed-serves",
        &from(
            &LockModel {
                deposed_root_serves_returned: true,
                ..m
            },
            &X_BY_ROOT,
        ),
        "mutual_exclusion",
    );
}

fn upgrading() -> LockModel {
    LockModel {
        rotate: true,
        wait_bound: true,
        grace: false,
        own_final: false,
        stream_backup: Some(0),
        max_crashes: 1,
        crash_node: Some(1),
        delegate: 1,
        max_moves: 2,
        max_renews: 1,
        max_tick: 2,
        late_reclaim: false,
        ..traced(vec![vec![], vec![], vec![Lock(X), Io], vec![Lock(X)]], 14)
    }
}

const BY_DELEGATE: [T; 5] = [
    act!(Action::Delegate(1)),
    T::Ask(2),
    act!(Action::Commit(1)),
    T::Reply(2),
    T::Wait(1),
];

#[test]
fn a_replaced_grant_ends_in_a_row_of_its_own() {
    let m = upgrading();
    exhausts(
        "upgrade",
        &from(&m, &BY_DELEGATE),
        &[],
        &["moved", "stream_taken", "wait_refused"],
    );
    fails(
        "upgrade/one-row",
        &from(
            &LockModel {
                grant_row_ends_old: true,
                ..m.clone()
            },
            &BY_DELEGATE,
        ),
        "mutual_exclusion",
    );
    // The release a commit writes behind itself is in the drain too.
    fails(
        "upgrade/one-pass",
        &from(
            &LockModel {
                drain_in_one_pass: true,
                ..m
            },
            &BY_DELEGATE,
        ),
        "table_matches_log",
    );
}

const RETURNED: [T; 7] = [
    act!(Action::Delegate(1)),
    T::Ask(1),
    act!(Action::Commit(1)),
    T::Reply(1),
    act!(Action::RecallDelegation),
    T::Recalls,
    T::Wait(3),
];

fn resent() -> LockModel {
    LockModel {
        backup: 2,
        delegate: 1,
        max_tick: 6,
        max_epoch: 2,
        resend_note_to_successor: true,
        ..traced(owner_locks(), 9)
    }
}

// ---- two events ----

#[test]
#[ignore = "heavy (~50 s release): cargo test -p constellation-model --release -- --include-ignored"]
fn a_row_sent_again_is_unsettled_across_a_restart_too() {
    for (label, crashes) in [("resent", 0), ("resent-restart", 1)] {
        let m = LockModel {
            max_crashes: crashes,
            crash_node: Some(0),
            ..resent()
        };
        exhausts(
            label,
            &from(&m, &RETURNED),
            &[],
            &["note_resent", "late_admitted", "late_refused"],
        );
        fails(
            label,
            &from(
                &LockModel {
                    resent_note_settled: true,
                    ..m
                },
                &RETURNED,
            ),
            "mutual_exclusion",
        );
    }
}

/// The restarted root is back in a hold on its old body, and the row it had
/// applied is sent again to the successor.
#[test]
fn a_row_sent_again_after_a_resumed_hold_is_unsettled() {
    let m = LockModel {
        backup: NONE,
        backups: vec![1, 2],
        listed_start: true,
        late_proof: LateProof::FinalWord,
        max_holds: 1,
        resume_in_hold: true,
        max_crashes: 2,
        crash_node: Some(0),
        max_tick: 9,
        lease_ttl: 6,
        scripts: node_3_locks(),
        ..resent()
    };
    let start = cat(&[
        &RETURNED[..6],
        &[
            T::Wait(4),
            act!(Action::Crash(0)),
            act!(Action::Resume(0)),
            T::Wait(4),
        ],
    ]);
    exhausts(
        "resent-resume",
        &from(&m, &start),
        &[],
        &["note_resent", "owner_restarted", "late_refused"],
    );
    let off = LockModel {
        resent_note_settled: true,
        resumed_names: true,
        accepted_epoch_ignored: true,
        ..m
    };
    fails("resent-resume/off", &from(&off, &start), "mutual_exclusion");
}

#[test]
#[ignore = "heavy (~20 s release): cargo test -p constellation-model --release -- --include-ignored"]
fn a_delegation_and_a_hold_after_the_word_are_clean() {
    let m = LockModel {
        delegate: 1,
        max_moves: 2,
        max_holds: 1,
        max_crashes: 1,
        crash_node: Some(0),
        ..word(vec![1, 2], owner_locks(), 5, 7)
    };
    let start = cat(&[
        &X_BY_GROUP,
        &[
            act!(Action::Delegate(1)),
            T::Wait(3),
            act!(Action::EpochPropose),
            T::Wait(1),
            act!(Action::FinalMirror(0)),
            T::Words,
        ],
    ]);
    exhausts(
        "move-hold",
        &from(&m, &start),
        &[],
        &["moved", "hold_answer", "late_admitted", "late_refused"],
    );
    let off = LockModel {
        word_lists_moving: true,
        word_unplaced_is_memory: true,
        accepted_epoch_ignored: true,
        ..m
    };
    fails("move-hold/off", &from(&off, &start), "mutual_exclusion");
}

#[test]
fn an_upgrade_and_a_move_are_clean() {
    let m = LockModel {
        max_crashes: 0,
        max_moves: 3,
        rowless_release: true,
        late_reclaim: true,
        max_tick: 3,
        ..upgrading()
    };
    exhausts(
        "upgrade-move",
        &from(&m, &BY_DELEGATE),
        &[],
        &["moved", "wait_refused", "late_admitted", "late_refused"],
    );
    fails(
        "upgrade-move/off",
        &from(
            &LockModel {
                grant_row_ends_old: true,
                ..m
            },
            &BY_DELEGATE,
        ),
        "mutual_exclusion",
    );
}

#[test]
#[ignore = "heavy (~10 s release): cargo test -p constellation-model --release -- --include-ignored"]
fn a_rotation_refused_before_the_word_is_clean() {
    let m = LockModel {
        rotate: true,
        wait_bound: true,
        max_renews: 1,
        ..word(vec![2], late_issuers(), 6, 7)
    };
    exhausts(
        "rotation-word",
        &from(&m, &at3()),
        &[],
        &["late_at_successor", "late_admitted", "wait_refused"],
    );
    let off = LockModel {
        answer_before_commit: true,
        ..tail(&m)
    };
    fails("rotation-word/off", &from(&off, &at3()), "mutual_exclusion");
}

/// `s` once `a` is enabled, within 120 ticks.
fn until_enabled(m: &LockModel, mut s: State, a: &Action) -> State {
    let enabled = |s: &State, a: &Action| {
        let mut all = Vec::new();
        m.actions(s, &mut all);
        all.contains(a)
    };
    for _ in 0..120 {
        if enabled(&s, a) {
            return s;
        }
        s = m.next_state(&s, Action::Tick).expect("a state");
    }
    panic!("{a:?} is never enabled: {s:?}");
}

/// Node 1 (slow by a quarter) is granted X; the root's word lists it; node 2
/// (fast by a quarter) takes over, admits node 1's late renewal, waits its
/// record out and grants itself Y. Node 1 then acts if its own clock still lets
/// it. The margins of holder and owner together are an eighth of the lock's
/// TTL, `scale` ticks: they pay for the rounding of the two readings alone, and
/// only from `scale` 2 on do they cover it (the claim's model uses the same
/// ratio, `tests/lone.rs`).
fn rated_admission(scale: i16, clock_split: bool) -> State {
    let m = LockModel {
        lock_ttl: 8 * scale,
        node_margin: scale,
        seq_margin: 0,
        lease_margin: scale,
        max_tick: u8::MAX,
        rate_period: 4,
        max_rate: 1,
        init_rates: Some(vec![0, -1, 1]),
        rate_budget: 1,
        clock_split,
        wall_follows_rate: true,
        ..worded(late_issuers(), 30 * scale)
    };
    let then = |s: State, steps: &[T]| {
        let from = LockModel {
            starts_from: Some(Box::new(s)),
            ..m.clone()
        };
        follow(&from, steps)
    };
    let s = until_enabled(&m, follow(&m, &X_BY_GROUP), &Action::FinalMirror(0));
    let s = then(s, &[act!(Action::FinalMirror(0)), T::Words]);
    let s = until_enabled(&m, s, &Action::Takeover(2));
    let s = then(s, &[act!(Action::Takeover(2))]);
    // (Lapsed by its own clock, node 1 asks for X back.)
    let s = then(until_enabled(&m, s, &Action::LateRenew(1)), &[T::Late]);
    assert!(s.saw & SAW_LATE_ADMITTED != 0, "X is admitted: {s:?}");
    let s = until_enabled(&m, s, &Action::Expire(2));
    let s = then(s, &[act!(Action::Expire(2))]);
    let s = until_enabled(&m, s, &Action::FloorPassed(2));
    let s = then(
        s,
        &[
            act!(Action::FloorPassed(2)),
            T::Ask(2),
            act!(Action::Commit(2)),
        ],
    );
    assert_eq!(s.issued.len(), 2, "Y is granted: {s:?}");
    then(s, &[act!(Action::Start(1))])
}

/// The rate budget, each reading on its side, keeps a late admission within the
/// owner's wait at the largest error it covers; one raw clock per node does not.
/// (The search below finds no such control: its margins are two thirds of its
/// TTL.)
#[test]
fn an_admitted_grant_is_waited_out_at_the_rate_bound() {
    for scale in [2, 3] {
        assert_eq!(rated_admission(scale, true).violation, None, "{scale}");
        assert!(rated_admission(scale, false).violation.is_some(), "{scale}");
    }
}

/// Oscillators within a quarter of their rate, the design's budget. (Its
/// control is the directed trace above.)
#[test]
fn late_admission_from_a_final_word_is_clean_at_the_rate_bound() {
    let m = LockModel {
        rate_period: 4,
        max_rate: 1,
        init_rates: Some(vec![1, 0, -1]),
        rate_budget: 1,
        clock_split: true,
        ..word(vec![2], late_issuers(), 6, 9)
    };
    exhausts(
        "word-rates",
        &from(&m, &at3()),
        &[],
        &["late_at_successor", "late_admitted"],
    );
}

// ---- a refused answer's row (r5) ----

/// Whether property `name` holds in `s`.
fn holds(m: &LockModel, s: &State, name: &str) -> bool {
    let p = m.properties().into_iter().find(|p| p.name == name);
    (p.expect("a property").condition)(m, s)
}

/// Node 1's grant X has lapsed at the root.
const LAPSED: [T; 6] = [
    T::Ask(1),
    act!(Action::Commit(0)),
    T::Reply(1),
    T::Wait(4),
    act!(Action::Probe(0)),
    act!(Action::Expire(0)),
];
/// X's late admission waits for its commit.
const LATE_WAITS: [T; 2] = [act!(Action::LateRenew(1)), act!(Action::Deliver(0))];
/// The first grant of node 2, Y, does.
const FIRST_WAITS: [T; 2] = [act!(Action::Start(2)), act!(Action::Deliver(0))];
/// The word refuses it; a hold closes and the root has another body.
const WORD_THEN_BODY: [T; 5] = [
    act!(Action::EpochPropose),
    T::Wait(1),
    act!(Action::FinalMirror(0)),
    act!(Action::EpochOpen(0)),
    act!(Action::EpochClose(0)),
];

fn refusing() -> LockModel {
    LockModel {
        max_holds: 1,
        max_moves: 0,
        max_late: 2,
        ..worded(late_issuers(), 6)
    }
}

#[test]
fn a_refused_answers_grant_ends_in_a_row() {
    for held in [&LATE_WAITS, &FIRST_WAITS] {
        for stands in [false, true] {
            let m = LockModel {
                refused_rows_stand: stands,
                ..refusing()
            };
            let s = follow(&m, &cat(&[&LAPSED, held, &WORD_THEN_BODY]));
            assert_eq!(holds(&m, &s, "table_matches_log"), !stands);
        }
    }
}

/// The grant row ships, the release behind it does not (the root dies): the
/// successor has X live, unproven. Node 1 is refused, and node 2 is granted
/// once X is waited out.
#[test]
fn a_refused_grant_whose_release_is_lost_is_waited_out() {
    let m = LockModel {
        max_crashes: 1,
        crash_node: Some(0),
        max_tick: 24,
        ..refusing()
    };
    let s = follow(
        &m,
        &cat(&[
            &LAPSED,
            &LATE_WAITS,
            &[
                T::Wait(1),
                act!(Action::FinalMirror(0)),
                T::Words,
                act!(Action::Commit(0)),
                act!(Action::Crash(0)),
                act!(Action::Takeover(2)),
            ],
        ]),
    );
    assert!(
        s.nodes[2].table.iter().any(|g| g.id == 1 && !g.settled),
        "X is live at node 2, unproven"
    );
    let s = follow(
        &LockModel {
            starts_from: Some(Box::new(s)),
            allow_renew: true,
            ..m.clone()
        },
        &cat(&[
            &IO,
            &[
                T::Wait(4),
                act!(Action::RenewLease(2)),
                T::Wait(4),
                act!(Action::RenewLease(2)),
                T::Wait(2),
                act!(Action::Expire(2)),
                act!(Action::FloorPassed(2)),
                T::Ask(2),
                act!(Action::Commit(2)),
                T::Reply(2),
            ],
            &IO,
        ]),
    );
    assert_eq!(s.violation, None);
    assert!(
        !s.nodes[1].cache.is_some_and(|c| c.until > i16::from(s.t)),
        "node 1 was admitted"
    );
    assert!(
        s.issued.iter().any(|(_, n, _)| *n == 2),
        "node 2 was not granted: {:?}",
        s.issued
    );
}

/// Node 1 asks for X again while the release of it commits.
#[test]
fn a_refused_grant_asked_for_again_while_its_release_commits_stays_refused() {
    for commit_first in [true, false] {
        let m = refusing();
        let ship = [act!(Action::Commit(0)), act!(Action::Commit(0))];
        let answer = [act!(Action::Deliver(0)), act!(Action::Deliver(0))];
        let race = if commit_first {
            cat(&[&ship, &answer])
        } else {
            cat(&[&answer, &ship])
        };
        let s = follow(
            &m,
            &cat(&[
                &LAPSED,
                &LATE_WAITS,
                &WORD_THEN_BODY,
                &[act!(Action::Probe(0)), act!(Action::LateRenew(1))],
                &race,
                &[T::Ask(2), act!(Action::Append(2)), T::Reply(2)],
                &IO,
            ]),
        );
        assert_eq!(s.violation, None);
        assert!(holds(&m, &s, "table_matches_log") && holds(&m, &s, "table_consistent"));
        assert!(
            !s.nodes[1].cache.is_some_and(|c| c.until > i16::from(s.t)),
            "node 1 was admitted"
        );
        assert!(
            s.issued.iter().any(|(_, n, _)| *n == 2),
            "node 2 was not granted: {:?}",
            s.issued
        );
    }
}

#[test]
fn refused_answers_across_a_hold_and_a_takeover_are_clean() {
    let m = LockModel {
        max_tick: 7,
        scripts: owner_locks(),
        max_late: 1,
        ..refusing()
    };
    let start = cat(&[&LAPSED, &LATE_WAITS]);
    exhausts(
        "refused",
        &from(&m, &start),
        &[],
        &["late_refused", "hold_answer"],
    );
    fails(
        "refused/row-stands",
        &from(
            &LockModel {
                refused_rows_stand: true,
                ..m
            },
            &start,
        ),
        "table_consistent",
    );
}
