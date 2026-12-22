//! `is_done` does not mean exhausted, and `timeout` does not stop a
//! one-thread search (the default): what Stateright 0.31 does at each stop,
//! and that `assert_exhausted` rejects the cut-off searches.

use constellation_model::exhaustive::{assert_exhausted, Caps};
use stateright::{Checker, HasDiscoveries, Model, Path, Property};
use std::time::{Duration, Instant};

/// A binary tree of depth `last`; at 40 far too large to walk.
struct Tree {
    last: u32,
    /// Whether every property can be witnessed.
    all_witnessed: bool,
}

impl Model for Tree {
    type State = (u32, u64);
    type Action = u64;

    fn init_states(&self) -> Vec<Self::State> {
        vec![(0, 0)]
    }

    fn actions(&self, s: &Self::State, actions: &mut Vec<u64>) {
        if s.0 < self.last {
            actions.extend([0, 1]);
        }
    }

    fn next_state(&self, s: &Self::State, bit: u64) -> Option<Self::State> {
        Some((s.0 + 1, s.1 * 2 + bit))
    }

    fn properties(&self) -> Vec<Property<Self>> {
        // `early` is witnessed at once; `late`, when it cannot be, keeps
        // the search going.
        vec![
            Property::sometimes("early", |_, s: &(u32, u64)| s.0 == 2),
            Property::sometimes("late", |m: &Self, s: &(u32, u64)| {
                m.all_witnessed && s.0 == 3
            }),
        ]
    }
}

const HUGE: Tree = Tree {
    last: 40,
    all_witnessed: false,
};
const LONG: Duration = Duration::from_secs(600);

fn caps(states: usize, depth: Option<usize>, timeout: Duration) -> Caps {
    Caps {
        states,
        depth,
        timeout,
    }
}

/// Searches `model` under `caps`, asserts `is_done`, then
/// `assert_exhausted`.
fn search(model: Tree, threads: usize, caps: Caps) {
    let started = Instant::now();
    let mut builder = model
        .checker()
        .threads(threads)
        .target_state_count(caps.states)
        .timeout(caps.timeout);
    if let Some(depth) = caps.depth {
        builder = builder.target_max_depth(depth);
    }
    let checker = builder.spawn_bfs().join();
    assert!(checker.is_done(), "is_done");
    assert_exhausted("tree", &checker, started, caps);
}

#[test]
fn a_finished_search_is_exhausted() {
    search(
        Tree {
            last: 8,
            all_witnessed: false,
        },
        1,
        caps(10_000, Some(100), LONG),
    );
}

/// With several threads the timeout does stop the search, and it then calls
/// itself done.
#[test]
#[should_panic(expected = "the time limit")]
fn a_timed_out_search_is_done_but_not_exhausted() {
    search(HUGE, 2, caps(usize::MAX, None, Duration::from_secs(1)));
}

#[test]
#[should_panic(expected = "the state limit")]
fn a_search_at_its_state_cap_is_done_but_not_exhausted() {
    search(HUGE, 1, caps(10_000, None, LONG));
}

#[test]
#[should_panic(expected = "the depth limit")]
fn a_search_at_its_depth_cap_is_done_but_not_exhausted() {
    search(
        Tree {
            last: 8,
            all_witnessed: false,
        },
        1,
        caps(10_000, Some(5), LONG),
    );
}

#[test]
#[should_panic(expected = "a discovery for every property")]
fn a_search_with_every_property_discovered_is_not_exhausted() {
    search(
        Tree {
            last: 8,
            all_witnessed: true,
        },
        1,
        caps(10_000, None, LONG),
    );
}

/// A worker meets the closed market only when it runs out of work or shares
/// some, and one thread shares none: the timeout passes and the search runs
/// on to the state cap. In a one-thread search only the state and depth caps
/// bound anything.
///
/// The worker must have its first job before the market closes, or it ends
/// with the initial state alone: hence the long timeout, and the slow visit
/// that keeps the search running well past it.
#[test]
fn the_timeout_does_not_stop_a_one_thread_search() {
    let timeout = Duration::from_millis(500);
    let started = Instant::now();
    let checker = HUGE
        .checker()
        .visitor(|_: Path<(u32, u64), u64>| std::thread::sleep(Duration::from_millis(1)))
        .target_state_count(2_000)
        .timeout(timeout)
        .spawn_bfs()
        .join();
    assert!(started.elapsed() > timeout);
    assert!(checker.state_count() >= 2_000, "it ran to the state cap");
}

/// `finish_when` stops the search far below every cap; it is done, and the
/// counts do not show it.
#[test]
fn a_search_finished_by_discoveries_is_done_and_passes_the_counts() {
    let started = Instant::now();
    let caps = caps(1 << 40, None, LONG);
    let checker = HUGE
        .checker()
        .finish_when(HasDiscoveries::AnyOf(["early"].into()))
        .target_state_count(caps.states)
        .timeout(caps.timeout)
        .spawn_bfs()
        .join();
    assert!(checker.is_done());
    assert!(
        checker.state_count() < 10_000,
        "stopped long before the end"
    );
    assert!(checker.discovery("early").is_some());
    assert_exhausted("tree", &checker, started, caps);
}
