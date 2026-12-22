//! Whether a search saw every state.
//!
//! `Checker::is_done` alone does not say so: Stateright 0.31 closes the job
//! market when the time limit is reached, and a closed market counts as done.
//! A state or depth limit, or a counterexample for every property, ends a
//! search early as well. A search with one thread, on the other hand, never
//! looks at the clock: give a long one `threads(2)` or more.

use stateright::{Checker, Model};
use std::time::{Duration, Instant};

/// The stops the search was started with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Caps {
    /// `CheckerBuilder::target_state_count`; `usize::MAX` if it has none.
    pub states: usize,
    /// `CheckerBuilder::target_max_depth`.
    pub depth: Option<usize>,
    /// `CheckerBuilder::timeout`.
    pub timeout: Duration,
}

impl Caps {
    /// Only a time limit.
    pub const fn time(timeout: Duration) -> Self {
        Self {
            states: usize::MAX,
            depth: None,
            timeout,
        }
    }
}

/// Fails unless the search saw every state. Call it right after `join`:
/// `started` is when the search began, and the time since must be clearly below
/// the limit (nine tenths), so that a search that was cut off cannot pass.
#[track_caller]
pub fn assert_exhausted<M>(label: &str, checker: &impl Checker<M>, started: Instant, caps: Caps)
where
    M: Model,
    M::State: Clone + PartialEq,
    M::Action: Clone + PartialEq,
{
    let elapsed = started.elapsed();
    let (states, depth) = (checker.state_count(), checker.max_depth());
    println!(
        "{label}: {} unique states, {states} generated, depth {depth}, {elapsed:.1?} of {:?}",
        checker.unique_state_count(),
        caps.timeout
    );
    assert!(
        elapsed < caps.timeout * 9 / 10,
        "{label}: not exhausted, the time limit may have cut it off"
    );
    assert!(checker.is_done(), "{label}: the search is not done");
    assert!(
        states < caps.states,
        "{label}: not exhausted, the state limit cut it off"
    );
    assert!(
        caps.depth.is_none_or(|cap| depth < cap),
        "{label}: not exhausted, the depth limit cut it off"
    );
    let properties = checker.model().properties();
    let open = |name| checker.discovery(name).is_none();
    assert!(
        properties.iter().any(|p| open(p.name)),
        "{label}: not exhausted, a discovery for every property ends a search"
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use stateright::Property;

    /// Pairs of counters up to a bound.
    #[derive(Clone)]
    struct Grid(u32);

    impl Model for Grid {
        type State = (u32, u32);
        type Action = bool;

        fn init_states(&self) -> Vec<Self::State> {
            vec![(0, 0)]
        }

        fn actions(&self, _: &Self::State, out: &mut Vec<bool>) {
            out.extend([false, true]);
        }

        fn next_state(&self, s: &Self::State, first: bool) -> Option<Self::State> {
            let next = if first {
                (s.0 + 1, s.1)
            } else {
                (s.0, s.1 + 1)
            };
            (next.0.max(next.1) < self.0).then_some(next)
        }

        fn properties(&self) -> Vec<Property<Self>> {
            vec![Property::always("bounded", |m: &Self, s: &(u32, u32)| {
                s.0 < m.0
            })]
        }
    }

    const LARGE: Grid = Grid(100_000);

    /// With two threads: one alone would go on for ever.
    #[test]
    #[should_panic(expected = "the time limit")]
    fn cut_off_by_time() {
        let caps = Caps::time(Duration::from_millis(300));
        let started = Instant::now();
        let builder = LARGE.checker().threads(2).timeout(caps.timeout);
        let checker = builder.spawn_bfs().join();
        assert_exhausted("time", &checker, started, caps);
    }

    #[test]
    #[should_panic(expected = "the state limit")]
    fn cut_off_by_states() {
        let caps = Caps {
            states: 500,
            ..Caps::time(Duration::from_secs(60))
        };
        let started = Instant::now();
        let builder = LARGE.checker().timeout(caps.timeout);
        let checker = builder.target_state_count(500).spawn_bfs().join();
        assert_exhausted("states", &checker, started, caps);
    }

    #[test]
    #[should_panic(expected = "the depth limit")]
    fn cut_off_by_depth() {
        let caps = Caps {
            depth: Some(5),
            ..Caps::time(Duration::from_secs(60))
        };
        let started = Instant::now();
        let builder = LARGE.checker().timeout(caps.timeout);
        let checker = builder.target_max_depth(5).spawn_bfs().join();
        assert_exhausted("depth", &checker, started, caps);
    }

    #[test]
    fn exhausted() {
        let caps = Caps::time(Duration::from_secs(60));
        let started = Instant::now();
        let checker = Grid(20).checker().timeout(caps.timeout).spawn_bfs().join();
        assert_exhausted("all", &checker, started, caps);
    }
}
