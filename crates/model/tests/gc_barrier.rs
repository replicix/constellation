//! Garbage collection with tombstones and a log barrier (plan 46), one rule set
//! after the other. Each clean search runs to its end, and beside it stand the
//! rules that it needs: without one, the same model loses something.

use constellation_model::exhaustive::{assert_exhausted, Caps};
use constellation_model::gc_barrier::{chunks, inbox, rows};
use stateright::{Checker, HasDiscoveries, Model};
use std::fmt::Debug;
use std::hash::Hash;
use std::time::{Duration, Instant};

fn assert_clean<M>(label: &str, m: M)
where
    M: Model + Send + Sync + 'static,
    M::State: Clone + PartialEq + Send + Sync + Hash + Debug,
    M::Action: Clone + PartialEq + Debug,
{
    let caps = Caps::time(Duration::from_secs(900));
    let started = Instant::now();
    let checker = m
        .checker()
        .threads(4)
        .finish_when(HasDiscoveries::AnyFailures)
        .timeout(caps.timeout)
        .spawn_bfs()
        .join();
    // The path first: it says more than that the search ended early.
    checker.assert_properties();
    assert_exhausted(label, &checker, started, caps);
}

/// The shortest way to break `property`; with `RECORD_TRACES` set it is only
/// printed.
fn assert_found<M>(label: &str, m: M, property: &'static str, len: usize)
where
    M: Model + Send + Sync + 'static,
    M::State: Clone + PartialEq + Send + Sync + Hash + Debug,
    M::Action: Clone + PartialEq + Debug,
{
    // One thread finds a shortest path. The states end this search in any case.
    let checker = m
        .checker()
        .finish_when(HasDiscoveries::AnyOf([property].into()))
        .target_state_count(20_000_000)
        .spawn_bfs()
        .join();
    let path = checker.discovery(property).map(|path| path.into_actions());
    let found = path.as_ref().map(Vec::len);
    println!("TRACE {label}|{property}|{found:?}|{path:?}");
    if std::env::var_os("RECORD_TRACES").is_none() {
        assert_eq!(found, Some(len), "{label}: another path, or none");
    }
}

macro_rules! clean {
    ($name:ident, $model:expr) => {
        #[test]
        fn $name() {
            assert_clean(stringify!($name), $model);
        }
    };
    ($name:ident, $model:expr, $why:literal) => {
        #[test]
        #[ignore = $why]
        fn $name() {
            assert_clean(stringify!($name), $model);
        }
    };
}

macro_rules! red {
    ($name:ident, $model:expr, [$($knob:ident)+], $property:literal, $len:literal) => {
        #[test]
        fn $name() {
            let mut m = $model;
            m.symmetric = false;
            $( m.knobs.$knob = true; )+
            assert_found(stringify!($name), m, $property, $len);
        }
    };
}

/// The key, the condemned list and the barrier; the same for commits.
mod chunk {
    use super::*;
    use chunks::Chunks;

    fn commits(mut m: Chunks) -> Chunks {
        m.commits = true;
        m
    }

    fn absent(mut m: Chunks) -> Chunks {
        m.absent = true;
        m
    }

    fn with(mut m: Chunks, set: impl Fn(&mut chunks::Knobs)) -> Chunks {
        set(&mut m.knobs);
        m
    }

    clean!(one_collector, Chunks::new(1, 1, 3));
    clean!(two_collectors, Chunks::new(2, 1, 2));
    clean!(two_commits, commits(Chunks::new(2, 1, 2)));
    clean!(four_rounds, Chunks::new(1, 2, 4), "0.4 M states");
    clean!(two_writers, Chunks::new(2, 2, 3), "6 M states");
    clean!(two_publishers, commits(Chunks::new(2, 2, 3)), "12 M states");
    clean!(
        four_rounds_of_two,
        Chunks::new(2, 2, 4),
        "tens of M states, minutes"
    );
    clean!(
        first_upload,
        absent(Chunks::new(2, 2, 3)),
        "several M states"
    );
    clean!(three_collectors, Chunks::new(3, 1, 3), "several M states");
    // How old the marking replica is makes no difference.
    clean!(
        old_first_mark,
        with(Chunks::new(2, 2, 3), |k| k.mark_lags = true),
        "several M states"
    );
    // The carried entry already does what these two are for.
    clean!(
        old_barrier_and_pointer,
        with(Chunks::new(2, 2, 3), |k| {
            k.old_barrier_accepted = true;
            k.epoch_not_checked = true;
        }),
        "6 M states"
    );

    const NAME: &str = "every_name_has_its_object";

    macro_rules! lost {
        ($name:ident, [$($knob:ident)+], $len:literal, $commits:literal) => {
            lost!($name, Chunks::new(2, 1, 3), [$($knob)+], $len, $commits);
        };
        ($name:ident, $model:expr, [$($knob:ident)+], $len:literal, $commits:literal) => {
            #[test]
            fn $name() {
                let mut m = $model;
                m.symmetric = false;
                $( m.knobs.$knob = true; )+
                assert_found(stringify!($name), m.clone(), NAME, $len);
                m.commits = true;
                assert_found(concat!(stringify!($name), "/commits"), m, NAME, $commits);
            }
        };
    }

    lost!(referenced_key_leaves_the_list, [referenced_leaves], 23, 23);
    lost!(names_since_on_an_old_mark, [referenced_leaves any_name_since mark_lags], 23, 23);
    lost!(carry_from_completed, [carry_from_completed], 17, 17);
    lost!(no_carry, [no_carry], 17, 17);
    lost!(no_barrier, [no_barrier], 13, 13);
    lost!(etag_of_new_head, [etag_of_new_head], 15, 15);
    lost!(unconditional_delete, [unconditional_delete], 15, 15);
    lost!(
        unconditional_upload,
        Chunks::new(1, 1, 2),
        [unconditional_upload],
        24,
        24
    );
    lost!(nonce_reused, Chunks::new(1, 1, 2), [nonce_reused], 23, 23);
    lost!(proof_over_two_rounds, [proof_over_two_rounds], 18, 18);
    lost!(listed_is_reused, [listed_is_reused], 13, 13);
    lost!(pointer_not_reread, [pointer_not_reread], 17, 17);
    lost!(proof_not_judged, [proof_not_judged], 13, 13);
    lost!(named_by_lagging_replica, [named_by_lagging_replica], 16, 16);

    red!(
        slots_freed,
        Chunks::new(1, 2, 1),
        [slots_freed],
        "an_answered_name_is_in_the_log",
        11
    );
    red!(
        tombstone_is_data,
        Chunks::new(1, 1, 1),
        [tombstone_is_data],
        "no_tombstone_is_read_as_data",
        20
    );
    red!(
        no_renewal,
        Chunks::new(1, 1, 2),
        [no_renewal],
        "a_named_key_leaves_the_list",
        13
    );
}

/// Rows outside the log: markers, the mount, a lost holder and its successor.
mod row {
    use super::*;
    use rows::Rows;

    fn lost(mut m: Rows) -> Rows {
        m.max_lost = 1;
        m
    }

    fn unasked(mut m: Rows) -> Rows {
        m.ends = false;
        m
    }

    fn with(mut m: Rows, set: impl Fn(&mut rows::Knobs)) -> Rows {
        set(&mut m.knobs);
        m
    }

    fn two_collectors() -> Rows {
        let mut m = lost(Rows::new(2, 1, 2));
        m.collectors = 2;
        m
    }

    clean!(one_row, Rows::new(2, 1, 1));
    clean!(one_lost_node, lost(Rows::new(2, 1, 2)), "3 M states");
    clean!(two_rows, lost(Rows::new(2, 2, 1)), "5 M states");
    clean!(two_collectors_one_lost, two_collectors(), "16 M states");
    clean!(
        two_rows_two_rounds,
        Rows::new(2, 2, 2),
        "41 M states, minutes"
    );
    clean!(
        three_nodes,
        unasked(lost(Rows::new(3, 1, 1))),
        "tens of M states, minutes"
    );

    /// Rules that the barrier makes needless here. In [`gc_round`], which has
    /// none, the first three each lose the chunk.
    ///
    /// [`gc_round`]: constellation_model::gc_round
    mod not_needed_beside_the_barrier {
        use super::*;

        macro_rules! spare {
            ($name:ident, [$($knob:ident)+]) => {
                #[test]
                #[ignore = "about 20 M states"]
                fn $name() {
                    let set = |k: &mut rows::Knobs| { $( k.$knob = true; )+ };
                    let m = unasked(with(two_collectors(), set));
                    assert_clean(stringify!($name), m);
                    let m = unasked(with(lost(Rows::new(2, 2, 1)), set));
                    assert_clean(concat!(stringify!($name), "/two_rows"), m);
                }
            };
        }

        spare!(no_second_listing, [no_second_listing]);
        spare!(tail_before_listing, [tail_before_listing]);
        spare!(forwards_left_out, [forwards_left_out]);
        spare!(old_round_goes_on, [old_barrier_accepted epoch_not_checked]);
        spare!(acked_at_least, [acked_at_least]);
        spare!(bytes_dropped, [bytes_dropped]);
        // The mount clears `acked` and carries `keep`. Either alone is enough.
        spare!(acked_carried, [acked_carried]);
        spare!(keep_cleared, [keep_cleared]);
    }

    const ROW: &str = "every_answered_row_has_its_object";

    macro_rules! row_lost {
        ($name:ident, [$($knob:ident)+], $len:literal) => {
            #[test]
            fn $name() {
                let mut m = unasked(lost(Rows::new(2, 1, 2)));
                m.symmetric = false;
                $( m.knobs.$knob = true; )+
                assert_found(stringify!($name), m, ROW, $len);
            }
        };
    }

    row_lost!(no_acknowledgement, [no_acknowledgement], 11);
    row_lost!(acked_any, [acked_any], 18);
    row_lost!(keep_ignored, [keep_ignored], 16);
    row_lost!(collect_before_in_force, [collect_before_in_force], 16);
    row_lost!(no_drain, [no_drain], 16);
    row_lost!(journal_left_out, [journal_left_out], 16);
    row_lost!(copies_left_out, [copies_left_out], 22);
    row_lost!(clean_with_rows, [clean_with_rows], 12);
    row_lost!(pointer_before_marker, [pointer_before_marker], 11);
    row_lost!(mount_keeps_only_acked, [acked_carried keep_cleared], 19);
    row_lost!(retired_without_keep, [retired_without_keep], 22);

    // The barrier voids the proof of a sender that no marker speaks for.
    red!(
        forward_of_a_retired_node,
        unasked(lost(Rows::new(2, 1, 2))),
        [no_barrier],
        "every_name_has_its_object",
        18
    );
    red!(
        shipped_unproven,
        unasked(lost(Rows::new(2, 1, 2))),
        [shipped_unproven],
        "every_name_has_its_object",
        18
    );

    /// A node acknowledges a round whose barrier it has not applied, and an
    /// earlier `keep` of its own names the key for another row. A retirement
    /// that takes it for the lost node's row loses that.
    #[test]
    fn keep_for_another_row() {
        use rows::Action::*;
        let steps = [
            Mount(0),
            Mount(0),
            Activate(0),
            Activate(0),
            ReadPointer(0),
            ReadPointer(0),
            Judge(0),
            Judge(1),
            Publish { c: 0, old: true },
            InForce(0),
            Journal(0),
            Journal(1),
            Drained(1),
            Collect(1),
            PutAck(1),
            InForce(1),
            Drained(1),
            AckLands(1),
            Ship { row: 1, node: 1 },
            Barrier(0),
            Collect(1),
            PutAck(1),
            Copy { row: 0, node: 1 },
            Lose(0),
            Retire(0),
            FirstListing(0),
            AckLands(1),
            SecondListing(0),
            Drop,
            Sweep(0),
            TombstoneLands,
        ];
        let walk = |early: bool, strict: bool| {
            let mut m = lost(Rows::new(2, 2, 1));
            m.knobs.ack_before_barrier = early;
            m.strict_retirement = strict;
            let mut s = m.init_states().remove(0);
            for (i, a) in steps.iter().enumerate() {
                s = m.next_state(&s, *a).ok_or(i)?;
            }
            Ok(!s.live && s.rows.iter().any(|r| r.answered))
        };
        assert_eq!(walk(true, false), Ok(true));
        let at = |a| steps.iter().position(|b| *b == a).expect("step");
        assert_eq!(walk(true, true), Err(at(Retire(0))));
        assert_eq!(walk(false, false), Err(at(InForce(0))));
    }

    /// With the retirement as it is to be, that acknowledgement is harmless.
    #[test]
    #[ignore = "31 M and 25 M states"]
    fn ack_before_barrier() {
        let mut m = unasked(with(two_collectors(), |k| k.ack_before_barrier = true));
        assert_clean("ack_before_barrier/two_collectors", m.clone());
        m = unasked(with(lost(Rows::new(2, 2, 1)), |k| {
            k.ack_before_barrier = true
        }));
        m.strict_retirement = true;
        assert_clean("ack_before_barrier/two_rows", m);
    }

    clean!(
        strict_retirement,
        {
            let mut m = lost(Rows::new(2, 2, 1));
            m.strict_retirement = true;
            m
        },
        "16 M states"
    );

    /// What the origin's bytes add: with `keep` in force nothing; without it
    /// they are what is left, while the origin lives.
    #[test]
    fn bytes_stand_in_for_keep() {
        let mut m = unasked(Rows::new(2, 1, 1));
        m.bytes_are_enough = true;
        m.knobs.keep_ignored = true;
        assert_clean("bytes_kept", m.clone());
        m.symmetric = false;
        m.knobs.bytes_dropped = true;
        assert_found("bytes_dropped", m, ROW, 16);
    }
}

/// Batches, rids and a successor that starts from the commit.
mod batch {
    use super::*;
    use inbox::{Action, Action::*, Inbox, Knobs};

    fn inbox_only() -> Inbox {
        let mut m = Inbox::new(2, 1, 2);
        m.p2p = false;
        m
    }

    clean!(one_operation, Inbox::new(1, 1, 1));
    clean!(two_operations, Inbox::new(2, 1, 1), "2 M states");
    clean!(two_takeovers, Inbox::new(1, 2, 1), "5 M states");
    clean!(two_batches, inbox_only(), "2 M states");
    // The outcomes in the commit are enough.
    clean!(
        no_positions,
        {
            let mut m = Inbox::new(2, 1, 1);
            m.knobs.no_positions = true;
            m
        },
        "2 M states"
    );
    clean!(
        batch_deleted,
        {
            let mut m = inbox_only();
            m.knobs.batch_deleted = true;
            m
        },
        "5 M states"
    );

    macro_rules! red_inbox {
        ($name:ident, [$($knob:ident)+], $property:literal, $len:literal) => {
            #[test]
            fn $name() {
                let mut m = Inbox::new(1, 1, 1);
                $( m.knobs.$knob = true; )+
                assert_found(stringify!($name), m, $property, $len);
            }
        };
    }

    red_inbox!(no_outcomes, [no_outcomes], "no_rid_runs_twice", 11);
    red_inbox!(
        tail_not_compared,
        [tail_not_compared],
        "no_rid_runs_twice",
        11
    );
    red_inbox!(
        tail_not_claimed,
        [tail_not_claimed],
        "no_answered_row_is_lost",
        8
    );

    /// Takes the steps: `Ok` with how often the first operation ran, or the
    /// step that a rule refuses.
    fn walk(knobs: Knobs, steps: &[Action]) -> Result<usize, usize> {
        let mut m = Inbox::new(2, 1, 2);
        m.knobs = knobs;
        let mut s = m.init_states().remove(0);
        for (i, a) in steps.iter().enumerate() {
            s = m.next_state(&s, *a).ok_or(i)?;
        }
        let first = |e: &&inbox::Entry| matches!(e, inbox::Entry::Ran(r) if r.rid == 0);
        Ok(s.log.iter().filter(first).count())
    }

    const KEY: inbox::Key = (0, 0);

    /// Node 0 runs the first batch; its outcome is in the log.
    const RUN: [Action; 7] = [
        Apply(0),
        SendBatch(0),
        BatchLands(0),
        Fetch(0, KEY),
        Run(0),
        Ship(0),
        Apply(0),
    ];
    const FRESH_HOLDER: [Action; 3] = [Commit, Bootstrap(1), TakeOver(1)];
    /// Its first segment, then the row.
    const SHIP: [Action; 3] = [Ship(1), Apply(1), Ship(1)];

    /// K11a: the batch is gone, and a late duplicate of its create lands after
    /// the second operation, at a holder that knows neither.
    #[test]
    fn late_duplicate_of_a_deleted_batch() {
        let second = [
            Answer(0),
            SendBatch(1),
            BatchLands(1),
            Consume(0, KEY),
            Fetch(0, (0, 1)),
            Run(0),
            Ship(0),
            Apply(0),
        ];
        let late = [BatchLands(0), Fetch(1, KEY), Run(1)];
        let steps = [&RUN[..], &second, &FRESH_HOLDER, &late, &SHIP].concat();
        let knobs = |batch_deleted, no_positions, no_outcomes| Knobs {
            batch_deleted,
            no_positions,
            no_outcomes,
            ..Knobs::default()
        };
        assert_eq!(walk(knobs(true, true, true), &steps), Ok(2));
        // Each of the three rules alone stops it, at its own step.
        let at = |a: Action| steps.iter().rposition(|b| *b == a).expect("step");
        assert_eq!(
            walk(knobs(true, false, true), &steps),
            Err(at(Fetch(1, KEY)))
        );
        assert_eq!(walk(knobs(true, true, false), &steps), Err(at(Ship(1))));
        // The second operation's create is the only one left to land.
        let tombstone = walk(knobs(false, true, true), &steps);
        assert!(tombstone.is_err(), "{tombstone:?}");
    }

    /// K11b: a crash before the tombstone. No request is late.
    #[test]
    fn batch_that_nobody_consumed() {
        let again = [Fetch(1, KEY), Run(1)];
        let steps = [&RUN[..], &FRESH_HOLDER, &again, &SHIP].concat();
        let knobs = |no_positions, no_outcomes| Knobs {
            no_positions,
            no_outcomes,
            ..Knobs::default()
        };
        assert_eq!(walk(knobs(true, true), &steps), Ok(2));
        let fetch = RUN.len() + FRESH_HOLDER.len();
        assert_eq!(walk(knobs(false, true), &steps), Err(fetch));
        assert_eq!(walk(knobs(true, false), &steps), Err(steps.len() - 1));
    }

    /// Positions alone don't help: the requester has no answer yet and sends
    /// the operation again under the new epoch.
    #[test]
    fn sent_again_under_the_next_epoch() {
        let again = [SendBatch(0), BatchLands(0), Fetch(1, (1, 0)), Run(1)];
        let steps = [&RUN[..], &FRESH_HOLDER, &again, &SHIP].concat();
        let knobs = |no_outcomes| Knobs {
            no_outcomes,
            ..Knobs::default()
        };
        assert_eq!(walk(knobs(true), &steps), Ok(2));
        assert_eq!(walk(knobs(false), &steps), Err(steps.len() - 1));
    }
}
