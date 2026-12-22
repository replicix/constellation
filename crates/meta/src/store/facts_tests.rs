//! What a commit says of the log beside the namespace (`store::facts`).

use super::*;
use crate::floor::FloorPins;
use crate::mutate::MutateOp;
use crate::replay::TouchSet;
use crate::store::inbox::CompletedOutcome;
use crate::{execute_mutate as execute, MetaStore};
use constellation_fs_core::types::ROOT_INO;
use constellation_types::Code;

type Tree = BTreeMap<Vec<u8>, Vec<u8>>;

fn rid(seq: u64) -> Rid {
    Rid {
        node: 7,
        incarnation: 2,
        seq,
    }
}

fn ack(n: u64, i: u32) -> InboxAck {
    InboxAck {
        epoch: 3,
        node: 7,
        n,
        i,
    }
}

fn run(meta: &Meta, seq: u64) {
    let op = MutateOp::Create {
        parent: ROOT_INO,
        name: format!("f{seq}"),
        ino: (1 << 40) | (seq + 1),
        mode: 0o644,
        uid: 0,
        gid: 0,
    };
    execute(meta, &op, Some(rid(seq))).expect("create");
}

fn ship(meta: &Meta, at: u64) {
    let rows = meta.take_journal(usize::MAX).expect("journal");
    let seqs: Vec<u64> = rows.iter().map(|(seq, _)| *seq).collect();
    meta.ack_journal_rows_at(&seqs, at).expect("ack");
}

/// One publish that lands: the tree it leaves, from the tree `base` it edits
/// (`None`: built whole).
fn publish(meta: &Meta, base: Option<&Tree>) -> Option<Tree> {
    let (facts, changed) = meta
        .read_for_publish(|snap, changed| -> Result<_, MetaError> {
            Ok((
                meta.log_facts_at(snap, changed, base.is_none())?,
                changed.clone(),
            ))
        })
        .expect("facts");
    let facts = facts?;
    let mut tree: Tree = match base.filter(|_| !facts.whole) {
        Some(base) => base
            .iter()
            .filter(|(k, _)| k[0] == OUTCOME)
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect(),
        None => Tree::new(),
    };
    for (k, v) in &facts.outcomes {
        match v {
            Some(v) => tree.insert(k.clone(), v.clone()),
            None => tree.remove(k),
        };
    }
    tree.extend(facts.small.clone());
    meta.log_facts_landed(&changed, &facts);
    Some(tree)
}

fn parse(at: u64, tree: &Tree) -> Result<LoadedFacts, MetaError> {
    LoadedFacts::parse(
        at,
        tree.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
    )
}

thread_local! {
    /// The transaction of a load that fails, counted down.
    static FAIL_LOAD_AT: std::cell::Cell<Option<u32>> = const { std::cell::Cell::new(None) };
}

pub(super) fn fail_load() -> Result<(), MetaError> {
    let left = FAIL_LOAD_AT.get();
    FAIL_LOAD_AT.set(left.and_then(|n| n.checked_sub(1)));
    match left {
        Some(0) => Err(MetaError::Invalid("the test stops the load".into())),
        _ => Ok(()),
    }
}

fn load(at: u64, tree: Option<&Tree>) -> Meta {
    let meta = Meta::open_in_memory().expect("open");
    meta.begin_bootstrap().expect("begin");
    let facts = tree.map(|t| parse(at, t).expect("facts"));
    meta.load_log_facts(at, facts).expect("load");
    meta.set_applied_seq(at).expect("position");
    meta.finish_bootstrap().expect("finish");
    meta
}

#[test]
fn a_loaded_store_answers_as_the_publisher_does() {
    let a = Meta::open_in_memory().expect("open");
    for seq in [0, 63, 64, 255, 256, 1000] {
        run(&a, seq);
    }
    a.journal_inbox_refusal(rid(65), Code::Exists, ack(4, 2), None)
        .expect("refusal");
    let floor = FloorPins {
        floor: 60,
        pins: vec![(3, 3)],
    };
    a.journal_requester_floor(7, 2, &floor).expect("floor");
    ship(&a, 9);

    let tree = publish(&a, None).expect("nothing to wait for");
    let b = load(9, Some(&tree));
    for seq in [0, 63, 64, 255, 256, 1000] {
        assert_eq!(
            b.completed_outcome(rid(seq)).expect("read"),
            Some(CompletedOutcome::Executed { position: 0 }),
            "{seq}"
        );
    }
    for seq in [1, 62, 66, 254, 257, 999] {
        assert_eq!(b.completed_outcome(rid(seq)).expect("read"), None, "{seq}");
    }
    assert_eq!(b.refused_code(rid(65)).expect("read"), Some(Code::Exists));
    assert_eq!(b.inbox_ack(3, 7).expect("read"), Some(ack(4, 2)));
    assert_eq!(b.requester_floor(7, 2).expect("read"), Some(floor));
    assert!(b.log_facts_whole().expect("read"));
    assert_eq!(publish(&b, None), Some(tree), "it says the same again");
}

#[test]
fn what_has_not_shipped_is_left_out_and_follows_when_it_has() {
    let a = Meta::open_in_memory().expect("open");
    {
        let _armed = a.pending_inbox_ack(ack(4, 1));
        run(&a, 1);
    }
    ship(&a, 1);
    let tree = publish(&a, None).expect("facts");
    for (seq, at) in [(2, ack(4, 2)), (3, ack(5, 0))] {
        let _armed = a.pending_inbox_ack(at);
        run(&a, seq);
    }
    // The publish finds nothing new, and says so again after the ship.
    let tree = publish(&a, Some(&tree)).expect("facts");
    let b = load(1, Some(&tree));
    assert!(b.completed_outcome(rid(1)).expect("read").is_some());
    assert_eq!(b.completed_outcome(rid(2)).expect("read"), None);
    assert_eq!(b.inbox_ack(3, 7).expect("read"), Some(ack(4, 1)));

    ship(&a, 2);
    let tree = publish(&a, Some(&tree)).expect("facts");
    let b = load(2, Some(&tree));
    assert!(b.completed_outcome(rid(2)).expect("read").is_some());
    assert!(b.completed_outcome(rid(3)).expect("read").is_some());
    assert_eq!(b.inbox_ack(3, 7).expect("read"), Some(ack(5, 0)));
}

#[test]
fn an_unshipped_first_position_of_a_batch_leaves_the_batch_before() {
    let a = Meta::open_in_memory().expect("open");
    a.journal_inbox_ack(ack(4, 3), None).expect("ack");
    ship(&a, 1);
    a.journal_inbox_ack(ack(5, 0), None).expect("ack");
    let b = load(1, publish(&a, None).as_ref());
    let known = b.inbox_ack(3, 7).expect("read").expect("a position");
    assert!(known.covers(4, 3) && !known.covers(5, 0), "{known:?}");

    let first = Meta::open_in_memory().expect("open");
    first.journal_inbox_ack(ack(0, 0), None).expect("ack");
    let b = load(0, publish(&first, None).as_ref());
    assert_eq!(b.inbox_ack(3, 7).expect("read"), None);
}

/// A new store knows what the log said: nothing. One loaded by a caller that
/// says nothing of the facts does not.
#[test]
fn a_load_that_never_names_the_facts_leaves_them_unknown() {
    let meta = Meta::open_in_memory().expect("open");
    assert!(meta.log_facts_whole().expect("read"));
    meta.begin_bootstrap().expect("begin");
    meta.finish_bootstrap().expect("finish");
    assert!(!meta.log_facts_whole().expect("read"));
}

/// The keys are spelled out here: a comparison of two replicas' facts does
/// not see a row that neither carries.
#[test]
fn every_kind_of_tail_and_stream_row_is_carried() {
    let rows = [
        "deleg_fill:5:2",
        "deleg_log_idx:5",
        "deleg_void_cut:5",
        "member_extent:3",
        "member_named:3",
        "member_reship:3",
        "member_reshipped:3",
        "member_settled_below",
        "member_shipped:3",
        "member_through:3",
        "retired:3:9",
        "trim_mark:0000000000000003:00000001",
        "trims_upto:0000000000000003",
    ];
    let a = Meta::open_in_memory().expect("open");
    for key in rows {
        a.kv_set(key, "1").expect("set");
    }
    let b = load(0, publish(&a, None).as_ref());
    for key in rows {
        assert_eq!(b.kv_get(key).expect("read").as_deref(), Some("1"), "{key}");
    }
}

/// A delegate's stream reaches as far as the log has it, not as far as the
/// root has appended it; and a generation is over once the log ends it.
#[test]
fn an_unshipped_append_or_end_of_a_stream_is_left_out() {
    let a = Meta::open_in_memory().expect("open");
    let gen = (3 << 32) | 1;
    let append = |idx: u64| {
        {
            let position = crate::session::Position::ZERO;
            let _g = journal::PendingDelegate::set(gen, Some(idx), position);
            run(&a, idx);
        }
        a.note_log_idx(gen, idx).expect("index");
    };
    append(1);
    append(2);
    ship(&a, 1);
    append(3);
    append(4);
    assert_eq!(a.log_stream_idx(gen).expect("read"), 4, "setup");
    let b = load(1, publish(&a, None).as_ref());
    assert_eq!(b.log_stream_idx(gen).expect("read"), 2);

    ship(&a, 2);
    let end = LogRecord::DelegateNodeEnded {
        node: 7,
        gen,
        through: 4,
    };
    a.apply_records_journaled(&[end]).expect("journal");
    assert_eq!(a.void_cut(gen).expect("read"), Some(4), "setup");
    let b = load(2, publish(&a, None).as_ref());
    assert_eq!(b.log_stream_idx(gen).expect("read"), 4);
    assert_eq!(b.void_cut(gen).expect("read"), None);

    ship(&a, 3);
    let b = load(3, publish(&a, None).as_ref());
    assert_eq!(b.void_cut(gen).expect("read"), Some(4));
}

/// The first commit after a restart is built from every row, and leaves out
/// one that has not shipped: the next, an edit of it, has it.
#[test]
fn a_row_the_first_commit_after_a_restart_left_out_follows() {
    let dir = tempfile::tempdir().expect("dir");
    let db = dir.path().join("m.db");
    run(&Meta::open(&db).expect("open"), 1);
    let a = Meta::open(&db).expect("reopen");
    let tree = publish(&a, None).expect("facts");
    let b = load(0, Some(&tree));
    assert_eq!(b.completed_outcome(rid(1)).expect("read"), None);
    ship(&a, 1);
    let tree = publish(&a, Some(&tree)).expect("facts");
    let b = load(1, Some(&tree));
    assert!(b.completed_outcome(rid(1)).expect("read").is_some());
}

/// Edits of the last tree and a tree of every row are the same tree, whatever
/// ran, shipped and was pruned in between, also past the cap on the changed
/// blocks.
#[test]
fn an_edited_tree_is_the_tree_of_every_row() {
    let a = Meta::open_in_memory().expect("open");
    let mut tree = publish(&a, None).expect("facts");
    let now = constellation_fs_core::types::now_ns() / 1_000_000;
    let mut next = 0;
    for round in 1..12u64 {
        for _ in 0..100 {
            run(&a, next);
            next += 1;
        }
        if round % 3 != 0 {
            ship(&a, round);
        }
        if round % 4 == 0 {
            let floor = FloorPins {
                floor: next - 150,
                pins: vec![(5, 5)],
            };
            a.journal_requester_floor(7, 2, &floor).expect("floor");
            ship(&a, round);
            assert!(a.prune_completed(now + 10_000_000, 1).expect("prune") > 0);
        }
        if round == 7 {
            for n in 0..=CHANGED_MAX as u64 {
                a.completed.lock().new.note((9, 1, n));
            }
        }
        tree = publish(&a, Some(&tree)).expect("facts");
        let facts = a
            .read_for_publish(|snap, changed| a.log_facts_at(snap, changed, true))
            .expect("facts")
            .expect("facts");
        let mut all = facts.small;
        all.extend(
            facts
                .outcomes
                .into_iter()
                .filter_map(|(k, v)| Some((k, v?))),
        );
        assert_eq!(tree, all, "round {round}");
    }
}

/// A publish that did not land loses no change.
#[test]
fn a_publish_that_did_not_land_is_made_up_for() {
    let a = Meta::open_in_memory().expect("open");
    let tree = publish(&a, None).expect("facts");
    run(&a, 1);
    ship(&a, 1);
    let lost = a
        .read_for_publish(|snap, changed| a.log_facts_at(snap, changed, false))
        .expect("facts")
        .expect("facts");
    assert_eq!(lost.outcomes.len(), 1);
    // Another row of the same block, while the commit is on its way.
    let (facts, changed) = a
        .read_for_publish(|snap, changed| -> Result<_, MetaError> {
            Ok((a.log_facts_at(snap, changed, false)?, changed.clone()))
        })
        .expect("facts");
    run(&a, 2);
    ship(&a, 2);
    a.log_facts_landed(&changed, &facts.expect("facts"));
    let tree = publish(&a, Some(&tree)).expect("facts");
    let b = load(2, Some(&tree));
    assert!(b.completed_outcome(rid(1)).expect("read").is_some());
    assert!(b.completed_outcome(rid(2)).expect("read").is_some());
}

/// Entries that are missing, of another position or format, or damaged are an
/// error, never taken for facts that are empty or that no commit has.
#[test]
fn facts_that_cannot_be_read_are_an_error() {
    let a = Meta::open_in_memory().expect("open");
    run(&a, 1);
    ship(&a, 1);
    let good = publish(&a, None).expect("facts");
    parse(1, &good).expect("good facts");

    let mut headless = good.clone();
    headless.remove(HEADER);
    let mut damaged = good.clone();
    damaged.insert(outcome_key((7, 2, 0)), vec![1, 2]);
    let mut strange = good.clone();
    strange.insert(local_key(b"holder_epoch"), b"1".to_vec());
    let mut unknown = good.clone();
    unknown.insert(b"z".to_vec(), Vec::new());
    let mut newer = good.clone();
    let format = postcard::to_allocvec(&(FACTS_FORMAT + 1, 1u64)).expect("encode");
    newer.insert(HEADER.to_vec(), format);
    for (what, at, tree) in [
        ("empty", 1, &Tree::new()),
        ("another position", 2, &good),
        ("no header", 1, &headless),
        ("a damaged entry", 1, &damaged),
        ("a row no commit carries", 1, &strange),
        ("an unknown entry", 1, &unknown),
        ("another format", 1, &newer),
    ] {
        assert!(parse(at, tree).is_err(), "{what}");
    }
    let facts = parse(1, &good).expect("facts");
    let b = Meta::open_in_memory().expect("open");
    b.begin_bootstrap().expect("begin");
    b.load_log_facts(2, Some(facts))
        .expect_err("a load at another position");
}

/// A commit from before there were facts: the store knows that it does not
/// know them, and a commit it publishes says no more.
#[test]
fn a_commit_without_facts_leaves_them_unknown() {
    let b = load(1, None);
    assert!(!b.log_facts_whole().expect("read"));
    let next = load(1, publish(&b, None).as_ref());
    assert!(!next.log_facts_whole().expect("read"));
}

/// A load that stops half-way leaves a store that never says it knows the
/// facts, and facts go only into a store that is being loaded.
#[test]
fn a_load_that_stops_leaves_the_facts_unknown() {
    let a = Meta::open_in_memory().expect("open");
    for block in 0..70 {
        run(&a, block * BLOCK_LEN);
    }
    a.journal_inbox_ack(ack(4, 2), None).expect("ack");
    ship(&a, 1);
    let tree = publish(&a, None).expect("facts");
    for at in 0..3 {
        let b = Meta::open_in_memory().expect("open");
        b.begin_bootstrap().expect("begin");
        FAIL_LOAD_AT.set(Some(at));
        b.load_log_facts(1, Some(parse(1, &tree).expect("facts")))
            .expect_err("the load goes on");
        assert!(!b.log_facts_whole().expect("read"), "{at}");
        assert_eq!(b.inbox_ack(3, 7).expect("read"), None, "{at}");
    }
    assert_eq!(FAIL_LOAD_AT.get(), None, "a load has more steps");
    let b = Meta::open_in_memory().expect("open");
    b.load_log_facts(1, Some(parse(1, &tree).expect("facts")))
        .expect_err("facts for a store in use");
}

/// What the open read of the log's facts is read again once they are in:
/// the log after the commit is replayed on the same store.
#[test]
fn a_loaded_store_goes_by_its_facts_at_once() {
    let a = Meta::open_in_memory().expect("open");
    let gen = (3 << 32) | 1;
    let dropped = LogRecord::DropHeld {
        ino: 5,
        chunks: Vec::new(),
        rolled_back: vec![((1, 40), None)],
        fills: vec![(6, 1)],
        queued: Vec::new(),
    };
    let end = LogRecord::DelegateNodeEnded {
        node: 7,
        gen,
        through: 4,
    };
    a.apply_segment_rows(1, 2, 9, &[], &[], &[dropped, end], &TouchSet::default())
        .expect("apply");
    let b = load(1, publish(&a, None).as_ref());
    assert!(b.any_retired.load(Ordering::Relaxed));
    assert!(b.any_stream_fill.load(Ordering::Relaxed));
    assert_eq!(b.session().void_cut(gen), a.session().void_cut(gen));
    assert_eq!(b.session().void_cut(gen), Some(4), "setup");
}

/// A row that does not decode stops no commit. The commit goes without it
/// and says that its facts are not whole, now and in every edit after it.
#[test]
fn a_row_that_does_not_decode_makes_the_facts_not_whole() {
    let a = Meta::open_in_memory().expect("open");
    for seq in [1, 300] {
        run(&a, seq);
    }
    ship(&a, 1);
    let mut tree = publish(&a, None).expect("facts");
    assert_eq!(a.facts_unreadable(), 0);
    let mut tx = a.db.write_tx();
    a.completed.put(&mut tx, rid(2), vec![1, 2]);
    tx.commit().expect("commit");
    for (round, base) in [true, true, false].into_iter().enumerate() {
        run(&a, 600 + round as u64);
        ship(&a, 2 + round as u64);
        tree = publish(&a, base.then_some(&tree)).expect("facts");
        assert_eq!(a.facts_unreadable(), 1, "round {round}");
        let b = load(2 + round as u64, Some(&tree));
        assert!(!b.log_facts_whole().expect("read"), "round {round}");
        assert!(b.completed_outcome(rid(1)).expect("read").is_some());
        assert_eq!(b.completed_outcome(rid(2)).expect("read"), None);
        assert!(b.outcome_trimmed(rid(2)).expect("read"), "it ran");
        assert!(b.completed_outcome(rid(300)).expect("read").is_some());
    }
    let mut tx = a.db.write_tx();
    a.completed.drop_row(&mut tx, rid(2));
    tx.commit().expect("commit");
    let tree = publish(&a, Some(&tree)).expect("facts");
    assert_eq!(a.facts_unreadable(), 0);
    assert!(load(4, Some(&tree)).log_facts_whole().expect("read"));
    // A row of the other kind.
    a.kv_set("inbox_ack:zz", "x").expect("set");
    let tree = publish(&a, Some(&tree)).expect("facts");
    assert_eq!(a.facts_unreadable(), 1);
    assert!(!load(4, Some(&tree)).log_facts_whole().expect("read"));
}

/// A cut the log has already is carried while another end of the same
/// generation waits to ship; the position of the log never goes back.
#[test]
fn what_the_log_has_is_kept_over_a_later_row() {
    let a = Meta::open_in_memory().expect("open");
    let gen = (3 << 32) | 1;
    let end = |through| LogRecord::DelegateNodeEnded {
        node: 7,
        gen,
        through,
    };
    a.apply_segment_rows(1, 2, 9, &[], &[], &[end(6)], &TouchSet::default())
        .expect("apply");
    a.apply_records_journaled(&[end(4)]).expect("journal");
    let b = load(1, publish(&a, None).as_ref());
    assert_eq!(b.void_cut(gen).expect("read"), Some(6));

    let pos = |epoch, jseq| crate::session::JournalPos { epoch, jseq };
    a.ack_shipped(&[], 2, Some(pos(3, 5))).expect("ack");
    a.ack_shipped(&[], 3, Some(pos(2, 90))).expect("ack");
    assert_eq!(a.applied_pos(), Some(pos(3, 5)));
}

/// The claim marker and a `DropHeld` say what the log does not say yet.
#[test]
fn a_publish_waits_for_the_marker_and_for_a_drop() {
    let marker = LogRecord::TailFollowsThrough {
        prev_epoch: 1,
        through: 0,
    };
    let drop = LogRecord::DropHeld {
        ino: 5,
        chunks: Vec::new(),
        rolled_back: Vec::new(),
        fills: Vec::new(),
        queued: Vec::new(),
    };
    for (record, shown) in [(marker, false), (drop, true)] {
        let a = Meta::open_in_memory().expect("open");
        a.apply_records_journaled(std::slice::from_ref(&record))
            .expect("journal");
        assert_eq!(publish(&a, None), None, "{record:?}");
        assert_eq!(a.publish_waits_for_drop(), shown);
        ship(&a, 1);
        assert!(!a.publish_waits_for_drop(), "it has shipped");
        assert!(publish(&a, None).is_some(), "{record:?}");
    }
}

/// A store whose namespace is rebuilt from a commit after a gap in the log
/// takes over what the commit says, and knows all of it only if the two
/// together do.
#[test]
fn a_rebuilt_store_takes_over_the_facts() {
    let a = Meta::open_in_memory().expect("open");
    a.apply_segment(1, 1, &[ack(4, 2).record()], &TouchSet::default())
        .expect("apply");
    let dropped = LogRecord::DropHeld {
        ino: 5,
        chunks: Vec::new(),
        rolled_back: vec![((1, 40), None)],
        fills: vec![(6, 1)],
        queued: Vec::new(),
    };
    a.apply_segment(2, 1, &[dropped], &TouchSet::default())
        .expect("apply");
    let tree = publish(&a, None).expect("facts");

    let side = load(2, Some(&tree));
    let b = Meta::open_in_memory().expect("open");
    b.replace_ns_from_rebuilt(&side, &Default::default())
        .expect("rebuild");
    assert_eq!(b.inbox_ack(3, 7).expect("read"), Some(ack(4, 2)));
    assert_eq!(b.stream_fills_past(6, 0).expect("read"), 1);
    assert!(b.any_retired.load(std::sync::atomic::Ordering::Relaxed));
    assert!(b.log_facts_whole().expect("read"));
    assert_eq!(publish(&b, None), Some(tree));

    // From a commit without facts: known only where the log it applied
    // itself reaches that commit.
    let blind = load(2, None);
    for (applied, whole) in [(1, false), (2, true)] {
        let c = Meta::open_in_memory().expect("open");
        c.set_applied_seq(applied).expect("position");
        c.replace_ns_from_rebuilt(&blind, &Default::default())
            .expect("rebuild");
        assert_eq!(c.log_facts_whole().expect("read"), whole, "{applied}");
    }
}

/// What the publisher trimmed, and what a sequencer could not vouch for, are
/// not run again by who starts from its commit; what is above the mark is.
#[test]
fn a_loaded_store_knows_what_was_trimmed() {
    let a = Meta::open_in_memory().expect("open");
    for seq in 1..=4 {
        run(&a, seq);
    }
    let floor = FloorPins {
        floor: 9,
        pins: vec![(3, 3)],
    };
    a.journal_requester_floor(7, 2, &floor).expect("floor");
    a.journal_unvouched(rid(20)).expect("journal");
    ship(&a, 1);
    a.journal_unvouched(rid(21)).expect("journal");
    let now = constellation_fs_core::types::now_ns() / 1_000_000;
    assert_eq!(a.prune_completed(now + 10_000_000, 1).expect("prune"), 3);
    let b = load(1, publish(&a, None).as_ref());
    assert!(!b.trims_unscoped());
    let doubted = |seq| b.outcome_trimmed(rid(seq)).expect("read");
    assert_eq!(
        (1..=22).filter(|s| doubted(*s)).collect::<Vec<_>>(),
        [1, 2, 4, 20]
    );
    assert!(b.unvouched_in_log(rid(20)).expect("read"), "at once");

    let old = load(1, None);
    assert!(old.trims_unscoped(), "a commit without facts says nothing");
}
