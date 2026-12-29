//! What a commit says of the log beside the namespace (`store::facts`).

use super::*;
use crate::floor::FloorPins;
use crate::mutate::MutateOp;
use crate::replay::TouchSet;
use crate::store::inbox::CompletedOutcome;
use crate::{execute_mutate as execute, MetaStore};
use constellation_fs_core::types::ROOT_INO;
use constellation_types::Code;

pub(crate) type Tree = BTreeMap<Vec<u8>, Vec<u8>>;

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

/// Stored bytes that an older version wrote.
pub(crate) fn from_hex(hex: &str) -> Vec<u8> {
    let byte = |at| u8::from_str_radix(&hex[at..at + 2], 16).unwrap();
    (0..hex.len()).step_by(2).map(byte).collect()
}

/// One publish that lands: the tree it leaves, from the tree `base` it edits
/// (`None`: built whole).
pub(crate) fn publish(meta: &Meta, base: Option<&Tree>) -> Option<Tree> {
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

pub(crate) fn load(at: u64, tree: Option<&Tree>) -> Meta {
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
        "member_ahead:3:00000000000000000009",
        "member_extent:3:00000000000000000009",
        "member_named:3:9",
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

/// One for each row that ever shipped ahead in an epoch that ended: only this node's copies
/// are asked against them, and no commit grows by them.
#[test]
fn the_hash_of_a_row_that_shipped_ahead_is_not_carried() {
    let a = Meta::open_in_memory().expect("open");
    let bare = publish(&a, None);
    a.kv_set("member_ahead_row:3:00000000000000000009:0", "1")
        .expect("set");
    assert_eq!(publish(&a, None), bare);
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

/// Nor does one of which only an earlier try, or a later one, did not land:
/// each reads what changed in a block of its own.
#[test]
fn every_try_of_a_publish_reads_what_no_commit_has() {
    let read = |a: &Meta| {
        a.read_for_publish(|snap, changed| -> Result<_, MetaError> {
            let facts = a.log_facts_at(snap, changed, false)?.expect("facts");
            Ok((facts, changed.clone()))
        })
        .expect("facts")
    };
    for landed in [None, Some(0)] {
        let a = Meta::open_in_memory().expect("open");
        let tree = publish(&a, None).expect("facts");
        let tries: Vec<_> = (0..2)
            .map(|n| {
                run(&a, n * BLOCK_LEN);
                ship(&a, n + 1);
                read(&a)
            })
            .collect();
        if let Some((facts, changed)) = landed.map(|n: usize| &tries[n]) {
            a.log_facts_landed(changed, facts);
        }
        let tree = publish(&a, Some(&tree)).expect("facts");
        for n in 0..2 {
            let key = outcome_key(block_of(rid(n * BLOCK_LEN)));
            assert!(tree.contains_key(&key), "block {n}, landed: {landed:?}");
        }
    }
}

/// An outcome row that names its transaction's first journal row (one written
/// with other rows of the op) is carried as any other.
#[test]
fn a_row_with_its_transactions_head_is_carried() {
    let a = Meta::open_in_memory().expect("open");
    run(&a, 1);
    let mut tx = a.db.write_tx();
    a.journal_refusal_tx(&mut tx, rid(2), Code::Exists)
        .expect("refusal");
    tx.commit().expect("commit");
    let len = |seq: u64| {
        let row = a.db.read_tx().get(&a.completed, rid(seq).to_key());
        row.expect("read").expect("a row").len()
    };
    assert_eq!((len(1), len(2)), (24, 27), "setup");
    ship(&a, 1);
    let tree = publish(&a, None);
    assert!(a.facts_unreadable() == 0, "setup");
    let b = load(1, tree.as_ref());
    assert!(b.log_facts_whole().expect("read"));
    for seq in [1, 2] {
        let outcome = |m: &Meta| match m.completed_outcome(rid(seq)).expect("read") {
            Some(CompletedOutcome::Refused { code }) => Some(Some(code)),
            Some(CompletedOutcome::Executed { .. }) => Some(None),
            None => None,
        };
        assert!(outcome(&a).is_some(), "setup");
        assert_eq!(outcome(&b), outcome(&a), "{seq}");
        assert!(!b.unvouched(rid(seq)).expect("read"), "{seq}");
    }
}

/// A holder that started from the commit judges the rows of an ex-holder's
/// stream as one that applied the log: a rid refused before keeps its first
/// code, and its run is not appended over the refusal.
#[test]
fn a_loaded_store_keeps_a_refused_rids_first_code() {
    let a = Meta::open_in_memory().expect("open");
    a.journal_refusal(rid(1), Code::ReadOnly, None)
        .expect("refusal");
    ship(&a, 1);
    let b = load(1, publish(&a, None).as_ref());
    b.set_holder_epoch(2);
    let append = |rec: LogRecord| {
        b.apply_delegate_tx(&[rec], Some(rid(1)), 9, 1, Default::default())
            .is_ok()
    };
    assert!(!append(LogRecord::Completed { rid: rid(1) }));
    let code = Code::Exists;
    assert!(append(LogRecord::Refused { rid: rid(1), code }));
    let rows = b.take_journal(usize::MAX).expect("journal");
    let code = Code::ReadOnly;
    let first = LogRecord::Refused { rid: rid(1), code };
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].1, first);
    ship(&b, 2);
    let c = load(2, publish(&b, None).as_ref());
    assert_eq!(c.refused_code(rid(1)).expect("read"), Some(code));
}

/// More changes than are remembered: the next publish reads every row.
#[test]
fn more_changes_than_are_remembered_lose_none() {
    let a = Meta::open_in_memory().expect("open");
    let tree = publish(&a, None).expect("facts");
    run(&a, 1);
    ship(&a, 1);
    for n in 0..=CHANGED_MAX as u64 {
        a.completed.lock().new.note((9, 1, n));
    }
    let tree = publish(&a, Some(&tree)).expect("facts");
    assert!(tree.contains_key(&outcome_key(block_of(rid(1)))));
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
    a.apply_segment_rows(1, 2, 9, &[8, 9], &[], &[dropped, end], &TouchSet::default())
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
    a.ack_shipped(&[], 2, Some((pos(3, 5), &[]))).expect("ack");
    a.ack_shipped(&[], 3, Some((pos(2, 90), &[]))).expect("ack");
    assert_eq!(a.applied_pos().expect("read"), Some(pos(3, 5)));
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
    a.apply_segment_rows(2, 1, 9, &[9], &[], &[dropped], &TouchSet::default())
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

/// The continuation epochs a node is in are its own word, not the log's: no
/// commit carries them, a store loaded from one is in none, and a namespace
/// rebuilt from one leaves this node's epoch row and the carrier noted beside
/// it as they were, so the two still agree at the next start.
#[test]
fn a_nodes_epochs_stay_its_own() {
    let member = |carrier: (u64, u64), note: &str| {
        let meta = Meta::open_in_memory().expect("open");
        meta.persist_epoch(
            "1-1",
            &[1, 2, 3],
            &BTreeMap::new(),
            7,
            "active",
            Some(carrier),
        )
        .expect("epoch");
        meta.kv_set("epoch_carrier", note).expect("carrier");
        meta
    };
    let evidence = |meta: &Meta, (node, epoch)| {
        meta.epochs_possibly_carrying(node, epoch)
            .expect("evidence")
            .len()
    };
    let a = member((1, 5), "1:5:9:0");
    a.apply_segment(1, 1, &[ack(4, 2).record()], &TouchSet::default())
        .expect("apply");
    let mut tree = publish(&a, None).expect("facts");

    let side = load(1, Some(&tree));
    assert!(side.load_open_epoch().expect("read").is_none());
    assert_eq!(side.kv_get("epoch_carrier").expect("read"), None);
    assert_eq!(evidence(&side, (1, 5)), 0);

    let b = member((2, 6), "2:6:9:0");
    let row = b.load_open_epoch().expect("read");
    b.replace_ns_from_rebuilt(&side, &Default::default())
        .expect("rebuild");
    assert_eq!(b.inbox_ack(3, 7).expect("read"), Some(ack(4, 2)));
    assert_eq!(b.load_open_epoch().expect("read"), row);
    assert_eq!(
        b.kv_get("epoch_carrier").expect("read").as_deref(),
        Some("2:6:9:0")
    );
    assert_eq!((evidence(&b, (2, 6)), evidence(&b, (1, 5))), (1, 0));

    // Nor is one taken from a commit that names it.
    tree.insert(local_key(b"epoch_carrier"), b"1:5:9:0".to_vec());
    assert!(parse(1, &tree).is_err());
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

/// The rows a backup installed ahead of the log are skipped in the segment
/// that carries them, but not what only the log's word sets: a floor, or that
/// nobody vouches for a rid.
#[test]
fn a_segment_installed_ahead_still_says_what_it_says_beside_the_namespace() {
    let meta = Meta::open_in_memory().expect("open");
    let floor = FloorPins {
        floor: 9,
        pins: vec![(4, 5)],
    };
    let rows = [
        LogRecord::RequesterFloor {
            node: 7,
            incarnation: 2,
            floor: floor.floor,
            pins: floor.pins.clone(),
        },
        LogRecord::Unvouched { rid: rid(3) },
    ];
    for (seq, row) in (1..).zip(&rows) {
        meta.install_streamed(3, 1, seq, seq, std::slice::from_ref(row))
            .expect("install");
    }
    assert_eq!(meta.requester_floor(7, 2).expect("read"), None, "setup");
    let origins = [(0, 0); 2];
    meta.apply_segment_rows(1, 3, 2, &[1, 2], &origins, &rows, &TouchSet::default())
        .expect("segment");
    assert_eq!(meta.requester_floor(7, 2).expect("read"), Some(floor));
    assert!(meta.unvouched(rid(3)).expect("read"));
}

/// A holder that ships its predecessor's tail again knows, once the log has
/// it, what every replica that applies the segment knows: which transactions
/// of the tail the log names. Not before.
#[test]
fn a_shipped_tail_is_known_to_its_shipper_as_to_the_others() {
    let create = |seq: u64| LogRecord::Create {
        parent: ROOT_INO,
        name: format!("f{seq}"),
        ino: (1 << 40) | (seq + 1),
        mode: 0o644,
        uid: 0,
        gid: 0,
        time_ns: 5,
    };
    let tail: Vec<crate::BackupTx> = (0..2)
        .map(|n| crate::BackupTx {
            first: 2 * n + 1,
            last: 2 * n + 2,
            records: vec![create(n), LogRecord::Completed { rid: rid(n) }],
            origin: (0, 0),
        })
        .collect();
    let a = Meta::open_in_memory().expect("open");
    a.backup_append(1, &tail).expect("copy");
    let args = crate::store::spec::TailArgs {
        epoch: 1,
        through: 4,
        config_version: 3,
        class: None,
    };
    let report = a.reship_at_takeover(None, Some(args)).expect("takeover");
    assert_eq!(report.tail_applied, 2, "setup: {report:?}");
    a.journal_inbox_ack(ack(1, 0), None).expect("ack");
    let named = |tree: &Option<Tree>| {
        let tree = tree.as_ref().expect("facts");
        let member = tree.iter().filter(|(k, _)| k.starts_with(b"kmember_"));
        member
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect::<Tree>()
    };
    let journal = a.take_journal(usize::MAX).expect("journal");
    assert_eq!(journal.len(), 7, "setup: {journal:?}");
    assert_eq!(named(&publish(&a, None)), Tree::new(), "nothing shipped");

    // The second segment ends in a position of the holder's own.
    let (first, second) = journal.split_at(3);
    let b = Meta::open_in_memory().expect("open");
    for (seq, rows) in (1..).zip([first, second]) {
        let (seqs, records): (Vec<u64>, Vec<LogRecord>) = rows.iter().cloned().unzip();
        a.ack_journal_rows_at(&seqs, seq).expect("ack");
        let origins = vec![(0, 0); seqs.len()];
        let through = *seqs.last().expect("a row");
        let none = TouchSet::default();
        b.apply_segment_rows(seq, 2, through, &seqs, &origins, &records, &none)
            .expect("segment");
        let (said, log) = (named(&publish(&a, None)), named(&publish(&b, None)));
        assert!(!log.is_empty(), "setup");
        assert_eq!(said, log, "after segment {seq}");
    }
    let left = |m: &Meta| {
        let marks = m.db.read_tx().prefix(&m.local, journal::TAIL_UNNOTED);
        marks.count()
    };
    assert_eq!(left(&a), 0, "the marks are gone");

    // As are those of a tail that is stranded.
    let c = Meta::open_in_memory().expect("open");
    c.set_holder_epoch(3);
    let rows = [
        LogRecord::TailOf {
            epoch: 1,
            jseq: 1,
            last: 2,
        },
        create(0),
    ];
    c.apply_records_journaled(&rows).expect("journal");
    assert_eq!(left(&c), 1, "setup");
    c.strand_below_epoch(4).expect("strand");
    assert_eq!(left(&c), 0, "stranded");
}

/// An index put back to the start of a stream says nothing, and is no row.
#[test]
fn a_stream_of_which_the_log_has_nothing_is_not_named() {
    let a = Meta::open_in_memory().expect("open");
    let gen = (3 << 32) | 1;
    {
        let position = crate::session::Position::ZERO;
        let _g = journal::PendingDelegate::set(gen, Some(1), position);
        run(&a, 1);
    }
    a.note_log_idx(gen, 1).expect("index");
    let tree = publish(&a, None).expect("facts");
    let key = format!("kdeleg_log_idx:{gen}");
    assert_eq!(tree.get(key.as_bytes()), None);
}

/// A refusal to vouch for a rid that came with another node's rows is the
/// log's word once those rows shipped: until then no commit has it, and a
/// strand takes it back. One the log had before stays, whatever becomes of a
/// second row of it.
#[test]
fn an_unvouched_row_taken_over_counts_once_it_shipped() {
    let refused = [LogRecord::Unvouched { rid: rid(1) }];
    let carried = |m: &Meta| {
        let at = m.applied_seq().expect("read");
        let b = load(at, publish(m, None).as_ref());
        b.unvouched(rid(1)).expect("read")
    };
    for logged_before in [false, true] {
        for shipped in [false, true] {
            let what = format!("logged before {logged_before}, shipped {shipped}");
            let a = Meta::open_in_memory().expect("open");
            a.set_holder_epoch(3);
            if logged_before {
                a.apply_segment(1, 2, &refused, &TouchSet::default())
                    .expect("apply");
            }
            let deps = crate::session::Position::ZERO;
            a.apply_delegate_tx(&refused, None, (3 << 32) | 1, 1, deps)
                .expect("append");
            assert!(a.unvouched(rid(1)).expect("read"), "{what}");
            assert_eq!(a.unvouched_in_log(rid(1)).expect("read"), logged_before);
            assert_eq!(carried(&a), logged_before, "{what}");
            if shipped {
                ship(&a, 2);
            }
            a.strand_deposed(4).expect("strand");
            let known = logged_before || shipped;
            assert_eq!(a.unvouched(rid(1)).expect("read"), known, "{what}");
            assert_eq!(a.unvouched_in_log(rid(1)).expect("read"), known, "{what}");
            assert_eq!(carried(&a), known, "{what}");
        }
    }
}

/// Of two refusals to vouch for a rid in the journal, the one that ships is
/// the log's word, whatever becomes of the other and in whatever order.
#[test]
fn one_of_two_unvouched_rows_that_ships_counts() {
    let refused = [LogRecord::Unvouched { rid: rid(1) }];
    for stranded_first in [false, true] {
        for ships in [false, true] {
            let what = format!("stranded first {stranded_first}, ships {ships}");
            let a = Meta::open_in_memory().expect("open");
            for epoch in [3, 4] {
                a.set_holder_epoch(epoch);
                let deps = crate::session::Position::ZERO;
                a.apply_delegate_tx(&refused, None, (epoch << 32) | 1, 1, deps)
                    .expect("append");
            }
            let rows = a.take_journal(usize::MAX).expect("journal");
            let second = rows.last().expect("two rows").0;
            assert!(rows.len() == 2, "setup: {rows:?}");
            let strand = |below| {
                let _ = a.strand_deposed(below).expect("strand");
            };
            if stranded_first {
                strand(4);
                assert!(a.unvouched(rid(1)).expect("read"), "{what}: the second");
                assert!(!a.unvouched_in_log(rid(1)).expect("read"), "{what}");
            }
            if ships {
                a.ack_journal_rows_at(&[second], 1).expect("ship");
            }
            strand(5);
            assert!(a.journal_is_empty().expect("read"), "setup");
            assert_eq!(a.unvouched(rid(1)).expect("read"), ships, "{what}");
            assert_eq!(a.unvouched_in_log(rid(1)).expect("read"), ships, "{what}");
            let at = a.applied_seq().expect("read");
            let b = load(at, publish(&a, None).as_ref());
            assert_eq!(b.unvouched(rid(1)).expect("read"), ships, "{what}");
            let r = a.db.read_tx();
            let left =
                crate::store::counter_get(&r, &a.local, crate::store::KV_UNVOUCHED_UNSHIPPED);
            assert_eq!(left.expect("read"), 0, "{what}");
        }
    }
}

/// The log's refusal of a rid stays the log's when the rid is refused again.
#[test]
fn a_second_refusal_does_not_hide_the_logs() {
    let a = Meta::open_in_memory().expect("open");
    a.set_holder_epoch(3);
    let code = Code::Exists;
    a.apply_segment(
        1,
        2,
        &[LogRecord::Refused { rid: rid(1), code }],
        &TouchSet::default(),
    )
    .expect("apply");
    a.journal_refusal(rid(1), Code::NotFound, None)
        .expect("refuse");
    let is = |m: &Meta| {
        matches!(m.completed_outcome(rid(1)).expect("read"),
            Some(CompletedOutcome::Refused { code: c }) if c == code)
    };
    assert!(is(&load(1, publish(&a, None).as_ref())), "in the commit");
    a.strand_below_epoch(4).expect("strand");
    assert!(is(&a), "after the strand");
}

/// Of two refusals of a rid in the journal, the one that ships is the log's
/// word, in this node's next commit too, whichever it is and whatever becomes
/// of the other. While one of them stands here, the rid is refused here.
#[test]
fn one_of_two_refusals_that_ships_counts() {
    let refused = |m: &Meta| {
        let outcome = m.completed_outcome(rid(1)).expect("read");
        matches!(outcome, Some(CompletedOutcome::Refused { code }) if code == Code::Exists)
    };
    for ships in [Some(0), Some(1), None] {
        for first_left in [0, 1] {
            let what = format!("ships {ships:?}, first left {first_left}");
            let a = Meta::open_in_memory().expect("open");
            // (Each in an epoch of its own, to strand one without the other.)
            let epochs = if first_left == 0 { [3, 4] } else { [4, 3] };
            for (epoch, code) in epochs.into_iter().zip([Code::Exists, Code::NotFound]) {
                a.set_holder_epoch(epoch);
                a.journal_refusal(rid(1), code, None).expect("refuse");
            }
            let rows = a.take_journal(usize::MAX).expect("journal");
            let rows: Vec<u64> = rows.into_iter().map(|(seq, _)| seq).collect();
            assert_eq!(rows.len(), 2, "setup");
            if let Some(ship) = ships {
                a.ack_journal_rows_at(&[rows[ship]], 1).expect("ship");
                let b = load(1, publish(&a, None).as_ref());
                assert!(refused(&b), "{what}: in the commit");
            }
            a.strand_below_epoch(4).expect("strand");
            assert!(refused(&a), "{what}: the other stands");
            a.strand_below_epoch(5).expect("strand");
            assert!(a.journal_is_empty().expect("read"), "setup");
            assert_eq!(refused(&a), ships.is_some(), "{what}: at the end");
            let at = a.applied_seq().expect("read");
            let b = load(at, publish(&a, None).as_ref());
            assert_eq!(refused(&b), ships.is_some(), "{what}: in the last commit");
            let r = a.db.read_tx();
            let marks = r.prefix(&a.local, b"refused_again:").count();
            assert_eq!(marks, 0, "{what}");
        }
    }
}

/// A refusal that shipped stays the log's when the rid is refused again, here
/// or in a holder's stream (with a code of its own), and that row is stranded.
/// If the row ships, its code is the log's, as at every replica.
#[test]
fn a_shipped_refusal_outlives_a_second_one() {
    let gen = 7;
    let row = |n, code| LogRecord::Refused { rid: rid(n), code };
    let stream = [row(2, Code::Exists), row(1, Code::NotFound)];
    for (in_a_stream, ships) in [(false, false), (true, false), (true, true)] {
        let what = format!("in a stream {in_a_stream}, ships {ships}");
        let a = Meta::open_in_memory().expect("open");
        a.set_holder_epoch(3);
        a.journal_refusal(rid(1), Code::Exists, None)
            .expect("refuse");
        ship(&a, 1);
        if in_a_stream {
            a.apply_delegate_tx(&stream, None, gen, 1, crate::Position::ZERO)
                .expect("append");
        } else {
            a.journal_refusal(rid(1), Code::Exists, None)
                .expect("refuse");
        }
        let code = |m: &Meta| m.refused_code(rid(1)).expect("read");
        assert_eq!(code(&a), Some(Code::Exists), "{what}: unshipped");
        if ships {
            ship(&a, 2);
        } else {
            a.strand_deposed(4).expect("strand");
        }
        assert!(a.journal_is_empty().expect("read"), "setup: {what}");
        let expected = Some(if ships { Code::NotFound } else { Code::Exists });
        assert_eq!(code(&a), expected, "{what}: here");
        let at = if ships { 2 } else { 1 };
        let b = load(at, publish(&a, None).as_ref());
        assert_eq!(code(&b), expected, "{what}: in the commit");
        let r = a.db.read_tx();
        assert_eq!(r.prefix(&a.local, b"refused_again:").count(), 0, "{what}");
    }
}

/// As [`one_of_two_refusals_that_ships_counts`], when the journal is
/// acknowledged up to a row.
#[test]
fn a_refusal_acknowledged_by_position_outlives_a_second_one() {
    let a = Meta::open_in_memory().expect("open");
    a.set_holder_epoch(3);
    for _ in 0..2 {
        a.journal_refusal(rid(1), Code::Exists, None)
            .expect("refuse");
    }
    let first = a.take_journal(usize::MAX).expect("journal")[0].0;
    a.ack_journal(first).expect("ack");
    a.strand_below_epoch(4).expect("strand");
    assert!(a.journal_is_empty().expect("read"), "setup");
    assert_eq!(a.refused_code(rid(1)).expect("read"), Some(Code::Exists));
}

/// A refusal is never applied without a row that brings it to the log: the
/// rid would be refused nowhere, or here only.
#[test]
fn a_refusal_without_a_journal_row_is_an_error() {
    let a = Meta::open_in_memory().expect("open");
    let refusal = LogRecord::Refused {
        rid: rid(1),
        code: Code::Exists,
    };
    let applied = a.apply_records_journaled(std::slice::from_ref(&refusal));
    assert!(matches!(applied, Err(MetaError::Invalid(_))));
    assert_eq!(a.refused_code(rid(1)).expect("read"), None);
    assert!(a.journal_is_empty().expect("read"));
    // Adopted, it has a row.
    a.apply_adopted_records(&[refusal], None).expect("adopt");
    assert_eq!(a.refused_code(rid(1)).expect("read"), Some(Code::Exists));
    assert!(!a.journal_is_empty().expect("read"));
}

/// The root refused a rid, and then the rid's holder in its stream: the
/// stream's row is journaled too, alone or with others, so that no commit says
/// the log has its index before the row ships. What shipped last is the log's
/// word, with its own code.
#[test]
fn a_holders_refusal_of_a_refused_rid_keeps_its_index() {
    let gen = 7;
    let refusal = |n, code| LogRecord::Refused { rid: rid(n), code };
    let alone = vec![refusal(1, Code::NotFound)];
    let with_another = vec![refusal(2, Code::Exists), refusal(1, Code::NotFound)];
    for (records, same_code) in [(alone, true), (with_another, false)] {
        for stream_first in [false, true] {
            let what = format!("{} rows, stream first {stream_first}", records.len());
            let a = Meta::open_in_memory().expect("open");
            a.journal_refusal(rid(1), Code::Exists, None)
                .expect("refuse");
            let own = a.take_journal(usize::MAX).expect("journal")[0].0;
            let applied = a.apply_delegate_tx(&records, None, gen, 1, crate::Position::ZERO);
            assert!(applied.expect("append"), "{what}: appended");
            let rows = a.take_journal(usize::MAX).expect("journal");
            let rows = rows.into_iter().map(|(seq, _)| seq);
            let stream: Vec<u64> = rows.filter(|seq| *seq != own).collect();
            let mut ships = [(vec![own], 0), (stream, 1)];
            if stream_first {
                ships.reverse();
            }
            let mut index = 0;
            for (seq, (rows, idx)) in (1..).zip(ships) {
                a.ack_journal_rows_at(&rows, seq).expect("ship");
                index = index.max(idx);
                let b = load(seq, publish(&a, None).as_ref());
                let code = if idx == 0 || same_code {
                    Code::Exists
                } else {
                    Code::NotFound
                };
                assert_eq!(b.refused_code(rid(1)).expect("read"), Some(code), "{what}");
                assert_eq!(b.log_stream_idx(gen).expect("read"), index, "{what}");
            }
        }
    }
}

/// A rebuild adopts the position of the store it is loaded from, so a fact
/// there that does not decode fails it: the rows that said so do not come
/// again.
#[test]
fn a_rebuild_fails_on_a_fact_that_does_not_decode() {
    for key in [
        "deleg_log_idx:5",
        "deleg_void_cut:5",
        "member_shipped:5",
        "member_reship:5",
        "member_through:5",
        "member_settled_below",
        "member_ahead:5:1",
        "member_extent:5:1",
        "member_named:5:1",
        "member_reshipped:5:1",
    ] {
        let side = load(2, None);
        let mut tx = side.db.write_tx();
        // (A named transaction is a key without a value to read.)
        let mut k = key.as_bytes().to_vec();
        if key.starts_with("member_named") {
            k.push(0xff);
        }
        tx.insert(&side.local, k, [0xff]);
        tx.commit().expect("commit");
        let b = Meta::open_in_memory().expect("open");
        assert!(
            b.replace_ns_from_rebuilt(&side, &Default::default())
                .is_err(),
            "{key}"
        );
        assert_ne!(b.applied_seq().expect("read"), 2, "{key}");
    }
}

/// The cost of a ship does not grow with the tail that is still to ship.
#[test]
#[ignore = "a measurement"]
fn cost_of_a_ship_with_a_long_tail_unshipped() {
    let a = Meta::open_in_memory().expect("open");
    let mut tx = a.db.write_tx();
    for seq in 1_000_000..1_100_000 {
        crate::store::kv_set_tx(&mut tx, &a.local, &journal::tail_unnoted_key(seq), "");
    }
    tx.commit().expect("commit");
    for at in 1..=5 {
        run(&a, at);
        let t = std::time::Instant::now();
        ship(&a, at);
        println!("ship {at}: {:?}", t.elapsed());
    }
}

/// A marker of this node's own that no strand acted on is looked for by the first
/// segment of another epoch only: an ordinary segment reads nothing for it.
/// (An unreadable row tells who read.)
#[test]
fn only_the_first_segment_of_an_epoch_looks_for_this_nodes_own_markers() {
    let meta = Meta::open_in_memory().expect("open");
    let segment = |seq, epoch| {
        let pending = TouchSet::default();
        meta.apply_segment_rows(seq, epoch, 0, &[], &[], &[], &pending)
    };
    segment(1, 2).expect("epoch 2 begins");
    let mut tx = meta.db.write_tx();
    kv_set_tx(&mut tx, &meta.local, "own_marker:00000000000000000001", "?");
    tx.commit().expect("commit");
    for seq in 2..5 {
        segment(seq, 2).expect("an ordinary segment does not look");
    }
    assert!(segment(5, 3).is_err(), "the first of epoch 3 looks");
}
