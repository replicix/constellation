//! A change that nobody was answered for, its client's retry in a later tenure, and the
//! node that still has the first copy: what the retry was answered for counts, in its place.
//!
//! Both claims run through the core, and nobody gives anything up. Node 1 holds epoch 2 with
//! its backups 2 and 3. It dies with a change that only node 2 has stored. Node 9 claims with
//! node 3's copy; its members are 3 and 10. The client's retry runs there after another change
//! of the same name. Then node 9 dies, and node 2, which is back, or node 10 claims.

use std::collections::{BTreeMap, VecDeque};

use super::kept_fetch::{answer_at, reshipped};
use super::*;
use constellation_meta::BackupTx;

const NAME: &str = "user.v";

/// The bucket's log, the lease object, and the nodes' heartbeats.
struct Bucket {
    log: BTreeMap<u64, Vec<u8>>,
    lease: Lease,
}

/// What a node that is asked for an epoch has: its rows, and the members it tells.
type Held = (Vec<BackupTx>, Vec<Vec<NodeId>>);

fn rid(seq: u64) -> Rid {
    Rid {
        node: 50,
        incarnation: 1,
        seq,
    }
}

/// Client request `seq` sets the value on `h`; `true` if it ran (its answer was not known).
fn set(h: &Harness, seq: u64, value: &str) -> bool {
    let before = h.meta.journal_txs_from(1, 1000).unwrap().len();
    let op = MutateOp::SetXattr {
        ino: ROOT_INO,
        name: NAME.into(),
        value: value.as_bytes().to_vec(),
        mode: 0,
    };
    constellation_meta::execute_mutate(&h.meta, &op, Some(rid(seq))).unwrap();
    h.meta.journal_txs_from(1, 1000).unwrap().len() > before
}

fn value(h: &Harness) -> Option<String> {
    let value = h.meta.get_xattr(ROOT_INO, NAME).unwrap();
    value.map(|v| String::from_utf8(v).unwrap())
}

/// A claimant with the roster `nodes`, one of which an epoch may lack.
fn claimant(node: NodeId, nodes: &[NodeId], bucket: &Bucket) -> Harness {
    claimant_on(Harness::new(node), nodes, bucket)
}

fn claimant_on(mut h: Harness, nodes: &[NodeId], bucket: &Bucket) -> Harness {
    h.core.cfg.kept_fetch_skipped = false;
    h.core.cfg.takeover_promise_check = false;
    h.core.cfg.epoch_slack = 1;
    h.watch(&bucket.lease);
    let issued = h.clk().wait;
    h.step(roster_ev(nodes.to_vec(), issued));
    h.advance(10);
    h
}

/// `h` claims the lease in `bucket`, until nothing is out. `held`: what a node has of an
/// epoch (`None`: it is silent). `first`: whose answers arrive before the others'.
fn claim(
    h: &mut Harness,
    bucket: &mut Bucket,
    first: NodeId,
    held: impl Fn(NodeId, Epoch) -> Option<Held>,
) -> Option<Lease> {
    claim_over(h, bucket, first, None, held)
}

/// The same. `handed`: an epoch, and the node that wrote it, as a hold was handed to it.
fn claim_over(
    h: &mut Harness,
    bucket: &mut Bucket,
    first: NodeId,
    handed: Option<(Epoch, NodeId)>,
    held: impl Fn(NodeId, Epoch) -> Option<Held>,
) -> Option<Lease> {
    let mut won = None;
    let mut events = VecDeque::from([Event::Control {
        op: OpId(700),
        req: Control::Acquire,
    }]);
    for _ in 0..400 {
        let Some(event) = events.pop_front() else {
            break;
        };
        let out = h.step(event);
        for (op, req) in s3_ops(&out) {
            let result = match req {
                S3Op::SegmentPut { seq, payload } => {
                    bucket.log.insert(*seq, payload.clone());
                    S3Result::SegmentPut(Ok(()))
                }
                S3Op::SegmentRun { from, width } => {
                    let run = bucket.log.range(*from..).take(*width);
                    S3Result::SegmentRun(Ok(run.map(|(s, p)| (*s, p.clone())).collect()))
                }
                S3Op::LeaseSwap { lease, .. } => {
                    bucket.lease = lease.clone();
                    won = Some(lease.clone());
                    S3Result::LeasePut(Ok(tag()))
                }
                S3Op::HeartbeatRead => S3Result::Heartbeats(Ok(Vec::new())),
                S3Op::LeaseGet => S3Result::LeaseGet(Ok(Some((bucket.lease.clone(), tag())))),
                other => answer_from_bucket(other, &bucket.lease, &mut None),
            };
            events.push_back(Event::S3 { op, result });
        }
        let mut late = Vec::new();
        for (to, msg) in sends(&out) {
            let PeerMsg::SealTail {
                req, epoch, kept, ..
            } = msg
            else {
                continue;
            };
            let answer = match held(to, *epoch) {
                Some((rows, members)) => {
                    let nothing = !*kept && rows.is_empty();
                    let stream = handed.filter(|(e, _)| e == epoch && !rows.is_empty());
                    let mut answer = with_its_gap(answer_at(to, *req, *epoch, rows, members));
                    // (Asked for its own tail, a member without a row says that it has none.)
                    if let Event::Peer {
                        msg:
                            PeerMsg::SealedTail {
                                held,
                                empty,
                                sealed,
                                ..
                            },
                        ..
                    } = &mut answer
                    {
                        (*held, *empty) = (!nothing, nothing);
                        sealed.extend(stream);
                    }
                    answer
                }
                None => Event::PeerFailed {
                    req: *req,
                    to,
                    outage: true,
                },
            };
            if to == first {
                events.push_back(answer);
            } else {
                late.push(answer);
            }
        }
        events.extend(late);
    }
    won
}

/// A backup whose rows don't follow one another says so.
fn with_its_gap(mut answer: Event) -> Event {
    if let Event::Peer {
        msg: PeerMsg::SealedTail {
            txs, short, loose, ..
        },
        ..
    } = &mut answer
    {
        let gap = txs.windows(2).find(|w| w[0].last + 1 < w[1].first);
        *short = gap.map(|w| w[0].last + 1);
        let above = |t: &&BackupTx| short.is_some_and(|n| t.first > n);
        *loose = txs.iter().filter(above).map(|t| t.first).collect();
    }
    answer
}

/// How far each marker of the log carries `epoch`, and whether it says that this is whole.
fn ends(bucket: &Bucket, epoch: Epoch) -> Vec<(u64, bool)> {
    let of = |r: LogRecord| match r {
        LogRecord::TailFollowsThrough {
            prev_epoch,
            through,
            whole,
        } => (prev_epoch == epoch).then_some((through, whole)),
        _ => None,
    };
    let records = |payload| crate::segment::decode(payload).unwrap().records;
    bucket
        .log
        .values()
        .flat_map(|p| records(p))
        .filter_map(of)
        .collect()
}

/// The places of what `status` says was left out.
fn left_out(h: &Harness) -> Vec<(Epoch, u64, u64)> {
    h.core.ship().left_out.keys().copied().collect()
}

/// `meta` reads the whole log.
fn read_log(meta: &Meta, bucket: &Bucket) {
    for (seq, payload) in &bucket.log {
        let s = crate::segment::decode(payload).unwrap();
        let (rows, origins) = (&s.rows, &s.origins);
        Replica::apply_shipped(
            meta, false, *seq, s.epoch, s.through, rows, origins, &s.records,
        )
        .unwrap();
    }
}

/// The lease of the first claim: whether the operator gives up who is silent, the backups, and
/// who was one before.
type First<'a> = (bool, &'a [NodeId], &'a [NodeId]);

/// Node 3 answers for the group, so the end of epoch 2 is whole.
const PROVEN: First<'static> = (false, &[2, 3], &[]);

/// Claims that leave open whether somebody was answered for what node 2 alone has.
const NOT_PROVEN: [First<'static>; 3] = [
    (true, &[2, 3], &[]),
    (false, &[2, 3], &[2]),
    (false, &[], &[]),
];

/// The first claim, with node 3's copy.
fn first_claim(bucket: &mut Bucket, shared: &[BackupTx], order: bool) -> (Harness, Lease) {
    let mut nine = claimant(9, &[1, 2, 3, 9, 10], bucket);
    if order {
        nine.core.bk.abandon = Some(bucket.lease.renewal_key());
    }
    let won = claim(&mut nine, bucket, 3, |node, epoch| {
        let rows = if epoch == 2 {
            shared.to_vec()
        } else {
            Vec::new()
        };
        (node == 3).then_some((rows, Vec::new()))
    });
    (nine, won.expect("the whole copy of one backup is enough"))
}

/// Both claims, up to the second one's end: the second claimant, and its lease if it won.
/// `second`: node 2, which is back with the first try, or node 10. `named`: the first claimant
/// died before a renewal took the tail out of its lease again. `first`: how it went. `also`: what node 2 has besides.
fn two_claims(
    second: NodeId,
    named: bool,
    (order, backups, retired): First<'_>,
    also: &[BackupTx],
) -> (Harness, Option<Lease>, Bucket) {
    let one = Harness::new(1);
    one.meta.set_holder_epoch(2);
    assert!(set(&one, 1, "zero"));
    let shared = one.meta.journal_txs_from(1, 1000).unwrap();
    assert!(set(&one, 7, "retried"));
    let mut on_two = one.meta.journal_txs_from(1, 1000).unwrap();
    assert_eq!((shared.len(), on_two.len()), (1, 2));
    on_two.extend_from_slice(also);

    let mut bucket = Bucket {
        log: BTreeMap::new(),
        lease: Lease {
            ack_policy: replicix_objcas::AckPolicy::Backup,
            backups: backups.to_vec(),
            retired: retired.to_vec(),
            ..lease_of(1, 2, 0)
        },
    };
    let (nine, written) = first_claim(&mut bucket, &shared, order);
    let tail = written.inherited_tail.clone().expect("it names the tail");
    println!("LATE lease epoch {} tail {tail:?}", written.epoch);
    assert_eq!((tail.epoch, tail.through), (2, shared[0].last));
    assert_eq!(value(&nine).as_deref(), Some("zero"));

    // The other change, then the retry: it runs, as node 9 never heard of the first try.
    nine.meta.set_holder_epoch(written.epoch);
    assert!(set(&nine, 2, "between"));
    assert!(set(&nine, 7, "retried"), "the retry is a new change here");
    let kept = nine.meta.journal_txs_from(1, 1000).unwrap();
    println!("LATE epoch {} rows {kept:?}", written.epoch);

    bucket.lease.expires_unix_ms = 0;
    bucket.lease.holder_expires_ms = 0;
    bucket.lease.holder_wait_ms = 0;
    bucket.lease.ttl_ms = 0;
    if !named {
        bucket.lease.inherited_tail = None;
    }
    let mut last = claimant(second, &[2, 3, 9, 10], &bucket);
    let (epoch, version, copy) = if second == 2 {
        (2, 1, &on_two)
    } else {
        (written.epoch, written.config_version, &kept)
    };
    assert!(Replica::member_copy_put(&last.meta, epoch, version, copy));
    let won = claim(&mut last, &mut bucket, 3, |node, epoch| {
        let members = vec![vec![3, 9, 10]];
        match node {
            3 if epoch == 2 => Some((shared.clone(), Vec::new())),
            3 | 10 if epoch == written.epoch => Some((kept.clone(), members)),
            3 | 10 => Some((Vec::new(), members)),
            _ => None,
        }
    });
    for (seq, payload) in &bucket.log {
        let seg = crate::segment::decode(payload).unwrap();
        println!("LATE log {seq} epoch {}: {:?}", seg.epoch, seg.records);
    }
    println!(
        "LATE second {second} named {named}: won {} value {:?} carried {:?} done {} advice {:?}",
        won.is_some(),
        value(&last),
        reshipped(&last),
        last.core.stats.tail_done_skipped,
        last.core.waiting_for_group(last.clk()).map(|w| w.advice),
    );
    (last, won, bucket)
}

#[test]
fn a_retry_that_was_answered_is_not_replaced_by_the_first_try() {
    let mut wrong = Vec::new();
    for (second, named) in [(2, true), (2, false), (10, false)] {
        let (last, won, bucket) = two_claims(second, named, PROVEN, &[]);
        assert_eq!(ends(&bucket, 2).iter().max(), Some(&(2, true)));
        let left_out = u64::from((second, named) == (2, true));
        assert_eq!(last.core.stats.rows_past_proven_end, left_out);
        assert_eq!(last.core.ship().left_out.len() as u64, left_out);
        for (place, l) in &last.core.ship().left_out {
            assert_eq!((*place, &l.nodes[..]), ((2, 3, 4), &[2][..]));
            assert_eq!(l.paths, ["/"]);
        }
        if won.is_none() || value(&last).as_deref() != Some("retried") {
            wrong.push((second, named, won.is_some(), value(&last)));
        }
    }
    assert!(wrong.is_empty(), "an answered change is gone: {wrong:?}");
}

/// A row above the proven end is no reason to wait for what lies between.
#[test]
fn a_hole_above_a_proven_end_holds_no_claim_up() {
    let (rows, _) = rows_of_epoch_2("later");
    let (last, won, bucket) = two_claims(2, true, PROVEN, &rows[3..]);
    assert!(
        won.is_some(),
        "{:?}",
        last.core.waiting_for_group(last.clk())
    );
    assert_eq!(value(&last).as_deref(), Some("retried"));
    assert_eq!(last.core.stats.rows_past_proven_end, 2);
    assert_eq!(left_out(&last), [(2, 3, 4), (2, 7, 8)]);
    assert_eq!(ends(&bucket, 2).iter().max(), Some(&(2, true)));
}

/// Changes 1 to 4 of node 1 in epoch 2; the third is not known to node 2.
fn rows_of_epoch_2(last: &str) -> (Vec<BackupTx>, Harness) {
    let one = Harness::new(1);
    one.meta.set_holder_epoch(2);
    for (seq, value) in [(1, "zero"), (7, "retried"), (8, "lost"), (9, last)] {
        assert!(set(&one, seq, value));
    }
    (one.meta.journal_txs_from(1, 1000).unwrap(), one)
}

/// The first claim could not tell whether somebody was answered for a change above its end:
/// such a change is carried as before, and counted.
#[test]
fn above_an_end_without_a_proof_all_is_carried_and_counted() {
    let mut other = rows_of_epoch_2("other").0.remove(3);
    (other.first, other.last) = (5, 6);
    let (last, won, bucket) = two_claims(2, true, NOT_PROVEN[0], &[other]);
    assert!(won.is_some());
    assert_eq!(last.core.stats.rows_past_proven_end, 0);
    assert_eq!(last.core.stats.rows_past_unproven_end, 2);
    assert_eq!(left_out(&last), []);
    let carried = reshipped(&last);
    assert!(
        carried.contains(&(2, 3)) && carried.contains(&(2, 5)),
        "{carried:?}"
    );
    assert_eq!(ends(&bucket, 2), [(2, false), (6, false)]);
}

/// Node 10 claims from node 9, whose claim carried epoch 2 up to `end`, all of it. The log
/// has the rows `logged` of epoch 2, and the claimant knows it from before a restart. `copies`:
/// what node 2 has. `stored`: what the claimant's store has of the tail. `kept`: the lease names
/// the tail as one that is merged from every member's copy, not taken from one member.
fn claim_after_a_proven_end(
    (end, kept): (u64, bool),
    (made, logged): (&[BackupTx], &[usize]),
    copies: &[BackupTx],
    stored: &[BackupTx],
) -> (Harness, Option<Lease>, tempfile::TempDir) {
    let mut bucket = Bucket {
        log: BTreeMap::new(),
        lease: Lease {
            ack_policy: replicix_objcas::AckPolicy::Backup,
            // (Only a lease without a backup has the claimant ask the members of a tail that is
            // not merged.)
            backups: if kept { vec![3] } else { Vec::new() },
            inherited_tail: Some(Box::new(replicix_objcas::InheritedTail {
                epoch: 2,
                config_version: 1,
                members: vec![2, 3],
                through: end,
                kept,
                holder: 1,
            })),
            ..lease_of(9, 3, 0)
        },
    };
    let mut records = Vec::new();
    let mut rows = Vec::new();
    for t in logged.iter().map(|at| &made[*at]) {
        records.extend(t.records.iter().cloned());
        rows.extend(t.first..=t.last);
    }
    let origins = vec![(0, 0); rows.len()];
    let first = made[0].last;
    let through = if rows.contains(&first) { first } else { 0 };
    let shipped = crate::segment::encode(1, 2, through, &rows, &origins, &records).unwrap();
    let marker = LogRecord::TailFollowsThrough {
        prev_epoch: 2,
        through: end,
        whole: true,
    };
    let marker = crate::segment::encode(9, 3, 0, &[], &[], &[marker]).unwrap();
    bucket.log = [(1, shipped), (2, marker)].into();

    let dir = tempfile::tempdir().unwrap();
    let meta = Meta::open(dir.path()).unwrap();
    read_log(&meta, &bucket);
    if !stored.is_empty() {
        meta.backup_append(2, stored).unwrap();
    }
    drop(meta);
    let mut last = Harness::new(10);
    last.meta = Meta::open(dir.path()).unwrap();
    last.meta.set_node_prefix(10).unwrap();
    last.core = Core::new(last.core.config().clone());
    last.core.start(last.clk(), &last.meta, &mut Vec::new());
    let mut last = claimant_on(last, &[2, 3, 9, 10], &bucket);
    let won = claim(&mut last, &mut bucket, 3, |node, epoch| match node {
        2 if epoch == 2 => Some((copies.to_vec(), Vec::new())),
        _ => Some((Vec::new(), Vec::new())),
    });
    (last, won, dir)
}

/// The holder shipped its third change ahead of the second, which it held back. The log has it,
/// so it is not left out, also if the claimant started again since it read the log.
#[test]
fn a_change_that_the_log_has_is_not_told_as_left_out() {
    let (made, _) = rows_of_epoch_2("last");
    let (last, won, _dir) = claim_after_a_proven_end((2, true), (&made, &[0, 2]), &made[1..3], &[]);
    assert!(won.is_some());
    assert_eq!(left_out(&last), [(2, 3, 4)]);
    assert_eq!(last.core.stats.rows_past_proven_end, 1);
}

/// A backup lost a row above the proven end, and nobody else has it. No claim would carry it, so
/// none waits for it.
#[test]
fn a_gap_above_a_proven_end_holds_no_claim_up() {
    let (made, _) = rows_of_epoch_2("last");
    let copies = [made[0].clone(), made[2].clone()];
    let (last, won, _dir) = claim_after_a_proven_end((0, true), (&made, &[]), &copies, &[]);
    let waits = last.core.waiting_for_group(last.clk());
    assert!(won.is_some(), "{waits:?}");
    assert_eq!(left_out(&last), [(2, 1, 2), (2, 5, 6)]);
}

/// The claimant's own store has a change above the proven end, and another node nothing there,
/// or only a hole over it. Whatever the store then keeps: no gate ships it.
#[test]
fn a_stored_change_above_a_proven_end_is_not_shipped() {
    let (made, _) = rows_of_epoch_2("last");
    let hole = BackupTx {
        first: 1,
        last: 8,
        records: Vec::new(),
        origin: (0, 0),
    };
    let cases = [(vec![0], &hole, vec![]), (vec![], &made[0], vec![(2, 1)])];
    for (logged, copy, carried) in cases {
        let copies = std::slice::from_ref(copy);
        let (last, won, _dir) =
            claim_after_a_proven_end((2, true), (&made, &logged), copies, &made[..2]);
        let waits = last.core.waiting_for_group(last.clk());
        assert!(won.is_some(), "{waits:?}");
        assert_eq!(reshipped(&last), carried);
        assert_eq!(value(&last).as_deref(), Some("zero"));
    }
}

/// The same with a tail that is taken from one member.
#[test]
fn a_change_above_a_proven_end_is_not_shipped_from_one_members_tail() {
    let (made, _) = rows_of_epoch_2("last");
    let (last, won, _dir) = claim_after_a_proven_end((2, false), (&made, &[]), &made[..3], &[]);
    let waits = last.core.waiting_for_group(last.clk());
    assert!(won.is_some(), "{waits:?}");
    assert_eq!(last.core.stats.tail_fetch_proved_empty, 0);
    assert_eq!(reshipped(&last), [(2, 1)]);
}

/// The holder handed its hold to node 5, which wrote under the next epoch. A claim proves the end
/// of the holder's epoch, never of node 5's: a change that node 2 alone has from there is carried. And
/// the claim lands above node 5's epoch, as node 2 knows of it: no epoch that a lease names as its own
/// has node 5's rows. (After an abandon with nobody who knows of it, that isn't so: ADR-51, "Open".)
#[test]
fn a_claim_proves_no_end_of_a_hold_that_was_handed_over() {
    let five = Harness::new(5);
    five.meta.set_holder_epoch(3);
    assert!(set(&five, 1, "first") && set(&five, 2, "later"));
    let made = five.meta.journal_txs_from(1, 1000).unwrap();
    let mut bucket = Bucket {
        log: BTreeMap::new(),
        lease: Lease {
            ack_policy: replicix_objcas::AckPolicy::Backup,
            backups: vec![3],
            ..lease_of(1, 2, 0)
        },
    };
    let answers = |node, epoch| {
        let has = matches!((node, epoch), (3 | 9, 3));
        Some((made[..usize::from(has)].to_vec(), Vec::new()))
    };
    let handed = Some((3, 5));
    let mut nine = claimant(9, &[1, 2, 3, 9, 10], &bucket);
    let won = claim_over(&mut nine, &mut bucket, 3, handed, answers).expect("all answered");
    assert_eq!(won.epoch, 4);
    assert_eq!(ends(&bucket, 2), [(0, true)]);
    assert_eq!(ends(&bucket, 3), [(2, false)]);

    bucket.lease.expires_unix_ms = 0;
    bucket.lease.holder_expires_ms = 0;
    bucket.lease.holder_wait_ms = 0;
    bucket.lease.ttl_ms = 0;
    let mut last = claimant(2, &[2, 3, 9, 10], &bucket);
    assert!(Replica::member_copy_put(&last.meta, 3, 1, &made));
    let won = claim_over(&mut last, &mut bucket, 3, handed, answers);
    assert!(won.is_some());
    assert!(reshipped(&last).contains(&(3, 3)));
    assert_eq!(last.core.stats.rows_past_unproven_end, 1);
    assert_eq!(value(&last).as_deref(), Some("later"));
    assert_eq!(left_out(&last), []);
}

/// A claim that did not win tells nothing: the next attempt does.
#[test]
fn a_claim_that_loses_tells_of_no_change_that_it_left_out() {
    let mut h = Harness::new(2);
    let (prev, other) = (lease_of(9, 3, 0), lease_of(9, 4, 0));
    let left_out = LeftOut {
        nodes: vec![2],
        paths: vec!["/".into()],
    };
    let beyond = || BeyondEnds {
        left_out: [((2, 3, 4), left_out.clone())].into(),
        past_proven: 1,
        ..Default::default()
    };
    h.core.bk.beyond_ends = Some((prev.renewal_key(), beyond()));
    h.core.tell_beyond_ends(&other);
    assert!(h.core.ship().left_out.is_empty());
    assert_eq!(h.core.stats.rows_past_proven_end, 0);
    h.core.bk.beyond_ends = Some((prev.renewal_key(), beyond()));
    h.core.tell_beyond_ends(&prev);
    assert_eq!(h.core.ship().left_out.len(), 1);
    assert_eq!(h.core.stats.rows_past_proven_end, 1);
}

/// Only a claim that asked all who may have a row says that the end is whole.
#[test]
fn a_claim_that_gave_somebody_up_proves_no_end() {
    let shared = &rows_of_epoch_2("other").0[..1];
    let all = NOT_PROVEN.map(|first| (first, false));
    for ((order, backups, retired), whole) in all.into_iter().chain([(PROVEN, true)]) {
        let mut bucket = Bucket {
            log: BTreeMap::new(),
            lease: Lease {
                ack_policy: replicix_objcas::AckPolicy::Backup,
                backups: backups.to_vec(),
                retired: retired.to_vec(),
                ..lease_of(1, 2, 0)
            },
        };
        let (nine, _) = first_claim(&mut bucket, shared, order);
        assert_eq!(ends(&bucket, 2), [(2, whole)], "{:?}", bucket.lease.retired);
        assert_eq!(nine.meta.log_tail_end(3).unwrap(), None);
    }
}

/// Each reason for which a claim proves no end, alone.
#[test]
fn whoever_was_not_asked_leaves_the_end_open() {
    let proves = |change: &dyn Fn(&mut super::super::kept::KeptUnion)| {
        let prev = Lease {
            ack_policy: replicix_objcas::AckPolicy::Backup,
            backups: vec![3],
            ..lease_of(1, 2, 0)
        };
        let mut union = super::super::kept::KeptUnion {
            prev,
            targets: vec![super::super::kept::Target {
                tenure: (1, 2),
                union: None,
                own: false,
            }],
            answers: BTreeMap::new(),
            partial: false,
            force: false,
        };
        change(&mut union);
        union.proves_end()
    };
    assert!(proves(&|_| {}));
    assert!(!proves(&|u| u.partial = true));
    assert!(!proves(&|u| u.force = true));
    assert!(!proves(&|u| u.targets[0].own = true));
    assert!(!proves(&|u| u.prev.backups.clear()));
    assert!(!proves(
        &|u| u.prev.ack_policy = replicix_objcas::AckPolicy::Local
    ));
    assert!(!proves(&|u| u.prev.retired = vec![2]));
}

/// The gate must carry the very epoch as far as the fetch found it, and be this claim's.
#[test]
fn a_gate_that_carries_less_proves_no_end() {
    let (prev, other) = (lease_of(9, 3, 0), lease_of(9, 4, 0));
    let proven = |tails: &[(Epoch, u64)], end: u64, of: &Lease| {
        let mut h = Harness::new(2);
        h.core.bk.gate_tails = tails.to_vec();
        h.core.bk.whole = Some((prev.renewal_key(), 3, end));
        h.core.proven_by_claim(Some(of))
    };
    assert_eq!(proven(&[(2, 9), (3, 4)], 4, &prev), Some(3));
    assert_eq!(proven(&[], 0, &prev), Some(3), "nobody had anything");
    assert_eq!(proven(&[(2, 9), (3, 2)], 4, &prev), None);
    assert_eq!(proven(&[(2, 9)], 4, &prev), None);
    assert_eq!(proven(&[(3, 4)], 4, &other), None);
}

/// A tail that a store kept from before goes no further than the proven end either.
#[test]
fn a_stored_tail_is_cut_at_the_proven_end() {
    let (rows, _) = rows_of_epoch_2("other");
    let mut two = Harness::new(2);
    two.meta.backup_append(2, &rows).unwrap();
    let role = constellation_meta::BackupRole {
        holder: 1,
        epoch: 2,
        config_version: 1,
    };
    two.meta.set_backup_role(role).unwrap();
    two.core.bk.role = Some(role);
    two.core.adopt_hold(2, &two.meta);
    assert_eq!(two.core.stored_tail(4, &two.meta), Some(vec![(2, 8)]));
    let marker = |whole| {
        [LogRecord::TailFollowsThrough {
            prev_epoch: 2,
            through: 4,
            whole,
        }]
    };
    for (seq, whole, through) in [(1, false, 8), (2, true, 4)] {
        let marker = marker(whole);
        two.meta
            .apply_segment(seq, 3, &marker, &Default::default())
            .unwrap();
        assert_eq!(
            two.core.up_to_proven_ends(vec![(2, 8)], &two.meta),
            Some(vec![(2, through)])
        );
    }
    two.core.bk.fetched = vec![super::super::seal_tail::FetchedTail {
        epoch: 2,
        config_version: 1,
        members: vec![2],
        through: 8,
        kept_owner: None,
    }];
    assert!(two.core.cut_fetched_at_proven_ends(&two.meta));
    assert_eq!(two.core.bk.fetched[0].through, 4);
}

/// The first round of `h`, up to what it asks of S3 first after its uploads.
fn round(h: &mut Harness) -> Vec<Action> {
    let mut out = Vec::new();
    h.start_and_lead_on(&mut out);
    let poll = timers(&out, TimerKind::Poll)[0];
    let out = h.step(Event::Timer { id: poll });
    let upload = out.iter().find_map(|a| match a {
        Action::UploadDirtyChunks { op, .. } => Some(*op),
        _ => None,
    });
    match upload {
        Some(op) => h.step(Event::UploadsDone {
            op,
            result: UploadResult::Done { held: 0 },
        }),
        None => out,
    }
}

/// Once the old tail is in the log, the next round's renewal takes its name out of the lease,
/// long before half the TTL. Not while a row of the tail is missing there, and not while a
/// change waits to be shipped or to be answered: that goes first.
#[test]
fn the_old_tail_leaves_the_lease_as_soon_as_nobody_waits() {
    for (shipped, writes, renews) in [(5, false, true), (4, false, false), (5, true, false)] {
        let mut h = Harness::new(1);
        h.hold(2, None);
        let tail = replicix_objcas::InheritedTail {
            epoch: 1,
            config_version: 2,
            members: vec![1, 2],
            through: 5,
            kept: true,
            holder: 3,
        };
        h.core.lease.held.as_mut().unwrap().0.inherited_tail = Some(Box::new(tail));
        h.core.ack.inherited_last = Some(5);
        h.core.ack.shipped_through = shipped;
        if writes {
            assert!(set(&h, 1, "first"));
        }
        let out = round(&mut h);
        let swaps: Vec<Lease> = (s3_ops(&out).into_iter())
            .filter_map(|(_, r)| match r {
                S3Op::LeaseSwap { lease, .. } => Some(lease.clone()),
                _ => None,
            })
            .collect();
        assert_eq!(!swaps.is_empty(), renews, "{shipped} {writes}: {out:?}");
        assert!(swaps.iter().all(|l| l.inherited_tail.is_none()));
    }
}
