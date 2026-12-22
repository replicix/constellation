//! A node that leaves holds rows it acknowledged for other nodes: their owners
//! answered clients on them. It takes no more of them, and stays until the log
//! has them and nobody names it any more. A child of `tests`.

use super::*;
use crate::replica::Replica;

fn control_answer(out: &[Action], op: u64) -> Option<Result<(), String>> {
    out.iter().find_map(|a| match a {
        Action::ControlDone { op: o, result } if *o == OpId(op) => {
            Some(result.as_ref().map(|_| ()).map_err(Clone::clone))
        }
        _ => None,
    })
}

fn release_grants(h: &mut Harness, op: u64) -> Vec<Action> {
    h.step(Event::Control {
        op: OpId(op),
        req: Control::ReleaseGrants,
    })
}

/// `ms` pass and this node looks again at what its leave waits for.
fn leave_tick(h: &mut Harness, ms: u64) -> Vec<Action> {
    h.advance(ms);
    match h.core.dl.leave_timer {
        Some(id) => h.step(Event::Timer { id }),
        None => Vec::new(),
    }
}

/// The rids of the rows `b` holds as node 1's backup.
fn tail_rids(b: &Harness) -> Vec<Rid> {
    Replica::backup_tail(&b.meta, 1)
        .unwrap()
        .into_iter()
        .flat_map(|t| t.records)
        .filter_map(|r| match r {
            LogRecord::Completed { rid } => Some(rid),
            _ => None,
        })
        .collect()
}

/// Node 1, a root, and node 2, its one listed backup.
struct Pair {
    root: Harness,
    backup: Harness,
    answered: Vec<Rid>,
    /// What the backup answered: whether it refused.
    acks: Vec<bool>,
    /// The candidacy the root last appended under.
    candidacy: u64,
    /// The root's answer to the operator's leave of node 2 (control 9).
    retired: Option<Result<(), String>>,
}

impl Pair {
    fn new() -> Self {
        let mut root = super::deleg_group::root_backed_by_node_2();
        root.core.ack.peers.get_mut(&2).unwrap().candidacy = 7;
        let mut backup = Harness::new(2);
        backup.core.cfg.delegation = true;
        backup.core.cfg.p2p = true;
        backup.core.lease.cached_holder = Some(1);
        Self {
            root,
            candidacy: 0,
            retired: None,
            backup,
            answered: Vec::new(),
            acks: Vec::new(),
        }
    }

    /// Everything node 1 says to node 2 reaches it, and back.
    fn talk(&mut self, out: Vec<Action>) {
        self.exchange(1, out);
    }

    /// What nodes 1 and 2 say to each other from `out`, a step of `from`'s, on.
    /// The answers to node 2's leave (control 5) come back.
    fn exchange(&mut self, from: NodeId, out: Vec<Action>) -> Option<Result<(), String>> {
        let mut steps = std::collections::VecDeque::from([(from, out)]);
        let mut left = None;
        for _ in 0..200 {
            let Some((from, out)) = steps.pop_front() else {
                break;
            };
            if from == 1 {
                self.retired = self.retired.take().or_else(|| control_answer(&out, 9));
                self.answered
                    .extend(replies(&out).into_iter().filter_map(|(rid, r)| {
                        matches!(r, ClientReply::Outcome(MutateOutcome::Accepted { .. }))
                            .then_some(rid)
                    }));
            } else {
                left = left.or_else(|| control_answer(&out, 5));
            }
            let to = 3 - from;
            for (_, msg) in sends(&out).into_iter().filter(|(n, _)| *n == to) {
                match msg {
                    PeerMsg::BackupAppend { candidacy, .. } => self.candidacy = *candidacy,
                    PeerMsg::BackupAck { sealed, .. } => self.acks.push(*sealed),
                    _ => {}
                }
                let at = if to == 1 {
                    &mut self.root
                } else {
                    &mut self.backup
                };
                let event = Event::Peer {
                    from,
                    msg: msg.clone(),
                };
                steps.push_back((to, at.step(event)));
            }
        }
        left
    }

    /// Node 2 starts to leave (`Some`: and has left, or failed to).
    fn leave(&mut self) -> Option<Result<(), String>> {
        let out = release_grants(&mut self.backup, 5);
        self.exchange(2, out)
    }

    /// `ms` pass at node 2, which looks at its leave again.
    fn leave_after(&mut self, ms: u64) -> Option<Result<(), String>> {
        let out = leave_tick(&mut self.backup, ms);
        self.exchange(2, out)
    }

    fn write(&mut self, n: u64, name: &str) -> Rid {
        let (rid, op) = (self.root.rid(n), self.root.create(name));
        let out = self.root.step(Event::Submit {
            policy: Policy::Client,
            rid,
            op,
            tag: Default::default(),
        });
        self.talk(out);
        rid
    }

    /// The root's clock runs for `ms`, its ticks fire, and what it changes in
    /// the lease lands.
    fn run(&mut self, ms: u64) {
        for _ in 0..ms / 100 {
            self.root.advance(100);
            self.backup.advance(100);
            let event = match self.root.core.ack.tick_timer {
                Some(id) => Event::Timer { id },
                None => Event::Activity {
                    last_write: WaitMs(0),
                    acked_seqs: Vec::new(),
                },
            };
            let out = self.root.step(event);
            self.talk(out);
            let out = land_reconfig(&mut self.root);
            self.talk(out);
        }
    }

    /// The log has every row of the root's journal, there and at the backup.
    fn ship(&mut self) {
        let tip = self.root.meta.journal_tip().unwrap();
        self.root.core.note_shipped(&[], tip);
    }

    /// The root says that node 2 is not its backup any more.
    fn dismiss(&mut self) -> Option<Result<(), String>> {
        let candidacy = self.candidacy;
        let at = w(self.backup.now);
        let out = self.backup.step(Event::HolderAlive {
            from: 1,
            epoch: 1,
            candidacy,
            listed: false,
            at,
            seq: 0,
            clock: 1,
            holder_expires: 0,
            sent: 0,
            guard: 0,
        });
        self.exchange(2, out)
    }

    /// Node 3 claims node 1's epoch and asks node 2 for its rows: the rids,
    /// and how far the hold is complete.
    fn claimed(&mut self) -> (Vec<Rid>, u64) {
        let out = self.backup.step(Event::Peer {
            from: 3,
            msg: PeerMsg::SealTail {
                req: OpId(40),
                epoch: 1,
                config_version: 2,
                from: 0,
                key: lease_of(1, 1, 0).renewal_key(),
                kept: false,
                tenure: (0, 0),
                closed_hold: false,
            },
        });
        sends(&out)
            .into_iter()
            .find_map(|(to, m)| match m {
                PeerMsg::SealedTail {
                    held: true,
                    txs,
                    through,
                    ..
                } if to == 3 => Some((
                    txs.iter()
                        .flat_map(|t| &t.records)
                        .filter_map(|r| match r {
                            LogRecord::Completed { rid } => Some(*rid),
                            _ => None,
                        })
                        .collect(),
                    *through,
                )),
                _ => None,
            })
            .unwrap_or_else(|| panic!("no tail: {out:?}"))
    }
}

/// The defect: the backup of a root left while it was the only other node
/// with rows the root had answered clients on. It takes no further row (a
/// refusal, so the root drops it and answers through the log), says what it
/// waits for, and has left only once the root has dropped it, which the root
/// does only once the log has what it was acknowledged. Fails before: the
/// leave was answered at once, and rows went on being acknowledged.
#[test]
fn a_leaving_backup_waits_for_its_roots_rows_and_takes_no_more() {
    let mut p = Pair::new();
    let one = p.write(1, "a");
    assert_eq!(p.answered, vec![one], "a member's acknowledgement");
    assert_eq!(p.leave(), None, "left with node 1's row");
    let view = p.backup.core.deleg_view().leave_waits_on;
    assert!(
        view.as_ref().is_some_and(|v| v.contains("rows of node 1")),
        "{view:?}"
    );

    p.acks.clear();
    p.write(2, "b");
    assert!(
        p.acks.iter().all(|refused| *refused) && !p.acks.is_empty(),
        "{:?}",
        p.acks
    );
    assert_eq!(p.answered, vec![one], "answered on a node that leaves");
    assert_eq!(tail_rids(&p.backup), vec![one], "took a row it would keep");
    assert!(p.backup.core.stats.backup_appends_refused_leaving >= 1);

    // Listed until the log has what rests on the backup.
    p.run(1_000);
    assert_eq!(
        p.root.core.lease.backups(),
        [2],
        "dropped with rows only it has"
    );
    assert_eq!(p.leave_after(500), None);
    p.ship();
    p.run(1_000);
    assert_eq!(p.root.core.lease.backups(), [0u64; 0]);
    assert_eq!(p.leave_after(500), None, "it is not told yet");
    assert_eq!(p.dismiss(), Some(Ok(())));
    assert_eq!(p.backup.core.deleg_view().leave_waits_on, None);
}

/// The root dies between the refusal and the change of its lease: the leaving
/// node is still a member. It hands the claimant every row it acknowledged and
/// says its copy is complete up to there and no further.
#[test]
fn a_leaving_backup_hands_a_claimant_what_it_acknowledged() {
    let mut p = Pair::new();
    let one = p.write(1, "a");
    let acked = p.backup.core.bk.acked;
    assert!(acked > 0);
    assert_eq!(p.leave(), None);
    p.write(2, "b");
    assert_eq!(p.root.core.lease.backups(), [2], "still listed");
    assert_eq!(p.claimed(), (vec![one], acked));
    // And its rows still keep it.
    assert_eq!(p.leave_after(500), None);
}

/// Out of time, the leave fails and says what it holds and what to do next;
/// the root takes the node back as its backup in the same tenure, with
/// nothing restarted, after a backoff.
#[test]
fn a_backup_whose_leave_failed_is_a_backup_again() {
    let mut p = Pair::new();
    p.root.core.cfg.backup_stable_ms = 0;
    p.root.core.cfg.backup_reconfig_min_ms = 1_000;
    p.write(1, "a");
    assert_eq!(p.leave(), None);
    p.write(2, "b");
    let wait = p.backup.core.leave_wait_ms() as u64 + 1_000;
    let Some(Err(why)) = p.leave_after(wait) else {
        panic!("no refusal");
    };
    assert!(
        why.contains("1 rows of node 1") && why.contains("run the leave again"),
        "{why}"
    );
    assert_eq!(p.backup.core.deleg_view().leave_waits_on, None);

    p.ship();
    p.run(1_000);
    assert_eq!(p.root.core.lease.backups(), [0u64; 0], "it refused rows");
    p.dismiss();
    p.run(5_000);
    assert_eq!(p.root.core.lease.backups(), [2], "not taken back");
    assert_eq!(p.root.core.lease.epoch(), Some(1));
    let three = p.write(3, "c");
    p.run(500);
    assert!(p.answered.contains(&three));
    assert!(tail_rids(&p.backup).contains(&three));
}

/// A node that refuses the root's epoch, the root not told that it leaves, is
/// asked again, but not at every tick.
#[test]
fn a_leaving_candidate_is_asked_again_after_a_backoff() {
    let mut p = Pair::new();
    p.backup.core.cfg.delegation = false;
    p.root.core.cfg.backup_stable_ms = 0;
    p.root.core.cfg.backup_reconfig_min_ms = 1_000;
    assert_eq!(p.leave(), Some(Ok(())));
    p.ship();
    p.write(1, "a");
    p.ship();
    p.run(1_000);
    assert_eq!(p.root.core.lease.backups(), [0u64; 0]);
    p.acks.clear();
    p.run(10_000);
    assert!((1..=4).contains(&p.acks.len()), "{:?}", p.acks);
}

/// A node that an operator retires (or that told its root it leaves) is
/// taken out of the lease and is no candidate, though it answers.
#[test]
fn a_root_lists_no_node_that_leaves() {
    let mut p = Pair::new();
    p.root.core.cfg.backup_stable_ms = 0;
    p.root.core.cfg.backup_reconfig_min_ms = 1_000;
    p.write(1, "a");
    p.ship();
    p.run(500);
    assert_eq!(p.root.core.lease.backups(), [2]);
    let end = Control::EndGrantsOf { node: 2 };
    p.root.core.cfg.delegation = false;
    let out = p.root.step(Event::Control {
        op: OpId(8),
        req: end.clone(),
    });
    let why = control_answer(&out, 8).expect("answered").unwrap_err();
    assert!(why.contains("stop it"), "{why}");
    p.root.core.cfg.delegation = true;
    p.write(2, "b");
    p.root.step(Event::Control {
        op: OpId(9),
        req: end,
    });
    // Its row is in the log, the lease that lists it is not replaced yet.
    p.root.advance(300);
    p.root.core.ack.reconfig_wanted = None;
    p.ship();
    let out = leave_tick(&mut p.root, 500);
    p.talk(out);
    assert_eq!(p.retired, None, "retired a listed backup");
    p.run(1_000);
    assert_eq!(p.root.core.lease.backups(), [0u64; 0]);
    p.ship();
    let out = leave_tick(&mut p.root, 500);
    p.talk(out);
    assert_eq!(p.retired, Some(Ok(())));
    p.run(3_000);
    assert_eq!(p.root.core.ack.candidate, None);
    assert_eq!(p.root.core.lease.backups(), [0u64; 0]);
}

/// Rows of an earlier root's group whose owner never comes back: the leave is
/// refused with their number and epoch, never answered as if they were
/// nothing. An unreadable store is not "nothing" either.
#[test]
fn a_leave_does_not_drop_the_copies_of_an_earlier_group() {
    let mut p = Pair::new();
    p.write(1, "a");
    let rows = Replica::backup_tail(&p.backup.meta, 1).unwrap();
    let mut h = Harness::new(3);
    h.core.cfg.delegation = false;
    assert!(Replica::member_copy_put(&h.meta, 1, 2, &rows));
    let out = release_grants(&mut h, 5);
    assert_eq!(control_answer(&out, 5), None);
    let wait = h.core.leave_wait_ms() as u64 + 1_000;
    let out = leave_tick(&mut h, wait);
    let Some(Err(why)) = control_answer(&out, 5) else {
        panic!("{out:?}");
    };
    assert!(why.contains("rows of the root of lease epoch 1"), "{why}");

    let mut h = Harness::new(3);
    h.core.cfg.delegation = false;
    constellation_meta::fail_deleg_backup_reads_on_this_thread_for_tests(1_000);
    let out = release_grants(&mut h, 5);
    constellation_meta::fail_deleg_backup_reads_on_this_thread_for_tests(0);
    assert_eq!(control_answer(&out, 5), None, "unreadable");
    let out = leave_tick(&mut h, 500);
    assert_eq!(control_answer(&out, 5), Some(Ok(())));
}
