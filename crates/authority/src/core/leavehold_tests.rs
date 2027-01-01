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

/// `h` is a member of an active epoch, on its disk too (ADR-99).
fn enter_epoch(h: &mut Harness) {
    h.meta
        .persist_epoch("1-1", &[1, 2], &Default::default(), 0, "active", None)
        .unwrap();
    h.core.pr.epoch_id = Some("1-1".into());
    h.core.epoch.open = true;
    h.core.epoch.active = true;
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
    // An append it refuses says that the root is there and what the log has.
    p.ship();
    let heard = p.backup.core.bk.last_heard;
    p.write(3, "c");
    assert!(
        p.backup.core.bk.last_heard > heard,
        "takes the root for dead"
    );
    assert_eq!(tail_rids(&p.backup), [] as [Rid; 0], "keeps logged rows");
    assert_eq!(p.leave_after(500), None, "it is listed");
    let on = p.backup.core.deleg_view().leave_waits_on;
    assert!(
        on.as_ref()
            .is_some_and(|v| v.contains("node 1 to drop it as its backup")),
        "{on:?}"
    );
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

/// A root and its one backup leave at once: each waits for the log, neither
/// for the other to stay.
#[test]
fn a_root_and_its_backup_can_leave_together() {
    let mut p = Pair::new();
    p.write(1, "a");
    let out = release_grants(&mut p.root, 9);
    p.talk(out);
    assert_eq!(p.leave(), None, "left with node 1's row");
    p.run(1_000);
    // (The root's own row is its engine's to flush before it retires.)
    assert_eq!(p.root.core.lease.backups(), [2]);
    assert_eq!(p.leave_after(500), None, "left before the log had the row");

    let mut left = None;
    for _ in 0..10 {
        p.ship();
        p.run(500);
        let out = leave_tick(&mut p.root, 0);
        p.talk(out);
        if p.root.core.lease.backups().is_empty() {
            left = left.or_else(|| p.dismiss());
        }
        left = left.or_else(|| p.leave_after(0));
    }
    assert_eq!(p.retired, Some(Ok(())), "the root");
    assert_eq!(left, Some(Ok(())), "the backup");
}

/// The root is gone and so is its group: no node can take over, and the leave
/// of the root names the command that ends the wait, not only the wait.
#[test]
fn the_leave_of_a_root_whose_group_is_gone_names_whom_to_start() {
    let mut h = Harness::new(3);
    h.core.cfg.delegation = true;
    h.core.cfg.p2p = true;
    let mut lease = replicix_objcas::Lease::granted("p0", 1, 4, 1_000);
    lease.backups = vec![2];
    h.core.lease.cached_holder = Some(1);
    h.core.lease.last_seen = Some(lease.clone());
    let refusal = |h: &mut Harness| {
        let out = h.step(Event::Control {
            op: OpId(9),
            req: Control::EndGrantsOf { node: 1 },
        });
        control_answer(&out, 9).expect("answered").unwrap_err()
    };
    let why = refusal(&mut h);
    assert!(why.contains("a write on this node has it try"), "{why}");

    let now = h.clk();
    h.core.bk.group_wait = Some(crate::core::seal_tail::GroupWait {
        epoch: 4,
        since: now.wait,
        sources: vec![1, 2],
        warned: now.wait,
        last_attempt: now.wait,
        asked_at: now.wait,
        asking_since: now.wait,
        key: lease.renewal_key(),
        kept: None,
        answered: Vec::new(),
        silent: vec![1, 2],
        replaced: Default::default(),
        holder_out: false,
        refused_by: Vec::new(),
        gap: None,
        gap_seen: false,
        in_doubt: None,
    });
    // Node 2 refused: it may hold the rows, so the leave says so, also
    // when node 2 is silent now.
    for refused in [false, true] {
        if refused {
            h.core.bk.group_wait.as_mut().unwrap().refused_by = vec![2];
        }
        let says = |why: String| {
            let what = if refused {
                "node(s) 2 refused and may hold acknowledged rows"
            } else {
                "start node(s) 1, 2, each with its own data folder"
            };
            assert!(why.contains(what), "{why}");
            assert!(!why.contains("abandon"), "{why}");
            assert!(!why.contains("stuck-changes"), "{why}");
            let cost = "if they never come back, the changes only they had are lost";
            assert_eq!(why.contains(cost), !refused, "{why}");
        };
        h.core.cfg.delegation = true;
        says(refusal(&mut h));

        // With delegation off any node answers. The lease does not name the
        // members of an epoch: the node whose takeover waits for one's rows
        // knows it. Fails before: it was retired, and the takeover went on
        // without its rows.
        h.core.cfg.delegation = false;
        let mut of = |node: NodeId| {
            let out = h.step(Event::Control {
                op: OpId(9),
                req: Control::EndGrantsOf { node },
            });
            control_answer(&out, 9).expect("answered")
        };
        says(of(2).unwrap_err());
        assert_eq!(of(5), Ok(()));

        // Nor does its own leave end without a root to give its grants back to.
        h.core.cfg.delegation = true;
        let out = release_grants(&mut h, 8);
        assert_eq!(control_answer(&out, 8), None);
        let wait = h.core.leave_wait_ms() as u64 + 1_000;
        let out = leave_tick(&mut h, wait);
        says(control_answer(&out, 8).expect("answered").unwrap_err());
    }
}

/// The first acknowledgement of an epoch's stream waits until it is on disk
/// that the node acknowledges it, which the driver writes off the core. The
/// next need no write. Nothing is acknowledged that would not be any more when
/// the note is written: the node leaves, or follows another holder, its epoch
/// closed, or a claimant was given the rows.
#[test]
fn the_first_stream_acknowledgement_waits_for_its_note() {
    type Change = fn(&mut Core);
    let meanwhile: [(&str, Change); 8] = [
        ("nothing", |_| {}),
        ("leaves", |c| c.dl.leave_self = true),
        ("unmounts", |c| c.dl.unmounting = true),
        ("closed", |c| c.epoch.open = false),
        ("replaced by a promise", |c| c.epoch.active = false),
        ("replaced, not active on disk", |c| {
            c.pr.epoch_id = Some("1-2".into())
        }),
        ("follows node 2", |c| c.lease.cached_holder = Some(2)),
        ("sealed", |c| {
            c.pr.carried = Some(crate::event::Carrier {
                node: 1,
                epoch: 1,
                expires_unix_ms: i64::MAX,
            });
            let body = constellation_types::LeaseBody {
                epoch: 1,
                config_version: 1,
                holder_wait_ms: i64::MAX,
            };
            c.bk.sealed_tenures.insert((1, 1), body);
        }),
    ];
    for (what, change) in meanwhile {
        let (mut owner, mut h, req) = stream_pair();
        submit_create(&mut owner, 1, "a");
        let (segment, _) = holder_ship(&mut owner, 1, 100);
        h.step(Event::Peer {
            from: 1,
            msg: segment_frame(req, 1, 1, segment),
        });
        enter_epoch(&mut h);
        // (Not `Harness::step`, which writes the note at once.)
        let mut stream = |h: &mut Harness, seq: u64, name: &str| {
            submit_create(&mut owner, seq, name);
            let msg = PeerMsg::StreamAhead {
                epoch: 1,
                base: 1,
                txs: Replica::journal_txs_from(&owner.meta, 1, 100),
                committed: true.into(),
            };
            h.core
                .handle(h.clk(), Event::Peer { from: 1, msg }, &h.meta)
        };
        let acks = |out: &[Action]| {
            let sent = sends(out).into_iter();
            sent.filter_map(|(_, m)| match m {
                PeerMsg::StreamAheadAck { through, .. } => Some(*through),
                _ => None,
            })
            .collect::<Vec<_>>()
        };
        let notes = |out: &[Action]| {
            let note = |a: &&Action| matches!(a, Action::NoteStreamAcked { epoch: 1 });
            out.iter().filter(note).count()
        };
        let noted = |h: &mut Harness, ok: bool| {
            let event = Event::StreamAckNoted { epoch: 1, ok };
            h.core.handle(h.clk(), event, &h.meta)
        };
        let out = stream(&mut h, 2, "b");
        assert_eq!((acks(&out), notes(&out)), (vec![], 1));
        let out = noted(&mut h, false);
        assert_eq!((acks(&out), notes(&out)), (vec![], 0), "not on disk");
        let out = stream(&mut h, 3, "c");
        assert_eq!((acks(&out), notes(&out)), (vec![], 1));
        let out = stream(&mut h, 4, "d");
        assert_eq!((acks(&out), notes(&out)), (vec![], 0), "one at a time");
        change(&mut h.core);
        let out = noted(&mut h, true);
        let told = |h: &Harness| match h.core.bk.ahead_next {
            Some((_, next)) if what == "nothing" => vec![next - 1],
            _ => vec![],
        };
        assert_eq!((acks(&out), notes(&out)), (told(&h), 0), "{what}");
        let out = stream(&mut h, 5, "e");
        assert_eq!((acks(&out), notes(&out)), (told(&h), 0), "{what}");
        assert_eq!(acks(&noted(&mut h, true)), [] as [u64; 0], "asked for");
    }
}

/// S3 stays away while the leave waits: the engine gives it up, and it is
/// taken back as at its deadline. One that was answered already is not: the
/// retirement may be out.
#[test]
fn a_leave_given_up_while_it_waits_is_taken_back() {
    for answered in [false, true] {
        let mut p = Pair::new();
        p.write(1, "a");
        assert_eq!(p.leave(), None);
        if answered {
            p.ship();
            p.run(1_000);
            assert_eq!(p.dismiss(), Some(Ok(())));
        }
        let out = p.backup.step(Event::Control {
            op: OpId(99),
            req: crate::event::Control::LeaveGiveUp {
                why: "S3 did not answer".into(),
            },
        });
        assert_eq!(p.backup.core.dl.leave_self, answered);
        let told: Vec<String> = out
            .iter()
            .filter_map(|a| match a {
                Action::ControlDone { result: Err(e), .. } => Some(e.clone()),
                _ => None,
            })
            .collect();
        if answered {
            assert_eq!(told, [] as [String; 0]);
        } else {
            assert_eq!(told.len(), 1, "{told:?}");
            assert!(
                told[0].contains("S3 did not answer") && told[0].contains("1 rows of node 1"),
                "{told:?}"
            );
        }
    }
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
    p.acks.clear();
    p.run(3_000);
    assert_eq!(p.acks, [] as [bool; 0], "asked to be a backup");
    assert_eq!(p.root.core.lease.backups(), [0u64; 0]);
    // Nor one it was already bringing up.
    p.root.core.ack.candidate = Some(2);
    p.run(100);
    assert_eq!(p.root.core.ack.candidate, None);
}

/// A node may be asked for its tail as long as any lease of this root that is
/// in S3, or may be, names it.
#[test]
fn a_node_is_named_by_every_lease_that_may_be_in_s3() {
    let mut p = Pair::new();
    p.root.core.cfg.backup_stable_ms = 0;
    p.root.core.cfg.backup_reconfig_min_ms = 1_000;
    let named = |p: &Pair| [2, 5, 6].map(|n| p.root.core.lease_may_name(n));
    assert_eq!(named(&p), [true, false, false], "the lease held");

    // The tail it inherited is in that group's copies only.
    let held = &mut p.root.core.lease.held.as_mut().unwrap().0;
    held.inherited_tail = Some(Box::new(replicix_objcas::InheritedTail {
        epoch: 1,
        config_version: 1,
        members: vec![5],
        through: 1,
        kept: false,
        holder: 0,
    }));
    assert_eq!(named(&p), [true, true, false], "the group inherited from");
    p.root.core.lease.held.as_mut().unwrap().0.inherited_tail = None;

    // A CAS whose answer was lost may have landed.
    p.root.core.lease.reconfig_doubt = Some(crate::core::lease::ReconfigDoubt {
        unmarked_sealable: false,
        backups: vec![6],
        sets: vec![vec![6]],
    });
    assert_eq!(named(&p), [true, false, true], "a lost answer");
    p.root.core.lease.reconfig_doubt = None;

    // One that lists it is out, and the lease held does not list it yet.
    p.root.core.lease.held.as_mut().unwrap().0.backups.clear();
    p.root.core.ack.peers.clear();
    assert_eq!(named(&p), [false; 3]);
    for _ in 0..100 {
        if p.root.core.ack.reconfig.is_some() {
            break;
        }
        p.root.advance(100);
        p.backup.advance(100);
        let id = p.root.core.ack.tick_timer.expect("ticks");
        let out = p.root.step(Event::Timer { id });
        p.talk(out);
    }
    assert!(p.root.core.ack.reconfig.is_some(), "brings it up again");
    assert_eq!(p.root.core.lease.backups(), [0u64; 0]);
    assert_eq!(named(&p), [true, false, false], "a CAS that is out");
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

/// Rows acknowledged as a member of a continuation epoch, which are streamed
/// copies and no backup's tail: the hold's owner answers clients on that
/// acknowledgement, too. From the leave's start none is given; what was
/// acknowledged before is waited for until the log has it, and what the owner
/// streams later is not. Fails before: the leave was answered at once.
#[test]
fn a_leave_waits_for_what_an_epochs_member_acknowledged() {
    let (mut owner, mut h, req) = stream_pair();
    h.core.cfg.delegation = false;
    submit_create(&mut owner, 1, "a");
    let (segment, _) = holder_ship(&mut owner, 1, 100);
    h.step(Event::Peer {
        from: 1,
        msg: segment_frame(req, 1, 1, segment),
    });
    // The owner streams all its journal has: what a member acknowledges.
    let stream = |owner: &mut Harness, h: &mut Harness| {
        let out = h.step(Event::Peer {
            from: 1,
            msg: PeerMsg::StreamAhead {
                epoch: 1,
                base: 1,
                txs: Replica::journal_txs_from(&owner.meta, 1, 100),
                committed: true.into(),
            },
        });
        sends(&out).into_iter().find_map(|(_, m)| match m {
            PeerMsg::StreamAheadAck { through, .. } => Some(*through),
            _ => None,
        })
    };
    submit_create(&mut owner, 2, "b");
    // In no epoch it is one more reader, and nobody is answered on its copy.
    assert_eq!(stream(&mut owner, &mut h), None);
    let extent = Replica::streamed_extent(&h.meta).unwrap();
    assert_eq!(extent, Default::default());

    enter_epoch(&mut h);
    constellation_meta::fail_deleg_backup_reads_on_this_thread_for_tests(1_000);
    assert_eq!(stream(&mut owner, &mut h), None, "not on disk");
    constellation_meta::fail_deleg_backup_reads_on_this_thread_for_tests(0);
    let acknowledged = stream(&mut owner, &mut h);
    assert!(acknowledged.is_some());

    let out = release_grants(&mut h, 5);
    assert_eq!(control_answer(&out, 5), None);
    let waits = h.core.dl.leave_waits_on.clone().unwrap();
    assert!(waits.contains("the continuation epoch"), "{waits}");
    let (first, _) = holder_ship(&mut owner, 2, 100);
    submit_create(&mut owner, 3, "c");
    assert_eq!(
        stream(&mut owner, &mut h),
        None,
        "acknowledged while leaving"
    );

    h.core.epoch.open = false;
    let out = leave_tick(&mut h, 500);
    assert_eq!(control_answer(&out, 5), None);
    let waits = h.core.dl.leave_waits_on.clone().unwrap();
    assert_eq!(waits, "1 rows the root of lease epoch 1 streamed to it");
    constellation_meta::fail_deleg_backup_reads_on_this_thread_for_tests(1_000);
    let out = leave_tick(&mut h, 500);
    constellation_meta::fail_deleg_backup_reads_on_this_thread_for_tests(0);
    assert_eq!(control_answer(&out, 5), None, "unreadable");

    // The log has "b", not "c".
    let out = h.step(Event::Peer {
        from: 1,
        msg: segment_frame(req, 2, 2, first),
    });
    assert_eq!(control_answer(&out, 5), Some(Ok(())));

    // The leave fails after all: the member acknowledges again, "c" too.
    h.step(Event::Control {
        op: OpId(6),
        req: Control::LeaveFailed,
    });
    h.core.epoch.open = true;
    assert!(stream(&mut owner, &mut h) > acknowledged);

    // The next leave waits for "c", and while it cannot tell.
    h.core.epoch.open = false;
    let noted = h.meta.kv_get("stream_acked").unwrap().unwrap();
    h.meta.kv_set("stream_acked", "?").unwrap();
    let mut out = release_grants(&mut h, 7);
    for waits in [
        "the rows it holds of other nodes' streams (unreadable)",
        "1 rows the root of lease epoch 1 streamed to it",
    ] {
        out.extend(leave_tick(&mut h, 500));
        assert_eq!(control_answer(&out, 7), None);
        assert_eq!(h.core.dl.leave_waits_on.as_deref(), Some(waits));
        h.meta.kv_set("stream_acked", &noted).unwrap();
    }
}

fn stream_tx(idx: u64) -> constellation_meta::DelegateTx {
    let rid = Rid {
        node: 3,
        incarnation: 1,
        seq: idx,
    };
    constellation_meta::DelegateTx {
        idx,
        rid: Some(rid),
        records: vec![LogRecord::Completed { rid }],
        deps: Default::default(),
    }
}

fn group(version: u64, backups: &[NodeId]) -> LogRecord {
    LogRecord::DelegateNodeGroup {
        node: 3,
        gen: 7,
        version,
        backups: backups.to_vec(),
    }
}

/// Node `me` over a log with `/d` delegated to node 3 (generation 7), whose
/// recorded backup is node 4; node 1 is the root.
fn over_a_backed_stream(me: NodeId) -> Harness {
    let mut h = Harness::new(me);
    h.core.cfg.delegation = true;
    h.core.cfg.p2p = true;
    h.core.lease.cached_holder = Some(1);
    delegated_to_me(&h.meta, 3);
    logged(&mut h, 2, &[], &[group(1, &[4])]);
    h
}

/// The log's segment `seq` reaches `h`: `records`, and rows of streams.
fn logged(h: &mut Harness, seq: u64, streams: &[(u64, u64)], records: &[LogRecord]) -> Vec<Action> {
    Replica::apply_segment(&h.meta, seq, 1, 0, &[], streams, records).unwrap();
    let mut out = Vec::new();
    h.core.delegation_sync(h.clk(), &h.meta, &mut out);
    out
}

/// The delegate's append of row `idx` to node 4: what it is acknowledged
/// through (`None`: no answer).
fn stream_append(h: &mut Harness, idx: u64) -> Option<u64> {
    let out = h.step(Event::Peer {
        from: 3,
        msg: PeerMsg::DelegBackupAppend {
            req: OpId(100 + idx),
            gen: 7,
            txs: vec![stream_tx(idx)],
        },
    });
    sends(&out).into_iter().find_map(|(_, m)| match m {
        PeerMsg::DelegBackupAck {
            acked,
            sealed: false,
            ..
        } => Some(*acked),
        _ => None,
    })
}

/// The root has the note of node 4's leave: its answer.
fn root_knows(h: &mut Harness, out: &[Action]) -> Vec<Action> {
    let req = sends(out)
        .into_iter()
        .find_map(|(to, m)| match m {
            PeerMsg::DelegateStream { req, gen: 0, .. } if to == 1 => Some(*req),
            _ => None,
        })
        .expect("a leave note");
    h.step(Event::Peer {
        from: 1,
        msg: PeerMsg::DelegateStreamAck {
            req,
            gen: 0,
            round: 0,
            through: 0,
            committed: 0,
            refused: false,
            archive_bound: false,
            committed_on_group: 0,
        },
    })
}

fn leaving_row(node: NodeId, leaving: bool) -> LogRecord {
    LogRecord::NodeLeaving {
        node,
        req: 900,
        leaving,
    }
}

/// The defect at a delegate's backup. Once the root knows of the leave it is
/// silent (a refusal would stop the stream): it takes no row and answers none.
/// A row it acknowledged between the leave's start and that is counted: the
/// leave waits until the log has it, and until no group names the node. The
/// root that ends the stream is still handed everything. Fails before: the
/// leave was answered with the rows held.
#[test]
fn a_leaving_backup_of_a_delegate_waits_for_the_streams_rows() {
    let mut h = over_a_backed_stream(4);
    assert_eq!(stream_append(&mut h, 1), Some(1));
    let out = release_grants(&mut h, 5);
    assert_eq!(control_answer(&out, 5), None);
    assert_eq!(stream_append(&mut h, 2), Some(2), "the root does not know");
    let out = root_knows(&mut h, &out);
    assert_eq!(control_answer(&out, 5), None, "left with node 3's rows");
    assert_eq!(stream_append(&mut h, 3), None, "it vouched for a row");
    assert_eq!(h.meta.held_for_others().unwrap().streams, [(7, 2)].into());
    let waits = h.core.deleg_view().leave_waits_on.unwrap();
    assert!(waits.contains("2 rows of node 3's stream"), "{waits}");

    // The delegate is gone: the root asks for its rows.
    let out = h.step(Event::Peer {
        from: 1,
        msg: PeerMsg::DelegSeal {
            req: OpId(41),
            gen: 7,
        },
    });
    let sealed = sends(&out).into_iter().find_map(|(_, m)| match m {
        PeerMsg::DelegSealed {
            sealed: true, txs, ..
        } => Some(txs.iter().map(|t| t.idx).collect::<Vec<_>>()),
        _ => None,
    });
    assert_eq!(sealed, Some(vec![1, 2]));

    // The rows reach the log, then the group without it.
    type Step<'a> = (&'a [(u64, u64)], LogRecord, &'a str);
    let steps: [Step; 3] = [
        (&[(7, 1)], group(1, &[4]), "1 rows of node 3's stream"),
        (&[(7, 2)], group(1, &[4]), "drop it as the backup"),
        (&[], group(2, &[]), ""),
    ];
    for (seq, (streams, record, waits)) in (3..).zip(steps) {
        let mut out = logged(&mut h, seq, streams, &[record]);
        out.extend(leave_tick(&mut h, 500));
        let on = h.core.deleg_view().leave_waits_on.unwrap_or_default();
        if waits.is_empty() {
            assert_eq!(control_answer(&out, 5), Some(Ok(())), "{on}");
        } else {
            assert_eq!(control_answer(&out, 5), None);
            assert!(on.contains(waits), "{on}");
        }
    }
}

/// The log's segment `seq` of `epoch`, with the numbers of its rows.
fn numbered(
    h: &mut Harness,
    (seq, epoch): (u64, u64),
    streams: &[(u64, u64)],
    records: &[LogRecord],
) -> Vec<Action> {
    let rows: Vec<u64> = (1_000 * seq..).take(records.len()).collect();
    Replica::apply_segment(&h.meta, seq, epoch, 0, &rows, streams, records).unwrap();
    let mut out = Vec::new();
    h.core.delegation_sync(h.clk(), &h.meta, &mut out);
    out
}

/// A change of node 3 whose request a drop names, with this node's copy of it: a row of the
/// root's journal, or of node 3's stream.
fn dropped_copy(h: &mut Harness, of_stream: bool) -> Vec<LogRecord> {
    let mut tx = stream_tx(1);
    tx.records.insert(
        0,
        LogRecord::Create {
            parent: ROOT_INO,
            name: "taken".into(),
            ino: (3 << 40) | 9,
            mode: 0o644,
            uid: 0,
            gid: 0,
            time_ns: 1,
        },
    );
    let (rid, records) = (tx.rid, tx.records.clone());
    let number = if of_stream {
        h.meta.deleg_backup_append(7, 0, &[tx]).unwrap();
        ((1 << 62) + 7, 1)
    } else {
        let row = constellation_meta::BackupTx {
            first: 1,
            last: 2,
            records: records.clone(),
            origin: (0, 0),
        };
        h.meta.backup_append(1, &[row]).unwrap();
        (1, 1)
    };
    let drop = LogRecord::DropHeld {
        ino: 9,
        chunks: Vec::new(),
        rolled_back: vec![(number, rid)],
        fills: Vec::new(),
        queued: Vec::new(),
    };
    let streams: &[_] = if of_stream { &[(7, 1)] } else { &[] };
    numbered(h, (3, 1), streams, &[group(2, &[]), drop]);
    records
}

/// A drop took a change out, and this node has a copy. The node that is to run it again is off:
/// the leave waits, and says which node to start. It ends once the log has the change, a
/// refusal (the requester did not come back, so the dropper settled the request), or, if the
/// dropper is gone for good, a later root's epoch: then the copy is kept aside.
#[test]
fn a_leave_names_the_node_that_is_to_run_a_dropped_change_again() {
    for of_stream in [false, true] {
        for end in ["run again", "abandoned", "another root"] {
            let mut h = over_a_backed_stream(4);
            h.core.lease.last_seen = Some(lease_of(1, 1, h.now.0 + 10_000));
            let records = dropped_copy(&mut h, of_stream);
            let out = release_grants(&mut h, 5);
            let mut out = root_knows(&mut h, &out);
            out.extend(leave_tick(&mut h, 500));
            let what = format!("of a stream: {of_stream}, {end}");
            assert_eq!(control_answer(&out, 5), None, "{what}");
            let on = h.core.deleg_view().leave_waits_on.unwrap_or_default();
            let node = if of_stream {
                "(node 3: start it"
            } else {
                "node 1, the root of lease epoch 1"
            };
            assert!(
                on.contains(node) && on.contains("1 changes again"),
                "{what}: {on}"
            );
            assert_eq!(on.contains("Lost nodes"), of_stream, "{what}: {on}");

            let rid = stream_tx(1).rid.unwrap();
            let refused = LogRecord::Refused {
                rid,
                code: constellation_meta::ABANDONED_CODE,
            };
            let ended = LogRecord::DelegateNodeEnded {
                node: 3,
                gen: 7,
                through: 1,
            };
            let (epoch, segment, kept) = match end {
                "run again" => (1, records, 0),
                "abandoned" => (1, vec![refused], 1),
                _ => (2, vec![ended], 1),
            };
            let mut out = numbered(&mut h, (4, epoch), &[], &segment);
            out.extend(leave_tick(&mut h, 500));
            let on = h.core.deleg_view().leave_waits_on;
            assert_eq!(control_answer(&out, 5), Some(Ok(())), "{what}: {on:?}");
            assert_eq!(h.meta.kept_changes_count().unwrap(), kept, "{what}");
        }
    }
}

/// A leave that ran out of time: the backup answers its delegate again.
#[test]
fn a_backup_of_a_delegate_whose_leave_failed_answers_again() {
    let mut h = over_a_backed_stream(4);
    stream_append(&mut h, 1);
    let out = release_grants(&mut h, 5);
    root_knows(&mut h, &out);
    assert_eq!(stream_append(&mut h, 2), None);
    let wait = h.core.leave_wait_ms() as u64 + 1_000;
    let out = leave_tick(&mut h, wait);
    let why = control_answer(&out, 5).expect("answered").unwrap_err();
    assert!(why.contains("1 rows of node 3's stream"), "{why}");
    assert_eq!(stream_append(&mut h, 2), Some(2));
    // And a new leave starts by telling the root: not silent before.
    release_grants(&mut h, 6);
    assert_eq!(stream_append(&mut h, 3), Some(3));
}

/// The delegate drops a backup that the log says leaves, with the append in
/// flight and the request to record it, chooses none that leaves, and takes
/// the node back once the log says that it stays.
#[test]
fn a_delegate_has_no_backup_that_leaves() {
    let mut h = over_a_backed_stream(3);
    h.core.cfg.backup_rtt_budget_ms = 50;
    h.core.cfg.backups_max = 1;
    h.core.cfg.backup_stable_ms = 0;
    h.step(roster_ev(vec![1, 3, 4], WaitMs(i64::MAX)));
    h.step(Event::Peers {
        registry_complete: true,
        links: vec![crate::event::PeerLink {
            node: 4,
            connected: true,
            last_seen: None,
            rtt_ms: Some(5),
            since: Some(WaitMs(0)),
        }],
        lapses: 0,
    });
    assert_eq!(h.core.dl.mine[&7].backup, Some(4));
    let req = OpId(77);
    let d = h.core.dl.mine.get_mut(&7).unwrap();
    d.backup_inflight = Some((req, 1));
    d.group_requested = Some(vec![4]);
    let kind = crate::core::delegate::ReqKind::BackupAppend;
    h.core.dl.by_req.insert(req, (7, kind));

    logged(&mut h, 3, &[], &[leaving_row(4, true)]);
    let d = &h.core.dl.mine[&7];
    assert_eq!((d.backup, d.backup_inflight), (None, None));
    assert_eq!(d.group_requested, Some(Vec::new()), "asks for another set");
    assert!(
        !h.core.dl.by_req.contains_key(&req),
        "its failure would count"
    );
    h.advance(100);
    h.step(Event::Activity {
        last_write: WaitMs(0),
        acked_seqs: Vec::new(),
    });
    assert_eq!(h.core.dl.mine[&7].backup, None, "chosen though it leaves");

    // A request for it from before the word came is not waited for.
    logged(&mut h, 4, &[], &[group(2, &[])]);
    let d = h.core.dl.mine.get_mut(&7).unwrap();
    assert!(d.group_backups.is_empty() && d.group_requested.is_none());
    d.group_requested = Some(vec![4]);
    logged(&mut h, 5, &[], &[]);
    assert_eq!(h.core.dl.mine[&7].group_requested, None);

    logged(&mut h, 6, &[], &[leaving_row(4, false)]);
    h.advance(100);
    h.step(Event::Activity {
        last_write: WaitMs(0),
        acked_seqs: Vec::new(),
    });
    assert_eq!(h.core.dl.mine[&7].backup, Some(4), "not taken back");
}

/// The backup of a delegate leaves by itself: the root does not acknowledge
/// its note while a group names it, or before the record that does not is
/// durable, that of a later look included.
#[test]
fn a_leave_note_is_answered_when_no_group_names_the_node() {
    let mut h = root_with_delegate_backed_by(4);
    h.core.roster.make_singleton_for_test(1);
    let told = |h: &mut Harness| {
        let out = h.step(Event::Peer {
            from: 4,
            msg: PeerMsg::DelegateStream {
                req: OpId(100),
                gen: crate::core::delegate::LEAVE_NOTE_GEN,
                round: 0,
                txs: Vec::new(),
                leaving: Vec::new(),
                leaving_barriers: Vec::new(),
                released: Some(constellation_meta::locks::ReleaseNote {
                    leaving: true,
                    ..Default::default()
                }),
                stamp: None,
            },
        });
        sends(&out)
            .into_iter()
            .find_map(|(_, m)| match m {
                PeerMsg::DelegateStreamAck { refused, .. } => Some(!*refused),
                _ => None,
            })
            .expect("answered")
    };
    let ship = |h: &mut Harness| {
        let tip = h.meta.journal_tip().unwrap();
        h.core.note_shipped(&[], tip);
    };
    let group = |h: &mut Harness, req: u64, backup: Option<NodeId>| {
        h.step(Event::Peer {
            from: 3,
            msg: PeerMsg::DelegRenew {
                req: OpId(req),
                gen: 7,
                round: 1,
                backup,
                stream_head: 0,
                stream_head_at: 0,
                first: false,
                stamp: None,
            },
        })
    };
    assert!(!told(&mut h));
    ship(&mut h);
    assert!(!told(&mut h), "a group names it");
    group(&mut h, 2, None);
    assert!(!told(&mut h), "the group's record is not durable");
    ship(&mut h);
    assert!(told(&mut h));

    // Named again (a lease's lost answer), and then not: from a later record.
    h.core.lease.reconfig_doubt = Some(crate::core::lease::ReconfigDoubt {
        unmarked_sealable: false,
        backups: vec![4],
        sets: vec![vec![4]],
    });
    assert!(!told(&mut h));
    h.core.lease.reconfig_doubt = None;
    let (rid, op) = (h.rid(1), h.create("later"));
    h.step(Event::Submit {
        policy: Policy::Client,
        rid,
        op,
        tag: Default::default(),
    });
    assert!(!told(&mut h), "judged by the record of the first look");
    ship(&mut h);
    assert!(told(&mut h));
}

/// An operator retires the backup of a delegate: the root records it in no
/// group again, and the retirement waits until no group names the node and
/// the record that says so is durable; out of time it names the delegate and
/// the way out.
#[test]
fn an_operators_leave_waits_for_the_groups_that_name_the_node() {
    for ends in [true, false] {
        let mut h = root_with_delegate_backed_by(4);
        let renew = |h: &mut Harness, req: u64, backup: Option<NodeId>| {
            h.step(Event::Peer {
                from: 3,
                msg: PeerMsg::DelegRenew {
                    req: OpId(req),
                    gen: 7,
                    round: 1,
                    backup,
                    stream_head: 0,
                    stream_head_at: 0,
                    first: false,
                    stamp: None,
                },
            })
        };
        let named = |h: &Harness| Replica::deleg_group(&h.meta, 7).unwrap().unwrap().backups;
        assert_eq!(named(&h), [4]);
        h.core.roster.make_singleton_for_test(1);
        h.step(Event::Control {
            op: OpId(9),
            req: Control::EndGrantsOf { node: 4 },
        });
        let ship = |h: &mut Harness| {
            let tip = h.meta.journal_tip().unwrap();
            h.core.note_shipped(&[], tip);
        };
        ship(&mut h);
        let out = leave_tick(&mut h, 500);
        assert_eq!(control_answer(&out, 9), None, "a group names it");
        if ends {
            renew(&mut h, 2, None);
            assert_eq!(named(&h), [0u64; 0]);
            renew(&mut h, 3, Some(4));
            assert_eq!(named(&h), [0u64; 0], "recorded though it leaves");
            ship(&mut h);
            let out = leave_tick(&mut h, 500);
            assert_eq!(control_answer(&out, 9), Some(Ok(())));
        } else {
            h.advance(h.core.leave_wait_ms() as u64);
            h.hold(1, None);
            let out = leave_tick(&mut h, 500);
            let why = control_answer(&out, 9).expect("answered").unwrap_err();
            assert!(why.contains("the backup of node 3's stream"), "{why}");
            assert!(why.contains("node 3 does not come back either"), "{why}");
        }
    }
}

/// A listing of node 3 is out when an operator retires node 3, and then the
/// lease lapses. The listing may have landed: until the root has read the lease
/// again, the leave does not end. Ended, the node would be gone while the lease
/// names it, and who takes over from this root waits for it.
#[test]
fn an_operators_leave_does_not_end_while_a_lapsed_lease_may_name_the_node() {
    let (mut h, _) = super::c1_counted::listed_holder();
    h.core.cfg.held_tail_staleness_ms = 1_000_000;
    h.core.cfg.delegation = true;
    h.core.cfg.p2p = true;
    h.advance(400);
    let mut out = Vec::new();
    h.core
        .issue_reconfig(h.clk(), vec![2, 3], &h.meta, &mut out);
    let (before, at) = h.core.lease.held.clone().unwrap();
    assert!(h.core.ack.reconfig.is_some(), "the listing is out");
    let out = h.step(Event::Control {
        op: OpId(9),
        req: Control::EndGrantsOf { node: 3 },
    });
    assert_eq!(control_answer(&out, 9), None, "{out:?}");
    let tip = h.meta.journal_tip().unwrap();
    h.core.note_shipped(&[], tip);
    // The wait outlasts the lapse.
    for w in &mut h.core.dl.leave_waits {
        w.deadline = w.deadline.plus(600_000);
    }
    super::c1_counted::lapse(&mut h);
    let waits = |h: &Harness| h.core.dl.leave_waits.len();
    assert_eq!(waits(&h), 1, "S3 may name the node");
    let out = leave_tick(&mut h, 500);
    assert_eq!(control_answer(&out, 9), None, "S3 may name the node");
    // It did not land: the renewal says so, and the leave ends.
    let (_, mut out) = super::c1_counted::renew_against(&mut h, before, at);
    let tip = h.meta.journal_tip().unwrap();
    h.core.note_shipped(&[], tip);
    out.extend(leave_tick(&mut h, 500));
    assert_eq!(control_answer(&out, 9), Some(Ok(())));
}

/// A backup that sealed its root's epoch claims it, and the root comes back
/// with its lease and without that backup: the watch, which looked while the
/// claim was collecting, looks again after it lost, and the role ends. Kept,
/// it held up the node's leave for good (label leave-holds, seed 1523).
#[test]
fn a_sealed_backup_whose_claim_lost_reads_that_it_is_not_listed() {
    let mut p = Pair::new();
    p.write(1, "a");
    let b = &mut p.backup;
    b.core.bk.sealed = 1;
    let watch = |b: &mut Harness| {
        b.advance(20_000);
        let id = b.core.bk.watch_timer.expect("the watch is not armed");
        b.step(Event::Timer { id })
    };
    // The claim has fetched a tail; the watch leaves it alone.
    b.core.bk.fetched = vec![crate::core::seal_tail::FetchedTail {
        epoch: 1,
        config_version: 1,
        members: vec![1, 2],
        through: 0,
        kept_owner: None,
    }];
    let out = watch(b);
    assert_eq!(lease_gets(&out).len(), 0, "read under a claim: {out:?}");
    // The claim won, and lost the lease before its gate took the tail in.
    b.core.bk.fetched.clear();
    b.hold(2, None);
    let out = watch(b);
    assert_eq!(lease_gets(&out).len(), 0, "read as the root: {out:?}");
    b.core.lease.held = None;
    // S3 does not answer the read.
    let out = watch(b);
    b.step(Event::S3 {
        op: lease_gets(&out)[0],
        result: S3Result::LeaseGet(Err(crate::event::S3Failure("away".into()))),
    });
    let out = watch(b);
    let mut lease = root_lease(1, 1, Ms(b.now.0 + 30_000));
    lease.config_version = 9;
    answer_job_read(b, &out, lease);
    assert_eq!(b.core.bk.role, None, "still a backup");
    assert_eq!(tail_rids(b), [] as [Rid; 0]);
}

/// The root a leaving node tells is not the root any more: it was idle and
/// released the lease. Its refusal has the node read the lease, which it may
/// take: the note went to the old root until the leave's deadline, time and
/// again (label leave-holds-deleg, seed 759).
#[test]
fn a_root_that_refuses_a_leave_note_is_checked_against_the_lease() {
    let mut h = Harness::new(3);
    h.core.cfg.delegation = true;
    h.core.cfg.p2p = true;
    h.core.lease.cached_holder = Some(1);
    let out = release_grants(&mut h, 5);
    let req = sends(&out)
        .into_iter()
        .find_map(|(to, m)| match m {
            PeerMsg::DelegateStream { req, gen: 0, .. } if to == 1 => Some(*req),
            _ => None,
        })
        .expect("no note");
    let out = h.step(Event::Peer {
        from: 1,
        msg: PeerMsg::DelegateStreamAck {
            req,
            gen: 0,
            round: 0,
            through: 0,
            committed: 0,
            refused: true,
            archive_bound: false,
            committed_on_group: 0,
        },
    });
    let mut lease = root_lease(1, 1, Ms(h.now.0 + 30_000));
    lease.released = true;
    answer_job_read(&mut h, &out, lease);
    leave_tick(&mut h, 2_000);
    assert_eq!(h.core.stats.leave_acquires, 1, "nobody becomes the root");
}

/// The operator who abandons a group hears what that gives up, before (the
/// leave's refusal, above) and with the answer.
#[test]
fn an_abandoned_groups_answer_says_what_is_lost() {
    let mut h = Harness::new(3);
    let key = replicix_objcas::Lease::granted("p0", 1, 4, 1_000).renewal_key();
    let now = h.clk();
    h.core.bk.group_wait = Some(crate::core::seal_tail::GroupWait {
        epoch: 4,
        since: now.wait,
        sources: vec![1, 2],
        warned: now.wait,
        last_attempt: now.wait,
        asked_at: now.wait,
        asking_since: now.wait,
        key,
        kept: None,
        answered: Vec::new(),
        silent: vec![1, 2],
        replaced: Default::default(),
        holder_out: false,
        refused_by: Vec::new(),
        gap: None,
        gap_seen: false,
        in_doubt: None,
    });
    let out = h.step(Event::Control {
        op: OpId(9),
        req: Control::Abandon {
            target: crate::AbandonTarget::Epoch(4),
            force: false,
        },
    });
    let said = out.iter().find_map(|a| match a {
        Action::ControlDone {
            result: Ok(ControlOk::Text(t)),
            ..
        } => Some(t.clone()),
        _ => None,
    });
    assert!(
        said.as_ref()
            .is_some_and(|t| t.contains("answered ones too, are lost")),
        "{said:?}"
    );
}

/// `h` unmounts: what the engine asks for first (control 6).
fn start_unmount(h: &mut Harness) -> Vec<Action> {
    h.step(Event::Control {
        op: OpId(6),
        req: Control::StickyRelease {
            dirs: Vec::new(),
            wait: true,
            why: crate::event::StickyReleaseWhy::Unmount,
        },
    })
}

/// A backup that unmounts takes no further row: the root answers no client on
/// it, drops it once the log has what rests on it, and answers through the
/// log. A suspension's release changes nothing.
#[test]
fn an_unmounting_backup_takes_no_more_rows_and_is_dropped() {
    let mut p = Pair::new();
    let one = p.write(1, "a");
    assert_eq!(p.answered, vec![one]);
    p.backup.step(Event::Control {
        op: OpId(5),
        req: Control::StickyRelease {
            dirs: Vec::new(),
            wait: true,
            why: crate::event::StickyReleaseWhy::Suspend,
        },
    });
    let two = p.write(2, "b");
    assert_eq!(p.answered, vec![one, two], "a suspending node is a backup");

    assert_eq!(
        control_answer(&start_unmount(&mut p.backup), 6),
        Some(Ok(()))
    );
    p.acks.clear();
    let three = p.write(3, "c");
    assert!(
        !p.acks.is_empty() && p.acks.iter().all(|refused| *refused),
        "{:?}",
        p.acks
    );
    assert_eq!(p.answered, vec![one, two], "answered on a refused copy");
    assert_eq!(tail_rids(&p.backup), vec![one, two], "took a row");
    p.ship();
    p.run(1_000);
    p.ship();
    p.run(1_000);
    assert_eq!(p.root.core.lease.backups(), [0u64; 0], "still listed");
    assert_eq!(p.answered, vec![one, two, three], "answered by the log");
}

/// Nor does it take a delegate's row, which it leaves unanswered.
#[test]
fn an_unmounting_backup_of_a_stream_takes_no_more_rows() {
    let mut h = over_a_backed_stream(4);
    assert_eq!(stream_append(&mut h, 1), Some(1));
    start_unmount(&mut h);
    assert_eq!(stream_append(&mut h, 2), None);
    assert_eq!(h.meta.unshipped().unwrap().held_for_others, 1);
}
