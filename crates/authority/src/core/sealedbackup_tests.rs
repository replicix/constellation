//! The recorded backup of a stream that never lapses answers "sealed": a root
//! that took over had asked that node for its copy, and may be ending the stream
//! for an operator who abandons it. The holder is held until the root confirms the
//! stream, and then goes on without that backup. A child of `tests`.
//!
//! [`World`] stands for the other nodes: it answers what the holder (node 3)
//! sends, after a delay, and runs the holder's timers.

use super::ackfix::{forward, holder, log_carries};
use super::root_own_sticky::{root_dominates, root_with_peer};
use super::step4_sticky::{abandon_node, root_with_a_silent_sticky_holder};
use super::*;
use crate::core::delegate::SealHold;
use crate::replica::Replica;
use constellation_fs_core::Ino;
use constellation_meta::SubtreeKind;
use std::collections::{BTreeMap, BTreeSet};

/// What a node answers to a renewal.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Says {
    Yes,
    /// The generation is not served any more.
    Ends,
    Nothing,
}

struct World {
    h: Harness,
    dir: Ino,
    timers: BTreeMap<TimerId, Ms>,
    wire: Vec<(Ms, Event)>,
    /// Whom the lease names, and at which epoch.
    lease: (NodeId, Epoch),
    /// Its holder let it go.
    released: bool,
    /// Nobody renews it: when it ends.
    ends: Option<Ms>,
    /// How often this node read it.
    lease_reads: usize,
    says: BTreeMap<NodeId, Says>,
    /// How long a root takes to answer a renewal.
    root_ms: u64,
    sealed: BTreeSet<NodeId>,
    /// Backups that do not answer.
    mute: BTreeSet<NodeId>,
    /// The nodes an append of the stream went to.
    appends: Vec<NodeId>,
    renewals: usize,
    /// The rids of the holder's own clients that were answered.
    answered: Vec<Rid>,
    /// The requests of other nodes that were accepted.
    accepted: Vec<OpId>,
    /// The root commits what it appends.
    commits: bool,
}

impl World {
    /// Node 1 is the root and `peers` are in reach. The stream is of `kind`.
    fn new(kind: SubtreeKind, peers: &[NodeId]) -> World {
        let (mut h, dir) = holder(kind);
        h.core.cfg.backup_rtt_budget_ms = 50;
        h.core.cfg.backups_max = 1;
        h.core.cfg.backup_stable_ms = 0;
        let lease = lease_of(1, 1, h.now.0 + 30_000);
        h.core.lease.last_seen = Some(lease.clone());
        h.core.lease.observe(h.clk(), Some(&(lease, tag())));
        let mut w = World {
            h,
            dir,
            timers: BTreeMap::new(),
            wire: Vec::new(),
            lease: (1, 1),
            released: false,
            ends: None,
            lease_reads: 0,
            says: BTreeMap::from([(1, Says::Yes)]),
            root_ms: 2,
            sealed: BTreeSet::new(),
            mute: BTreeSet::new(),
            appends: Vec::new(),
            renewals: 0,
            answered: Vec::new(),
            accepted: Vec::new(),
            commits: true,
        };
        let due = w.h.core.dl.mine[&7].renew_timer;
        w.timers.extend(due.map(|t| (t, w.h.now.plus(2_000))));
        // (Armed before this world listened.)
        let due = w.h.core.dl.stream_timer;
        w.timers.extend(due.map(|t| (t, w.h.now.plus(1))));
        w.reach(peers);
        w
    }

    /// The root and `peers` are linked.
    fn reach(&mut self, peers: &[NodeId]) {
        let mut nodes = vec![1, 3];
        nodes.extend(peers);
        let since = |n: NodeId| Some(WaitMs(n as i64));
        let links = [1]
            .iter()
            .chain(peers)
            .map(|node| crate::event::PeerLink {
                node: *node,
                connected: true,
                last_seen: None,
                // (Node 2 is too far away to be a backup.)
                rtt_ms: Some(if *node == 2 { 500 } else { 5 }),
                since: since(*node),
            })
            .collect();
        let out = self.h.step(roster_ev(nodes, WaitMs(i64::MAX)));
        self.hear(out);
        let out = self.h.step(Event::Peers {
            registry_complete: true,
            links,
            lapses: 0,
        });
        self.hear(out);
    }

    /// The holder's process starts again over its store.
    fn restart(&mut self) {
        self.h.core = Core::new(self.h.core.config().clone());
        self.timers.clear();
        self.wire.clear();
        self.h.core.lease.cached_holder = Some(1);
        self.h.core.lease.last_seen = Some(lease_of(1, 1, self.h.now.0 + 30_000));
        let mut out = Vec::new();
        self.h
            .core
            .delegation_sync(self.h.clk(), &self.h.meta, &mut out);
        self.hear(out);
    }

    /// [`Self::new`], with the backup node 4 sealed: the holder has heard so.
    fn sealed(kind: SubtreeKind, peers: &[NodeId]) -> World {
        let mut w = World::new(kind, peers);
        assert_eq!(w.mine().backup, Some(4), "setup: node 4 is the backup");
        w.sealed.insert(4);
        w
    }

    fn mine(&self) -> &crate::core::delegate::DelegateState {
        &self.h.core.dl.mine[&7]
    }

    /// For the failures.
    fn state(&self) -> String {
        let d = self.h.core.dl.mine.get(&7).map(|d| {
            (
                (d.stopped, d.seal_hold, d.renew, d.renew_timer, d.until),
                (d.backup, d.backup_acked, d.group_requested.clone()),
                (d.release.is_some(), d.inflight, d.streamed_through),
                (d.restart_q.is_some(), d.parked.len(), d.last_root),
            )
        });
        format!(
            "now {:?}, root {:?}, read {:?}, seen {:?}, stream {d:?}",
            self.h.now,
            self.h.core.holder_root(),
            self.h.core.lease.read_named,
            self.h
                .core
                .lease
                .last_seen
                .as_ref()
                .map(|l| (l.holder, l.epoch)),
        )
    }

    fn hear(&mut self, out: Vec<Action>) {
        let now = self.h.now;
        for a in out {
            match a {
                Action::SetTimer { id, after_ms, .. } => {
                    self.timers.insert(id, now.plus(after_ms));
                }
                Action::CancelTimer { id } => {
                    self.timers.remove(&id);
                }
                Action::Reply {
                    rid,
                    reply: ClientReply::Outcome(_),
                    ..
                } => self.answered.push(rid),
                Action::S3 {
                    op,
                    req: S3Op::LeaseGet,
                } => {
                    self.lease_reads += 1;
                    let ends = self.ends.unwrap_or(now.plus(30_000));
                    let mut body = lease_of(self.lease.0, self.lease.1, ends.0);
                    body.released = self.released;
                    let result = S3Result::LeaseGet(Ok(Some((body, tag()))));
                    self.wire.push((now.plus(2), Event::S3 { op, result }));
                }
                Action::SyncDelegStream { gen, through } => {
                    let ok = true;
                    let ev = Event::DelegStreamSynced { gen, through, ok };
                    self.wire.push((now.plus(1), ev));
                }
                Action::Send {
                    msg:
                        PeerMsg::MutateReply {
                            req,
                            outcome: MutateOutcome::Accepted { .. },
                            ..
                        },
                    ..
                } => self.accepted.push(req),
                Action::Send { to, msg } => self.sent(to, msg),
                _ => {}
            }
        }
    }

    fn sent(&mut self, from: NodeId, msg: PeerMsg) {
        let now = self.h.now;
        let (after, msg) = match msg {
            PeerMsg::DelegRenew {
                req, gen, round, ..
            } => {
                self.renewals += 1;
                let says = self.says.get(&from).copied().unwrap_or(Says::Nothing);
                if says == Says::Nothing {
                    return;
                }
                let mut answer = renewed(&self.h, req, gen, 0);
                let Event::Peer { msg, .. } = &mut answer else {
                    unreachable!()
                };
                if let PeerMsg::DelegRenewed {
                    round: r,
                    ttl_ms,
                    ends,
                    ..
                } = msg
                {
                    *r = round;
                    *ends = says == Says::Ends;
                    *ttl_ms = if says == Says::Yes { 5_000 } else { 0 };
                }
                (self.root_ms, msg.clone())
            }
            PeerMsg::DelegateStream {
                req, round, txs, ..
            } => {
                let last = txs.last().map_or(0, |t| t.idx);
                let committed = if self.commits { last } else { 0 };
                let ack = stream_ack_committed(from, req, round, last, committed);
                let Event::Peer { msg, .. } = ack else {
                    unreachable!()
                };
                (2, msg)
            }
            PeerMsg::DelegBackupAppend { req, gen, txs } => {
                self.appends.push(from);
                if self.mute.contains(&from) {
                    return;
                }
                let sealed = self.sealed.contains(&from);
                let last = txs.last().map_or(0, |t| t.idx);
                let msg = PeerMsg::DelegBackupAck {
                    req,
                    gen,
                    acked: if sealed { 0 } else { last },
                    sealed,
                };
                (2, msg)
            }
            _ => return,
        };
        self.wire.push((now.plus(after), Event::Peer { from, msg }));
    }

    /// `ms` pass.
    fn run(&mut self, ms: u64) {
        for _ in 0..ms {
            self.h.advance(1);
            let now = self.h.now;
            let (due, later) = std::mem::take(&mut self.wire)
                .into_iter()
                .partition(|(at, _)| *at <= now);
            self.wire = later;
            let due: Vec<(Ms, Event)> = due;
            for (_, ev) in due {
                let out = self.h.step(ev);
                self.hear(out);
            }
            let fired: Vec<TimerId> = self
                .timers
                .iter()
                .filter(|(_, at)| **at <= now)
                .map(|(id, _)| *id)
                .collect();
            for id in fired {
                if self.timers.remove(&id).is_some() {
                    let out = self.h.step(Event::Timer { id });
                    self.hear(out);
                }
            }
        }
    }

    /// A create of the holder's own client.
    fn create(&mut self, seq: u64) -> Rid {
        let rid = self.h.rid(seq);
        let ino = self.h.meta.allocate_ino(self.dir).unwrap();
        let out = self.h.step(Event::Submit {
            policy: Policy::Client,
            rid,
            op: MutateOp::Create {
                parent: self.dir,
                name: format!("own{seq}"),
                ino,
                mode: 0o644,
                uid: 0,
                gid: 0,
            },
            tag: Default::default(),
        });
        self.hear(out);
        rid
    }

    /// Whether a create of the holder's own client is answered within `ms`.
    fn serves(&mut self, seq: u64, ms: u64) -> bool {
        let rid = self.create(seq);
        self.run(ms);
        self.answered.contains(&rid)
    }

    /// The holder's own create, and the answer of the sealed backup to its row.
    fn hits_the_seal(&mut self) {
        assert!(self.serves(1, 0), "setup: the holder does not serve");
        while self.mine().backup == Some(4) {
            assert!(!self.wire.is_empty(), "setup: no answer of the backup");
            self.run(1);
        }
    }
}

/// The fault: the holder stopped for good and nobody ended the stream, so its
/// directory stayed unwritable (`reclaimed-before-the-ship` seeds 16, 181).
#[test]
fn a_holder_goes_on_without_the_backup_that_was_sealed() {
    for kind in [SubtreeKind::Sticky, SubtreeKind::Designated] {
        let mut w = World::sealed(kind, &[4]);
        w.hits_the_seal();
        w.run(200);
        assert!(!w.mine().stopped, "{kind:?}: the stream stopped");
        assert!(w.serves(2, 200), "{kind:?}: not served any more");
        w.run(5_000);
        assert_eq!(w.mine().backup, None, "{kind:?}: the sealed node again");
        assert_eq!(
            w.appends.iter().filter(|n| **n == 4).count(),
            1,
            "{kind:?}: appended to the sealed node again"
        );
    }
}

/// Another node in reach becomes the backup.
#[test]
fn a_holder_takes_another_backup_for_the_sealed_one() {
    let mut w = World::sealed(SubtreeKind::Sticky, &[4, 5]);
    w.hits_the_seal();
    w.run(200);
    assert_eq!(w.mine().backup, Some(5), "{}", w.state());
    assert!(w.serves(2, 200));
    assert!(w.appends.contains(&5), "no row went to the new backup");
    assert_eq!(w.mine().backup_acked, 2);
}

/// But not before the root has confirmed the stream.
#[test]
fn a_held_stream_gets_no_backup() {
    let mut w = World::sealed(SubtreeKind::Sticky, &[4, 5]);
    w.says.insert(1, Says::Nothing);
    w.run(10);
    w.hits_the_seal();
    w.run(1_000);
    assert!(w.mine().seal_hold.is_some(), "setup: {}", w.state());
    assert_eq!(w.mine().backup, None, "{}", w.state());
    assert!(!w.appends.contains(&5), "a row went out during the hold");
}

/// The group record that named the sealed node is replaced by one without it.
#[test]
fn the_sealed_backup_leaves_the_group_record() {
    let mut w = World::sealed(SubtreeKind::Sticky, &[4]);
    Replica::apply_segment(
        &w.h.meta,
        2,
        1,
        0,
        &[],
        &[],
        &[LogRecord::DelegateNodeGroup {
            node: 3,
            gen: 7,
            version: 1,
            backups: vec![4],
        }],
    )
    .unwrap();
    let mut out = Vec::new();
    w.h.core.delegation_sync(w.h.clk(), &w.h.meta, &mut out);
    w.hear(out);
    assert_eq!(w.mine().group_backups, [4], "setup");
    w.hits_the_seal();
    w.run(500);
    assert_eq!(w.mine().group_requested, Some(vec![]));
}

/// A placed grant stops as before: it is not renewed, so the root ends it.
#[test]
fn a_placed_grant_still_stops_at_a_sealed_backup() {
    let mut w = World::sealed(SubtreeKind::Placed, &[4]);
    w.create(1);
    w.run(500);
    assert!(w.mine().stopped);
    assert!(!w.serves(2, 500));
}

/// Nothing runs between "sealed" and the root's word, also what arrives later.
#[test]
fn nothing_runs_at_a_holder_that_no_root_confirms() {
    let mut w = World::sealed(SubtreeKind::Sticky, &[4]);
    w.says.insert(1, Says::Nothing);
    w.run(10);
    w.hits_the_seal();
    let rows = w.h.meta.delegate_idx(7).unwrap();
    assert!(!w.serves(2, 3_000), "answered without the root");
    assert_eq!(w.h.meta.delegate_idx(7).unwrap(), rows, "a row was written");
    let mut view = crate::core::DelegView::default();
    w.h.core.deleg_view_local(&mut view);
    assert!(view.mine[0].3, "the engine's fast path still admits");
    let told = &w.h.core.deleg_view().sticky[0];
    assert!(told.awaits_root, "status does not say it");
    assert_eq!(told.sealed_backups, [4]);
    let before = w.renewals;
    w.run(20_000);
    assert!(w.renewals > before, "the root is not asked any more");
    // The root is back: the stream goes on, with what waited.
    w.says.insert(1, Says::Yes);
    w.run(20_000);
    assert!(w.serves(3, 200), "held for good: {}", w.state());
}

/// The root refuses the renewals of a stream that an operator abandons: a holder
/// that is alive answers nothing between "sealed" and the end.
#[test]
fn an_abandon_stops_the_holder_that_its_seal_reached() {
    let mut w = World::sealed(SubtreeKind::Sticky, &[4]);
    w.says.insert(1, Says::Ends);
    w.hits_the_seal();
    assert!(!w.serves(2, 5_000), "answered in an abandoned stream");
    assert!(w.mine().stopped, "the root's word did not stop it");
    let view = w.h.core.deleg_view();
    assert!(view.sticky.iter().all(|s| !s.awaits_root), "{view:?}");
}

/// The root's half of it: while a forced abandon waits, no renewal is granted.
#[test]
fn a_root_that_abandons_a_stream_grants_it_no_renewal() {
    let (mut h, gen) = root_with_a_silent_sticky_holder();
    abandon_node(&mut h, 910, 3, None, true);
    assert!(!h.core.dl.gens[&gen].ended, "setup: the abandon waits");
    let out = h.step(Event::Peer {
        from: 3,
        msg: PeerMsg::DelegRenew {
            req: OpId(55),
            gen,
            round: 1,
            backup: None,
            stream_head: 0,
            stream_head_at: 0,
            first: false,
            stamp: None,
        },
    });
    let said = sends(&out).into_iter().find_map(|(_, m)| match m {
        PeerMsg::DelegRenewed { ttl_ms, ends, .. } => Some((*ttl_ms, *ends)),
        _ => None,
    });
    assert_eq!(said, Some((0, true)), "{out:?}");
}

/// A deposed root that does not know it yet still says yes, while the new one
/// abandons the stream. The lease names the new one.
#[test]
fn the_yes_of_a_deposed_root_does_not_count() {
    let mut w = World::sealed(SubtreeKind::Sticky, &[2, 4]);
    // (A read from before named the old one.)
    w.h.core.lease.read_named = Some((1, w.h.clk().honour));
    w.lease = (2, 2);
    w.says.insert(2, Says::Ends);
    w.hits_the_seal();
    assert!(!w.serves(2, 5_000), "the old root's word was taken");
    assert!(
        w.mine().stopped,
        "the new root was not asked: {}",
        w.state()
    );
}

/// The same node may hold the lease again, at a later epoch: what it said as the
/// deposed root still does not count. What it says now does.
#[test]
fn a_yes_from_an_earlier_tenure_of_the_root_does_not_count() {
    let mut w = World::sealed(SubtreeKind::Sticky, &[4]);
    w.lease = (1, 3);
    w.hits_the_seal();
    let asked = w.renewals;
    w.says.insert(1, Says::Yes);
    // (The first yes comes from the tenure at epoch 1.)
    for _ in 0..1_000 {
        if w.renewals > asked {
            break;
        }
        w.run(1);
    }
    assert!(w.renewals > asked, "no renewal");
    w.run(w.root_ms);
    w.says.insert(1, Says::Ends);
    assert!(!w.serves(2, 5_000));
    assert!(w.mine().stopped);
}

/// A new root takes over during the hold: it is asked, and its yes counts.
#[test]
fn a_new_root_confirms_a_held_stream() {
    let mut w = World::sealed(SubtreeKind::Sticky, &[2, 4]);
    w.says.insert(1, Says::Nothing);
    w.run(10);
    w.hits_the_seal();
    assert!(!w.serves(2, 200));
    w.lease = (2, 2);
    w.says.insert(2, Says::Yes);
    w.h.core.lease.name_holder(2, w.h.clk().honour);
    w.run(5_000);
    assert!(w.serves(3, 200), "held for good: {}", w.state());
}

/// A renewal that was on its way when the backup said "sealed" was answered by
/// a root that may not have begun the abandon.
#[test]
fn the_answer_to_an_earlier_renewal_does_not_count() {
    let mut w = World::sealed(SubtreeKind::Sticky, &[4]);
    // (The renewals of the setup are answered.)
    w.run(50);
    assert!(w.mine().renew.is_none(), "setup: {}", w.state());
    w.root_ms = 400;
    let mut out = Vec::new();
    let now = w.h.clk();
    w.h.core.deleg_renew_now(now, 7, &mut out);
    w.hear(out);
    assert!(w.mine().renew.is_some(), "setup: a renewal is on its way");
    // (Its answer, the only yes, is on the wire.)
    w.says.insert(1, Says::Ends);
    w.hits_the_seal();
    assert!(!w.serves(2, 3_000), "the earlier renewal's answer counted");
    assert!(w.mine().stopped);
}

/// A root slower than the request timeout: every answer is a late one.
#[test]
fn a_slow_roots_late_yes_counts() {
    let mut w = World::sealed(SubtreeKind::Sticky, &[4]);
    w.root_ms = 3 * w.h.core.dl_t().deleg_request_timeout;
    w.hits_the_seal();
    w.run(w.root_ms * 4);
    assert!(w.serves(2, 200), "held by a root that is slow");
}

/// The holder releases its subtree while it is held: the ops it parked have not
/// run, and go to the root with the release.
#[test]
fn a_held_holder_can_release_its_subtree() {
    let mut w = World::sealed(SubtreeKind::Sticky, &[4]);
    w.says.insert(1, Says::Nothing);
    w.run(10);
    w.hits_the_seal();
    assert!(!w.serves(2, 50));
    let out = w.h.step(Event::Control {
        op: OpId(6),
        req: Control::StickyRelease {
            dirs: Vec::new(),
            wait: true,
            why: crate::event::StickyReleaseWhy::Unmount,
        },
    });
    w.hear(out);
    w.run(1_000);
    let d = w.h.core.dl.mine.get(&7);
    assert!(
        d.is_none_or(|d| d.dirs.is_empty()),
        "the release waits for the root's word: {}",
        w.state()
    );
}

/// In a continuation epoch the lease object does not say who the root is.
#[test]
fn the_lease_vouches_for_nobody_in_a_continuation_epoch() {
    let mut w = World::sealed(SubtreeKind::Sticky, &[4]);
    w.hits_the_seal();
    w.h.core.dl.epoch_active = true;
    w.run(1_000);
    assert!(w.mine().seal_hold.is_some(), "lifted inside the epoch");
    w.h.core.dl.epoch_active = false;
    w.run(1_000);
    assert!(w.serves(2, 200), "held for good: {}", w.state());
}

/// A root holds a stream that it granted itself, for a sealed backup. It asks
/// itself, and the read of the lease names `holder` at `epoch`: whether the
/// stream goes on.
fn a_roots_own_stream_goes_on(holder: NodeId, epoch: Epoch) -> bool {
    let (mut h, dirs) = root_with_peer(Some(500));
    root_dominates(&mut h, dirs[0]);
    let (gen, held) = h.core.dl.mine.iter_mut().next().expect("an own stream");
    let gen = *gen;
    held.sealed_by.insert(4);
    held.seal_hold = Some(SealHold::Rootless);
    let mut reads = 0;
    for _ in 0..200 {
        h.advance(5);
        let mut out = poke(&mut h);
        if let Some(id) = h.core.dl.stream_timer {
            out.extend(h.step(Event::Timer { id }));
        }
        for op in lease_gets(&out) {
            reads += 1;
            lease_read_answer(&mut h, op, holder, epoch);
        }
    }
    assert!(reads > 0, "the lease was not read");
    h.core.dl.mine[&gen].seal_hold.is_none()
}

#[test]
fn a_root_confirms_its_own_stream_once_its_lease_is_read() {
    assert!(a_roots_own_stream_goes_on(1, 1));
}

/// It was deposed and does not know it: its own word is not enough.
#[test]
fn a_deposed_root_does_not_confirm_its_own_stream() {
    assert!(!a_roots_own_stream_goes_on(2, 2));
}

/// A holder that granted the stream itself, as the root it was, and goes on after
/// it was deposed or restarted: a new root abandons the stream.
fn a_former_root_is_held(marks: fn(&mut Core)) {
    let mut w = World::sealed(SubtreeKind::Sticky, &[4]);
    w.says.insert(1, Says::Ends);
    marks(&mut w.h.core);
    w.hits_the_seal();
    assert!(!w.serves(2, 3_000), "went on in an abandoned stream");
    assert!(w.mine().stopped, "the root was not asked: {}", w.state());
}

#[test]
fn a_holder_that_was_deposed_is_held_in_the_stream_it_granted_itself() {
    a_former_root_is_held(|core| {
        core.dl.own_minted.insert(7);
    });
}

#[test]
fn a_holder_that_restarted_is_held_in_the_stream_it_granted_itself() {
    a_former_root_is_held(|core| {
        let since = core.clk.wait;
        core.dl.own_grants.insert(
            7,
            crate::core::delegate::OwnGrant {
                record: 0,
                scan_to: 0,
                honoured: true,
                since,
                covered_at: Some(since),
            },
        );
    });
}

/// The root leaves before it has confirmed the stream, and nobody else needs a
/// root: the holder takes the lease.
#[test]
fn a_held_holder_takes_a_lease_that_nobody_holds() {
    let mut w = World::sealed(SubtreeKind::Sticky, &[4]);
    w.says.insert(1, Says::Nothing);
    w.run(10);
    w.hits_the_seal();
    w.run(1_000);
    assert_eq!(w.mine().streamed_through, 1, "setup: a row needs a root");
    assert!(!w.h.core.acquiring(), "setup: the lease is not free");
    w.released = true;
    w.run(40_000);
    assert!(w.h.core.acquiring(), "it stays free: {}", w.state());
}

/// The same with a lease that ran out with the holder's own name on it: it was the
/// root and lost its tenure. Another read of each tick goes ahead of the hold's.
#[test]
fn a_held_holder_takes_its_own_lease_that_ran_out() {
    let mut w = World::sealed(SubtreeKind::Sticky, &[4]);
    w.says.insert(1, Says::Nothing);
    w.run(10);
    w.hits_the_seal();
    w.run(1_000);
    assert_eq!(w.mine().streamed_through, 1, "setup: a row needs a root");
    w.lease = (3, 2);
    w.ends = Some(w.h.now);
    let lease = lease_of(3, 2, w.h.now.0);
    w.h.core.lease.last_seen = Some(lease.clone());
    w.h.core.lease.cached_holder = None;
    w.h.core.lease.observe(w.h.clk(), Some(&(lease, tag())));
    assert_eq!(w.h.core.holder_root(), None, "setup: no root is known");
    w.run(40_000);
    assert!(w.h.core.acquiring(), "it stays free: {}", w.state());
}

/// While the lease can't confirm anybody, it is not read on every stream tick.
#[test]
fn a_held_holder_backs_off_its_reads_of_the_lease() {
    let mut w = World::sealed(SubtreeKind::Sticky, &[4]);
    w.hits_the_seal();
    w.h.core.dl.epoch_active = true;
    w.run(3_000);
    let reads = w.lease_reads;
    w.run(20_000);
    let more = w.lease_reads - reads;
    assert!((5..=15).contains(&more), "{more} reads in 20 s");
}

/// Another node's op is answered from the log or the root's commit, also one
/// that came during the hold and ran when the holder had no backup.
#[test]
fn another_nodes_op_after_the_seal_waits_for_the_log() {
    let mut w = World::sealed(SubtreeKind::Sticky, &[4]);
    w.commits = false;
    w.hits_the_seal();
    let (out, ino) = forward(&mut w.h, w.dir, 5, (1, 50), "theirs");
    w.hear(out);
    assert_eq!(w.h.meta.delegate_idx(7).unwrap(), 1, "ran while held");
    w.run(2_000);
    assert_eq!(w.h.meta.delegate_idx(7).unwrap(), 2, "{}", w.state());
    assert_eq!(w.accepted, [], "answered on one disk");
    let out = log_carries(&mut w.h, 2, (w.dir, "theirs", ino), 2);
    w.hear(out);
    w.run(10);
    assert_eq!(w.accepted, [OpId(50)], "{}", w.state());
}

/// A new process does not know what the one before it answered: any row it gave
/// out may have been. A backup is recorded once it has them all.
fn after_a_restart_a_backup_is_recorded_once_it_has_every_row(kind: SubtreeKind) {
    let mut w = World::new(kind, &[]);
    w.create(1);
    w.run(20);
    assert_eq!(w.h.meta.delegate_idx(7).unwrap(), 1, "setup: one row");
    w.mute.insert(4);
    w.restart();
    w.reach(&[4]);
    w.run(100);
    assert_eq!(w.mine().backup, Some(4), "{kind:?}: setup");
    assert_eq!(
        w.mine().group_requested,
        None,
        "{kind:?}: a backup without the first row is to be recorded"
    );
    w.mute.clear();
    w.run(10_000);
    assert_eq!(w.mine().group_requested, Some(vec![4]), "{kind:?}");
}

#[test]
fn after_a_restart_a_sticky_streams_backup_has_every_row_first() {
    after_a_restart_a_backup_is_recorded_once_it_has_every_row(SubtreeKind::Sticky);
}

#[test]
fn after_a_restart_a_placed_grants_backup_has_every_row_first() {
    after_a_restart_a_backup_is_recorded_once_it_has_every_row(SubtreeKind::Placed);
}
