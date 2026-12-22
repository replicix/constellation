//! Rows outside the log beside rounds: the marker with `keep`, the mount, a
//! takeover and the retirement of a lost node.
//!
//! [`super::chunks`] goes through the requests of a writer and of a collector
//! one by one. Here a proof is one step (`HEAD`, pointer, upload), and so is a
//! round up to its publication; everything from a verdict to the log, and from
//! the publication to the late tombstone, is not. The state is that of
//! [`crate::gc_round`], plus the barrier, proofs, a second collector and nodes
//! that are lost with their disk.
//!
//! - A row is out of the model once it is in the log: from then on `named`
//!   speaks for it. That a node still counts it only keeps more.
//! - Any node that has a row may ship it: more than one holder at a time is
//!   allowed for. That none runs twice is [`super::inbox`]'s part.
//! - A forward is durable where it was made, or in the inbox: any node may
//!   fold it, at any time, after the death of its sender too.
//! - Which process may write a marker is [`crate::admit`]'s part.

use stateright::{Model, Property};

fn has(set: u8, n: usize) -> bool {
    set & (1 << n) != 0
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Phase {
    /// Judged, not durable yet: a crash forgets it.
    Judged,
    /// On its way to a holder.
    Forwarded,
    Journaled,
}

/// A change that names the key and isn't in the log.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Row {
    pub origin: u8,
    /// The round it was proven for.
    pub proof: u8,
    pub phase: Phase,
    /// The nodes that have it on their disk, as holder or as backup.
    pub at: u8,
    /// Its caller has the answer.
    pub answered: bool,
    /// The nodes whose marker was collected with it on their disk, by how far
    /// that marker is. Only with [`Rows::strict_retirement`].
    pub vouched: Vouched,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Vouched {
    pub collected: u8,
    pub sent: u8,
    pub written: u8,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Ack {
    No,
    InForce,
    Drained,
    Collected { keep: bool },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Proc {
    Down,
    /// It mounts: the marker isn't `active` yet.
    Mounting,
    /// The marker is; the pointer has not been read.
    Marked,
    Ready {
        list: u8,
        ack: Ack,
    },
}

/// `unshipped/<node>.json`, and an acknowledgement on its way that still meets
/// its ETag.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Default)]
pub struct Marker {
    pub active: bool,
    pub acked: u8,
    pub keep: bool,
    pub put: Option<(u8, bool)>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Node {
    pub proc: Proc,
    pub marker: Marker,
    /// Its disk is gone.
    pub lost: bool,
    pub retired: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Stage {
    Published,
    Barriered,
    /// Every marker had acknowledged at the first listing.
    Acked,
    /// Listed again, and the pointer still showed its round.
    Listed {
        keep: bool,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Round {
    pub stage: Stage,
    pub round: u8,
    pub candidate: bool,
    /// The ETag it listed is still the object's.
    pub current: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct State {
    pub live: bool,
    pub epoch: u8,
    pub listed: bool,
    /// The pointer has the ETag the object has now.
    pub listed_current: bool,
    pub named: bool,
    pub barrier: u8,
    /// A tombstone on its way that still meets the object's ETag.
    pub tombstone_put: bool,
    pub rounds: Vec<Option<Round>>,
    pub nodes: Vec<Node>,
    pub rows: Vec<Row>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Action {
    Publish {
        c: u8,
        old: bool,
    },
    Barrier(u8),
    FirstListing(u8),
    SecondListing(u8),
    Sweep(u8),
    TombstoneLands,
    Mount(u8),
    Activate(u8),
    ReadPointer(u8),
    Crash(u8),
    Unmount(u8),
    /// The node is lost with its disk.
    Lose(u8),
    Retire(u8),
    Judge(u8),
    Journal(u8),
    Forward(u8),
    Fold {
        row: u8,
        node: u8,
    },
    Answer(u8),
    /// A backup copy, or a claimed tail that comes into the journal.
    Copy {
        row: u8,
        node: u8,
    },
    ProveAgain {
        row: u8,
        node: u8,
    },
    Ship {
        row: u8,
        node: u8,
    },
    Drop,
    InForce(u8),
    Drained(u8),
    Collect(u8),
    PutAck(u8),
    AckLands(u8),
}

/// Each field changes one rule; all `false` is r4.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Knobs {
    pub no_barrier: bool,
    pub old_barrier_accepted: bool,
    pub epoch_not_checked: bool,
    pub no_acknowledgement: bool,
    pub acked_at_least: bool,
    pub acked_any: bool,
    pub no_second_listing: bool,
    pub tail_before_listing: bool,
    pub keep_ignored: bool,
    pub ack_before_barrier: bool,
    pub collect_before_in_force: bool,
    pub no_drain: bool,
    pub journal_left_out: bool,
    pub forwards_left_out: bool,
    pub copies_left_out: bool,
    pub clean_with_rows: bool,
    /// K-mount.
    pub pointer_before_marker: bool,
    /// The mount leaves `acked` as it is.
    pub acked_carried: bool,
    /// The mount empties `keep`.
    pub keep_cleared: bool,
    /// K10a: a lost node is retired as soon as its tail is in the journal of
    /// a node that has acknowledged, though before it took the tail over.
    pub retired_without_keep: bool,
    /// K10b: the origin drops the bytes once it is answered.
    pub bytes_dropped: bool,
    pub shipped_unproven: bool,
}

#[derive(Clone, Debug)]
pub struct Rows {
    pub knobs: Knobs,
    pub collectors: usize,
    pub nodes: usize,
    pub max_rows: usize,
    pub max_rounds: u8,
    pub max_lost: usize,
    /// An answered row may do without its object while its origin has the
    /// bytes. The rules promise more; this is for telling what the bytes add.
    pub bytes_are_enough: bool,
    /// A lost node is retired only behind a marker collected with its tail.
    /// Otherwise a marker of this round that names the key for another row will
    /// do: that allows more, so a clean search without this says more.
    pub strict_retirement: bool,
    /// Ask of every state whether a round still ends. Takes most of the time.
    pub ends: bool,
    pub symmetric: bool,
}

impl Rows {
    pub fn new(nodes: usize, max_rows: usize, max_rounds: u8) -> Self {
        Self {
            knobs: Knobs::default(),
            collectors: 1,
            nodes,
            max_rows,
            max_rounds,
            max_lost: 0,
            bytes_are_enough: false,
            strict_retirement: false,
            ends: true,
            symmetric: true,
        }
    }

    fn replace(s: &mut State, live: bool) {
        s.live = live;
        s.listed_current = false;
        s.tombstone_put = false;
        for r in s.rounds.iter_mut().flatten() {
            r.current = false;
        }
    }

    /// `HEAD`, the pointer, and an upload if it says so. `bytes`: the caller
    /// can upload a key that is gone; one that is there can be read.
    fn prove(s: &mut State, bytes: bool) -> Option<u8> {
        if !s.live || s.listed_current {
            (s.live || bytes).then_some(())?;
            Self::replace(s, true);
        }
        Some(s.epoch)
    }

    /// The row is one that `node` counts as its own outside the log.
    fn counted(&self, r: &Row, node: usize) -> bool {
        let k = &self.knobs;
        if r.phase == Phase::Judged {
            return false;
        }
        match (usize::from(r.origin) == node, has(r.at, node)) {
            (true, true) => !k.journal_left_out,
            (true, false) => !k.forwards_left_out,
            (false, true) => !k.copies_left_out,
            (false, false) => false,
        }
    }

    fn has_bytes(&self, s: &State, r: &Row) -> bool {
        let dropped = self.knobs.bytes_dropped && r.answered;
        !s.nodes[usize::from(r.origin)].lost && !dropped
    }

    fn all_acked(&self, s: &State, round: u8) -> bool {
        let k = &self.knobs;
        k.no_acknowledgement
            || s.nodes.iter().all(|n| {
                let m = &n.marker;
                let old = k.acked_any && m.acked > 0 || k.acked_at_least && m.acked >= round;
                n.retired || !m.active || m.acked == round || old
            })
    }

    /// Some node's marker answers for a lost node's row.
    fn taken_over(&self, s: &State, r: &Row) -> bool {
        s.nodes.iter().enumerate().any(|(m, n)| {
            let counts = !n.lost && n.marker.active && n.marker.acked == s.epoch;
            let keep = n.marker.keep || !s.listed || self.knobs.retired_without_keep;
            let strict = !self.strict_retirement || has(r.vouched.written, m);
            has(r.at, m) && counts && keep && strict
        })
    }

    fn step(&self, s: &mut State, a: Action) -> Option<()> {
        let k = &self.knobs;
        match a {
            Action::Publish { c, old } => {
                (s.epoch < self.max_rounds).then_some(())?;
                let kept = |n: &Node| !n.retired && n.marker.active && n.marker.keep;
                let referenced = s.named || s.nodes.iter().any(kept);
                let garbage = !referenced && (old || s.listed);
                let candidate = s.live && (garbage || s.listed && s.listed_current);
                s.epoch += 1;
                s.listed = candidate;
                s.listed_current = candidate;
                s.rounds[usize::from(c)] = Some(Round {
                    stage: Stage::Published,
                    round: s.epoch,
                    candidate,
                    current: candidate,
                });
            }
            Action::Barrier(c) => {
                let mut r = s.rounds[usize::from(c)].filter(|r| r.stage == Stage::Published)?;
                if !k.no_barrier {
                    (r.round > s.barrier || k.old_barrier_accepted).then_some(())?;
                    s.barrier = s.barrier.max(r.round);
                }
                r.stage = Stage::Barriered;
                s.rounds[usize::from(c)] = Some(r);
            }
            Action::FirstListing(c) => {
                let mut r = s.rounds[usize::from(c)].filter(|r| r.stage == Stage::Barriered)?;
                self.all_acked(s, r.round).then_some(())?;
                r.stage = Stage::Acked;
                if k.tail_before_listing {
                    r.candidate &= !s.named;
                }
                s.rounds[usize::from(c)] = Some(r);
            }
            Action::SecondListing(c) => {
                let mut r = s.rounds[usize::from(c)].filter(|r| r.stage == Stage::Acked)?;
                (self.all_acked(s, r.round) || k.no_second_listing).then_some(())?;
                (r.round == s.epoch || k.epoch_not_checked).then_some(())?;
                let kept = |n: &Node| !n.retired && n.marker.active && n.marker.keep;
                let keep = s.nodes.iter().any(kept) && !k.keep_ignored;
                r.stage = Stage::Listed { keep };
                s.rounds[usize::from(c)] = Some(r);
            }
            Action::Sweep(c) => {
                let r = s.rounds[usize::from(c)].take()?;
                let Stage::Listed { keep } = r.stage else {
                    return None;
                };
                let named = s.named && !k.tail_before_listing;
                s.tombstone_put |= r.candidate && r.current && !keep && !named;
            }
            Action::TombstoneLands => {
                (s.tombstone_put && s.live).then_some(())?;
                Self::replace(s, false);
            }
            Action::Mount(n) => {
                let n = &mut s.nodes[usize::from(n)];
                (n.proc == Proc::Down && !n.lost && !n.retired).then_some(())?;
                n.proc = Proc::Mounting;
            }
            Action::Activate(n) => {
                for v in s.rows.iter_mut().map(|r| &mut r.vouched) {
                    v.sent &= !(1 << n);
                    v.written &= !(1 << n);
                }
                let n = &mut s.nodes[usize::from(n)];
                n.proc = match n.proc {
                    Proc::Mounting => Proc::Marked,
                    // The pointer was read before; whatever it says now.
                    Proc::Ready { .. } if !n.marker.active && k.pointer_before_marker => n.proc,
                    _ => return None,
                };
                n.marker = Marker {
                    active: true,
                    acked: if k.acked_carried { n.marker.acked } else { 0 },
                    keep: n.marker.keep && !k.keep_cleared,
                    put: None,
                };
            }
            Action::ReadPointer(n) => {
                let list = s.epoch;
                let n = &mut s.nodes[usize::from(n)];
                let early = n.proc == Proc::Mounting && k.pointer_before_marker;
                (n.proc == Proc::Marked || early && !n.marker.active).then_some(())?;
                n.proc = Proc::Ready { list, ack: Ack::No };
            }
            Action::Crash(n) => {
                let node = &mut s.nodes[usize::from(n)];
                (node.proc != Proc::Down).then_some(())?;
                node.proc = Proc::Down;
                for v in s.rows.iter_mut().map(|r| &mut r.vouched) {
                    v.collected &= !(1 << n);
                }
                s.rows.retain(|r| r.origin != n || r.phase != Phase::Judged);
            }
            Action::Unmount(n) => {
                let i = usize::from(n);
                matches!(s.nodes[i].proc, Proc::Ready { .. }).then_some(())?;
                s.nodes[i].marker.active.then_some(())?;
                let left = |r: &Row| r.origin == n || has(r.at, i);
                (!s.rows.iter().any(left) || k.clean_with_rows).then_some(())?;
                s.rows.retain(|r| r.origin != n || r.phase != Phase::Judged);
                s.nodes[i].proc = Proc::Down;
                s.nodes[i].marker = Marker::default();
            }
            Action::Lose(n) => {
                let i = usize::from(n);
                (s.nodes.iter().filter(|n| n.lost).count() < self.max_lost).then_some(())?;
                (!s.nodes[i].lost).then_some(())?;
                let left = |r: &Row| (0..self.nodes).any(|m| has(r.at, m) && !s.nodes[m].lost);
                let mut rows = s.rows.clone();
                rows.retain(|r| r.origin != n || r.phase != Phase::Judged);
                for r in &mut rows {
                    r.at &= !(1 << i);
                }
                // An answered row that was only there is lost whatever a round
                // does: that is what backups and the lone mark are for.
                rows.iter()
                    .all(|r| r.phase != Phase::Journaled || !r.answered || left(r))
                    .then_some(())?;
                rows.retain(|r| r.phase != Phase::Journaled || left(r));
                s.rows = rows;
                s.nodes[i].lost = true;
                s.nodes[i].proc = Proc::Down;
            }
            Action::Retire(n) => {
                let i = usize::from(n);
                (s.nodes[i].lost && !s.nodes[i].retired).then_some(())?;
                // What had come from it is in the log, or another answers.
                let tail = |r: &Row| r.phase == Phase::Journaled;
                s.rows
                    .iter()
                    .all(|r| !tail(r) || self.taken_over(s, r))
                    .then_some(())?;
                s.nodes[i].retired = true;
                s.nodes[i].marker = Marker::default();
            }
            Action::Judge(n) => {
                (s.rows.len() < self.max_rows).then_some(())?;
                matches!(s.nodes[usize::from(n)].proc, Proc::Ready { .. }).then_some(())?;
                let proof = Self::prove(s, true)?;
                s.rows.push(Row {
                    origin: n,
                    proof,
                    phase: Phase::Judged,
                    at: 0,
                    answered: false,
                    vouched: Vouched::default(),
                });
            }
            Action::Journal(r) => {
                let r = s.rows.get_mut(usize::from(r))?;
                (r.phase == Phase::Judged).then_some(())?;
                s.nodes[usize::from(r.origin)].marker.active.then_some(())?;
                r.phase = Phase::Journaled;
                r.at = 1 << r.origin;
                r.answered = true;
            }
            Action::Forward(r) => {
                let r = s.rows.get_mut(usize::from(r))?;
                (r.phase == Phase::Judged).then_some(())?;
                s.nodes[usize::from(r.origin)].marker.active.then_some(())?;
                r.phase = Phase::Forwarded;
            }
            Action::Fold { row, node } => {
                let list = self.ready(s, node)?;
                let r = s.rows.get_mut(usize::from(row))?;
                (r.phase == Phase::Forwarded && r.origin != node).then_some(())?;
                // It has applied the barrier of any round it acknowledges.
                (r.proof >= list.min(s.barrier) || k.shipped_unproven).then_some(())?;
                r.phase = Phase::Journaled;
                r.at = 1 << node;
            }
            Action::Answer(r) => {
                let r = s.rows.get_mut(usize::from(r))?;
                (r.phase == Phase::Journaled && !r.answered).then_some(())?;
                let origin = s.nodes[usize::from(r.origin)].proc;
                (origin != Proc::Down).then_some(())?;
                r.answered = true;
            }
            Action::Copy { row, node } => {
                self.ready(s, node)?;
                let r = s.rows.get_mut(usize::from(row))?;
                (r.phase == Phase::Journaled && !has(r.at, usize::from(node))).then_some(())?;
                r.at |= 1 << node;
            }
            Action::ProveAgain { row, node } => {
                self.ready(s, node)?;
                let r = *s.rows.get(usize::from(row))?;
                let folds = r.phase == Phase::Forwarded && r.origin != node;
                (folds || has(r.at, usize::from(node))).then_some(())?;
                (r.proof < s.epoch).then_some(())?;
                let bytes = self.has_bytes(s, &r);
                let proof = Self::prove(s, bytes)?;
                s.rows[usize::from(row)].proof = proof;
            }
            Action::Ship { row, node } => {
                self.ready(s, node)?;
                let r = *s.rows.get(usize::from(row))?;
                (r.phase == Phase::Journaled && has(r.at, usize::from(node))).then_some(())?;
                (r.proof >= s.barrier || s.named || k.shipped_unproven).then_some(())?;
                s.rows.remove(usize::from(row));
                s.named = true;
            }
            Action::Drop => {
                s.named.then_some(())?;
                s.named = false;
            }
            Action::InForce(n) => {
                let (epoch, barrier) = (s.epoch, s.barrier);
                let n = &mut s.nodes[usize::from(n)];
                let Proc::Ready { list, ack } = &mut n.proc else {
                    return None;
                };
                n.marker.active.then_some(())?;
                (epoch > 0 && n.marker.acked != epoch).then_some(())?;
                (*ack == Ack::No || *list != epoch).then_some(())?;
                (barrier >= epoch || k.ack_before_barrier || k.no_barrier).then_some(())?;
                *ack = Ack::InForce;
                if !k.collect_before_in_force {
                    *list = epoch;
                }
            }
            Action::Drained(n) => {
                let i = usize::from(n);
                let Proc::Ready {
                    list,
                    ack: Ack::InForce,
                } = s.nodes[i].proc
                else {
                    return None;
                };
                let older = |r: &Row| r.origin == n && r.phase == Phase::Judged && r.proof < list;
                let left = s.rows.iter().any(older);
                (!left || k.no_drain).then_some(())?;
                s.nodes[i].proc = Proc::Ready {
                    list,
                    ack: Ack::Drained,
                };
            }
            Action::Collect(n) => {
                let i = usize::from(n);
                let Proc::Ready {
                    list,
                    ack: Ack::Drained,
                } = s.nodes[i].proc
                else {
                    return None;
                };
                let keep = s.listed && s.rows.iter().any(|r| self.counted(r, i));
                if self.strict_retirement {
                    for r in &mut s.rows {
                        let v = &mut r.vouched.collected;
                        *v = *v & !(1 << i) | (r.at & (1 << i));
                    }
                }
                s.nodes[i].proc = Proc::Ready {
                    list,
                    ack: Ack::Collected { keep },
                };
            }
            Action::PutAck(n) => {
                let epoch = s.epoch;
                let node = n;
                let n = &mut s.nodes[usize::from(node)];
                let Proc::Ready {
                    list,
                    ack: Ack::Collected { keep },
                } = n.proc
                else {
                    return None;
                };
                let list = if k.collect_before_in_force {
                    epoch
                } else {
                    list
                };
                n.marker.put = Some((list, keep));
                n.proc = Proc::Ready { list, ack: Ack::No };
                for v in s.rows.iter_mut().map(|r| &mut r.vouched) {
                    v.sent = v.sent & !(1 << node) | v.collected & (1 << node);
                    v.collected &= !(1 << node);
                }
            }
            Action::AckLands(n) => {
                let m = &mut s.nodes[usize::from(n)].marker;
                let (acked, keep) = m.put.take()?;
                *m = Marker {
                    active: true,
                    acked,
                    keep,
                    put: None,
                };
                for v in s.rows.iter_mut().map(|r| &mut r.vouched) {
                    v.written = v.written & !(1 << n) | v.sent & (1 << n);
                    v.sent &= !(1 << n);
                }
            }
        }
        Some(())
    }

    fn ready(&self, s: &State, node: u8) -> Option<u8> {
        let n = s.nodes.get(usize::from(node))?;
        match n.proc {
            Proc::Ready { list, .. } if n.marker.active => Some(list),
            _ => None,
        }
    }

    /// From here one collector runs a new round, every node that isn't lost
    /// runs, and node after node goes on writing the key between any two
    /// steps. The round still gets to its end.
    fn round_ends(&self, s: &State) -> bool {
        if s.nodes.iter().any(|n| n.lost && !n.retired) || s.rounds.iter().flatten().count() > 1 {
            return true;
        }
        let m = Self {
            max_rounds: u8::MAX,
            max_rows: s.rows.len() + 1,
            ..self.clone()
        };
        let mut s = s.clone();
        s.rounds.fill(None);
        let mut go = |a: Action| {
            let mut next = s.clone();
            if m.step(&mut next, a).is_some() {
                s = next;
            }
            (s.rounds[0].is_none(), s.rows.len())
        };
        go(Action::Publish { c: 0, old: true });
        for _ in 0..8 {
            for n in 0..self.nodes as u8 {
                let row = go(Action::Judge(n)).1 as u8;
                if row > 0 {
                    go(Action::Journal(row - 1));
                    go(Action::Ship {
                        row: row - 1,
                        node: n,
                    });
                }
                for a in [
                    Action::Mount(n),
                    Action::Activate(n),
                    Action::ReadPointer(n),
                    Action::InForce(n),
                ] {
                    go(a);
                }
                // What it had judged is journaled in the end.
                for row in 0..m.max_rows as u8 {
                    go(Action::Journal(row));
                }
                for a in [
                    Action::Drained(n),
                    Action::Collect(n),
                    Action::PutAck(n),
                    Action::AckLands(n),
                ] {
                    go(a);
                }
            }
            for a in [
                Action::Barrier(0),
                Action::FirstListing(0),
                Action::SecondListing(0),
                Action::Sweep(0),
            ] {
                if go(a).0 {
                    return true;
                }
            }
        }
        false
    }

    fn renamed(s: &State, order: &[usize]) -> State {
        let mut to = [0_u8; 8];
        for (new, old) in order.iter().enumerate() {
            to[*old] = new as u8;
        }
        let mut t = s.clone();
        t.nodes = order.iter().map(|i| s.nodes[*i]).collect();
        for r in &mut t.rows {
            r.origin = to[usize::from(r.origin)];
            let v = &mut r.vouched;
            for set in [&mut r.at, &mut v.collected, &mut v.sent, &mut v.written] {
                let old = *set;
                *set = (0..order.len())
                    .filter(|i| has(old, *i))
                    .fold(0, |set, i| set | 1 << to[i]);
            }
        }
        t.rows.sort_unstable();
        t
    }
}

fn orders(n: usize) -> &'static [&'static [usize]] {
    match n {
        2 => &[&[0, 1], &[1, 0]],
        3 => &[
            &[0, 1, 2],
            &[0, 2, 1],
            &[1, 0, 2],
            &[1, 2, 0],
            &[2, 0, 1],
            &[2, 1, 0],
        ],
        _ => &[&[0]],
    }
}

impl Model for Rows {
    type State = State;
    type Action = Action;

    fn init_states(&self) -> Vec<State> {
        let node = Node {
            proc: Proc::Down,
            marker: Marker::default(),
            lost: false,
            retired: false,
        };
        vec![State {
            live: true,
            epoch: 0,
            listed: false,
            listed_current: false,
            named: false,
            barrier: 0,
            tombstone_put: false,
            rounds: vec![None; self.collectors],
            nodes: vec![node; self.nodes],
            rows: Vec::new(),
        }]
    }

    fn actions(&self, s: &State, out: &mut Vec<Action>) {
        for c in 0..self.collectors as u8 {
            out.extend([
                Action::Publish { c, old: true },
                Action::Publish { c, old: false },
                Action::Barrier(c),
                Action::FirstListing(c),
                Action::SecondListing(c),
                Action::Sweep(c),
            ]);
        }
        for n in 0..self.nodes as u8 {
            out.extend([
                Action::Mount(n),
                Action::Activate(n),
                Action::ReadPointer(n),
                Action::Crash(n),
                Action::Unmount(n),
                Action::Lose(n),
                Action::Retire(n),
                Action::Judge(n),
                Action::InForce(n),
                Action::Drained(n),
                Action::Collect(n),
                Action::PutAck(n),
                Action::AckLands(n),
            ]);
        }
        for row in 0..s.rows.len() as u8 {
            out.extend([
                Action::Journal(row),
                Action::Forward(row),
                Action::Answer(row),
            ]);
            for node in 0..self.nodes as u8 {
                out.extend([
                    Action::Fold { row, node },
                    Action::Copy { row, node },
                    Action::ProveAgain { row, node },
                    Action::Ship { row, node },
                ]);
            }
        }
        out.extend([Action::TombstoneLands, Action::Drop]);
    }

    fn next_state(&self, s: &State, a: Action) -> Option<State> {
        let mut next = s.clone();
        self.step(&mut next, a)?;
        next.rows.sort_unstable();
        if self.symmetric {
            next.rounds.sort_unstable();
            next = orders(self.nodes)
                .iter()
                .map(|o| Self::renamed(&next, o))
                .min()?;
        }
        Some(next)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always("every_name_has_its_object", |_, s: &State| {
                !s.named || s.live
            }),
            Property::always(
                "every_answered_row_has_its_object",
                |m: &Self, s: &State| {
                    let fine = |r: &Row| m.bytes_are_enough && m.has_bytes(s, r);
                    s.live || s.rows.iter().all(|r| !r.answered || fine(r))
                },
            ),
            Property::always("a_round_ends_beside_writers", |m: &Self, s: &State| {
                !m.ends || m.round_ends(s)
            }),
            Property::sometimes("deleted_beside_a_node", |_, s: &State| {
                !s.live && s.nodes.iter().any(|n| matches!(n.proc, Proc::Ready { .. }))
            }),
            Property::sometimes("kept_for_a_row", |m: &Self, s: &State| {
                let kept = |r: &Round| r.stage == Stage::Listed { keep: true };
                !s.named && s.rounds.iter().flatten().any(kept) || m.knobs.keep_ignored
            }),
        ]
    }
}
