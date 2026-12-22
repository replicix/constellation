//! The inbox when batches become tombstones, and a holder that starts from a
//! commit: no operation runs twice, and no answered one is lost.
//!
//! One requester has operations with one rid each, and sends each as often and
//! by whichever way it likes: over P2P, or as a batch, again under the next
//! epoch when the lease moves. Every request may land late or again. Two nodes
//! hold the lease in turn; the one that doesn't may come back with a replica
//! made from the commit.
//!
//! - A node that is dead is one that takes no more steps, so its last segment
//!   may still land: any node that held the lease ships while it is at the
//!   head and has seen no later holder there.
//! - A create loses once its key is taken. So creates on their way matter only
//!   while their key is vacant.
//! - What a round deletes isn't here; [`super::rows`] has the rows' chunks.

use stateright::{Model, Property};

pub type Rid = u8;

/// The inbox key: epoch and number.
pub type Key = (u8, u8);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Slot {
    Vacant,
    Batch(Rid),
    Tombstone,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Row {
    pub rid: Rid,
    pub from: Option<Key>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Entry {
    Ran(Row),
    /// The first segment of a holder.
    Holder(u8),
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Node {
    /// Its replica was made from the commit at this position.
    pub start: usize,
    pub applied: usize,
    /// The epoch it holds, or held as far as it knows.
    pub holds: Option<u8>,
    /// Rows that its log doesn't show yet, and how many a backup has too.
    pub journal: Vec<Row>,
    pub backed: usize,
    /// A batch it has read and not run.
    pub fetched: Option<(Key, Rid)>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct State {
    pub epoch: u8,
    pub holder: usize,
    pub log: Vec<Entry>,
    /// The position of the last commit.
    pub commit: usize,
    pub nodes: Vec<Node>,
    pub inbox: Vec<Vec<Slot>>,
    /// Creates that may still land.
    pub creates: Vec<(Key, Rid)>,
    /// Sent over P2P, a set of rids: any may arrive now or again.
    pub sent: u8,
    pub answered: u8,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Action {
    SendP2p(Rid),
    P2pArrives(Rid, u8),
    /// `PUT` with `If-None-Match` of the next number of the present epoch.
    SendBatch(Rid),
    BatchLands(u8),
    /// The requester overwrites its batch, there or not.
    Withdraw(Key),
    Answer(Rid),
    Fetch(u8, Key),
    Run(u8),
    Backup(u8),
    Ship(u8),
    Apply(u8),
    /// The holder is done with a batch whose outcome is in the log.
    Consume(u8, Key),
    Commit,
    TakeOver(u8),
    /// The node makes its replica again, from the commit.
    Bootstrap(u8),
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Knobs {
    /// A consumed batch is deleted, but for the newest.
    pub batch_deleted: bool,
    /// The commit doesn't say how far each inbox was consumed.
    pub no_positions: bool,
    /// The commit doesn't say which rids have an outcome.
    pub no_outcomes: bool,
    /// K10a: the successor starts without the tail.
    pub tail_not_claimed: bool,
    /// The successor takes the tail as it is, without a look at the log.
    pub tail_not_compared: bool,
}

#[derive(Clone, Debug)]
pub struct Inbox {
    pub knobs: Knobs,
    pub rids: u8,
    pub max_epoch: u8,
    /// Batch numbers per epoch.
    pub numbers: u8,
    pub p2p: bool,
}

impl Inbox {
    pub fn new(rids: u8, max_epoch: u8, numbers: u8) -> Self {
        Self {
            knobs: Knobs::default(),
            rids,
            max_epoch,
            numbers,
            p2p: true,
        }
    }

    /// What a replica knows to have run, beside its own journal.
    fn ran<'a>(&self, s: &'a State, n: &Node, known: bool) -> impl Iterator<Item = &'a Row> {
        let from = if known { 0 } else { n.start };
        s.log[from..n.applied].iter().filter_map(|e| match e {
            Entry::Ran(row) => Some(row),
            Entry::Holder(_) => None,
        })
    }

    fn has_outcome(&self, s: &State, n: &Node, rid: Rid) -> bool {
        self.ran(s, n, !self.knobs.no_outcomes)
            .any(|r| r.rid == rid)
    }

    fn consumed(&self, s: &State, n: &Node, key: Key) -> bool {
        let past = |r: &Row| r.from.is_some_and(|(e, i)| e == key.0 && i >= key.1);
        self.ran(s, n, !self.knobs.no_positions).any(past) || n.journal.iter().any(past)
    }

    fn deposed(s: &State, n: &Node) -> bool {
        let later = |e: &Entry| matches!(e, Entry::Holder(e) if Some(*e) > n.holds);
        s.log[..n.applied].iter().any(later)
    }

    fn run(&self, s: &mut State, n: usize, row: Row) {
        let node = &s.nodes[n];
        let known = self.has_outcome(s, node, row.rid);
        if !known && !node.journal.iter().any(|r| r.rid == row.rid) {
            s.nodes[n].journal.push(row);
        }
    }

    fn slot(s: &mut State, (e, i): Key) -> Option<&mut Slot> {
        s.inbox.get_mut(usize::from(e))?.get_mut(usize::from(i))
    }

    fn step(&self, s: &mut State, a: Action) -> Option<()> {
        let k = &self.knobs;
        // Its client sends one after the other.
        let open = |s: &State, rid: Rid| {
            s.answered & (1 << rid) == 0 && (0..rid).all(|r| s.answered & (1 << r) != 0)
        };
        match a {
            Action::SendP2p(rid) => {
                (self.p2p && open(s, rid) && s.sent & (1 << rid) == 0).then_some(())?;
                s.sent |= 1 << rid;
            }
            Action::P2pArrives(rid, n) => {
                let n = usize::from(n);
                (s.sent & (1 << rid) != 0).then_some(())?;
                (s.nodes[n].holds.is_some() && !Self::deposed(s, &s.nodes[n])).then_some(())?;
                self.run(s, n, Row { rid, from: None });
            }
            Action::SendBatch(rid) => {
                open(s, rid).then_some(())?;
                let slots = &s.inbox[usize::from(s.epoch)];
                let next = slots.iter().rposition(|b| *b != Slot::Vacant);
                let i = next.map_or(0, |i| i + 1) as u8;
                (i < self.numbers).then_some(())?;
                let create = ((s.epoch, i), rid);
                (!s.creates.contains(&create)).then_some(())?;
                s.creates.push(create);
                s.creates.sort_unstable();
            }
            Action::BatchLands(i) => {
                let (key, rid) = *s.creates.get(usize::from(i))?;
                let slot = Self::slot(s, key)?;
                (*slot == Slot::Vacant).then_some(())?;
                *slot = Slot::Batch(rid);
            }
            Action::Withdraw(key) => {
                let sent = s.creates.iter().any(|(k, _)| *k == key);
                let stale = key.0 < s.epoch;
                let slot = Self::slot(s, key)?;
                let there = matches!(slot, Slot::Batch(_)) || *slot == Slot::Vacant && sent;
                (stale && there).then_some(())?;
                *slot = Slot::Tombstone;
            }
            Action::Answer(rid) => {
                open(s, rid).then_some(())?;
                let holder = &s.nodes[s.holder];
                let backed = holder.journal[..holder.backed].iter();
                let logged = s.log.iter().filter_map(|e| match e {
                    Entry::Ran(row) => Some(row),
                    Entry::Holder(_) => None,
                });
                backed.chain(logged).any(|r| r.rid == rid).then_some(())?;
                s.answered |= 1 << rid;
            }
            Action::Fetch(n, key) => {
                let n = usize::from(n);
                let Slot::Batch(rid) = *Self::slot(s, key)? else {
                    return None;
                };
                let node = &s.nodes[n];
                (node.holds >= Some(key.0) && !Self::deposed(s, node)).then_some(())?;
                (node.fetched != Some((key, rid)) && !self.consumed(s, node, key)).then_some(())?;
                // It asks for the next number only.
                let slots = &s.inbox[usize::from(key.0)];
                let gap = |i: u8| {
                    slots[usize::from(i)] == Slot::Vacant && !self.consumed(s, node, (key.0, i))
                };
                (!(0..key.1).any(gap)).then_some(())?;
                s.nodes[n].fetched = Some((key, rid));
            }
            Action::Run(n) => {
                let n = usize::from(n);
                let (key, rid) = s.nodes[n].fetched.take()?;
                if !self.consumed(s, &s.nodes[n], key) && !Self::deposed(s, &s.nodes[n]) {
                    let from = Some(key);
                    self.run(s, n, Row { rid, from });
                }
            }
            Action::Backup(n) => {
                let n = usize::from(n);
                // The members answer the newest holder only.
                (s.holder == n && s.nodes[n].backed < s.nodes[n].journal.len()).then_some(())?;
                s.nodes[n].backed += 1;
            }
            Action::Ship(n) => {
                let node = &s.nodes[usize::from(n)];
                (node.applied == s.log.len() && !Self::deposed(s, node)).then_some(())?;
                let epoch = node.holds?;
                let started = s.log.contains(&Entry::Holder(epoch));
                let entry = if started {
                    Entry::Ran(*node.journal.first()?)
                } else {
                    Entry::Holder(epoch)
                };
                s.log.push(entry);
            }
            Action::Apply(n) => {
                let n = usize::from(n);
                let entry = *s.log.get(s.nodes[n].applied)?;
                s.nodes[n].applied += 1;
                match entry {
                    Entry::Ran(row) => Self::forget(&mut s.nodes[n], |r| r.rid == row.rid),
                    // The new holder has claimed them.
                    Entry::Holder(e) if Some(e) > s.nodes[n].holds => {
                        Self::forget(&mut s.nodes[n], |_| true);
                        s.nodes[n].holds = None;
                        s.nodes[n].fetched = None;
                    }
                    Entry::Holder(_) => {}
                }
            }
            Action::Consume(n, key) => {
                let node = &s.nodes[usize::from(n)];
                (node.holds.is_some() && !Self::deposed(s, node)).then_some(())?;
                let Slot::Batch(rid) = s.inbox[usize::from(key.0)][usize::from(key.1)] else {
                    return None;
                };
                self.has_outcome(s, node, rid).then_some(())?;
                let later = s.inbox[usize::from(key.0)][usize::from(key.1) + 1..].iter();
                let newest = later.clone().all(|b| *b == Slot::Vacant);
                (!k.batch_deleted || !newest).then_some(())?;
                *Self::slot(s, key)? = if k.batch_deleted {
                    Slot::Vacant
                } else {
                    Slot::Tombstone
                };
            }
            Action::Commit => {
                (s.commit < s.log.len()).then_some(())?;
                s.commit = s.log.len();
            }
            Action::TakeOver(n) => {
                let n = usize::from(n);
                (s.holder != n && s.epoch < self.max_epoch).then_some(())?;
                (s.nodes[n].applied == s.log.len()).then_some(())?;
                let old = &s.nodes[s.holder];
                let mut tail = old.journal[..old.backed].to_vec();
                if k.tail_not_claimed {
                    tail.clear();
                }
                if !k.tail_not_compared {
                    tail.retain(|r| !self.has_outcome(s, &s.nodes[n], r.rid));
                }
                s.epoch += 1;
                s.holder = n;
                let node = &mut s.nodes[n];
                node.holds = Some(s.epoch);
                node.backed = tail.len();
                node.journal = tail;
                node.fetched = None;
            }
            Action::Bootstrap(n) => {
                let commit = s.commit;
                (s.holder != usize::from(n)).then_some(())?;
                let node = &mut s.nodes[usize::from(n)];
                (node.start < commit).then_some(())?;
                *node = Node {
                    start: commit,
                    applied: commit,
                    holds: None,
                    journal: Vec::new(),
                    backed: 0,
                    fetched: None,
                };
            }
        }
        Some(())
    }

    fn forget(n: &mut Node, gone: impl Fn(&Row) -> bool) {
        let backed = n.journal[..n.backed].iter().filter(|r| !gone(r)).count();
        n.journal.retain(|r| !gone(r));
        n.backed = backed;
    }

    fn times(s: &State, rid: Rid) -> usize {
        let ran = |e: &&Entry| matches!(e, Entry::Ran(row) if row.rid == rid);
        s.log.iter().filter(ran).count()
    }
}

impl Model for Inbox {
    type State = State;
    type Action = Action;

    fn init_states(&self) -> Vec<State> {
        let node = Node {
            start: 0,
            applied: 0,
            holds: None,
            journal: Vec::new(),
            backed: 0,
            fetched: None,
        };
        let mut nodes = vec![node; 2];
        nodes[0].holds = Some(0);
        let epochs = usize::from(self.max_epoch) + 1;
        vec![State {
            epoch: 0,
            holder: 0,
            log: vec![Entry::Holder(0)],
            commit: 0,
            nodes,
            inbox: vec![vec![Slot::Vacant; usize::from(self.numbers)]; epochs],
            creates: Vec::new(),
            sent: 0,
            answered: 0,
        }]
    }

    fn actions(&self, s: &State, out: &mut Vec<Action>) {
        for rid in 0..self.rids {
            out.extend([
                Action::SendP2p(rid),
                Action::SendBatch(rid),
                Action::Answer(rid),
                Action::P2pArrives(rid, 0),
                Action::P2pArrives(rid, 1),
            ]);
        }
        out.extend((0..s.creates.len() as u8).map(Action::BatchLands));
        for key in (0..=s.epoch).flat_map(|e| (0..self.numbers).map(move |i| (e, i))) {
            out.push(Action::Withdraw(key));
            for n in 0..2 {
                out.extend([Action::Fetch(n, key), Action::Consume(n, key)]);
            }
        }
        for n in 0..2 {
            out.extend([
                Action::Run(n),
                Action::Backup(n),
                Action::Ship(n),
                Action::Apply(n),
                Action::TakeOver(n),
                Action::Bootstrap(n),
            ]);
        }
        out.push(Action::Commit);
    }

    fn next_state(&self, s: &State, a: Action) -> Option<State> {
        let mut next = s.clone();
        self.step(&mut next, a)?;
        if !self.knobs.batch_deleted {
            let inbox = &next.inbox;
            next.creates
                .retain(|((e, i), _)| inbox[usize::from(*e)][usize::from(*i)] == Slot::Vacant);
        }
        (next != *s).then_some(next)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always("no_rid_runs_twice", |m: &Self, s: &State| {
                (0..m.rids).all(|rid| Self::times(s, rid) <= 1)
            }),
            Property::always("no_answered_row_is_lost", |m: &Self, s: &State| {
                let held = |rid| s.nodes[s.holder].journal.iter().any(|r| r.rid == rid);
                (0..m.rids)
                    .filter(|rid| s.answered & (1 << rid) != 0)
                    .all(|rid| held(rid) || Self::times(s, rid) > 0)
            }),
            Property::sometimes("all_run_beside_a_bootstrap", |m: &Self, s: &State| {
                (0..m.rids).all(|rid| Self::times(s, rid) == 1)
                    && s.nodes[s.holder].start > 1
                    && s.inbox.iter().flatten().any(|b| *b == Slot::Tombstone)
            }),
        ]
    }
}
