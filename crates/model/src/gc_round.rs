//! A garbage collection round against nodes that go on writing (plan 46, A-13).
//!
//! The round publishes the condemned list and waits until every node whose
//! marker is `active` has acknowledged it: it uploads condemned chunks again
//! from then on, waits for what it had judged under the older list, and names
//! in `keep` what its rows outside the log still need. The model has one chunk
//! that nothing names at first, two nodes, and changes that name it by reuse or
//! by a new upload. A change is judged, then journaled where it was made, or
//! forwarded and journaled by the other node, copied to a backup, shipped by
//! any node that has it, and applied.
//!
//! Each [`Knobs`] field leaves out one step. What the marker itself needs
//! against late writes and copied directories is in [`crate::admit`].
//!
//! Left out: time (the round also waits a TTL, which only helps), the gap
//! between the `HEAD` and the `DELETE` that portable S3 leaves open (one step
//! here), and a reuse of a chunk that is no longer there.

use stateright::{Model, Property};

const NODES: u8 = 2;

fn has(set: u8, n: u8) -> bool {
    set & (1 << n) != 0
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Phase {
    /// Judged under the condemned list of this round; not durable yet.
    Judged(u8),
    /// On its way to the other node.
    Forwarded,
    Journaled,
    Logged,
}

/// A change that names the chunk.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Change {
    pub origin: u8,
    pub phase: Phase,
    /// The nodes that have it in a journal or as a backup copy.
    pub at: u8,
    /// Its outcome is in the applied log of its origin.
    pub applied: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Ack {
    No,
    /// The list is in force.
    InForce,
    /// Nothing judged under an older list is left.
    Drained,
    Collected {
        keep: bool,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Proc {
    /// The round whose list is in force. `None`: it still starts.
    pub list: Option<u8>,
    /// Its marker is `active`.
    pub marked: bool,
    pub ack: Ack,
}

/// `unshipped/<node>.json`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Default)]
pub struct Marker {
    pub ver: u8,
    pub active: bool,
    pub acked: u8,
    pub keep: bool,
}

/// An acknowledgement on its way.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Put {
    pub node: u8,
    pub if_match: u8,
    pub acked: u8,
    pub keep: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Round {
    Idle,
    /// It condemned the object of this upload, and waits.
    Waiting(u8),
    /// All had acknowledged at the first listing.
    Acked(u8),
    /// Listed again; whether a `keep` names the chunk.
    Listed(u8, bool),
    /// Tailed; whether the chunk is live.
    Tailed(u8, bool),
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct RoundState {
    /// The upload the chunk's object is from. `None`: deleted.
    pub object: Option<u8>,
    pub uploads: u8,
    /// The number of the round whose list is published, and whether the chunk
    /// is on it.
    pub epoch: u8,
    pub condemned: bool,
    pub round: Round,
    pub markers: [Marker; NODES as usize],
    pub procs: [Option<Proc>; NODES as usize],
    pub puts: Vec<Put>,
    pub changes: Vec<Change>,
    pub starts: u8,
    /// A round deleted the chunk after a node had acknowledged it.
    pub deleted_beside_a_node: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Action {
    Mark,
    FirstListing,
    SecondListing,
    Tail,
    Delete,
    GiveUp,
    Start(u8),
    ReadPointer(u8),
    Activate(u8),
    Crash(u8),
    Unmount(u8),
    Judge(u8),
    Journal(u8),
    Forward(u8),
    Deliver(u8),
    Backup(u8),
    Ship(u8, u8),
    Apply(u8),
    InForce(u8),
    Drained(u8),
    Collect(u8),
    PutAck(u8),
    Land(u8),
}

/// Each field leaves out one step of the rule.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Knobs {
    pub no_acknowledgement: bool,
    pub old_acknowledgement: bool,
    pub keep_ignored: bool,
    pub no_second_listing: bool,
    /// The tail precedes the second listing.
    pub tail_before_listing: bool,
    pub collect_before_in_force: bool,
    pub no_drain: bool,
    pub journal_left_out: bool,
    pub forwards_left_out: bool,
    /// Backup copies, and rows journaled for another node.
    pub copies_left_out: bool,
    /// A mount reads the pointer before its marker is `active`.
    pub pointer_before_marker: bool,
    pub clean_with_changes: bool,
}

#[derive(Clone, Debug)]
pub struct RoundModel {
    pub knobs: Knobs,
    pub max_changes: usize,
    pub max_rounds: u8,
    pub max_starts: u8,
}

impl RoundModel {
    pub fn new() -> Self {
        Self {
            knobs: Knobs::default(),
            max_changes: 2,
            max_rounds: 1,
            max_starts: 2,
        }
    }

    /// The change is one that `node` counts as its own outside the log.
    fn counted(&self, c: &Change, node: u8) -> bool {
        let k = &self.knobs;
        let durable = matches!(c.phase, Phase::Forwarded | Phase::Journaled);
        let mine = c.origin == node;
        let journal = mine && has(c.at, node) && c.phase == Phase::Journaled;
        let forward = mine && !has(c.at, node) && (durable || !c.applied) && !judged(c);
        let copy = !mine && has(c.at, node) && c.phase == Phase::Journaled;
        (journal && !k.journal_left_out)
            || (forward && !k.forwards_left_out)
            || (copy && !k.copies_left_out)
    }

    fn all_acked(&self, s: &RoundState) -> bool {
        self.knobs.no_acknowledgement
            || s.markers.iter().all(|m| {
                let old = self.knobs.old_acknowledgement && m.acked > 0;
                !m.active || m.acked == s.epoch || old
            })
    }

    fn step(&self, s: &mut RoundState, a: Action) -> Option<()> {
        let k = &self.knobs;
        match a {
            Action::Mark => {
                (s.round == Round::Idle && s.epoch < self.max_rounds).then_some(())?;
                (!logged(s)).then_some(())?;
                s.round = Round::Waiting(s.object?);
                s.epoch += 1;
                s.condemned = true;
            }
            Action::FirstListing => {
                let Round::Waiting(object) = s.round else {
                    return None;
                };
                self.all_acked(s).then_some(())?;
                s.round = Round::Acked(object);
            }
            Action::SecondListing => {
                let keep = !k.keep_ignored && s.markers.iter().any(|m| m.active && m.keep);
                s.round = match s.round {
                    Round::Acked(object) if !k.tail_before_listing => {
                        (self.all_acked(s) || k.no_second_listing).then_some(())?;
                        Round::Listed(object, keep)
                    }
                    Round::Tailed(object, live) if k.tail_before_listing => {
                        self.all_acked(s).then_some(())?;
                        Round::Listed(object, live || keep)
                    }
                    _ => return None,
                };
            }
            Action::Tail => {
                s.round = match s.round {
                    Round::Listed(object, keep) if !k.tail_before_listing => {
                        Round::Tailed(object, keep || logged(s))
                    }
                    Round::Acked(object) if k.tail_before_listing => {
                        Round::Tailed(object, logged(s))
                    }
                    _ => return None,
                };
            }
            Action::Delete => {
                let (object, needed) = match s.round {
                    Round::Tailed(object, needed) if !k.tail_before_listing => (object, needed),
                    Round::Listed(object, needed) if k.tail_before_listing => (object, needed),
                    _ => return None,
                };
                s.round = Round::Idle;
                // An object uploaded again since the mark stays.
                if !needed && s.object == Some(object) {
                    s.object = None;
                    s.deleted_beside_a_node |= s.markers.iter().any(|m| m.active);
                }
            }
            Action::GiveUp => {
                (s.round != Round::Idle && s.epoch < self.max_rounds).then_some(())?;
                s.round = Round::Idle;
            }
            Action::Start(n) => {
                let slot = &mut s.procs[usize::from(n)];
                (slot.is_none() && s.starts < self.max_starts).then_some(())?;
                *slot = Some(Proc {
                    list: None,
                    marked: false,
                    ack: Ack::No,
                });
                s.starts += 1;
            }
            Action::Activate(n) => {
                let n = usize::from(n);
                let p = s.procs[n].as_mut().filter(|p| !p.marked)?;
                (p.list.is_some() == k.pointer_before_marker).then_some(())?;
                p.marked = true;
                let m = &mut s.markers[n];
                *m = Marker {
                    ver: m.ver + 1,
                    active: true,
                    acked: 0,
                    keep: false,
                };
            }
            Action::ReadPointer(n) => {
                let p = s.procs[usize::from(n)].as_mut();
                let p = p.filter(|p| p.list.is_none())?;
                (p.marked != k.pointer_before_marker).then_some(())?;
                p.list = Some(s.epoch);
            }
            Action::Crash(n) => {
                s.procs[usize::from(n)].take()?;
                s.changes.retain(|c| c.origin != n || !judged(c));
            }
            Action::Unmount(n) => {
                let p = s.procs[usize::from(n)].take()?;
                ready(&p).then_some(())?;
                let mut left = s.changes.iter().filter(|c| {
                    c.phase != Phase::Logged && has(c.at, n) || c.origin == n && !c.applied
                });
                (left.next().is_none() || k.clean_with_changes).then_some(())?;
                s.changes.retain(|c| c.origin != n || !judged(c));
                let m = &mut s.markers[usize::from(n)];
                m.ver += 1;
                m.active = false;
            }
            Action::Judge(n) => {
                (s.changes.len() < self.max_changes).then_some(())?;
                let p = s.procs[usize::from(n)].filter(ready)?;
                let list = p.list?;
                // It knows the chunk is on the list in force: upload again.
                if s.condemned && list == s.epoch {
                    s.uploads += 1;
                    s.object = Some(s.uploads);
                }
                s.object?;
                s.changes.push(Change {
                    origin: n,
                    phase: Phase::Judged(list),
                    at: 0,
                    applied: false,
                });
                s.changes.sort_unstable();
            }
            Action::Journal(i) => {
                let c = change(s, i, judged)?;
                c.phase = Phase::Journaled;
                c.at = 1 << c.origin;
                s.changes.sort_unstable();
            }
            Action::Forward(i) => {
                change(s, i, judged)?.phase = Phase::Forwarded;
                s.changes.sort_unstable();
            }
            Action::Deliver(i) => {
                let at = s.changes.get(usize::from(i))?.origin ^ 1;
                s.procs[usize::from(at)].filter(ready)?;
                let c = change(s, i, |c| c.phase == Phase::Forwarded)?;
                c.phase = Phase::Journaled;
                c.at = 1 << at;
                s.changes.sort_unstable();
            }
            Action::Backup(i) => {
                let up = s.procs.iter().all(|p| p.as_ref().is_some_and(ready));
                let both = (1 << NODES) - 1;
                let c = change(s, i, |c| up && c.phase == Phase::Journaled && c.at != both)?;
                c.at = both;
                s.changes.sort_unstable();
            }
            Action::Ship(i, n) => {
                s.procs[usize::from(n)].filter(ready)?;
                let c = change(s, i, |c| c.phase == Phase::Journaled && has(c.at, n))?;
                c.phase = Phase::Logged;
                s.changes.sort_unstable();
            }
            Action::Apply(i) => {
                let origin = s.changes.get(usize::from(i))?.origin;
                s.procs[usize::from(origin)].filter(ready)?;
                change(s, i, |c| c.phase == Phase::Logged && !c.applied)?.applied = true;
                s.changes.sort_unstable();
            }
            Action::InForce(n) => {
                let epoch = s.epoch;
                let p = s.procs[usize::from(n)].as_mut().filter(|p| ready(p))?;
                let done = p.list == Some(epoch) && p.ack != Ack::No;
                (epoch > 0 && !done).then_some(())?;
                (s.markers[usize::from(n)].acked != epoch).then_some(())?;
                p.ack = Ack::InForce;
                if !k.collect_before_in_force {
                    p.list = Some(epoch);
                }
            }
            Action::Drained(n) => {
                let mut p = s.procs[usize::from(n)].filter(|p| p.ack == Ack::InForce)?;
                let older = |c: &Change| {
                    c.origin == n
                        && matches!(c.phase, Phase::Judged(list) if Some(list) < Some(s.epoch))
                };
                let left = s.changes.iter().any(older);
                (!left || k.no_drain || k.collect_before_in_force).then_some(())?;
                p.ack = Ack::Drained;
                s.procs[usize::from(n)] = Some(p);
            }
            Action::Collect(n) => {
                let mut p = s.procs[usize::from(n)].filter(|p| p.ack == Ack::Drained)?;
                let keep = s.condemned && s.changes.iter().any(|c| self.counted(c, n));
                p.ack = Ack::Collected { keep };
                s.procs[usize::from(n)] = Some(p);
            }
            Action::PutAck(n) => {
                let p = s.procs[usize::from(n)].as_mut()?;
                let Ack::Collected { keep } = p.ack else {
                    return None;
                };
                p.ack = Ack::No;
                let acked = if k.collect_before_in_force {
                    p.list = Some(s.epoch);
                    s.epoch
                } else {
                    p.list?
                };
                let put = Put {
                    node: n,
                    if_match: s.markers[usize::from(n)].ver,
                    acked,
                    keep,
                };
                // The same one twice changes nothing more.
                (!s.puts.contains(&put)).then_some(())?;
                s.puts.push(put);
            }
            Action::Land(i) => {
                (usize::from(i) < s.puts.len()).then_some(())?;
                let put = s.puts.remove(usize::from(i));
                let m = &mut s.markers[usize::from(put.node)];
                (m.ver == put.if_match).then_some(())?;
                *m = Marker {
                    ver: m.ver + 1,
                    active: true,
                    acked: put.acked,
                    keep: put.keep,
                };
            }
        }
        Some(())
    }
}

impl Default for RoundModel {
    fn default() -> Self {
        Self::new()
    }
}

fn judged(c: &Change) -> bool {
    matches!(c.phase, Phase::Judged(_))
}

/// It takes operations: its marker is `active` and it has read the pointer.
fn ready(p: &Proc) -> bool {
    p.marked && p.list.is_some()
}

fn logged(s: &RoundState) -> bool {
    s.changes.iter().any(|c| c.phase == Phase::Logged)
}

fn change(s: &mut RoundState, i: u8, ok: impl Fn(&Change) -> bool) -> Option<&mut Change> {
    s.changes.get_mut(usize::from(i)).filter(|c| ok(c))
}

impl Model for RoundModel {
    type State = RoundState;
    type Action = Action;

    fn init_states(&self) -> Vec<RoundState> {
        vec![RoundState {
            object: Some(0),
            uploads: 0,
            epoch: 0,
            condemned: false,
            round: Round::Idle,
            markers: Default::default(),
            procs: [None; NODES as usize],
            puts: Vec::new(),
            changes: Vec::new(),
            starts: 0,
            deleted_beside_a_node: false,
        }]
    }

    fn actions(&self, s: &RoundState, out: &mut Vec<Action>) {
        out.extend([
            Action::Mark,
            Action::FirstListing,
            Action::SecondListing,
            Action::Tail,
            Action::Delete,
            Action::GiveUp,
        ]);
        for n in 0..NODES {
            out.extend([
                Action::Start(n),
                Action::ReadPointer(n),
                Action::Activate(n),
                Action::Crash(n),
                Action::Unmount(n),
                Action::Judge(n),
                Action::InForce(n),
                Action::Drained(n),
                Action::Collect(n),
                Action::PutAck(n),
            ]);
        }
        for i in 0..s.changes.len() as u8 {
            out.extend([
                Action::Journal(i),
                Action::Forward(i),
                Action::Deliver(i),
                Action::Backup(i),
                Action::Ship(i, 0),
                Action::Ship(i, 1),
                Action::Apply(i),
            ]);
        }
        out.extend((0..s.puts.len() as u8).map(Action::Land));
    }

    fn next_state(&self, s: &RoundState, a: Action) -> Option<RoundState> {
        let mut next = s.clone();
        self.step(&mut next, a)?;
        // Those can change nothing any more.
        let markers = next.markers;
        next.puts
            .retain(|p| markers[usize::from(p.node)].ver == p.if_match);
        Some(next)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always("no_durable_change_misses_its_chunk", |_, s: &RoundState| {
                s.object.is_some() || s.changes.iter().all(judged)
            }),
            // The round needs no quiet node: it ends beside one that writes.
            Property::sometimes("round_ends_beside_a_writer", |_, s: &RoundState| {
                s.deleted_beside_a_node && s.procs.iter().flatten().any(ready)
            }),
            Property::sometimes("chunk_kept_for_a_row", |_, s: &RoundState| {
                matches!(s.round, Round::Listed(_, true)) && !logged(s)
            }),
            Property::sometimes("chunk_uploaded_again", |_, s: &RoundState| s.uploads > 0),
        ]
    }
}
