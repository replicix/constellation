//! Tombstones, the condemned list and the log barrier, for one key.
//!
//! Collectors and writers go through their requests one at a time, and any of
//! them may pause between two. A crash is a pause that never ends, or a start
//! from the beginning with the last request still on its way.
//!
//! What keeps the state small, and loses nothing:
//!
//! - ETags are only compared, so they are numbered by rank among those that
//!   anybody still knows. By the rules none returns: a request that may land
//!   once an ETag is gone is forgotten, and a second landing of a conditional
//!   PUT changes nothing. The knobs that break this keep such requests.
//! - A segment is created at the slot after the replica it was judged on. Once
//!   anything else takes that slot the create fails for good. So the log is
//!   what its head says, and `segment` is the one create that can still land.
//!   Records that name nothing, and barriers, are appended in one step: what
//!   they are judged by can't change before they land.
//! - Whether a key is old is any collector's guess (`old`): no clock is
//!   trusted.
//!
//! With `commits` the chain is the one of commits and the key a pack or blob:
//! an older commit that is kept names it too, but only the parent excuses a
//! publisher from a proof.

use stateright::{Model, Property};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Object {
    Absent,
    Live,
    Tombstone,
}

pub type Etag = u8;

/// What became of a request whose sender waits.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Fate {
    /// With this ETag, against the object's present one.
    Pending(Etag),
    Landed,
    Lost,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Writer {
    Idle,
    /// It has read the pointer at this round.
    Noted(u8),
    Headed {
        noted: u8,
        tombstone: bool,
        etag: Etag,
    },
    /// An upload; when it lands it proves the key for `round`.
    Sent {
        round: u8,
        fate: Fate,
    },
    Proven(u8),
}

/// How far a collector is after it has listed and marked.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Stage {
    Marked,
    Published,
    Barriered,
    /// The pointer still showed its round.
    Checked,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Collector {
    Idle,
    /// The pointer, and the key's entry.
    Read {
        epoch: u8,
        carried: Option<Etag>,
    },
    /// The object's ETag, unless it was a tombstone or absent.
    Listed {
        epoch: u8,
        carried: Option<Etag>,
        etag: Option<Etag>,
    },
    Round {
        stage: Stage,
        /// The pointer it replaces, then its own round.
        epoch: u8,
        /// The key's entry on its list.
        candidate: Option<Etag>,
        named_since: bool,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct State {
    pub object: Object,
    pub etag: Etag,
    /// The pointer: its round, and the ETag it lists the key with.
    pub epoch: u8,
    pub listed: Option<Etag>,
    /// The entry of the last round that ran to its end.
    pub completed_listed: Option<Etag>,
    /// The version at the head names the key.
    pub named: bool,
    /// Another kept commit does.
    pub kept: bool,
    /// Some earlier version did: what a replica that lags may still say.
    pub was_named: bool,
    /// The highest barrier in the log.
    pub barrier: u8,
    pub collectors: Vec<Collector>,
    pub writers: Vec<Writer>,
    /// The bytes each writer sent last, for the knob that sends them again.
    pub nonces: Vec<Option<Etag>>,
    /// Requests of nobody who waits, which can still land.
    pub tombstone_puts: Vec<Etag>,
    /// The ETag it must meet, and its own.
    pub upload_puts: Vec<(Etag, Etag)>,
    /// With the round it was built under.
    pub segment: Option<u8>,
    /// A create for a slot that was taken and then freed.
    pub freed_segment: bool,
    pub answered_but_not_logged: bool,
    pub tombstone_read_as_data: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Action {
    ReadPointer(u8),
    List(u8),
    /// `old`: past the horizon. `lagging`: judged on an old replica.
    Mark {
        c: u8,
        old: bool,
        lagging: bool,
    },
    Publish(u8),
    Barrier(u8),
    Check(u8),
    /// Tail, mark again, and send the tombstone.
    Sweep(u8),
    TombstoneLands(u8),
    /// It uploads a key of its list again, with a new nonce.
    Renew(u8),
    Note(u8),
    Create(u8),
    Head(u8),
    Decide(u8),
    UploadLands(u8),
    LateUploadLands(u8),
    Answer(u8),
    Refresh(u8),
    SendName(u8),
    NameLands,
    FreedNameLands,
    /// The head's version is replaced by one without the key.
    Drop,
    /// The same, and the older commit is kept.
    DropKept,
    Retention,
    ReadLagging,
}

/// Each field changes one rule; all `false` is r4.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Knobs {
    /// r3: a key that is referenced at the first mark leaves the list, whatever
    /// its ETag.
    pub referenced_leaves: bool,
    /// Not chosen, beside `referenced_leaves`: the second mark counts a name
    /// that has come into the log since the first one, even if it is gone.
    pub any_name_since: bool,
    /// r3: a writer uploads a listed key again even if its ETag isn't the
    /// listed one. Costs more, loses nothing.
    pub renewed_is_uploaded: bool,
    /// The collector doesn't upload a listed key that is named again.
    pub no_renewal: bool,
    /// A repeated upload lands without its condition.
    pub unconditional_upload: bool,
    /// A writer that uploads against another ETag sends its old bytes.
    pub nonce_reused: bool,
    /// Step 2 marks on a replica that lags.
    pub mark_lags: bool,
    /// K4.
    pub carry_from_completed: bool,
    pub no_carry: bool,
    pub no_barrier: bool,
    /// K-old.
    pub old_barrier_accepted: bool,
    pub epoch_not_checked: bool,
    /// The tombstone takes its ETag from a new `HEAD`.
    pub etag_of_new_head: bool,
    pub unconditional_delete: bool,
    /// K13.
    pub proof_over_two_rounds: bool,
    pub listed_is_reused: bool,
    pub pointer_not_reread: bool,
    /// The proof's round isn't looked at when a segment is made.
    pub proof_not_judged: bool,
    /// K-b.
    pub named_by_lagging_replica: bool,
    /// K-slot.
    pub slots_freed: bool,
    pub tombstone_is_data: bool,
}

#[derive(Clone, Debug)]
pub struct Chunks {
    pub knobs: Knobs,
    pub collectors: usize,
    pub writers: usize,
    pub max_rounds: u8,
    /// The key has never been uploaded at the start.
    pub absent: bool,
    pub commits: bool,
    /// Treat equal roles as one. Off for runs whose trace is read.
    pub symmetric: bool,
}

impl Chunks {
    pub fn new(collectors: usize, writers: usize, max_rounds: u8) -> Self {
        Self {
            knobs: Knobs::default(),
            collectors,
            writers,
            max_rounds,
            absent: false,
            commits: false,
            symmetric: true,
        }
    }

    fn replace(&self, s: &mut State, object: Object, etag: Etag) {
        let k = &self.knobs;
        if s.etag == etag {
            return;
        }
        s.object = object;
        s.etag = etag;
        if !k.unconditional_upload {
            s.upload_puts.retain(|(met, _)| *met == etag);
        }
        if self.no_etag_returns() {
            s.tombstone_puts.retain(|met| *met == etag);
        }
        for w in &mut s.writers {
            if let Writer::Sent { fate, .. } = w {
                if matches!(fate, Fate::Pending(_)) {
                    *fate = Fate::Lost;
                }
            }
        }
    }

    /// Nobody waits for it any more.
    fn abandon(&self, s: &mut State, etag: Etag) {
        let same = |p: &(Etag, Etag)| p.0 == s.etag && !self.knobs.unconditional_upload;
        // One of several that wait for the same ETag is as good as all.
        if !s.upload_puts.iter().any(same) {
            s.upload_puts.push((s.etag, etag));
        }
    }

    /// Something took the next slot.
    fn append(&self, s: &mut State) {
        s.freed_segment |= s.segment.is_some() && self.knobs.slots_freed;
        s.segment = None;
    }

    fn drop_name(&self, s: &mut State) -> Option<()> {
        s.named.then_some(())?;
        self.append(s);
        s.named = false;
        let k = &self.knobs;
        s.was_named = k.mark_lags || k.named_by_lagging_replica || k.tombstone_is_data;
        Some(())
    }

    fn new_etag(&self, s: &mut State, w: usize) -> Etag {
        s.nonces[w].unwrap_or_else(|| fresh(s))
    }

    fn no_etag_returns(&self) -> bool {
        let k = &self.knobs;
        !(k.unconditional_delete || k.unconditional_upload || k.nonce_reused)
    }

    /// The steps of a round after the mark.
    fn advance(&self, s: &mut State, c: u8, from: Stage) -> Option<()> {
        let k = &self.knobs;
        let i = usize::from(c);
        let Collector::Round {
            mut stage,
            mut epoch,
            candidate,
            named_since,
        } = s.collectors[i]
        else {
            return None;
        };
        (stage == from).then_some(())?;
        match stage {
            Stage::Marked => {
                (epoch == s.epoch).then_some(())?;
                epoch += 1;
                s.epoch = epoch;
                s.listed = candidate;
                stage = Stage::Published;
            }
            Stage::Published => {
                if !k.no_barrier {
                    // Any commit built under the round carries its number.
                    let again = self.commits && epoch == s.barrier;
                    (epoch > s.barrier || again || k.old_barrier_accepted).then_some(())?;
                    s.barrier = s.barrier.max(epoch);
                    self.append(s);
                }
                stage = Stage::Barriered;
            }
            Stage::Barriered => {
                (epoch == s.epoch || k.epoch_not_checked).then_some(())?;
                stage = Stage::Checked;
            }
            Stage::Checked => {
                s.collectors[i] = Collector::Idle;
                s.completed_listed = candidate.filter(|_| k.carry_from_completed);
                if let Some(mut etag) = candidate {
                    if k.etag_of_new_head {
                        etag = s.etag;
                    }
                    let lost = etag != s.etag && self.no_etag_returns();
                    let sent = lost || s.tombstone_puts.contains(&etag);
                    if !(s.named || s.kept || named_since || sent) {
                        s.tombstone_puts.push(etag);
                    }
                }
                return Some(());
            }
        }
        s.collectors[i] = Collector::Round {
            stage,
            epoch,
            candidate,
            named_since,
        };
        Some(())
    }

    fn step(&self, s: &mut State, a: Action) -> Option<()> {
        let k = &self.knobs;
        match a {
            Action::ReadPointer(c) => {
                (s.epoch < self.max_rounds).then_some(())?;
                let listed = if k.carry_from_completed {
                    s.completed_listed
                } else {
                    s.listed
                };
                s.collectors[usize::from(c)] = Collector::Read {
                    epoch: s.epoch,
                    carried: listed.filter(|_| !k.no_carry),
                };
            }
            Action::List(c) => {
                let c = &mut s.collectors[usize::from(c)];
                let Collector::Read { epoch, carried } = *c else {
                    return None;
                };
                *c = Collector::Listed {
                    epoch,
                    carried,
                    etag: (s.object == Object::Live).then_some(s.etag),
                };
            }
            Action::Mark { c, old, lagging } => {
                let c = &mut s.collectors[usize::from(c)];
                let Collector::Listed {
                    epoch,
                    carried,
                    etag,
                } = *c
                else {
                    return None;
                };
                (!lagging || k.mark_lags && s.was_named).then_some(())?;
                let referenced = s.named || s.kept || lagging;
                let garbage = !referenced && (old || carried.is_some());
                let unchanged = carried == etag && !k.referenced_leaves;
                *c = Collector::Round {
                    stage: Stage::Marked,
                    epoch,
                    candidate: etag.filter(|_| garbage || unchanged),
                    named_since: false,
                };
            }
            Action::Publish(c) => self.advance(s, c, Stage::Marked)?,
            Action::Barrier(c) => self.advance(s, c, Stage::Published)?,
            Action::Check(c) => self.advance(s, c, Stage::Barriered)?,
            Action::Sweep(c) => self.advance(s, c, Stage::Checked)?,
            Action::TombstoneLands(i) => {
                let met = *s.tombstone_puts.get(usize::from(i))?;
                let hit = met == s.etag || k.unconditional_delete;
                (hit && s.object == Object::Live).then_some(())?;
                let etag = fresh(s);
                self.replace(s, Object::Tombstone, etag);
            }
            Action::Renew(c) => {
                let Collector::Round { candidate, .. } = s.collectors[usize::from(c)] else {
                    return None;
                };
                (candidate == Some(s.etag)).then_some(())?;
                (!s.upload_puts.iter().any(|p| p.0 == s.etag)).then_some(())?;
                let etag = fresh(s);
                self.abandon(s, etag);
            }
            Action::Note(w) => {
                let w = usize::from(w);
                // Its last upload may still land.
                if let Writer::Sent {
                    fate: Fate::Pending(etag),
                    ..
                } = s.writers[w]
                {
                    self.abandon(s, etag);
                }
                s.writers[w] = Writer::Noted(s.epoch);
            }
            Action::Create(w) => {
                let w = usize::from(w);
                let Writer::Noted(round) = s.writers[w] else {
                    return None;
                };
                (s.object == Object::Absent).then_some(())?;
                let fate = Fate::Pending(self.new_etag(s, w));
                s.writers[w] = Writer::Sent { round, fate };
            }
            Action::Head(w) => {
                let w = &mut s.writers[usize::from(w)];
                let Writer::Noted(noted) = *w else {
                    return None;
                };
                (s.object != Object::Absent).then_some(())?;
                *w = Writer::Headed {
                    noted,
                    tombstone: s.object == Object::Tombstone && !k.tombstone_is_data,
                    etag: s.etag,
                };
            }
            Action::Decide(w) => {
                let w = usize::from(w);
                let Writer::Headed {
                    noted,
                    tombstone,
                    etag,
                } = s.writers[w]
                else {
                    return None;
                };
                let round = s.epoch;
                let listed = match s.listed {
                    Some(entry) => !k.listed_is_reused && (entry == etag || k.renewed_is_uploaded),
                    None => false,
                };
                s.writers[w] = if tombstone || listed {
                    let fate = if etag == s.etag {
                        Fate::Pending(self.new_etag(s, w))
                    } else {
                        Fate::Lost
                    };
                    Writer::Sent { round, fate }
                } else if round == noted || k.pointer_not_reread {
                    Writer::Proven(round)
                } else {
                    Writer::Noted(round)
                };
            }
            Action::UploadLands(w) => {
                let w = usize::from(w);
                let Writer::Sent { round, fate } = s.writers[w] else {
                    return None;
                };
                let Fate::Pending(etag) = fate else {
                    return None;
                };
                self.replace(s, Object::Live, etag);
                if k.nonce_reused {
                    s.nonces[w] = Some(etag);
                }
                if k.unconditional_upload {
                    // The same request once more, later.
                    s.upload_puts.push((etag, etag));
                }
                s.writers[w] = Writer::Sent {
                    round,
                    fate: Fate::Landed,
                };
            }
            Action::LateUploadLands(i) => {
                let (met, etag) = *s.upload_puts.get(usize::from(i))?;
                (met == s.etag || k.unconditional_upload).then_some(())?;
                s.upload_puts.remove(usize::from(i));
                self.replace(s, Object::Live, etag);
            }
            Action::Answer(w) => {
                let w = &mut s.writers[usize::from(w)];
                let Writer::Sent { round, fate } = *w else {
                    return None;
                };
                *w = match fate {
                    Fate::Pending(_) => return None,
                    Fate::Landed => Writer::Proven(round),
                    Fate::Lost => Writer::Noted(round),
                };
            }
            Action::Refresh(w) => {
                let w = &mut s.writers[usize::from(w)];
                let Writer::Proven(q) = *w else { return None };
                let near = q + 1 == s.epoch || k.proof_over_two_rounds && q < s.epoch;
                (near && s.listed.is_none()).then_some(())?;
                *w = Writer::Proven(s.epoch);
            }
            Action::SendName(w) => {
                let proof = match s.writers[usize::from(w)] {
                    Writer::Proven(q) if q >= s.barrier || k.proof_not_judged => Some(q),
                    _ => None,
                };
                let excused = s.named || s.was_named && k.named_by_lagging_replica;
                (s.segment.is_none() && (proof.is_some() || excused)).then_some(())?;
                // Only a commit says under which round it was built.
                let round = proof.filter(|_| self.commits);
                s.segment = Some(round.unwrap_or(s.barrier).max(s.barrier));
            }
            Action::NameLands => {
                s.barrier = s.segment.take()?;
                s.named = true;
                for c in &mut s.collectors {
                    if let Collector::Round { named_since, .. } = c {
                        *named_since = k.any_name_since;
                    }
                }
            }
            Action::FreedNameLands => {
                s.freed_segment.then_some(())?;
                s.answered_but_not_logged = true;
            }
            Action::Drop => self.drop_name(s)?,
            Action::DropKept => {
                self.commits.then_some(())?;
                self.drop_name(s)?;
                s.kept = true;
            }
            Action::Retention => {
                s.kept.then_some(())?;
                s.kept = false;
            }
            Action::ReadLagging => {
                // With the helper a tombstone is an answer of its own: tail,
                // and the name is gone or the object is there.
                let bad = s.object == Object::Tombstone && k.tombstone_is_data;
                (bad && s.was_named).then_some(())?;
                s.tombstone_read_as_data = true;
            }
        }
        Some(())
    }
}

fn etags(s: &mut State) -> impl Iterator<Item = &mut Etag> {
    let collectors = s.collectors.iter_mut().flat_map(|c| match c {
        Collector::Idle => [None, None],
        Collector::Read { carried, .. } => [carried.as_mut(), None],
        Collector::Listed { carried, etag, .. } => [carried.as_mut(), etag.as_mut()],
        Collector::Round { candidate, .. } => [candidate.as_mut(), None],
    });
    let writers = s.writers.iter_mut().filter_map(|w| match w {
        Writer::Headed { etag, .. }
        | Writer::Sent {
            fate: Fate::Pending(etag),
            ..
        } => Some(etag),
        _ => None,
    });
    let puts = s.upload_puts.iter_mut().flat_map(|(met, own)| [met, own]);
    [&mut s.etag]
        .into_iter()
        .chain(&mut s.listed)
        .chain(&mut s.completed_listed)
        .chain(collectors.flatten())
        .chain(writers)
        .chain(s.nonces.iter_mut().flatten())
        .chain(&mut s.tombstone_puts)
        .chain(puts)
}

/// An ETag nobody knows yet.
fn fresh(s: &mut State) -> Etag {
    etags(s).map(|e| *e).max().map_or(0, |e| e + 1)
}

fn rank_etags(s: &mut State) {
    let known = etags(s).fold(0_u64, |set, e| set | 1 << *e);
    for e in etags(s) {
        *e = (known & ((1 << *e) - 1)).count_ones() as Etag;
    }
}

/// What the rules promise beyond safety, asked of every state reached: one
/// collector goes on alone from there.
impl Chunks {
    fn round_alone(&self, s: &mut State, old: bool, renew: bool) -> bool {
        let m = Self {
            max_rounds: u8::MAX,
            symmetric: false,
            ..self.clone()
        };
        let mark = Action::Mark {
            c: 0,
            old,
            lagging: false,
        };
        let steps = [Action::ReadPointer(0), Action::List(0), mark];
        let end = [
            Action::Publish(0),
            Action::Barrier(0),
            Action::Check(0),
            Action::Sweep(0),
        ];
        if !steps.into_iter().all(|a| m.step(s, a).is_some()) {
            return false;
        }
        if renew {
            // Its own lands, or one that is as good: either is a new ETag.
            let _ = m.step(s, Action::Renew(0));
            let met = |p: &(Etag, Etag)| p.0 == s.etag;
            if let Some(i) = s.upload_puts.iter().position(met) {
                if m.step(s, Action::LateUploadLands(i as u8)).is_none() {
                    return false;
                }
            }
        }
        end.into_iter().all(|a| m.step(s, a).is_some())
    }

    /// A round that nobody else disturbs deletes a key that nothing names.
    fn round_deletes(&self, s: &State) -> bool {
        if s.named || s.kept || s.object != Object::Live {
            return true;
        }
        let mut s = s.clone();
        self.round_alone(&mut s, true, false) && s.tombstone_puts.contains(&s.etag)
    }

    /// Two rounds are enough to take a key off the list that is named again.
    fn named_key_leaves(&self, s: &State) -> bool {
        if !s.named || s.listed.is_none() || s.object != Object::Live {
            return true;
        }
        let mut s = s.clone();
        let renew = !self.knobs.no_renewal;
        self.round_alone(&mut s, false, renew)
            && self.round_alone(&mut s, false, renew)
            && s.listed.is_none()
    }
}

impl Model for Chunks {
    type State = State;
    type Action = Action;

    fn init_states(&self) -> Vec<State> {
        vec![State {
            object: if self.absent {
                Object::Absent
            } else {
                Object::Live
            },
            etag: 0,
            epoch: 0,
            listed: None,
            completed_listed: None,
            named: false,
            kept: false,
            was_named: false,
            barrier: 0,
            collectors: vec![Collector::Idle; self.collectors],
            writers: vec![Writer::Idle; self.writers],
            nonces: vec![None; self.writers],
            tombstone_puts: Vec::new(),
            upload_puts: Vec::new(),
            segment: None,
            freed_segment: false,
            answered_but_not_logged: false,
            tombstone_read_as_data: false,
        }]
    }

    fn actions(&self, s: &State, out: &mut Vec<Action>) {
        for c in 0..s.collectors.len() as u8 {
            out.extend([
                Action::ReadPointer(c),
                Action::List(c),
                Action::Publish(c),
                Action::Barrier(c),
                Action::Check(c),
                Action::Sweep(c),
                Action::Renew(c),
            ]);
            for (old, lagging) in [(false, false), (true, false), (false, true), (true, true)] {
                out.push(Action::Mark { c, old, lagging });
            }
        }
        for w in 0..s.writers.len() as u8 {
            out.extend([
                Action::Note(w),
                Action::Create(w),
                Action::Head(w),
                Action::Decide(w),
                Action::UploadLands(w),
                Action::Answer(w),
                Action::Refresh(w),
                Action::SendName(w),
            ]);
        }
        out.extend([
            Action::NameLands,
            Action::FreedNameLands,
            Action::Drop,
            Action::DropKept,
            Action::Retention,
            Action::ReadLagging,
        ]);
        out.extend((0..s.tombstone_puts.len() as u8).map(Action::TombstoneLands));
        out.extend((0..s.upload_puts.len() as u8).map(Action::LateUploadLands));
    }

    fn next_state(&self, s: &State, a: Action) -> Option<State> {
        let mut next = s.clone();
        self.step(&mut next, a)?;
        if self.symmetric {
            next.collectors.sort_unstable();
            if !self.knobs.nonce_reused {
                next.writers.sort_unstable();
            }
        }
        rank_etags(&mut next);
        next.tombstone_puts.sort_unstable();
        next.upload_puts.sort_unstable();
        Some(next)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always("every_name_has_its_object", |_, s: &State| {
                !(s.named || s.kept) || s.object == Object::Live
            }),
            Property::always("an_answered_name_is_in_the_log", |_, s: &State| {
                !s.answered_but_not_logged
            }),
            Property::always("no_tombstone_is_read_as_data", |_, s: &State| {
                !s.tombstone_read_as_data
            }),
            Property::sometimes("a_round_deletes", |_, s: &State| {
                s.object == Object::Tombstone
            }),
            Property::sometimes("a_key_is_named_after_a_barrier", |_, s: &State| {
                s.named && s.barrier > 0
            }),
            Property::always("an_undisturbed_round_deletes", |m: &Self, s: &State| {
                m.round_deletes(s)
            }),
            Property::always("a_named_key_leaves_the_list", |m: &Self, s: &State| {
                m.named_key_leaves(s)
            }),
            // Its tombstone would meet another upload than the one it listed.
            Property::sometimes("a_tombstone_put_loses", |_, s: &State| {
                let lost = |c: &Collector| {
                    matches!(
                        c,
                        Collector::Round {
                            stage: Stage::Checked,
                            candidate: Some(etag),
                            ..
                        } if *etag != s.etag
                    )
                };
                s.collectors.iter().any(lost)
            }),
        ]
    }
}
