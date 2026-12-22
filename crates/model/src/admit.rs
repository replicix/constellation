//! Which state directory of a node id may mount (plan 46, rules A-14 and A-13's
//! marker).
//!
//! The mount record holds the nonce of the mount that wrote it. A directory
//! mounts only if it knows that nonce, and replaces it by CAS with a new one
//! before it does anything else. So of a directory and its copies only the one
//! that mounted last is let in. The marker, `active` or `clean`, then tells
//! garbage collection whether the node may hold rows nobody else sees.
//!
//! The model has both objects with their versions, PUTs that land late or whose
//! reply is lost (or is a refusal, when a client retried a PUT that had landed),
//! the nonces each directory has on disk, a crash between any two steps, writes
//! of the record by a running process, copies, the lone lease with its counter
//! test, a sticky generation that is answered without the lease, abandon with a
//! new directory, retirement, and the move of a directory to a new node id.
//!
//! [`Admission`] keeps two weaker rules as controls. Each [`Knobs`] field breaks
//! one part of the rules.
//!
//! Left out: time (the operator waits out the TTL before an abandon, see
//! [`crate::lone`]), segments, chunks, and S3 being away, which here is a PUT
//! without a reply. A mount reads the record and the lease in one step.

use stateright::{Model, Property};

/// A set of nonces or of answered rows, by number.
pub type Set = u16;

fn has(set: Set, n: u8) -> bool {
    set & (1 << n) != 0
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Class {
    /// Answered under the lone lease.
    Lone,
    /// Answered in a sticky generation, whoever holds the lease.
    Sticky,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Row {
    pub id: u8,
    pub class: Class,
    pub pos: u8,
    /// The change itself.
    pub r: u8,
}

/// An object of a node in the bucket.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Object<T> {
    /// Its `ETag`. 0 stands for "no object" in a condition.
    pub ver: u8,
    pub body: T,
}

/// `unshipped/<node>.json`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Marker {
    pub active: bool,
    /// The incarnation that wrote it: here the number of the mount attempt.
    pub inc: u8,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Kind {
    /// The mount record, by a mount, and by a running process that needs more
    /// inode numbers.
    Mount,
    Extend,
    /// The marker: `active` at a mount, an acknowledgement of a garbage
    /// collection round, `clean` at a clean unmount or a re-enrollment.
    Active,
    Ack,
    Clean,
    CleanOld,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Put {
    pub id: u8,
    pub kind: Kind,
    pub if_match: u8,
    pub nonce: u8,
    /// The mount attempt that sent it.
    pub by: u8,
}

/// A state directory, all of it synced.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Dir {
    pub id: u8,
    pub confirmed: Option<u8>,
    pub pending: Set,
    /// The attempts that ran on it (kept for [`Admission::LeaseWriter`]).
    pub ran: Set,
    /// The next position in the journal, and in the sticky stream.
    pub next: [u8; 2],
    pub rows: Vec<Row>,
}

impl Dir {
    fn new(id: u8) -> Self {
        Self {
            id,
            confirmed: None,
            pending: 0,
            ran: 0,
            next: [1, 1],
            rows: Vec::new(),
        }
    }

    fn knows(&self, nonce: u8) -> bool {
        self.confirmed == Some(nonce) || has(self.pending, nonce)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Step {
    /// The record (this version) and the lease let it in.
    Judged(u8),
    /// The new nonce is on disk.
    Noted(u8),
    Sent,
    /// The record is won, and its nonce confirmed.
    Confirmed,
    Marking,
    /// The marker is `active`, and the core runs.
    Open,
    /// Re-enrollment, after the old id's lease is released.
    Released,
    CleaningOld,
    CleanedOld,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Proc {
    /// The number of this mount attempt.
    pub att: u8,
    /// The nonce of its last write of the record.
    pub nonce: u8,
    pub step: Step,
    /// The versions of the record and the marker, unless a PUT is in doubt.
    pub record: Option<u8>,
    pub marker: Option<u8>,
    /// The epoch of its open tenure.
    pub tenure: Option<u8>,
    /// It has read that another process replaced it.
    pub replaced: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Default)]
pub struct Lease {
    /// The holder, marked lone while it holds it.
    pub holder: Option<u8>,
    pub epoch: u8,
    pub through: u8,
    /// The mount attempt that claimed it.
    pub writer: u8,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct AdmitState {
    pub records: [Option<Object<u8>>; 2],
    pub markers: [Option<Object<Marker>>; 2],
    /// Numbers the marker's versions, across a deletion too.
    pub marker_writes: u8,
    /// The last process that ran, by node id.
    pub last_run: [u8; 2],
    pub puts: Vec<Put>,
    /// The first directory, then copies of any, or a new one.
    pub dirs: Vec<Dir>,
    pub procs: Vec<Option<Proc>>,
    pub lease: Lease,
    pub log: Vec<Row>,
    pub attempts: u8,
    pub nonces: u8,
    pub answered: Vec<Row>,
    pub extensions: u8,
    pub acks: u8,
    pub abandons: u8,
    pub loss_logged: bool,
    /// Node 0 is retired.
    pub retired: bool,
    /// Rows the operator gave up.
    pub given_up: Set,
    /// A copy was let in, for the witnesses.
    pub copy_ran: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Reply {
    Ok,
    /// No reply. The sender reads back, or dies.
    None,
    /// The client repeated a PUT that had landed, and was refused.
    Refused,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Action {
    Judge(u8),
    Note(u8),
    Send(u8),
    Land(Put, Reply),
    /// A sender without a reply reads the object.
    ReadBack(u8),
    Activate(u8),
    /// The core starts too early.
    OpenEarly(u8),
    Claim(u8),
    Answer(u8, Class),
    Renew(u8),
    Ship(u8),
    Release(u8),
    Extend(u8),
    Ack(u8),
    /// The end of a clean unmount.
    Clean(u8),
    Crash(u8),
    Copy(u8),
    Abandon,
    NewDir,
    Retire,
    Reenroll(u8),
    CleanOld(u8),
    Move(u8),
}

/// What lets a directory in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Admission {
    /// ADR-93 as it was: a directory behind the record is refused only if it
    /// holds work.
    BehindWithoutWork,
    /// For a marked lease, that its writer ran on this directory; else as above.
    LeaseWriter,
    /// A-14: no directory behind the record.
    LastMounted,
}

/// Each field breaks one part of A-13, A-14 or the counter test (A-7).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Knobs {
    pub record_without_cas: bool,
    /// A directory without any nonce passes for a new one.
    pub nonceless_admitted: bool,
    pub nonce_synced_late: bool,
    pub confirmed_dropped_early: bool,
    pub one_pending: bool,
    pub nonce_reused: bool,
    pub core_before_record: bool,
    pub core_before_marker: bool,
    pub marker_without_cas: bool,
    pub marker_deleted: bool,
    pub clean_with_rows: bool,
    pub clean_before_release: bool,
    pub superseded_goes_on: bool,
    pub reenroll_keeps_lease: bool,
    pub reenroll_leaves_marker: bool,
    pub no_counter_test: bool,
    pub counter_from_log: bool,
    /// A copy may be taken of a directory in use.
    pub hot_copy: bool,
}

#[derive(Clone, Debug)]
pub struct AdmitModel {
    pub rule: Admission,
    pub knobs: Knobs,
    pub max_attempts: u8,
    pub max_copies: usize,
    pub max_answers: usize,
    pub max_puts: usize,
    pub max_extensions: u8,
    pub max_acks: u8,
    /// Another node is the root: only the sticky generation answers.
    pub other_root: bool,
    pub sticky: bool,
    pub operator: bool,
    pub reenroll: bool,
}

impl AdmitModel {
    pub fn new(rule: Admission) -> Self {
        Self {
            rule,
            knobs: Knobs::default(),
            max_attempts: 3,
            max_copies: 0,
            max_answers: 1,
            max_puts: 2,
            max_extensions: 0,
            max_acks: 0,
            other_root: false,
            sticky: false,
            operator: false,
            reenroll: false,
        }
    }

    /// A-14, step 1, and the counter test of A-7.
    pub fn may_mount(&self, s: &AdmitState, d: &Dir) -> bool {
        if d.id == 0 && s.retired {
            return false;
        }
        let id = usize::from(d.id);
        let own_lease = s.lease.holder == Some(d.id);
        let last = match s.records[id] {
            Some(record) => {
                let fresh = d.confirmed.is_none() && d.pending == 0;
                d.knows(record.body) || (self.knobs.nonceless_admitted && fresh)
            }
            // The bucket was edited.
            None => !own_lease,
        };
        let admitted = match self.rule {
            Admission::LastMounted => last,
            Admission::LeaseWriter if own_lease => has(d.ran, s.lease.writer),
            Admission::LeaseWriter | Admission::BehindWithoutWork => last || d.rows.is_empty(),
        };
        admitted && self.counter_reaches(s, d)
    }

    fn counter_reaches(&self, s: &AdmitState, d: &Dir) -> bool {
        let mut counter = d.next[0];
        if self.knobs.counter_from_log {
            let mine = |r: &&Row| r.id == d.id && r.class == Class::Lone;
            let logged = s.log.iter().filter(mine).map(|r| r.pos + 1).max();
            counter = counter.max(logged.unwrap_or(1));
        }
        self.knobs.no_counter_test || s.lease.holder != Some(d.id) || counter > s.lease.through
    }

    fn send(&self, s: &mut AdmitState, put: Put) -> Option<()> {
        (s.puts.len() < self.max_puts).then_some(())?;
        s.puts.push(put);
        s.puts.sort_unstable();
        Some(())
    }

    /// Drops the PUTs that can change nothing any more: their version is gone
    /// for good, and nobody waits for the reply. This only saves states.
    fn forget_dead_puts(&self, s: &mut AdmitState) {
        let k = &self.knobs;
        if k.record_without_cas || k.marker_without_cas || k.marker_deleted {
            return;
        }
        let AdmitState {
            puts,
            procs,
            records,
            markers,
            ..
        } = s;
        puts.retain(|put| {
            let id = usize::from(put.id);
            let ver = if put.kind.is_record() {
                records[id].map_or(0, |o| o.ver)
            } else {
                markers[id].map_or(0, |o| o.ver)
            };
            let mut waiting = procs.iter().flatten();
            ver <= put.if_match || waiting.any(|p| p.att == put.by && awaits(p, put.kind))
        });
    }

    /// The PUT reaches the bucket; whether its condition held.
    fn land(&self, s: &mut AdmitState, put: &Put) -> bool {
        let id = usize::from(put.id);
        if put.kind.is_record() {
            let ver = s.records[id].map_or(0, |o| o.ver);
            if ver != put.if_match && !self.knobs.record_without_cas {
                return false;
            }
            s.records[id] = Some(Object {
                ver: ver + 1,
                body: put.nonce,
            });
            return true;
        }
        let ver = s.markers[id].map_or(0, |o| o.ver);
        if ver != put.if_match && !self.knobs.marker_without_cas {
            return false;
        }
        let active = matches!(put.kind, Kind::Active | Kind::Ack);
        s.marker_writes += 1;
        s.markers[id] = (active || !self.knobs.marker_deleted).then_some(Object {
            ver: s.marker_writes,
            body: Marker {
                active,
                inc: put.by,
            },
        });
        true
    }

    /// The sender learns that its PUT won, or it reads the object after a lost
    /// or refused one.
    fn answered(&self, s: &mut AdmitState, i: usize, kind: Kind, won: bool) {
        let Some(mut p) = s.procs[i] else { return };
        let id = usize::from(s.dirs[i].id);
        let (record, marker) = (s.records[id], s.markers[id]);
        let won = won || (kind != Kind::Mount && reads_own(s, i, &p, kind));
        match kind {
            // A mount that lost judges again.
            Kind::Mount if !won => {
                s.procs[i] = None;
                return;
            }
            Kind::Mount | Kind::Extend => p.record = Some(record.map_or(0, |o| o.ver)),
            Kind::Active | Kind::Ack | Kind::Clean | Kind::CleanOld => {
                p.marker = Some(marker.map_or(0, |o| o.ver));
            }
        }
        match kind {
            Kind::Mount | Kind::Extend if won => {
                if kind == Kind::Mount {
                    p.step = Step::Confirmed;
                }
                s.dirs[i].confirmed = Some(p.nonce);
                s.dirs[i].pending = 0;
            }
            Kind::Mount | Kind::Extend => {
                p.replaced = record.is_none_or(|o| !s.dirs[i].knows(o.body))
            }
            Kind::Active | Kind::Ack | Kind::Clean | Kind::CleanOld if !won => {
                p.replaced = marker.is_some_and(|o| o.body.inc > p.att);
                p.step = match kind {
                    Kind::Active => Step::Confirmed,
                    Kind::CleanOld => Step::Released,
                    Kind::Mount | Kind::Extend | Kind::Ack | Kind::Clean => p.step,
                };
            }
            Kind::Active => p.step = Step::Open,
            Kind::CleanOld => p.step = Step::CleanedOld,
            Kind::Ack | Kind::Clean => {}
        }
        s.procs[i] = (!p.replaced || self.knobs.superseded_goes_on).then_some(p);
    }

    fn step(&self, s: &mut AdmitState, a: Action) -> Option<()> {
        let k = &self.knobs;
        match a {
            Action::Judge(i) => {
                let i = usize::from(i);
                let d = s.dirs.get(i)?;
                (s.procs[i].is_none() && s.attempts < self.max_attempts).then_some(())?;
                self.may_mount(s, d).then_some(())?;
                let ver = s.records[usize::from(d.id)].map_or(0, |o| o.ver);
                s.attempts += 1;
                let att = s.attempts;
                s.procs[i] = Some(Proc {
                    att,
                    nonce: 0,
                    step: Step::Judged(ver),
                    record: None,
                    marker: None,
                    tenure: None,
                    replaced: false,
                });
            }
            Action::Note(i) => {
                let i = usize::from(i);
                let p = s.procs[i].as_mut()?;
                let Step::Judged(ver) = p.step else {
                    return None;
                };
                let d = &mut s.dirs[i];
                if self.rule == Admission::LeaseWriter {
                    d.ran |= 1 << p.att;
                }
                if k.nonce_reused && d.pending != 0 {
                    p.nonce = d.pending.trailing_zeros() as u8;
                } else {
                    s.nonces += 1;
                    p.nonce = s.nonces;
                }
                if k.one_pending {
                    d.pending = 0;
                }
                if !k.nonce_synced_late {
                    d.pending |= 1 << p.nonce;
                }
                if k.confirmed_dropped_early {
                    d.confirmed = None;
                }
                p.step = Step::Noted(ver);
            }
            Action::Send(i) => {
                let i = usize::from(i);
                let mut p = s.procs[i]?;
                let Step::Noted(ver) = p.step else {
                    return None;
                };
                p.step = Step::Sent;
                s.procs[i] = Some(p);
                let id = s.dirs[i].id;
                self.send(
                    s,
                    Put {
                        id,
                        kind: Kind::Mount,
                        if_match: ver,
                        nonce: p.nonce,
                        by: p.att,
                    },
                )?;
            }
            Action::Land(put, reply) => {
                let at = s.puts.iter().position(|p| *p == put)?;
                s.puts.remove(at);
                let landed = self.land(s, &put);
                let i = s
                    .procs
                    .iter()
                    .position(|p| p.is_some_and(|p| p.att == put.by && awaits(&p, put.kind)));
                match (i, reply) {
                    (Some(i), Reply::Ok) => self.answered(s, i, put.kind, landed),
                    (Some(i), Reply::Refused) if landed => self.answered(s, i, put.kind, false),
                    (Some(_), Reply::Refused) => return None,
                    (None, Reply::Ok | Reply::Refused) => return None,
                    (_, Reply::None) => {}
                }
            }
            Action::ReadBack(i) => {
                let i = usize::from(i);
                let p = s.procs[i]?;
                let kind = [Kind::Mount, Kind::Extend, Kind::Active, Kind::Ack]
                    .into_iter()
                    .chain([Kind::CleanOld])
                    .find(|kind| awaits(&p, *kind))?;
                let own = reads_own(s, i, &p, kind);
                self.answered(s, i, kind, own);
            }
            Action::Activate(i) => {
                let i = usize::from(i);
                let mut p = s.procs[i].filter(|p| p.step == Step::Confirmed)?;
                let id = s.dirs[i].id;
                let marker = s.markers[usize::from(id)];
                if marker.is_some_and(|o| o.body.inc > p.att) && !k.superseded_goes_on {
                    s.procs[i] = None;
                    return Some(());
                }
                let read = marker.map_or(0, |o| o.ver);
                p.step = Step::Marking;
                let put = Put {
                    id,
                    kind: Kind::Active,
                    if_match: p.marker.take().unwrap_or(read),
                    nonce: 0,
                    by: p.att,
                };
                s.procs[i] = Some(p);
                self.send(s, put)?;
            }
            Action::OpenEarly(i) => {
                let p = s.procs[usize::from(i)].as_mut()?;
                let early = match p.step {
                    Step::Noted(_) => k.core_before_record,
                    Step::Confirmed => k.core_before_marker,
                    _ => false,
                };
                early.then_some(())?;
                p.step = Step::Open;
            }
            Action::Claim(i) => {
                let i = usize::from(i);
                let p = s.procs[i].filter(|p| p.step == Step::Open && p.tenure.is_none())?;
                let d = &s.dirs[i];
                let own = s.lease.holder == Some(d.id);
                (!self.other_root && (own || s.lease.holder.is_none())).then_some(())?;
                let ran = has(d.ran, s.lease.writer);
                (!own || self.rule != Admission::LeaseWriter || ran).then_some(())?;
                self.counter_reaches(s, d).then_some(())?;
                // Bound: about one claim per process.
                (s.lease.epoch < s.attempts + s.abandons).then_some(())?;
                let tip = d.next[0] - 1;
                s.lease = Lease {
                    holder: Some(d.id),
                    epoch: s.lease.epoch + 1,
                    through: if own { s.lease.through.max(tip) } else { tip },
                    writer: p.att,
                };
                // The gate logs the loss an abandon named.
                s.loss_logged |= s.abandons > 0;
                s.procs[i].as_mut()?.tenure = Some(s.lease.epoch);
            }
            Action::Answer(i, class) => {
                let i = usize::from(i);
                (s.answered.len() < self.max_answers).then_some(())?;
                let p = s.procs[i].filter(|p| p.step == Step::Open)?;
                match class {
                    Class::Lone => holds(s, &p).then_some(())?,
                    // The first directory's node has one, by its id.
                    Class::Sticky => (self.sticky && s.dirs[i].id == 0).then_some(())?,
                }
                let r = s.answered.len() as u8;
                let d = &mut s.dirs[i];
                let next = &mut d.next[class as usize];
                let row = Row {
                    id: d.id,
                    class,
                    pos: *next,
                    r,
                };
                *next += 1;
                d.rows.push(row);
                s.answered.push(row);
            }
            Action::Renew(i) => {
                let i = usize::from(i);
                let p = s.procs[i]?;
                holds(s, &p).then_some(())?;
                let tip = s.dirs[i].next[0] - 1;
                (tip > s.lease.through).then_some(())?;
                s.lease.through = tip;
            }
            Action::Ship(i) => {
                let i = usize::from(i);
                let p = s.procs[i].filter(|p| p.step == Step::Open)?;
                // An abandoned node exports what it answered (A-8).
                let exports = s.abandons > 0 && s.dirs[i].id == 0;
                let lone = holds(s, &p) || exports;
                let d = &mut s.dirs[i];
                let at = d
                    .rows
                    .iter()
                    .position(|row| row.class == Class::Sticky || lone)?;
                let row = d.rows.remove(at);
                if !s.log.contains(&row) {
                    s.log.push(row);
                    s.log.sort_unstable();
                }
            }
            Action::Release(i) => {
                let i = usize::from(i);
                let p = s.procs[i]?;
                holds(s, &p).then_some(())?;
                let lone = |r: &Row| r.class == Class::Lone;
                (!s.dirs[i].rows.iter().any(lone)).then_some(())?;
                s.lease.holder = None;
                s.procs[i].as_mut()?.tenure = None;
            }
            Action::Extend(i) => {
                let i = usize::from(i);
                (s.extensions < self.max_extensions).then_some(())?;
                let mut p = s.procs[i].filter(|p| p.step == Step::Open)?;
                let if_match = p.record.take()?;
                s.extensions += 1;
                s.nonces += 1;
                p.nonce = s.nonces;
                s.procs[i] = Some(p);
                let d = &mut s.dirs[i];
                d.pending |= 1 << p.nonce;
                let put = Put {
                    id: d.id,
                    kind: Kind::Extend,
                    if_match,
                    nonce: p.nonce,
                    by: p.att,
                };
                self.send(s, put)?;
            }
            Action::Ack(i) => {
                let i = usize::from(i);
                (s.acks < self.max_acks).then_some(())?;
                let mut p = s.procs[i].filter(|p| p.step == Step::Open)?;
                let if_match = p.marker.take()?;
                s.procs[i] = Some(p);
                s.acks += 1;
                let put = Put {
                    id: s.dirs[i].id,
                    kind: Kind::Ack,
                    if_match,
                    nonce: 0,
                    by: p.att,
                };
                self.send(s, put)?;
            }
            Action::Clean(i) => {
                let i = usize::from(i);
                let p = s.procs[i].filter(|p| p.step == Step::Open)?;
                let d = &s.dirs[i];
                (d.rows.is_empty() || k.clean_with_rows).then_some(())?;
                (s.lease.holder != Some(d.id) || k.clean_before_release).then_some(())?;
                let put = Put {
                    id: d.id,
                    kind: Kind::Clean,
                    if_match: p.marker?,
                    nonce: 0,
                    by: p.att,
                };
                s.procs[i] = None;
                self.send(s, put)?;
            }
            Action::Crash(i) => {
                s.procs[usize::from(i)].take()?;
            }
            Action::Copy(i) => {
                let i = usize::from(i);
                (s.dirs.len() <= self.max_copies).then_some(())?;
                (s.procs[i].is_none() || k.hot_copy).then_some(())?;
                let d = s.dirs[i].clone();
                s.dirs.push(d);
                s.procs.push(None);
            }
            Action::Abandon => {
                let gone = !runs(s, 0);
                (self.operator && s.lease.holder == Some(0) && s.abandons == 0 && gone)
                    .then_some(())?;
                s.abandons = 1;
                s.lease.holder = None;
                s.lease.epoch += 1;
                s.given_up |= not_logged(s, 0);
            }
            Action::NewDir => {
                (s.abandons > 0 && !s.dirs.iter().any(|d| d.id == 1)).then_some(())?;
                s.dirs.push(Dir::new(1));
                s.procs.push(None);
            }
            Action::Retire => {
                (s.loss_logged && !s.retired && !runs(s, 0)).then_some(())?;
                s.retired = true;
                s.given_up |= not_logged(s, 0);
            }
            Action::Reenroll(i) => {
                let i = usize::from(i);
                let d = &s.dirs[i];
                (self.reenroll && d.id == 0 && d.rows.is_empty()).then_some(())?;
                let p = s.procs[i].as_mut();
                let p = p.filter(|p| p.step == Step::Confirmed)?;
                p.step = Step::Released;
                if s.lease.holder == Some(0) && !k.reenroll_keeps_lease {
                    s.lease.holder = None;
                }
            }
            Action::CleanOld(i) => {
                let i = usize::from(i);
                let mut p = s.procs[i].filter(|p| p.step == Step::Released)?;
                let read = s.markers[0].map_or(0, |o| o.ver);
                p.step = Step::CleaningOld;
                let put = Put {
                    id: 0,
                    kind: Kind::CleanOld,
                    if_match: p.marker.take().unwrap_or(read),
                    nonce: 0,
                    by: p.att,
                };
                s.procs[i] = Some(p);
                self.send(s, put)?;
            }
            Action::Move(i) => {
                let i = usize::from(i);
                let p = s.procs[i].take()?;
                let early = k.reenroll_leaves_marker && p.step == Step::Released;
                (p.step == Step::CleanedOld || early).then_some(())?;
                // It mounts under the new id like any other.
                s.dirs[i] = Dir::new(1);
            }
        }
        Some(())
    }
}

/// The object holds what process `i` wrote with this PUT.
fn reads_own(s: &AdmitState, i: usize, p: &Proc, kind: Kind) -> bool {
    let id = usize::from(s.dirs[i].id);
    if kind.is_record() {
        return s.records[id].is_some_and(|o| o.body == p.nonce);
    }
    let body = Marker {
        active: !matches!(kind, Kind::Clean | Kind::CleanOld),
        inc: p.att,
    };
    s.markers[id].is_some_and(|o| o.body == body)
}

/// The process waits for the reply to such a PUT.
fn awaits(p: &Proc, kind: Kind) -> bool {
    match kind {
        Kind::Mount => p.step == Step::Sent,
        Kind::Extend => p.step == Step::Open && p.record.is_none(),
        Kind::Active => p.step == Step::Marking,
        Kind::Ack => p.step == Step::Open && p.marker.is_none(),
        Kind::Clean => false,
        Kind::CleanOld => p.step == Step::CleaningOld,
    }
}

impl Kind {
    fn is_record(self) -> bool {
        matches!(self, Kind::Mount | Kind::Extend)
    }
}

fn holds(s: &AdmitState, p: &Proc) -> bool {
    p.step == Step::Open && s.lease.holder.is_some() && p.tenure == Some(s.lease.epoch)
}

fn runs(s: &AdmitState, id: u8) -> bool {
    s.dirs
        .iter()
        .zip(&s.procs)
        .any(|(d, p)| d.id == id && p.is_some())
}

/// The answered rows of `id` that the log does not have.
fn not_logged(s: &AdmitState, id: u8) -> Set {
    let rows = s.answered.iter();
    rows.filter(|r| r.id == id && !s.log.contains(r))
        .fold(0, |set, r| set | 1 << r.r)
}

impl Model for AdmitModel {
    type State = AdmitState;
    type Action = Action;

    fn init_states(&self) -> Vec<AdmitState> {
        vec![AdmitState {
            records: [None; 2],
            markers: [None; 2],
            marker_writes: 0,
            last_run: [0; 2],
            puts: Vec::new(),
            dirs: vec![Dir::new(0)],
            procs: vec![None],
            lease: Lease::default(),
            log: Vec::new(),
            attempts: 0,
            nonces: 0,
            answered: Vec::new(),
            extensions: 0,
            acks: 0,
            abandons: 0,
            loss_logged: false,
            retired: false,
            given_up: 0,
            copy_ran: false,
        }]
    }

    fn actions(&self, s: &AdmitState, out: &mut Vec<Action>) {
        for i in 0..s.dirs.len() as u8 {
            out.extend([
                Action::Judge(i),
                Action::Note(i),
                Action::Send(i),
                Action::ReadBack(i),
                Action::Activate(i),
                Action::OpenEarly(i),
                Action::Claim(i),
                Action::Answer(i, Class::Lone),
                Action::Answer(i, Class::Sticky),
                Action::Renew(i),
                Action::Ship(i),
                Action::Release(i),
                Action::Extend(i),
                Action::Ack(i),
                Action::Clean(i),
                Action::Crash(i),
                Action::Copy(i),
                Action::Reenroll(i),
                Action::CleanOld(i),
                Action::Move(i),
            ]);
        }
        for put in &s.puts {
            for reply in [Reply::Ok, Reply::None, Reply::Refused] {
                out.push(Action::Land(*put, reply));
            }
        }
        out.extend([Action::Abandon, Action::NewDir, Action::Retire]);
    }

    fn next_state(&self, s: &AdmitState, a: Action) -> Option<AdmitState> {
        let mut next = s.clone();
        self.step(&mut next, a)?;
        self.forget_dead_puts(&mut next);
        let runs =
            |(d, p): (&Dir, &Option<Proc>)| d.id == 0 && p.is_some_and(|p| p.step == Step::Open);
        next.copy_ran |= next.dirs.iter().zip(&next.procs).skip(1).any(runs);
        for (d, p) in next.dirs.iter().zip(&next.procs) {
            if let Some(p) = p.filter(|p| p.step == Step::Open) {
                let last = &mut next.last_run[usize::from(d.id)];
                *last = p.att.max(*last);
            }
        }
        Some(next)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            // Whatever crashed, one directory of the node can still mount. With
            // no copy around that is the true one.
            Property::always("node_is_not_shut_out", |m: &Self, s: &AdmitState| {
                let mut old = s.dirs.iter().zip(&s.procs).filter(|(d, _)| d.id == 0);
                let moved = s.dirs.iter().any(|d| d.id == 1) && s.abandons == 0;
                s.retired || moved || old.any(|(d, p)| p.is_some() || m.may_mount(s, d))
            }),
            Property::always("moved_node_is_not_shut_out", |m: &Self, s: &AdmitState| {
                let mut new = s.dirs.iter().zip(&s.procs).filter(|(d, _)| d.id == 1);
                new.all(|(d, p)| p.is_some() || m.may_mount(s, d))
            }),
            // An answered row is in the log, or in a directory that is let in.
            Property::always("answered_row_has_a_home", |m: &Self, s: &AdmitState| {
                s.answered.iter().all(|r| {
                    let mut dirs = s.dirs.iter().zip(&s.procs);
                    has(s.given_up, r.r)
                        || s.log.contains(r)
                        || dirs
                            .any(|(d, p)| d.rows.contains(r) && (p.is_some() || m.may_mount(s, d)))
                })
            }),
            Property::always("position_names_one_row", |_, s: &AdmitState| {
                let at = |r: &Row| (r.id, r.class, r.pos);
                let mut all: Vec<_> = s.answered.iter().map(at).collect();
                all.sort_unstable();
                all.windows(2).all(|w| w[0] != w[1])
            }),
            Property::always("one_directory_runs", |_, s: &AdmitState| {
                [0, 1].iter().all(|id| {
                    let dirs = s.dirs.iter().zip(&s.procs).filter(|(d, _)| d.id == *id);
                    let open = dirs.filter(|(_, p)| p.is_some_and(|p| p.step == Step::Open));
                    open.count() <= 1
                })
            }),
            // Garbage collection waits for `active` markers only (A-13).
            Property::always("active_while_it_matters", |_, s: &AdmitState| {
                [0u8, 1].iter().all(|id| {
                    let active = s.markers[usize::from(*id)].is_some_and(|o| o.body.active);
                    let mut dirs = s.dirs.iter().zip(&s.procs).filter(|(d, _)| d.id == *id);
                    let open = dirs.any(|(_, p)| p.is_some_and(|p| p.step == Step::Open));
                    active
                        || (!open
                            && s.lease.holder != Some(*id)
                            && not_logged(s, *id) & !s.given_up == 0)
                })
            }),
            // Else a late PUT makes garbage collection wait for a process that
            // is long gone.
            Property::always("marker_never_goes_back", |_, s: &AdmitState| {
                let mut last = s.markers.iter().zip(&s.last_run);
                last.all(|(o, run)| o.is_none_or(|o| o.body.inc >= *run))
            }),
            // Else garbage collection waits for a node id nobody has.
            Property::always("moved_node_leaves_no_marker", |_, s: &AdmitState| {
                let moved = s.dirs.iter().all(|d| d.id == 1);
                !moved || s.markers[0].is_none_or(|o| !o.body.active)
            }),
            Property::always("replaced_process_stops", |_, s: &AdmitState| {
                !s.procs.iter().flatten().any(|p| p.replaced)
            }),
            // The counter test: a tenure never opens behind the mark.
            Property::always("no_claim_behind_the_mark", |_, s: &AdmitState| {
                let mut procs = s.dirs.iter().zip(&s.procs);
                procs.all(|(d, p)| !p.is_some_and(|p| holds(s, &p)) || d.next[0] > s.lease.through)
            }),
            Property::sometimes("original_exports", |_, s: &AdmitState| {
                s.log.iter().any(|r| has(s.given_up, r.r))
            }),
            Property::sometimes("mounts_again_and_ships", |_, s: &AdmitState| {
                s.attempts >= 2 && !s.log.is_empty() && s.procs[0].is_some()
            }),
            Property::sometimes("copy_runs", |_, s: &AdmitState| s.copy_ran),
            Property::sometimes("original_refused", |m: &Self, s: &AdmitState| {
                s.copy_ran && !s.retired && s.procs[0].is_none() && !m.may_mount(s, &s.dirs[0])
            }),
            Property::sometimes("new_directory_answers", |_, s: &AdmitState| {
                s.abandons > 0 && s.answered.iter().any(|r| r.id == 1)
            }),
            Property::sometimes("original_refused_as_retired", |_, s: &AdmitState| {
                s.retired && !s.dirs[0].rows.is_empty()
            }),
            Property::sometimes("node_moved", |_, s: &AdmitState| {
                s.abandons == 0 && s.dirs[0].id == 1
            }),
        ]
    }
}
