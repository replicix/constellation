//! ADR-86: a seeded random model test of the lock doubt hold and rotation at
//! the lock-module level. Node 2 (a real core and lock table, with the lock
//! lane) holds grants on files 7 and 8 minted by the owner: node 1 (the
//! root: a real core and lock table), or node 3 after a takeover (a real
//! core that installed a non-final mirror of node 1's table, taken some
//! steps earlier). Between them a message queue drops, duplicates and
//! reorders the lock traffic (renewals and their answers, the lane's
//! renewals, requests and grants, recalls, releases); a renewal can also fail
//! at the transport. Forwarded writes are never delivered, so they end in
//! doubt and their grants are rotated. Random steps: tagged writes by lock
//! owners 5 and 6 (sometimes given up at once, as an interrupt does), local
//! locks and unlocks (co-holders on other ranges), node 2 asking for a grant
//! (shared or exclusive: upgrades), node 4 asking for one (a real recall),
//! recalls by the owner, releases with their flush, time (rarely past the
//! late-renewal aging), the lane, a takeover, and in-process restarts of
//! node 2's core. After every step:
//!
//! - I1: no write leaves node 2 (its first send) under an id of a grant it
//!   holds (any id of its lineage) that the owner does not have live (a
//!   late refusal: a spurious `EIO`, or a flush's writes diverted to a
//!   conflict copy), except ids the owner lost in a takeover (a non-final
//!   mirror misses them; refused as before ADR-86);
//! - I2: the inodes registered for an op never shrink while it is registered;
//! - I4: for an op that ended in doubt, while a copy of it as it left
//!   would still pass the owner's token check (`check_tag`: the id live
//!   and the window open), (a) no other write leaves (its first send)
//!   tagged with an id of that lineage, and (b) no new range is granted
//!   locally on any inode
//!   registered for it, and (c) the owner grants another node (4) no lock
//!   on such an inode (except under an id a renewal kept live after a
//!   transit longer than the attempts: ADR-49's accepted residual, counted);
//! - I3: once the queue stops dropping messages and no new op comes, every
//!   held write leaves, every rotation and confirmation ends, every release
//!   ends, no recalled idle grant stays held and no gate is left, within a
//!   bound.
//!
//! Seeds: `LOCKSPAN_MODEL_SEEDS` (default 20), first `LOCKSPAN_MODEL_START`,
//! `LOCKSPAN_MODEL_STEPS` (default 600). `LOCKSPAN_MODEL_I4_ONLY=1` checks I4
//! alone (the run that shows it failing without ADR-86).

use super::lockspan::fire_all;
use super::*;
use crate::lane::{LaneAction, LaneEvent, LaneFacts, LockLaneView, RenewLane};
use constellation_meta::locks::{
    Grant, GrantId, HeldGrant, LocalLock, LocalOutcome, LockMode, LockTag,
};
use std::collections::{BTreeMap, BTreeSet};

/// The owner's lease lasts the whole run (the model has no bucket to renew
/// it in; a takeover is modelled on its own).
fn hold_long(h: &mut Harness) {
    let (mut lease, tag) = h.core.lease.held.clone().expect("held");
    let far = 1_000_000_000;
    lease.expires_unix_ms += far;
    lease.holder_expires_ms += far;
    lease.holder_wait_ms += far;
    h.core.lease.adopt(h.clk(), lease, tag, None);
}

/// `LOCKSPAN_MODEL_DOUBT_HOLD_MS`: the timed doubt hold made this short (a
/// settle that outruns the timed hold, as ADR-77 holds and C7b claims can:
/// the case ADR-86's level hold covers). Unset: the core's own bound.
fn short_hold(r: &Harness) {
    if let Ok(v) = std::env::var("LOCKSPAN_MODEL_DOUBT_HOLD_MS") {
        if let Ok(ms) = v.parse::<i64>() {
            r.meta.locks().set_doubt_hold_ms(ms);
        }
    }
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n.max(1)
    }
    fn chance(&mut self, pct: u64) -> bool {
        self.below(100) < pct
    }
}

type Cell = std::sync::Arc<std::sync::Mutex<Now>>;

fn clocked(h: &Harness) -> Cell {
    let now = std::sync::Arc::new(std::sync::Mutex::new(h.clk()));
    let cell = now.clone();
    h.meta
        .locks()
        .set_clock(std::sync::Arc::new(move || *cell.lock().unwrap()));
    now
}

fn sync(cell: &Cell, h: &Harness) {
    *cell.lock().unwrap() = h.clk();
}

/// A message in transit and who it goes to.
#[derive(Clone)]
struct Msg {
    to: NodeId,
    from: NodeId,
    msg: PeerMsg,
    /// When it was sent (node 2's wait clock).
    at: i64,
}

/// The lane's facts: node 2 is no root; its renewals go to `owner`.
struct Facts {
    view: LockLaneView,
}

impl LaneFacts for Facts {
    fn view(&self) -> LockLaneView {
        self.view.clone()
    }
    fn delegations_any(&self) -> bool {
        false
    }
}

/// An op that ended in doubt: the ids its copies left under, and the
/// inodes registered for it.
struct Doubted {
    rid: Rid,
    ids: BTreeSet<GrantId>,
    /// Its copies as they left (each could still reach an executor).
    copies: Vec<LockTag>,
    inos: Vec<u64>,
}

struct World {
    rng: Rng,
    /// The owner (node 1, or node 3 after a takeover) and its id.
    holder: Harness,
    hcell: Cell,
    owner: NodeId,
    epoch: u64,
    r: Harness,
    cell: Cell,
    queue: Vec<Msg>,
    /// Dropping, duplicating and failing messages (off in the quiet phase).
    lossy: bool,
    /// Per registered rid, the largest set of inodes seen.
    registered: BTreeMap<Rid, Vec<u64>>,
    next_seq: u64,
    steps: u64,
    seed: u64,
    i4_only: bool,
    /// The last steps, for a failure's message (`LOCKSPAN_MODEL_TRACE`
    /// of them, default 150).
    trace: std::collections::VecDeque<String>,
    trace_len: usize,
    /// The engine's release flushes: the flush commit's rid, its file and
    /// grant; reported done (`LockFlushed`) once the commit has left.
    flushes: BTreeMap<Rid, (u64, GrantId)>,
    flushed: Vec<(u64, GrantId)>,
    /// The ids each own write left under (all attempts).
    left: BTreeMap<Rid, BTreeSet<GrantId>>,
    copies: BTreeMap<Rid, Vec<LockTag>>,
    doubted: Vec<Doubted>,
    /// A mirror of node 1's table (taken now and then) for a takeover, and
    /// the ids node 2 knew of when it happened (I1 exempts them).
    mirror: Vec<Grant>,
    lost_in_takeover: BTreeSet<GrantId>,
    lane: RenewLane,
    lane_reqs: BTreeSet<u64>,
    /// Writes whose caller still waits (not given up), by owner: the
    /// owner's unlock waits for them, as the engine's does (its writes are
    /// flushed first).
    waiting: BTreeMap<Rid, u64>,
    /// Node 4's lock requests (their inodes), for I4 (c).
    node4_reqs: BTreeMap<OpId, u64>,
    /// Grant ids the owner answered node 2 with that reached it within
    /// their window (a lock reply or push): I1 exempts a replaced id only
    /// when the replacing grant's answer never came in time
    /// (Q-UPGRADE-DROP: one that came is installed, even superseded; a lost
    /// or too late one is renewed through by the engine's re-send, which the
    /// model does not run).
    granted_seen: BTreeSet<GrantId>,
    /// Node 2's lock requests, by req: when each was sent (honour clock).
    req_sent: BTreeMap<OpId, (HonourMs, u64)>,
    /// Ids the owner rotated (answered a rotation request with another).
    rotated_at_owner: BTreeSet<GrantId>,
    /// Ids a renewal kept live at the owner after a transit longer than the
    /// attempts (ADR-49's accepted transit residual: I4 does not hold for
    /// a doubted op's copies under them).
    revived: BTreeSet<GrantId>,
    /// Faults exercised (reported).
    faults: BTreeMap<&'static str, u64>,
}

impl World {
    fn new(seed: u64) -> World {
        let (mut holder, mut r) = pair();
        hold_long(&mut holder);
        holder
            .core
            .locks_start(holder.clk(), &holder.meta, &mut Vec::new());
        r.core.locks_start(r.clk(), &r.meta, &mut Vec::new());
        let hcell = clocked(&holder);
        let cell = clocked(&r);
        // Grants of the core's own span (a token's window is its grant's:
        // a release waits for a doubted op's window, as it does live).
        let ttl = holder.core.lock_ttl_ms();
        let until = holder
            .clk()
            .wait
            .plus(u64::try_from(ttl).expect("a positive ttl"));
        for ino in [7u64, 8] {
            let id = holder
                .meta
                .locks()
                .grant(1, 2, ino, LockMode::Exclusive, until, 0);
            r.meta.locks().install_held(
                ino,
                HeldGrant {
                    id,
                    mode: LockMode::Exclusive,
                    until: HonourMs(r.now.0 + ttl),
                    renew_at: HonourMs(r.now.0 + ttl / 2),
                    owner: 1,
                    recalled: false,
                    position: constellation_meta::Position::ZERO,
                    renewing: None,
                    releasing: false,
                    first_use: false,
                    idle_since: None,
                    installed: HonourMs(r.now.0),
                    lapsing: None,
                    written: false,
                    route: Some(1),
                },
            );
        }
        let lane = RenewLane::new(i64::MAX / 4);
        short_hold(&r);
        World {
            rng: Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1),
            holder,
            hcell,
            owner: 1,
            epoch: 1,
            r,
            cell,
            queue: Vec::new(),
            lossy: true,
            registered: BTreeMap::new(),
            next_seq: 1,
            steps: 0,
            seed,
            i4_only: std::env::var("LOCKSPAN_MODEL_I4_ONLY").is_ok_and(|v| v == "1"),
            trace: std::collections::VecDeque::new(),
            trace_len: usize::try_from(env_u64("LOCKSPAN_MODEL_TRACE", 150)).unwrap_or(150),
            flushes: BTreeMap::new(),
            flushed: Vec::new(),
            left: BTreeMap::new(),
            copies: BTreeMap::new(),
            doubted: Vec::new(),
            mirror: Vec::new(),
            lost_in_takeover: BTreeSet::new(),
            lane,
            lane_reqs: BTreeSet::new(),
            waiting: BTreeMap::new(),
            node4_reqs: BTreeMap::new(),
            granted_seen: BTreeSet::new(),
            req_sent: BTreeMap::new(),
            rotated_at_owner: BTreeSet::new(),
            revived: BTreeSet::new(),
            faults: BTreeMap::new(),
        }
    }

    fn fault(&mut self, what: &'static str) {
        *self.faults.entry(what).or_insert(0) += 1;
    }

    /// Whether `id` is live at the owner: a record, not past its window.
    fn live(&self, id: GrantId) -> bool {
        self.holder
            .meta
            .locks()
            .get(id)
            .is_some_and(|g| g.until > self.holder.clk().wait)
    }

    /// Node 2's actions: its sends join the queue (forwarded writes are
    /// checked, I1 and I4, and never delivered: they end in doubt); an
    /// in-doubt answer records the op (I4).
    fn take_r(&mut self, out: Vec<Action>) {
        let flushes: Vec<(u64, GrantId)> = out
            .iter()
            .filter_map(|a| match a {
                Action::LockFlush { ino, grant } => Some((*ino, *grant)),
                _ => None,
            })
            .collect();
        // (In the order the core produced them: an op that ended in doubt
        // is recorded before a write the same step lets go after it, a gated
        // one behind it, and after one it sent before.)
        let mut failed = Vec::new();
        for (_, m) in sends(&out) {
            if let PeerMsg::LockRequest { req, sent, ino, .. } = m {
                self.req_sent.insert(*req, (*sent, *ino));
            }
        }
        for a in &out {
            // A flush answered without leaving (refused here) is done too.
            if let Action::Reply { rid, .. } = a {
                if let Some(f) = self.flushes.remove(rid) {
                    self.flushed.push(f);
                }
            }
            if let Action::Reply {
                rid,
                reply: ClientReply::InDoubt,
                ..
            } = a
            {
                let ids = self.left.remove(rid).unwrap_or_default();
                let copies = self.copies.remove(rid).unwrap_or_default();
                let inos = self.registered.get(rid).cloned().unwrap_or_default();
                self.note(format!("in doubt {rid:?} ids {ids:?} inos {inos:?}"));
                if !ids.is_empty() {
                    let d = Doubted {
                        rid: *rid,
                        ids,
                        copies,
                        inos,
                    };
                    if self.can_land(&d).is_some() {
                        self.fault("doubt_landable");
                    }
                    self.doubted.push(d);
                }
            }
            let Action::Send { to, msg: m } = a else {
                continue;
            };
            let to = *to;
            {
                if let PeerMsg::MutateRequest {
                    rid, tag, settle, ..
                } = m
                {
                    if !*settle {
                        self.check_left(*rid, tag);
                        self.left
                            .entry(*rid)
                            .or_default()
                            .extend(tag.0.iter().map(|t| t.grant));
                        self.copies.entry(*rid).or_default().push(tag.clone());
                    }
                    if !*settle {
                        self.note(format!("leaves {rid:?} tag {tag:?}"));
                    }
                    if let Some(f) = self.flushes.remove(rid) {
                        self.flushed.push(f);
                    }
                    continue;
                }
                if to != self.owner {
                    // A node gone (the root after a takeover): a request fails
                    // at the transport.
                    if let PeerMsg::LockRenew { req, .. } | PeerMsg::LockRequest { req, .. } = m {
                        failed.push((*req, to));
                    }
                    continue;
                }
                if self.lossy {
                    if let PeerMsg::LockRenew { req, .. } = m {
                        if self.rng.chance(5) {
                            // The connection broke under the renewal.
                            self.fault("renew_failed");
                            failed.push((*req, to));
                            continue;
                        }
                    }
                }
                self.note(format!("send to {to} {m:?}"));
                self.queue.push(Msg {
                    at: self.r.clk().wait.0,
                    to,
                    from: 2,
                    msg: m.clone(),
                });
            }
        }
        for (ino, grant) in flushes {
            self.flush(ino, grant);
        }
        for (req, to) in failed {
            self.note(format!("failed {req:?} to {to}"));
            sync(&self.cell, &self.r);
            let out = self.r.step(Event::PeerFailed {
                req,
                to,
                outage: true,
            });
            self.take_r(out);
        }
        // The bucket: a lease read names the owner, live.
        let gets: Vec<OpId> = s3_ops(&out)
            .into_iter()
            .filter(|(_, req)| matches!(req, S3Op::LeaseGet))
            .map(|(op, _)| op)
            .collect();
        for op in gets {
            let body = lease_of(self.owner, self.epoch, self.r.now.0 + 1_000_000_000);
            sync(&self.cell, &self.r);
            let out = self.r.step(Event::S3 {
                op,
                result: S3Result::LeaseGet(Ok(Some((body, tag())))),
            });
            self.take_r(out);
        }
    }

    /// I4: a copy of the doubted op `d` would pass the owner's token check
    /// now (`LockTables::judge`, read without its side effects): every
    /// token judged exactly (its grant live and confirming it) or within
    /// its window (an ended id's too: the conservative side). Returns the
    /// grant a passing copy names.
    fn can_land(&self, d: &Doubted) -> Option<GrantId> {
        let now = self.holder.clk();
        let locks = self.holder.meta.locks();
        let passes = |t: &constellation_meta::locks::LockToken| {
            let exact = locks
                .get(t.grant)
                .is_some_and(|g| g.until > now.wait && g.confirms(t));
            exact
                || !locks.was_ended(t.grant)
                    && t.recv.is_some_and(|r| {
                        now.wall.0 < t.until_ms && now.honour.0 < r.saturating_add(t.remaining_ms)
                    })
        };
        d.copies
            .iter()
            .filter(|tag| !tag.0.iter().any(|t| self.revived.contains(&t.grant)))
            .find(|tag| tag.0.iter().all(passes))
            .and_then(|tag| tag.0.first().map(|t| t.grant))
    }

    /// I1 and I4 (a) for a write leaving now. I1 for its first send (a
    /// retry of a write that left is its own copy, I4's business), under an
    /// id of the lineage of a grant node 2 holds: one whose grant lapsed or
    /// left meanwhile (a write gated behind an older op on its file, longer
    /// than the window) is refused as before ADR-86 (plan 30 M14: a
    /// release's wait is not renewed), counted, not checked.
    fn check_left(&mut self, rid: Rid, tag: &LockTag) {
        let first = !self.left.contains_key(&rid);
        let now = self.r.clk().honour;
        let held: Vec<(u64, GrantId)> = self
            .r
            .meta
            .locks()
            .held_all()
            .into_iter()
            .filter(|(_, h)| h.until > now)
            .flat_map(|(ino, h)| {
                self.r
                    .meta
                    .locks()
                    .lineage(h.id)
                    .into_iter()
                    .map(move |id| (ino, id))
            })
            .collect();
        for t in &tag.0 {
            let ino = held
                .iter()
                .find(|(_, id)| *id == t.grant)
                .map(|(ino, _)| *ino);
            if first && ino.is_none() {
                self.fault("left_after_lapse");
            }
            // The owner replaced the record by a grant this node never
            // learned (a request's answer dropped as superseded by its
            // re-send, the re-send refused): a pre-existing gap of the
            // request path, not ADR-86's. Counted, reported, not checked.
            let replaced = ino.is_some_and(|ino| {
                !self.live(t.grant)
                    && self.holder.meta.locks().grants_snapshot().iter().any(|g| {
                        g.node == 2
                            && g.ino == ino
                            && g.id != t.grant
                            && !self.granted_seen.contains(&g.id)
                    })
                    && !self.rotated_at_owner.contains(&t.grant)
            });
            if first && replaced {
                self.fault("left_under_replaced_by_unlearned_grant");
                self.note(format!("I1 exempt: {rid:?} under {:?} replaced", t.grant));
            }
            if first
                && ino.is_some()
                && !replaced
                && !self.i4_only
                && !self.lost_in_takeover.contains(&t.grant)
            {
                assert!(
                    self.live(t.grant),
                    "seed {} step {}: I1: {rid:?} left under {:?}, not live at the owner {} \
                     (record {:?}, owner now {:?})\n{}",
                    self.seed,
                    self.steps,
                    t.grant,
                    self.owner,
                    self.holder.meta.locks().get(t.grant),
                    self.holder.clk().wait,
                    self.dump()
                );
            }
            // (I4 (a) for a write's first send: a retry of one that left
            // before the doubt is a copy of an op as concurrent as the doubted
            // one; the rotation waits for it, ADR-86's busy rule.)
            if !first {
                continue;
            }
            let lineage = self.r.meta.locks().lineage(t.grant);
            for d in &self.doubted {
                if d.rid == rid {
                    continue;
                }
                let Some(landing) = self.can_land(d) else {
                    continue;
                };
                for id in &d.ids {
                    if t.grant == *id || lineage.contains(id) {
                        panic!(
                            "seed {} step {}: I4(a): {rid:?} left under {:?} while {id:?}, \
                             the id {:?}'s copy left under, could still land (under \
                             {landing:?})\n{}",
                            self.seed,
                            self.steps,
                            t.grant,
                            d.rid,
                            self.dump()
                        );
                    }
                }
            }
        }
    }

    /// The engine's release flush: the file's commit under the grant being
    /// released (a fixed tag).
    fn flush(&mut self, ino: u64, grant: GrantId) {
        let tag = LockTag(vec![constellation_meta::locks::LockToken::window(
            grant,
            self.r
                .meta
                .locks()
                .held(ino)
                .map_or(self.r.now.0, |h| h.until.0),
        )]);
        let rid = self.r.rid(self.next_seq);
        self.next_seq += 1;
        self.note(format!("flush {rid:?} of {ino} under {grant:?}"));
        self.flushes.insert(rid, (ino, grant));
        sync(&self.cell, &self.r);
        self.r.meta.locks().tag_begin(&tag, self.r.clk());
        let out = self.r.step(Event::Submit {
            policy: Policy::Client,
            rid,
            op: MutateOp::Setattr {
                ino,
                mode: None,
                uid: None,
                gid: None,
                size: None,
                atime_ns: None,
                mtime_ns: Some(2),
            },
            tag: tag.clone(),
        });
        self.r.meta.locks().tag_end(&tag, false, self.r.clk());
        let deferred = self
            .r
            .core
            .lk
            .rotation_deferred
            .iter()
            .any(|d| d.rid == rid);
        let phase = self
            .r
            .core
            .clients
            .get(&rid)
            .map(|c| format!("{:?}", c.phase));
        self.note(format!("flush {rid:?} deferred {deferred} phase {phase:?}"));
        self.take_r(out);
    }

    /// Flushes whose commit left are reported done to the core.
    fn report_flushes(&mut self) {
        for (ino, grant) in std::mem::take(&mut self.flushed) {
            sync(&self.cell, &self.r);
            let out = self.r.step(Event::LockFlushed {
                ino,
                grant,
                ok: true,
            });
            self.take_r(out);
        }
    }

    fn take_holder(&mut self, out: Vec<Action>) {
        let from = self.owner;
        // I4 (c): the owner grants node 4 no lock on a doubted op's inode
        // while a copy of it can still land.
        for (to, m) in sends(&out) {
            let ino = match m {
                PeerMsg::LockReply {
                    req,
                    outcome: crate::event::LockOutcome::Granted { .. },
                } if to == 4 => self.node4_reqs.get(req).copied(),
                PeerMsg::LockGranted {
                    ino,
                    outcome: crate::event::LockOutcome::Granted { .. },
                    ..
                } if to == 4 => Some(*ino),
                _ => None,
            };
            let Some(ino) = ino else {
                continue;
            };
            self.fault("node4_granted");
            for d in &self.doubted {
                if !d.inos.contains(&ino) {
                    continue;
                }
                if let Some(id) = self.can_land(d) {
                    panic!(
                        "seed {} step {}: I4(c): node 4 granted {ino} while {:?}'s copy may \
                         still land under {id:?}\n{}",
                        self.seed,
                        self.steps,
                        d.rid,
                        self.dump()
                    );
                }
            }
        }
        for (to, m) in sends(&out) {
            if to == 2 {
                self.note(format!("send to 2 {m:?}"));
                self.queue.push(Msg {
                    at: self.r.clk().wait.0,
                    to: 2,
                    from,
                    msg: m.clone(),
                });
            }
        }
    }

    /// I2.
    fn check_registered(&mut self) {
        for rid in self.r.meta.locks().registered_ops() {
            let Some(now) = self.r.meta.locks().registered_inos(rid) else {
                continue;
            };
            let seen = self.registered.get(&rid).cloned().unwrap_or_default();
            for ino in &seen {
                assert!(
                    self.i4_only || now.contains(ino),
                    "seed {} step {}: I2: {rid:?}'s registered inodes shrank: {seen:?} -> {now:?}\n{}",
                    self.seed,
                    self.steps,
                    self.dump()
                );
            }
            self.registered.insert(rid, now);
        }
        // (Kept past the unregistration until the op's answer is seen.)
        let live: Vec<Rid> = self.r.meta.locks().registered_ops();
        let clients: Vec<Rid> = self.r.core.clients.keys().copied().collect();
        self.registered
            .retain(|rid, _| live.contains(rid) || clients.contains(rid));
    }

    fn note(&mut self, what: String) {
        if self.trace.len() >= self.trace_len {
            self.trace.pop_front();
        }
        let mut what = what;
        what.truncate(400);
        self.trace
            .push_back(format!("{} t={} {what}", self.steps, self.r.clk().honour.0));
    }

    fn dump(&self) -> String {
        let mut d: Vec<String> = self.trace.iter().cloned().collect();
        d.push(self.r.meta.locks().rotation_state_debug());
        d.push(format!(
            "owner {}: {:?}",
            self.owner,
            self.holder.meta.locks().grants_snapshot()
        ));
        d.join("\n")
    }

    fn deliver_one(&mut self) {
        if self.queue.is_empty() {
            return;
        }
        let i = self.rng.below(self.queue.len() as u64) as usize;
        let m = if self.lossy && self.rng.chance(15) {
            self.queue[i].clone()
        } else {
            self.queue.remove(i)
        };
        if self.lossy && self.rng.chance(10) {
            self.note(format!("drop to {} {:?}", m.to, m.msg));
            return;
        }
        if m.to != 2 && m.to != self.owner {
            return;
        }
        self.note(format!("deliver to {} {:?}", m.to, m.msg));
        if m.to == self.owner {
            let age = self.r.clk().wait.0 - m.at;
            if age > i64::try_from(self.r.core.dl_t().attempts).unwrap_or(i64::MAX) {
                if let PeerMsg::LockRenew { entries, .. } = &m.msg {
                    self.fault("transit_residual");
                    for e in entries {
                        self.revived.extend(self.r.meta.locks().lineage(e.grant));
                        self.revived.insert(e.grant);
                    }
                }
            }
            let rotating: Vec<GrantId> = match &m.msg {
                PeerMsg::LockRenew { entries, .. } => entries
                    .iter()
                    .filter(|e| e.rotate)
                    .map(|e| e.grant)
                    .collect(),
                _ => Vec::new(),
            };
            sync(&self.hcell, &self.holder);
            let out = self.holder.step(Event::Peer {
                from: m.from,
                msg: m.msg,
            });
            for (_, a) in sends(&out) {
                if let PeerMsg::LockRenewed { results, .. } = a {
                    for (_, g, r) in results {
                        if let crate::event::LockRenewResult::Ok { id, .. } = r {
                            if rotating.contains(g) && id != g {
                                self.rotated_at_owner.insert(*g);
                            }
                        }
                    }
                }
            }
            self.take_holder(out);
            return;
        }
        if m.from != self.owner {
            return;
        }
        sync(&self.cell, &self.r);
        // (A grant answer delivered within its window: the node must learn
        // its id, installed even when its request was given up meanwhile.
        // One delivered past it, or lost, is not learned: the engine's
        // renewal through a refused commit covers it.)
        let margin = self.r.core.lock_margin_ms();
        let in_time = |sent: HonourMs, ttl: u64, now: HonourMs| {
            sent.0 + i64::try_from(ttl).unwrap_or(i64::MAX) - margin > now.0
        };
        let now_h = self.r.clk().honour;
        // (Learned when it replaces a grant held here from the same minter:
        // an answer that finds none here is not installed late, ADR-89.)
        let holds_from = |ino: u64, id: GrantId| {
            self.r
                .meta
                .locks()
                .held(ino)
                .is_some_and(|h| h.id.node == id.node && h.id.seq < id.seq)
        };
        let granted = match &m.msg {
            PeerMsg::LockReply {
                req,
                outcome: crate::event::LockOutcome::Granted { id, ttl_ms, .. },
            } => self
                .req_sent
                .get(req)
                .filter(|(sent, ino)| in_time(*sent, *ttl_ms, now_h) && holds_from(*ino, *id))
                .map(|_| *id),
            PeerMsg::LockGranted {
                ino,
                sent,
                outcome: crate::event::LockOutcome::Granted { id, ttl_ms, .. },
            } => (in_time(*sent, *ttl_ms, now_h) && holds_from(*ino, *id)).then_some(*id),
            _ => None,
        };
        if let PeerMsg::LockRenewed { req, results } = &m.msg {
            if self.lane_reqs.remove(&req.0) {
                let acts = self.lane.handle(
                    self.r.clk(),
                    LaneEvent::Answered {
                        req: req.0,
                        results: results.clone(),
                    },
                    self.r.meta.locks(),
                    &self.facts(),
                );
                self.take_lane(acts);
                return;
            }
        }
        let out = self.r.step(Event::Peer {
            from: m.from,
            msg: m.msg,
        });
        if let Some(id) = granted {
            self.granted_seen.insert(id);
        }
        self.take_r(out);
    }

    fn facts(&self) -> Facts {
        Facts {
            view: LockLaneView {
                me: 2,
                epoch: 0,
                root_ok: false,
                cap_until: HonourMs(0),
                fast: false,
                last_fresh: HonourMs(0),
                window_ms: 0,
                marked: false,
                owner: self.owner,
                clock: self.r.core.config().clock_id,
                lock_ttl_ms: self.r.core.lock_ttl_ms(),
                margin_ms: self.r.core.lock_margin_ms(),
                forward_timeout_ms: self.r.core.config().forward_timeout_ms,
            },
        }
    }

    /// The lane's actions: its renewals join the queue (or fail), its
    /// reports go to node 2's core.
    fn take_lane(&mut self, acts: Vec<LaneAction>) {
        for a in acts {
            match a {
                LaneAction::Send { to, req, entries } => {
                    self.fault("lane_send");
                    if to != self.owner || (self.lossy && self.rng.chance(5)) {
                        let acts = self.lane.handle(
                            self.r.clk(),
                            LaneEvent::Failed { req },
                            self.r.meta.locks(),
                            &self.facts(),
                        );
                        self.take_lane(acts);
                        continue;
                    }
                    self.lane_reqs.insert(req);
                    self.note(format!("lane send {req} {entries:?}"));
                    self.queue.push(Msg {
                        at: self.r.clk().wait.0,
                        to,
                        from: 2,
                        msg: PeerMsg::LockRenew {
                            req: OpId(req),
                            entries,
                            sent: self.r.clk().honour,
                            clock: self.r.core.config().clock_id,
                        },
                    });
                }
                LaneAction::Renewed {
                    from,
                    sent,
                    results,
                } => {
                    sync(&self.cell, &self.r);
                    let out = self.r.step(Event::LaneRenewed {
                        from,
                        sent,
                        results,
                    });
                    self.take_r(out);
                }
                LaneAction::Unanswered { to } => {
                    sync(&self.cell, &self.r);
                    let out = self.r.step(Event::LaneUnanswered { to });
                    self.take_r(out);
                }
                LaneAction::OwnRenewed { .. } | LaneAction::Probe(_) => {}
            }
        }
    }

    /// A local lock; I4 (b) when it is granted a new range.
    fn lock(&mut self, ino: u64, owner: u64, range: (u64, u64), write: bool) {
        sync(&self.cell, &self.r);
        let had = self
            .r
            .meta
            .locks()
            .local_locks(ino)
            .iter()
            .any(|l| l.owner == owner && l.start <= range.0 && l.end >= range.1);
        let got = self.r.meta.locks().local_set(
            ino,
            LocalLock {
                owner,
                pid: 1,
                pid_start: 0,
                write,
                start: range.0,
                end: range.1,
            },
            self.r.clk(),
        );
        self.note(format!(
            "lock {ino} owner {owner} at {range:?} write {write}: {got:?}"
        ));

        if matches!(got, LocalOutcome::Done) && !had {
            for d in &self.doubted {
                if !d.inos.contains(&ino) {
                    continue;
                }
                if let Some(id) = self.can_land(d) {
                    panic!(
                        "seed {} step {}: I4(b): a new range on {ino} for owner {owner} while \
                         {:?}'s copy may still land under {id:?}\n{}",
                        self.seed,
                        self.steps,
                        d.rid,
                        self.dump()
                    );
                }
            }
        }
    }

    fn write(&mut self, owner: u64, give_up: bool) {
        sync(&self.cell, &self.r);
        let Ok(tag) = self.r.meta.locks().owner_tag(&[owner], self.r.clk(), 2) else {
            return;
        };
        if tag.is_empty() {
            return;
        }
        let rid = self.r.rid(self.next_seq);
        self.next_seq += 1;
        let ino = [7u64, 8, 10][self.rng.below(3) as usize];
        self.note(format!(
            "write {rid:?} owner {owner} ino {ino} give_up {give_up} tag {tag:?}"
        ));
        self.r.meta.locks().tag_begin(&tag, self.r.clk());
        let out = self.r.step(Event::Submit {
            policy: Policy::Client,
            rid,
            op: MutateOp::Setattr {
                ino,
                mode: None,
                uid: None,
                gid: None,
                size: None,
                atime_ns: None,
                mtime_ns: Some(1),
            },
            tag: tag.clone(),
        });
        let phase = self
            .r
            .core
            .clients
            .get(&rid)
            .map(|c| format!("{:?}", c.phase));
        let deferred = self
            .r
            .core
            .lk
            .rotation_deferred
            .iter()
            .any(|d| d.rid == rid);
        self.note(format!("write {rid:?} phase {phase:?} deferred {deferred}"));
        self.take_r(out);
        if give_up {
            self.r.meta.locks().pin_in_doubt(&tag, Some(rid));
        } else {
            self.waiting.insert(rid, owner);
        }
        self.r.meta.locks().tag_end(&tag, give_up, self.r.clk());
    }

    /// Whether `owner` still waits for a write of its own (its unlock waits).
    fn owner_busy(&mut self, owner: u64) -> bool {
        let clients: Vec<Rid> = self.r.core.clients.keys().copied().collect();
        let held: Vec<Rid> = self
            .r
            .core
            .lk
            .rotation_deferred
            .iter()
            .map(|d| d.rid)
            .collect();
        self.waiting
            .retain(|rid, _| clients.contains(rid) || held.contains(rid));
        self.waiting.values().any(|o| *o == owner)
    }

    fn tick(&mut self, ms: u64) {
        self.r.advance(ms);
        self.holder.advance(ms);
        sync(&self.cell, &self.r);
        sync(&self.hcell, &self.holder);
        let out = fire_all(&mut self.r);
        self.take_r(out);
        let out = fire_all(&mut self.holder);
        self.take_holder(out);
    }

    /// Node 3 takes over with the mirror taken earlier (non-final: the
    /// records unconfirmed and unsettled). Node 1 is gone.
    fn takeover(&mut self) {
        self.fault("takeover");
        let mut n3 = Harness::new(3);
        n3.hold(2, None);
        hold_long(&mut n3);
        let ahead = self.holder.now.0 - n3.now.0;
        n3.advance(u64::try_from(ahead.max(0)).expect("non-negative"));
        n3.core.locks_start(n3.clk(), &n3.meta, &mut Vec::new());
        let ttl = u64::try_from(n3.core.lock_ttl_ms()).expect("a positive ttl");
        for g in std::mem::take(&mut self.mirror) {
            if g.until <= self.holder.clk().wait {
                continue;
            }
            n3.meta.locks().install(Grant {
                recalled: false,
                confirmed: Grant::UNCONFIRMED,
                settled: false,
                until: n3.clk().wait.plus(ttl),
                ..g
            });
        }
        self.note("takeover by node 3".into());
        // What node 2 knows that node 3 does not.
        for (_, h) in self.r.meta.locks().held_all() {
            for id in self.r.meta.locks().lineage(h.id) {
                if n3.meta.locks().get(id).is_none() {
                    self.lost_in_takeover.insert(id);
                }
            }
        }
        for d in &self.doubted {
            for id in &d.ids {
                if n3.meta.locks().get(*id).is_none() {
                    self.lost_in_takeover.insert(*id);
                }
            }
        }
        for ids in self.left.values() {
            for id in ids {
                if n3.meta.locks().get(*id).is_none() {
                    self.lost_in_takeover.insert(*id);
                }
            }
        }
        self.hcell = clocked(&n3);
        self.holder = n3;
        self.owner = 3;
        self.epoch = 2;
        self.queue.retain(|m| m.to != 1 && m.from != 1);
    }

    fn step(&mut self, quiet: bool) {
        self.steps += 1;
        let pick = if quiet { 0 } else { self.rng.below(17) };
        match pick {
            0..=2 => {
                let ms = 10 + self.rng.below(400);
                self.note(format!("tick {ms}"));
                self.tick(ms);
            }
            3..=4 => self.deliver_one(),
            5 => {
                let owner = 5 + self.rng.below(2);
                let give_up = self.rng.chance(50);
                self.write(owner, give_up);
            }
            6 => {
                let ino = 7 + self.rng.below(2);
                let owner = 5 + self.rng.below(2);
                let start = 10 * self.rng.below(4);
                let write = self.rng.chance(70);
                self.lock(ino, owner, (start, start + 9), write);
            }
            7 => {
                let ino = 7 + self.rng.below(2);
                let owner = 5 + self.rng.below(2);
                if self.owner_busy(owner) {
                    return self.after_step();
                }
                self.note(format!("unlock {ino} owner {owner}"));
                sync(&self.cell, &self.r);
                let _ = self
                    .r
                    .meta
                    .locks()
                    .local_release_owner(ino, owner, self.r.clk());
            }
            // (Recalls and whole unlocks are rarer: a grant must live through
            // a doubted op's attempts for I4 to say anything.)
            8 if self.rng.chance(15) => {
                // The owner recalls a grant (another node wants the file).
                let ino = 7 + self.rng.below(2);
                if let Some(h) = self.r.meta.locks().held(ino) {
                    if self.holder.meta.locks().mark_recalled(h.id) {
                        self.note(format!("recall {ino} {:?}", h.id));
                        let from = self.owner;
                        self.queue.push(Msg {
                            at: self.r.clk().wait.0,
                            to: 2,
                            from,
                            msg: PeerMsg::LockRecall {
                                req: OpId(1_000_000 + self.steps),
                                ino,
                                grant: h.id,
                            },
                        });
                    }
                }
            }
            9 if self.rng.chance(30) => {
                // Every owner unlocks the file: a recalled grant is released
                // by the core (its flush, then the release).
                let ino = 7 + self.rng.below(2);
                self.note(format!("unlock all {ino}"));
                sync(&self.cell, &self.r);
                for owner in [5, 6] {
                    if self.owner_busy(owner) {
                        continue;
                    }
                    let _ = self
                        .r
                        .meta
                        .locks()
                        .local_release_owner(ino, owner, self.r.clk());
                }
            }
            10 if self.rng.chance(5) => {
                self.fault("restart");
                self.flushes.clear();
                self.flushed.clear();
                self.waiting.clear();
                // (The earlier core's requests: their answers come to no one
                // here, as a lost answer; the engine renews through.)
                self.req_sent.clear();
                self.lane_reqs.clear();
                self.lane = RenewLane::new(i64::MAX / 4);
                // An in-process restart of node 2's core (its table stays).
                self.note("restart".into());
                let out = super::lockspan::restart_core(&mut self.r);
                self.r.core.lease.cached_holder = Some(self.owner);
                short_hold(&self.r);
                sync(&self.cell, &self.r);
                self.take_r(out);
            }
            11 => {
                // Node 2 asks for a grant (an upgrade when it holds shared).
                self.fault("acquire");
                let ino = 7 + self.rng.below(2);
                let mode = if self.rng.chance(40) {
                    LockMode::Shared
                } else {
                    LockMode::Exclusive
                };
                // (As the engine does: only when no grant held covers it.)
                if self
                    .r
                    .meta
                    .locks()
                    .held(ino)
                    .is_some_and(|h| h.mode.covers(mode) && h.until > self.r.clk().honour)
                {
                    return self.after_step();
                }
                self.note(format!("acquire {ino} {mode:?}"));
                sync(&self.cell, &self.r);
                let op = OpId(3_000_000 + self.steps);
                let out = self.r.step(Event::Control {
                    op,
                    req: Control::Lock {
                        ino,
                        mode,
                        blocking: false,
                        waited_ms: 0,
                    },
                });
                self.take_r(out);
            }
            12 if self.rng.chance(5) => {
                // Node 4 wants a file: the owner recalls node 2's grant.
                self.fault("node4_request");
                let ino = 7 + self.rng.below(2);
                self.note(format!("node 4 asks for {ino}"));
                sync(&self.hcell, &self.holder);
                let sent = self.holder.clk().honour;
                self.node4_reqs.insert(OpId(4_000_000 + self.steps), ino);
                let out = self.holder.step(Event::Peer {
                    from: 4,
                    msg: PeerMsg::LockRequest {
                        req: OpId(4_000_000 + self.steps),
                        ino,
                        mode: LockMode::Exclusive,
                        blocking: true,
                        sent,
                        incarnation: 1,
                        waited_ms: 0,
                    },
                });
                self.take_holder(out);
            }
            13 => {
                // The lane looks for due renewals.
                sync(&self.cell, &self.r);
                let acts = self.lane.handle(
                    self.r.clk(),
                    LaneEvent::Tick { stuck_ms: 0 },
                    self.r.meta.locks(),
                    &self.facts(),
                );
                self.take_lane(acts);
            }
            14 if self.owner == 1 && self.rng.chance(20) => {
                self.mirror = self.holder.meta.locks().grants_snapshot();
            }
            15 if self.owner == 1 && !self.mirror.is_empty() && self.rng.chance(3) => {
                self.takeover();
            }
            16 if self.rng.chance(2) => {
                // Time past the late-renewal aging.
                self.fault("long_tick");
                self.note("tick 61000".into());
                for _ in 0..61 {
                    self.tick(1_000);
                }
            }
            _ => self.deliver_one(),
        }
        self.after_step();
    }

    fn after_step(&mut self) {
        self.report_flushes();
        self.check_registered();
    }

    /// I3's state: what still waits.
    fn pending(&self) -> Option<String> {
        let now = self.r.clk();
        let locks = self.r.meta.locks();
        let held = !self.r.core.lk.rotation_deferred.is_empty();
        let rotating = locks.rotation_any(now);
        let (flushing, waiting) = self.r.core.lock_releases_pending();
        let stuck: Vec<u64> = locks
            .held_all()
            .into_iter()
            .filter(|(ino, h)| {
                h.until > now.honour && (h.releasing || (h.recalled && locks.local_idle(*ino)))
            })
            .map(|(ino, _)| ino)
            .collect();
        let gates = locks.rotation_state_debug().contains("gates {}");
        (held || rotating || flushing > 0 || waiting > 0 || !stuck.is_empty() || !gates).then(
            || {
                format!(
                    "held writes {held}, rotations {rotating}, flushing {flushing}, release waits \
                 {waiting}, recalled idle or releasing {stuck:?}, gates left {}",
                    !gates
                )
            },
        )
    }
}

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

#[test]
fn lockspan_model_random_rotations_keep_the_invariants() {
    let start = env_u64("LOCKSPAN_MODEL_START", 0);
    let seeds = env_u64("LOCKSPAN_MODEL_SEEDS", 20);
    let steps = env_u64("LOCKSPAN_MODEL_STEPS", 600);
    let mut total = 0;
    let mut faults: BTreeMap<&'static str, u64> = BTreeMap::new();
    let mut doubts = 0;
    for seed in start..start + seeds {
        let mut w = World::new(seed);
        for _ in 0..steps {
            w.step(false);
        }
        doubts += w.doubted.len();
        // Quiet: nothing dropped, duplicated or failed, no new op; deliver
        // all and let time run. Everything held ends (I3).
        w.lossy = false;
        let bound_ms = 4 * w.r.core.dl_t().client_deadline + 120_000;
        let mut waited = 0;
        loop {
            while !w.queue.is_empty() {
                w.deliver_one();
            }
            w.report_flushes();
            w.check_registered();
            sync(&w.cell, &w.r);
            let Some(what) = w.pending() else {
                break;
            };
            assert!(
                w.i4_only || waited < bound_ms,
                "seed {seed}: I3: after {waited} ms of quiet, {what}\n{}",
                w.dump()
            );
            if waited >= bound_ms {
                break;
            }
            w.tick(100);
            let acts = w.lane.handle(
                w.r.clk(),
                LaneEvent::Tick { stuck_ms: 0 },
                w.r.meta.locks(),
                &w.facts(),
            );
            w.take_lane(acts);
            waited += 100;
        }
        total += w.steps;
        for (k, v) in &w.faults {
            *faults.entry(k).or_insert(0) += v;
        }
    }
    eprintln!(
        "LOCKSPAN-MODEL seeds {start}..{} steps {total} doubts {doubts} faults {faults:?}",
        start + seeds
    );
}
