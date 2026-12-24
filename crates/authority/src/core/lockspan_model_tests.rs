//! ADR-86, ADR-91: a seeded random model test of the lock doubt hold and
//! rotation, and of an own op's release hold and file token, at the
//! lock-module level. Node 2 (a real core and lock table, with the lock
//! lane) holds grants on files 7 and 8 minted by the owner: node 1 (the
//! root: a real core and lock table), or node 3 after a takeover (a real
//! core that installed a non-final mirror of node 1's table, taken some
//! steps earlier). Between them a message queue drops, duplicates and
//! reorders the lock traffic (renewals and their answers, the lane's
//! renewals, requests and grants, recalls, releases); a renewal can also fail
//! at the transport. Forwarded writes are delivered to the owner, which
//! judges and executes them and answers (`LOCKSPAN_MODEL_DELIVER_PCT` of
//! them, default 30; the others end in doubt and their grants are rotated);
//! an op mutating inode 10 is judged as well by node 3's table as a delegate
//! executor that judges by the window (no records), its wall clock skewed
//! within half the margin and its receipt stamped at the delivery.
//!
//! Random steps: writes by lock owners 5 and 6 (`setattr` of 7, 8 or 10, a
//! rename of 7's name over 8's or back, or over 10's, a link of 7 or 8: the
//! names exist at node 2 only, so they stay; sometimes given up at
//! once, as an interrupt does; the submit sometimes still on its way to the
//! core while other steps run, until the clock moves), an engine scope per write (open until the op's answer, a give-up
//! ends it at once; a `LockLapsed` answer is reissued as the engine's ADR-89
//! wait does, M3), buffered writes stamped with the grant held on their file
//! and flushed later behind the engine's fence (`take_discard`, then the
//! commit under the stamped grant: ADR-91 M2-A modelled, not the engine's
//! code), local locks and unlocks (co-holders on other ranges, local
//! downgrades), node 2 asking for a grant (shared or exclusive: upgrades),
//! node 4 asking for one (a real recall), recalls by the owner, releases
//! with their flush, time (rarely past the late-renewal aging), the lane, a
//! takeover, in-process restarts of node 2's core and full restarts of node
//! 2 (the table cleared: its grants and locks dropped, its scopes gone),
//! both leaving the ops in flight queued for replay now and then, and a
//! file's grant outwaited at the owner while a write of it is queued, with
//! no local lock on it. After every step:
//!
//! - I1: no write leaves node 2 (its first send) under an id of a grant it
//!   holds (any id of its lineage) that the owner does not have live (a
//!   late refusal: a spurious `EIO`, or a flush's writes diverted to a
//!   conflict copy), except ids the owner lost in a takeover (a non-final
//!   mirror misses them; refused as before ADR-86), and, counted
//!   (`left_under_superseded_id`, off with `LOCKSPAN_MODEL_I1_STRICT=1`),
//!   a first send under an id the owner re-made since the core mapped the
//!   tag, which node 2 holds now under the newer id: the model then asserts
//!   of each such send that either the owner refused it and the engine's
//!   next send names the newer id, or it passed the owner's check by the
//!   window of an id with no record, with a live record of node 2's
//!   continuing its lineage there (the holder unchanged); and counts how
//!   each ended (`superseded_*`: landed, `EIO`, conflict copy, in doubt);
//! - I2: the inodes registered for an op never shrink while it is registered;
//! - I4: for an op that ended in doubt, while a copy of it as it left
//!   would still pass the owner's token check (`check_tag`: the id live
//!   and the window open), (a) no other write leaves (its first send)
//!   tagged with an id of that lineage, and (b) no new range is granted
//!   locally on any inode
//!   registered for it, and (c) the owner grants another node (4) no lock
//!   on such an inode (except under an id a renewal kept live after a
//!   transit longer than the attempts: ADR-49's accepted residual, counted);
//! - I5′ (ADR-91 R2): every execution that passes a token check (node 1 or
//!   node 3's delegate) has, for each inode its op mutates that the writer
//!   held a lock on at the scope's first sight of it (a flush: the grant
//!   its data was written under), that grant's lineage live in the minter's
//!   record, in a mode covering the lock, at that instant;
//! - I6 (ADR-91 R1): no `LockReleased{F}` and no `drop_unreleased(F)` is
//!   decided while an own op mutating F is counted in a scope, pinned (its
//!   scope ended in doubt while the core did not have it, until its token's
//!   window ends, its doubt is resolved or the core has it), registered in
//!   the core, or an unresolved own replay (a drop after the replay's token
//!   window is R1(d)'s);
//! - I7: the core's file token guard never refuses a tag the fixed builder
//!   has just built (default mode only: a guard that refuses every holder's
//!   write keeps I5′ vacuous);
//! - I8 (Q-LOCK-MODEL-INFLIGHT): while the owner has a grant live for node
//!   4, node 2 holds no live conflicting grant on the file (two writers),
//!   except one lost in a takeover (the new owner's table never saw it);
//! - I9: an id node 2 sent a `LockReleased` for, or any older id of its
//!   minter on that file, is never installed afterwards (a late answer or
//!   a push of a request sent before the release);
//! - I10: a late grant is released, not outwaited: see `late_grant`;
//! - I3: once the queue stops dropping messages and no new op comes, every
//!   held write leaves, every op ends by its answer and its scope with it,
//!   every rotation and confirmation ends, every release ends, no recalled
//!   idle grant stays held, no gate and no registration is left, within a
//!   bound.
//!
//! In-flight grants (`late_grant`, a random step on fresh files, no
//! message lost inside it): node 2 asks the owner for a file, the owner
//! records the grant and the answer stays in flight, node 2 gives the
//! request up (its retry is served or not), node 4 asks for the file (the
//! owner recalls), and the answers, the recall (twice) and the releases are
//! delivered in the order each of six variants names, so that a late answer
//! comes before or after the recall, a retry's newer id is installed first
//! or the recall of the older id is answered while the retry is on its way.
//! Two more end in an unheld release with an answer still on its way to a
//! *live* request, under another id than the one released: an older id of the
//! same minter (`late_grant_older_id`), and the id of an owner since replaced,
//! whose record the successor continued under its own
//! (`late_grant_across_owners`). `unheld_fence` refuses both; `unheld_floor`
//! the first as well. No scenario needs the floor alone: an owner's ids only
//! grow, so an answer to a request sent after the release never names an older
//! one; `constellation_meta::locks` tests it by itself. (The release of an id
//! of a lineage that is not clean is the unit tests'.)
//!
//! Seeds: `LOCKSPAN_MODEL_SEEDS` (default 20), first `LOCKSPAN_MODEL_START`,
//! `LOCKSPAN_MODEL_STEPS` (default 600). `LOCKSPAN_MODEL_I4_ONLY=1` checks I4
//! alone (the run that shows it failing without ADR-86).
//! `LOCKSPAN_MODEL_FILE_TOKENS=0`: tags per minter only (`owner_tag`, the
//! engine before ADR-91; also runs on that tree) and the core's guard off
//! (`LOCKSPAN_MODEL_GUARD` overrides: `1` keeps it on); I5′ fails then.
//! `LOCKSPAN_MODEL_REPORT=1`: count the invariants' hits per seed and pass
//! (a seed stops at its first I1-I4 or I7 hit; I5′ and I6 hits are counted
//! and the seed goes on).
//!
//! Approximations: a full restart drops node 2's grants, local locks and
//! scope counts in place (the table object stays: its memory of ended
//! grants and doubts too); a replay is queued by the model for an op the
//! core has at a restart (the queue a deposition leaves), not by the core;
//! node 3's delegate is judged at the delivery to node 1, not routed to.

use super::lockspan::fire_all;
use super::*;
use crate::lane::{LaneAction, LaneEvent, LaneFacts, LockLaneView, RenewLane};
use constellation_meta::locks::{
    Grant, GrantId, HeldGrant, LocalLock, LocalOutcome, LockMode, LockTag, LockToken,
};
use std::collections::{BTreeMap, BTreeSet};

/// ADR-91's engine-side counts, the core's file token guard and the file
/// tokens (`LockTables`), in one place: the run on the tree before ADR-91
/// (`LOCKSPAN_MODEL_FILE_TOKENS=0`) swaps this module for one that does
/// nothing (no counts, no tokens, no guard).
mod adr91 {
    use crate::ids::Now;
    use constellation_meta::locks::{LockTables, LockToken, OwnerFenced};
    use constellation_meta::Rid;

    pub(super) fn ino_begin(t: &LockTables, inos: &[u64]) -> Vec<u64> {
        t.ino_begin(inos)
    }

    pub(super) fn ino_end(
        t: &LockTables,
        inos: &[u64],
        in_doubt: bool,
        rid: Option<Rid>,
        until_h: Option<i64>,
        now: Now,
    ) {
        t.ino_end(inos, in_doubt, rid, until_h, now);
    }

    pub(super) fn file_tokens(
        t: &LockTables,
        owner: u64,
        inos: &[u64],
        now: Now,
        clock: u64,
    ) -> Result<Vec<(u64, LockToken)>, OwnerFenced> {
        t.file_tokens(&[owner], inos, now, clock)
    }

    pub(super) fn guard_refusals(t: &LockTables) -> u64 {
        t.stats().file_token_refusals
    }

    pub(super) fn set_guard(t: &LockTables, on: bool) {
        t.set_file_token_guard_for_tests(on);
    }
}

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
    if let Some(ms) = hold_override() {
        r.meta.locks().set_doubt_hold_ms(ms);
    }
}

fn hold_override() -> Option<i64> {
    std::env::var("LOCKSPAN_MODEL_DOUBT_HOLD_MS")
        .ok()
        .and_then(|v| v.parse::<i64>().ok())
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

/// An own op (by rid): what it mutates and, for I5′, the grants the
/// writer's locks were under at the scope's first sight of each inode.
#[derive(Clone)]
struct OpInfo {
    op: MutateOp,
    inos: Vec<u64>,
    /// `(inode, grant, the mode the lock needs, node 2's turn on the inode)`.
    captured: Vec<(u64, GrantId, LockMode, u64)>,
    /// The tag it was submitted with.
    tag: LockTag,
}

/// What an engine scope is for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    /// A caller's write (it waits for the answer: given-up ones end at once).
    Write,
    /// A recalled grant's flush (`fixed_tag_scope`): `LockFlushed` follows
    /// its answer.
    ReleaseFlush { ino: u64, grant: GrantId },
    /// A buffered write's flush (`flush_inode`, M2-A).
    DataFlush,
}

/// A first send under a superseded id (see `World::superseded`).
#[derive(Clone, Copy)]
struct Superseded {
    old: GrantId,
    ino: u64,
}

/// An engine scope that is open (one per op; keyed by its current rid).
struct Scope {
    kind: Kind,
    owner: Option<u64>,
    /// The tag captured at its first sight (counted in flight).
    tag: LockTag,
    /// The tag its last mutation was sent with.
    sent: LockTag,
    /// The inodes the table counted (`ino_begin`) and the model's own count
    /// (the same rule: not while the file's release is under way with no
    /// local lock on it, S10).
    counted: Vec<u64>,
    mcounted: Vec<u64>,
    /// M3: the lineage captured per inode (`None`: no lock of the writer).
    files: BTreeMap<u64, Option<GrantId>>,
}

/// R1(b) as the model keeps it: a scope that ended in doubt while the core
/// did not have its op holds its inodes until its token's window ends
/// (`until_h`, honour clock), its doubt is resolved, or the core has it.
struct Pin {
    rid: Rid,
    inos: Vec<u64>,
    until_h: i64,
    grants: Vec<GrantId>,
}

/// Data written to the page cache and not flushed: the grant held on the
/// file when it was written (`WriteState.under`), and the mode its writer's
/// lock needs.
#[derive(Clone, Copy)]
struct Dirty {
    under: Option<GrantId>,
    need: LockMode,
    /// Node 2's turn on the file when `under` was stamped.
    turn: u64,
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
    /// Node 3's delegate executor: a table with no records (it judges every
    /// token by its window).
    delegate: constellation_meta::Meta,
    queue: Vec<Msg>,
    /// Dropping, duplicating and failing messages (off in the quiet phase).
    lossy: bool,
    /// Per registered rid, the largest set of inodes seen.
    registered: BTreeMap<Rid, Vec<u64>>,
    next_seq: u64,
    steps: u64,
    seed: u64,
    i4_only: bool,
    /// `LOCKSPAN_MODEL_I1_STRICT=1`: no exemption for a superseded id.
    i1_strict: bool,
    /// The first sends counted as under a superseded id (the exemption of
    /// I1), by rid, until the model has seen what became of each: the owner
    /// refused it and the engine's reissue named the newer id, it landed
    /// inside its window under a record that continues it, or its op ended
    /// (counted). The reissue's rid takes the entry over.
    superseded: BTreeMap<Rid, Superseded>,
    /// Per own op registered in the core, the inodes it counted toward the
    /// release hold when the core got it (S-1: not while the file's release
    /// was under way with no local lock left on it).
    reg_counted: BTreeMap<Rid, BTreeSet<u64>>,
    /// ADR-91 R2 on: the fixed tag builder (`LOCKSPAN_MODEL_FILE_TOKENS`).
    file_tokens: bool,
    deliver_pct: u64,
    report: bool,
    /// The last steps, for a failure's message (`LOCKSPAN_MODEL_TRACE`
    /// of them, default 150).
    trace: std::collections::VecDeque<String>,
    trace_len: usize,
    /// Releases whose flush answered, to report (`LockFlushed`).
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
    /// Every own op, by rid.
    ops: BTreeMap<Rid, OpInfo>,
    /// The open engine scopes, by their op's current rid.
    scopes: BTreeMap<Rid, Scope>,
    /// Submits on their way to the core (lost at its restart).
    submits: Vec<(Rid, MutateOp, LockTag)>,
    pins: Vec<Pin>,
    dirty: BTreeMap<u64, Dirty>,
    /// The rids queued for replay (their sends are copies: not I1's).
    replays: BTreeSet<Rid>,
    /// Per op, whether its copies reach the owner (decided at its first
    /// send, `LOCKSPAN_MODEL_DELIVER_PCT`; the others end in doubt).
    deliverable: BTreeMap<Rid, bool>,
    /// Every id seen in one lineage at node 2, by id.
    lin: BTreeMap<GrantId, BTreeSet<GrantId>>,
    /// Node 2's turns per file: a new one each time it stops holding a
    /// grant on it (released, dropped, lapsed, a full restart), and the
    /// grant it held last.
    turn: BTreeMap<u64, u64>,
    had: BTreeMap<u64, GrantId>,
    /// Fresh inodes used by `late_grant` (one per scenario).
    late_n: u64,
    /// I9: per `(inode, minter)`, the newest id node 2 sent a
    /// `LockReleased` for (held or not), and what it held at the last
    /// look (a hold new since is checked against it).
    released_floor: BTreeMap<(u64, u64), u64>,
    held_seen: BTreeSet<(u64, GrantId)>,
    /// Faults exercised (reported).
    faults: BTreeMap<&'static str, u64>,
    /// Invariant hits (`LOCKSPAN_MODEL_REPORT=1`), and a first message each.
    hits: BTreeMap<&'static str, u64>,
    first_hit: BTreeMap<&'static str, String>,
}

impl World {
    fn new(seed: u64) -> World {
        let (mut holder, mut r) = pair();
        hold_long(&mut holder);
        // Names for files 7, 8 and 10 at node 2 (its replica as the log
        // left it): a rename over one of them mutates both inodes.
        let before = r.meta.before_the_core_for_tests();
        for ino in [7u64, 8, 10] {
            constellation_meta::mutate::execute(
                &r.meta,
                &MutateOp::Create {
                    parent: ROOT_INO,
                    name: format!("f{ino}"),
                    ino,
                    mode: 0o644,
                    uid: 0,
                    gid: 0,
                },
                None,
            )
            .expect("a name for the file");
        }
        drop(before);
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
                    turns: 0,
                    laundered: None,
                    relaunders: 0,
                },
            );
        }
        let lane = RenewLane::new(i64::MAX / 4);
        short_hold(&r);
        let file_tokens = env_u64("LOCKSPAN_MODEL_FILE_TOKENS", 1) != 0;
        let guard = env_u64("LOCKSPAN_MODEL_GUARD", u64::from(file_tokens)) != 0;
        adr91::set_guard(r.meta.locks(), guard);
        // (The multi-inode ops mutate both their files: the model is not
        // vacuous for them.)
        let keys = super::client::conflict_keys(&rename(7, 8), &r.meta).inos;
        let keys10 = super::client::conflict_keys(&rename(8, 10), &r.meta).inos;
        assert!(
            keys.contains(&7) && keys.contains(&8) && keys10.contains(&8) && keys10.contains(&10),
            "a rename across 7 and 8 mutates {keys:?}, of 8 over 10 {keys10:?}"
        );
        World {
            rng: Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1),
            holder,
            hcell,
            owner: 1,
            epoch: 1,
            r,
            cell,
            delegate: constellation_meta::Meta::open_in_memory().expect("node 3's table"),
            queue: Vec::new(),
            lossy: true,
            registered: BTreeMap::new(),
            next_seq: 1,
            steps: 0,
            seed,
            i4_only: std::env::var("LOCKSPAN_MODEL_I4_ONLY").is_ok_and(|v| v == "1"),
            i1_strict: env_u64("LOCKSPAN_MODEL_I1_STRICT", 0) != 0,
            superseded: BTreeMap::new(),
            reg_counted: BTreeMap::new(),
            file_tokens,
            deliver_pct: env_u64("LOCKSPAN_MODEL_DELIVER_PCT", 30),
            report: env_u64("LOCKSPAN_MODEL_REPORT", 0) != 0,
            trace: std::collections::VecDeque::new(),
            trace_len: usize::try_from(env_u64("LOCKSPAN_MODEL_TRACE", 150)).unwrap_or(150),
            flushed: Vec::new(),
            left: BTreeMap::new(),
            copies: BTreeMap::new(),
            doubted: Vec::new(),
            mirror: Vec::new(),
            lost_in_takeover: BTreeSet::new(),
            lane,
            lane_reqs: BTreeSet::new(),
            node4_reqs: BTreeMap::new(),
            granted_seen: BTreeSet::new(),
            req_sent: BTreeMap::new(),
            rotated_at_owner: BTreeSet::new(),
            revived: BTreeSet::new(),
            ops: BTreeMap::new(),
            scopes: BTreeMap::new(),
            submits: Vec::new(),
            pins: Vec::new(),
            dirty: BTreeMap::new(),
            replays: BTreeSet::new(),
            deliverable: BTreeMap::new(),
            lin: BTreeMap::new(),
            turn: BTreeMap::new(),
            had: BTreeMap::new(),
            late_n: 0,
            released_floor: BTreeMap::new(),
            held_seen: BTreeSet::new(),
            faults: BTreeMap::new(),
            hits: BTreeMap::new(),
            first_hit: BTreeMap::new(),
        }
    }

    fn fault(&mut self, what: &'static str) {
        *self.faults.entry(what).or_insert(0) += 1;
    }

    /// An invariant failed: a panic, or (`LOCKSPAN_MODEL_REPORT=1`) a
    /// counted hit and the seed goes on.
    fn hit(&mut self, inv: &'static str, what: String) {
        if self.report {
            *self.hits.entry(inv).or_insert(0) += 1;
            self.first_hit
                .entry(inv)
                .or_insert_with(|| format!("seed {} step {}: {what}", self.seed, self.steps));
            return;
        }
        panic!(
            "seed {} step {}: {inv}: {what}\n{}",
            self.seed,
            self.steps,
            self.dump()
        );
    }

    /// A rid of node 2's current core.
    fn rid(&mut self) -> Rid {
        let rid = Rid {
            node: 2,
            incarnation: self.r.core.config().incarnation,
            seq: self.next_seq,
        };
        self.next_seq += 1;
        rid
    }

    /// Whether `id` is live at the owner: a record, not past its window.
    fn live(&self, id: GrantId) -> bool {
        self.holder
            .meta
            .locks()
            .get(id)
            .is_some_and(|g| g.until > self.holder.clk().wait)
    }

    /// Every lineage of a grant held at node 2, merged into what was seen.
    fn note_lineage(&mut self) {
        for (_, h) in self.r.meta.locks().held_all() {
            let mut set: BTreeSet<GrantId> =
                self.r.meta.locks().lineage(h.id).into_iter().collect();
            set.insert(h.id);
            let known: Vec<GrantId> = set.iter().copied().collect();
            for id in &known {
                if let Some(s) = self.lin.get(id) {
                    set.extend(s.iter().copied());
                }
            }
            for id in &set {
                self.lin.insert(*id, set.clone());
            }
        }
    }

    /// A new turn on each file node 2 stopped holding a grant on.
    fn note_turns(&mut self) {
        for ino in [7u64, 8] {
            let now = self.r.meta.locks().held(ino).map(|h| h.id);
            if self.had.contains_key(&ino) && now.is_none() {
                *self.turn.entry(ino).or_insert(0) += 1;
            }
            match now {
                Some(id) => self.had.insert(ino, id),
                None => self.had.remove(&ino),
            };
        }
    }

    fn turn_of(&self, ino: u64) -> u64 {
        self.turn.get(&ino).copied().unwrap_or(0)
    }

    fn lineage_of(&self, id: GrantId) -> BTreeSet<GrantId> {
        self.lin
            .get(&id)
            .cloned()
            .unwrap_or_else(|| BTreeSet::from([id]))
    }

    /// Node 2's core handles `ev` (the clock synced first); I6 is checked
    /// on the releases and the drops it decided.
    fn rstep(&mut self, ev: Event) -> Vec<Action> {
        sync(&self.cell, &self.r);
        self.observe(|r| r.step(ev))
    }

    /// Node 2's due timers fire.
    fn rfire(&mut self) -> Vec<Action> {
        sync(&self.cell, &self.r);
        self.observe(fire_all)
    }

    /// I6 over what node 2's core did in `f`: each `LockReleased` it sent
    /// for a grant it held, and each grant it gave up unreleased (`drop_unreleased`: the doubt
    /// lapses counter moved and a grant honoured before is gone).
    fn observe(&mut self, f: impl FnOnce(&mut Harness) -> Vec<Action>) -> Vec<Action> {
        let before = self.r.meta.locks().held_all();
        let now0 = self.r.clk().honour;
        let lapses = self.r.core.stats.lock_doubt_lapses;
        let out = f(&mut self.r);
        self.note_turns();
        let released: Vec<u64> = sends(&out)
            .into_iter()
            .filter_map(|(_, m)| match m {
                PeerMsg::LockReleased { ino, .. } => Some(*ino),
                _ => None,
            })
            .collect();
        for ino in &released {
            // (R1 is about a grant held here: a recall of an id this node
            // never held is answered released, `on_lock_recall`.)
            if before.iter().any(|(i, _)| i == ino) {
                self.check_i6(*ino, true);
            } else {
                self.fault("released_unheld");
            }
        }
        if self.r.core.stats.lock_doubt_lapses > lapses {
            for (ino, h) in before {
                if h.until > now0 && self.r.meta.locks().held(ino).is_none() {
                    if released.contains(&ino) {
                        continue;
                    }
                    self.fault("drop_unreleased");
                    self.check_i6(ino, false);
                }
            }
        }
        out
    }

    /// I6 for a release (`released`) or an unreleased drop of the grant on
    /// `ino`, decided now.
    fn check_i6(&mut self, ino: u64, released: bool) {
        if self.i4_only {
            return;
        }
        let what = if released {
            "LockReleased"
        } else {
            "drop_unreleased"
        };
        let mut why: Vec<String> = Vec::new();
        for (rid, sc) in &self.scopes {
            if sc.mcounted.contains(&ino) {
                why.push(format!("{rid:?} counted in its scope"));
            }
        }
        let active: Vec<Rid> = self
            .pins
            .iter()
            .filter(|p| p.inos.contains(&ino) && self.pin_active(p))
            .map(|p| p.rid)
            .collect();
        for rid in active {
            why.push(format!("{rid:?} pinned"));
        }
        // (Client ops: a replay the core runs is R1(d)'s, below.)
        let mut core: Vec<Rid> = self
            .r
            .core
            .clients
            .iter()
            .filter(|(_, c)| c.origin == crate::core::client::Origin::Client)
            .map(|(rid, _)| *rid)
            .collect();
        core.extend(self.r.core.lk.rotation_deferred.iter().map(|d| d.rid));
        for rid in core {
            // (S-1: an op that came when the file's release was under way
            // with no local lock left on it is registered, not counted.)
            let counted = self.reg_counted.get(&rid).is_some_and(|c| c.contains(&ino));
            if counted && self.ops.get(&rid).is_some_and(|o| o.inos.contains(&ino)) {
                why.push(format!("{rid:?} registered in the core"));
            }
        }
        let now_h = self.r.clk().honour.0;
        for q in self.r.meta.pending_replays().unwrap_or_default() {
            if q.refused.is_some() || q.foreign || q.is_await_retry() || q.rid.node != 2 {
                continue;
            }
            if !super::client::conflict_keys(&q.op, &self.r.meta)
                .inos
                .contains(&ino)
            {
                continue;
            }
            let window = q.lock_tag.0.iter().map(|t| t.until_h).max();
            if released || window.is_some_and(|w| w > now_h) {
                why.push(format!(
                    "{:?} an unresolved own replay (window {window:?})",
                    q.rid
                ));
            }
        }
        if !why.is_empty() {
            self.hit("I6", format!("{what} of {ino} while {}", why.join(", ")));
        }
    }

    /// Whether the model's R1(b) pin `p` holds now.
    fn pin_active(&self, p: &Pin) -> bool {
        let locks = self.r.meta.locks();
        self.r.clk().honour.0 < p.until_h
            && (p.grants.is_empty()
                || p.grants.iter().any(|g| {
                    locks
                        .doubt_of(*g)
                        .is_some_and(|(anon, rids)| anon || rids.contains(&p.rid))
                }))
    }

    /// I5′ for `rid` passing a token check at `at` now (the owner's
    /// records read on its wait clock).
    fn check_i5(&mut self, rid: Rid, at: &'static str, tag: &LockTag) {
        if self.i4_only {
            return;
        }
        let Some(op) = self.ops.get(&rid).cloned() else {
            return;
        };
        self.note_lineage();
        self.note_turns();
        let wait = self.holder.clk().wait;
        for (ino, g0, need, turn) in op.captured {
            let lineage = self.lineage_of(g0);
            if lineage.iter().any(|id| self.lost_in_takeover.contains(id)) {
                self.fault("i5_exempt_takeover");
                continue;
            }
            // (The lineage as node 2 learned it, or as the minter keeps it:
            // a record re-made over the captured id that node 2 has not
            // learned yet is its lineage too.)
            let live = {
                let locks = self.holder.meta.locks();
                locks.grants_snapshot().into_iter().any(|g| {
                    g.ino == ino
                        && g.until > wait
                        && g.mode.covers(need)
                        && (lineage.contains(&g.id) || locks.lineage(g.id).contains(&g0))
                })
            };
            // The same turn of node 2 on the file, under an id the owner
            // re-made the record with outside the lineage (a duplicate
            // request's answer, a new owner's grant after a takeover): node
            // 2 held the file throughout, so no other holder came between.
            let same_turn = !live && turn == self.turn_of(ino) && {
                let locks = self.holder.meta.locks();
                locks
                    .grants_snapshot()
                    .into_iter()
                    .any(|g| g.ino == ino && g.node == 2 && g.until > wait && g.mode.covers(need))
            };
            if same_turn {
                self.fault("i5_same_turn_regrant");
                continue;
            }
            if !live {
                let record: Vec<Grant> = self
                    .holder
                    .meta
                    .locks()
                    .grants_snapshot()
                    .into_iter()
                    .filter(|g| g.ino == ino)
                    .collect();
                self.hit(
                    "I5'",
                    format!(
                        "{rid:?} ({:?}) passed {at}'s token check (tag {tag:?}) with {ino}'s grant \
                         {g0:?} (lineage {lineage:?}, {need:?}) not live at the owner: {record:?}",
                        op.op
                    ),
                );
            }
        }
    }

    /// Node 2's actions: its sends join the queue (forwarded writes are
    /// checked, I1 and I4, and some of them delivered: the others end in
    /// doubt); an in-doubt answer records the op (I4); an answer ends its
    /// scope (or reissues it).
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
        let mut answered = Vec::new();
        for (_, m) in sends(&out) {
            if let PeerMsg::LockRequest { req, sent, ino, .. } = m {
                self.req_sent.insert(*req, (*sent, *ino));
            }
            if let PeerMsg::LockReleased { ino, grant, .. } = m {
                let e = self.released_floor.entry((*ino, grant.node)).or_insert(0);
                *e = (*e).max(grant.seq);
            }
        }
        for a in &out {
            if let Action::Reply { rid, reply, .. } = a {
                answered.push((*rid, reply.clone()));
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
            if let PeerMsg::MutateRequest {
                rid, tag, settle, ..
            } = m
            {
                // (A replay from the queue, the model's or one the core
                // stranded itself: its tokens were persisted, no receipt.)
                if tag.0.iter().any(|t| t.recv.is_none()) {
                    self.replays.insert(*rid);
                }
                if !*settle && !self.replays.contains(rid) {
                    self.check_left(*rid, tag);
                    self.left
                        .entry(*rid)
                        .or_default()
                        .extend(tag.0.iter().map(|t| t.grant));
                    self.copies.entry(*rid).or_default().push(tag.clone());
                }
                if self.replays.contains(rid) {
                    self.fault("replay_sent");
                }
                self.note(format!("leaves {rid:?} settle {settle} tag {tag:?}"));
                let pct = self.deliver_pct;
                let deliver = *self
                    .deliverable
                    .entry(*rid)
                    .or_insert_with(|| self.rng.chance(pct));
                // (Quiet: every copy arrives. A replay's copies arrive: the
                // drain retries one until it is answered, the rest behind it.)
                if to == self.owner && (deliver || !self.lossy || self.replays.contains(rid)) {
                    self.queue.push(Msg {
                        at: self.r.clk().wait.0,
                        to,
                        from: 2,
                        msg: m.clone(),
                    });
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
        for (rid, reply) in answered {
            self.answered(rid, reply);
        }
        for (ino, grant) in flushes {
            self.flush(ino, grant);
        }
        for (req, to) in failed {
            self.note(format!("failed {req:?} to {to}"));
            let out = self.rstep(Event::PeerFailed {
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
            let out = self.rstep(Event::S3 {
                op,
                result: S3Result::LeaseGet(Ok(Some((body, tag())))),
            });
            self.take_r(out);
        }
    }

    /// The answer to `rid` reached its caller: its scope ends, or (a
    /// `LockLapsed` answer to a waiting write) the engine's ADR-89 wait
    /// sends it again under a fresh rid and token.
    fn answered(&mut self, rid: Rid, reply: ClientReply) {
        let Some(sc) = self.scopes.get(&rid) else {
            return;
        };
        let lapsed = matches!(reply, ClientReply::Outcome(MutateOutcome::LockLapsed));
        if lapsed && sc.kind == Kind::Write && self.reissue(rid) {
            return;
        }
        let in_doubt = matches!(reply, ClientReply::InDoubt);
        if lapsed {
            self.fault("lock_lapsed");
        }
        // I1's exemption: what became of a first send under a superseded id.
        // Each end is counted: it landed (an answer), or its op ended in
        // `EIO` (a refusal the engine did not reissue, an end in doubt) or,
        // for a flush, in a conflict copy.
        if let Some(kind) = self.scopes.get(&rid).map(|sc| sc.kind) {
            if self.superseded.remove(&rid).is_some() {
                self.fault(match (lapsed, in_doubt, kind) {
                    (_, true, _) => "superseded_ended_in_doubt",
                    (true, _, Kind::Write) => "superseded_ended_eio",
                    (true, _, _) => "superseded_ended_conflict_copy",
                    _ => "superseded_ended_answered",
                });
            }
        }
        self.close_scope(rid, in_doubt);
    }

    /// The engine's reissue (`reissue_look`): with file tokens, refused
    /// when a captured file's held grant is of another lineage now (M3);
    /// sent again when the refreshed tag moved on and is honoured.
    fn reissue(&mut self, rid: Rid) -> bool {
        let Some(sc) = self.scopes.get(&rid) else {
            return false;
        };
        sync(&self.cell, &self.r);
        let now = self.r.clk();
        let locks = self.r.meta.locks();
        if self.file_tokens {
            let moved = sc.files.iter().any(|(ino, captured)| {
                captured.is_some_and(|g| {
                    locks
                        .held(*ino)
                        .is_none_or(|h| !locks.lineage(h.id).contains(&g))
                })
            });
            if moved {
                self.fault("reissue_refused_moved");
                return false;
            }
        }
        let fresh = locks.refresh_tag(&sc.sent, now);
        if fresh.windows() == sc.sent.windows() || !locks.tag_honoured(&fresh, now) {
            return false;
        }
        self.fault("reissue");
        // I1's exemption: the next send of an op whose first send left under
        // a superseded id names the newer id (and no longer the old one).
        if let Some(sup) = self.superseded.get(&rid).copied() {
            self.note_lineage();
            let newer = fresh
                .0
                .iter()
                .any(|t| t.grant != sup.old && self.lineage_of(t.grant).contains(&sup.old));
            if !newer || fresh.0.iter().any(|t| t.grant == sup.old) {
                self.hit(
                    "I1",
                    format!(
                        "the reissue of {rid:?}, whose first send left under the superseded id \
                         {:?}, names {fresh:?}",
                        sup.old
                    ),
                );
            }
        }
        let mut sc = self.scopes.remove(&rid).expect("looked up above");
        let new = self.rid();
        if let Some(sup) = self.superseded.remove(&rid) {
            self.superseded.insert(new, sup);
        }
        let mut info = self.ops.get(&rid).cloned().expect("an own op");
        info.tag = fresh.clone();
        self.ops.insert(new, info.clone());
        sc.sent = fresh.clone();
        self.scopes.insert(new, sc);
        self.note(format!("reissue {rid:?} as {new:?} tag {fresh:?}"));
        let refusals = adr91::guard_refusals(self.r.meta.locks());
        let out = self.rstep(Event::Submit {
            policy: Policy::Client,
            rid: new,
            op: info.op,
            tag: fresh,
        });
        // (A reissue whose file was re-locked meanwhile is the guard's to
        // refuse; the engine's look above refuses it first.)
        if self.file_tokens && adr91::guard_refusals(self.r.meta.locks()) > refusals {
            self.fault("reissue_guard_refused");
        }
        self.take_r(out);
        true
    }

    /// The scope of `rid` ends (its op answered, given up, or its core
    /// gone): its tokens and inodes are no longer counted; in doubt, its tag
    /// is pinned and, while the core does not have the op, its inodes too.
    fn close_scope(&mut self, rid: Rid, in_doubt: bool) {
        let Some(sc) = self.scopes.remove(&rid) else {
            return;
        };
        if self.superseded.remove(&rid).is_some() {
            // (Its caller gave up, or its core went: no answer to look at.)
            self.fault("superseded_scope_closed");
        }
        sync(&self.cell, &self.r);
        let now = self.r.clk();
        let last = if sc.sent.is_empty() {
            sc.tag.clone()
        } else {
            sc.sent.clone()
        };
        let locks = self.r.meta.locks();
        if in_doubt && !last.is_empty() {
            locks.pin_in_doubt(&last, Some(rid));
        }
        locks.tag_end(&last, in_doubt, now);
        let until = last.0.iter().map(|t| t.until_h).max();
        adr91::ino_end(locks, &sc.counted, in_doubt, Some(rid), until, now);
        let in_core = self.r.core.clients.contains_key(&rid)
            || self
                .r
                .core
                .lk
                .rotation_deferred
                .iter()
                .any(|d| d.rid == rid);
        if in_doubt && !in_core && !sc.mcounted.is_empty() {
            let hold = hold_override().unwrap_or_else(|| {
                let dl = self.r.core.dl_t();
                i64::try_from(dl.attempts + dl.settle_cap_span).unwrap_or(i64::MAX)
            });
            self.pins.push(Pin {
                rid,
                inos: sc.mcounted.clone(),
                until_h: until.unwrap_or(now.honour.0.saturating_add(hold)),
                grants: last.0.iter().map(|t| t.grant).collect(),
            });
        }
        self.note(format!("scope of {rid:?} ends (in doubt {in_doubt})"));
        if let Kind::ReleaseFlush { ino, grant } = sc.kind {
            self.flushed.push((ino, grant));
        }
    }

    /// The model's count for a scope's first sight of `inos` (the table's
    /// rule, S10: not while the file's release is under way with no local
    /// lock left on it).
    fn mcount(&self, inos: &[u64]) -> Vec<u64> {
        let locks = self.r.meta.locks();
        inos.iter()
            .copied()
            .filter(|ino| {
                !(locks.held(*ino).is_some_and(|h| h.releasing)
                    && locks.local_locks(*ino).is_empty())
            })
            .collect()
    }

    /// I4: a copy of the doubted op `d` would pass the owner's token check
    /// now (`LockTables::judge`, read without its side effects): every
    /// token judged exactly (its grant live and confirming it) or within
    /// its window (an ended id's too: the conservative side). Returns the
    /// grant a passing copy names.
    fn can_land(&self, d: &Doubted) -> Option<GrantId> {
        let now = self.holder.clk();
        let locks = self.holder.meta.locks();
        let passes = |t: &LockToken| {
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
            // The id was current when the core mapped the tag (an op held
            // by a rotation, then waiting for its first send), and the
            // owner re-made the record under a newer id since, which node 2
            // holds now (a re-sent request's answer): the send is refused
            // and the engine's reissue sends it under the newer id. Counted,
            // not checked, unless `LOCKSPAN_MODEL_I1_STRICT=1` (an I1
            // relaxation for the lead to confirm: not ADR-91's).
            let superseded = !self.i1_strict
                && ino.is_some_and(|ino| {
                    !self.live(t.grant)
                        && self.r.meta.locks().held(ino).is_some_and(|h| {
                            h.id != t.grant
                                && self.live(h.id)
                                && self.r.meta.locks().lineage(h.id).contains(&t.grant)
                        })
                });
            if first && superseded && !replaced {
                self.fault("left_under_superseded_id");
                if let Some(ino) = ino {
                    self.superseded
                        .entry(rid)
                        .or_insert(Superseded { old: t.grant, ino });
                }
            }
            if first
                && ino.is_some()
                && !replaced
                && !superseded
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

    /// Opens a scope for `kind` with `tag` (counted in flight) over `inos`.
    fn open_scope(
        &mut self,
        rid: Rid,
        kind: Kind,
        owner: Option<u64>,
        tag: LockTag,
        inos: &[u64],
        files: BTreeMap<u64, Option<GrantId>>,
    ) {
        let now = self.r.clk();
        let mcounted = self.mcount(inos);
        let locks = self.r.meta.locks();
        locks.tag_begin(&tag, now);
        let counted = adr91::ino_begin(locks, inos);
        self.scopes.insert(
            rid,
            Scope {
                kind,
                owner,
                tag: tag.clone(),
                sent: tag,
                counted,
                mcounted,
                files,
            },
        );
    }

    /// The engine's release flush: the file's commit under the grant being
    /// released (a fixed tag); the file's buffered data goes with it when
    /// it was written under that grant's lineage.
    fn flush(&mut self, ino: u64, grant: GrantId) {
        sync(&self.cell, &self.r);
        let tag = LockTag(vec![LockToken::window(
            grant,
            self.r
                .meta
                .locks()
                .held(ino)
                .map_or(self.r.now.0, |h| h.until.0),
        )]);
        let rid = self.rid();
        self.note_turns();
        let turn = self.turn_of(ino);
        let mut captured = vec![(ino, grant, LockMode::Shared, turn)];
        if let Some(d) = self.dirty.remove(&ino) {
            let lineage = self.lineage_of(grant);
            match d.under {
                Some(u) if self.file_tokens && !lineage.contains(&u) => {
                    // N1: written under another grant: discarded.
                    self.fault("flush_stamp_mismatch");
                }
                Some(u) => captured.push((ino, u, d.need, d.turn)),
                None => {}
            }
        }
        self.note(format!("flush {rid:?} of {ino} under {grant:?}"));
        self.ops.insert(
            rid,
            OpInfo {
                op: setattr_of(ino, 2),
                inos: vec![ino],
                captured,
                tag: tag.clone(),
            },
        );
        self.open_scope(
            rid,
            Kind::ReleaseFlush { ino, grant },
            None,
            tag.clone(),
            &[ino],
            BTreeMap::from([(ino, Some(grant))]),
        );
        let out = self.rstep(Event::Submit {
            policy: Policy::Client,
            rid,
            op: setattr_of(ino, 2),
            tag,
        });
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

    /// Flushes whose commit was answered are reported done to the core.
    fn report_flushes(&mut self) {
        for (ino, grant) in std::mem::take(&mut self.flushed) {
            let out = self.rstep(Event::LockFlushed {
                ino,
                grant,
                ok: true,
                kernel: crate::event::KernelState::Clean,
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
        self.deliver_at(i);
    }

    fn deliver_at(&mut self, i: usize) {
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
            if let PeerMsg::MutateRequest { rid, tag, .. } = &m.msg {
                let (rid, tag) = (*rid, tag.clone());
                return self.execute(m, rid, &tag);
            }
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
        // (A grant answer delivered within its window: the node must learn
        // its id, installed even when its request was given up meanwhile.
        // One delivered past it, or lost, is not learned: the engine's
        // renewal through a refused commit covers it.)
        let margin = self.r.core.lock_margin_ms();
        let in_time = |sent: HonourMs, ttl: u64, now: HonourMs| {
            sent.0 + i64::try_from(ttl).unwrap_or(i64::MAX) - margin > now.0
        };
        sync(&self.cell, &self.r);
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
                ..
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
        if matches!(m.msg, PeerMsg::MutateReply { .. }) {
            self.fault("reply_delivered");
        }
        let out = self.rstep(Event::Peer {
            from: m.from,
            msg: m.msg,
        });
        if let Some(id) = granted {
            self.granted_seen.insert(id);
        }
        self.take_r(out);
    }

    /// A forward of `rid` reaches the owner, which judges its token and
    /// executes it (I5′ when the token passed: read from the owner's
    /// counters, not from the outcome). An op mutating inode 10 is judged
    /// at node 3's delegate too, by the window.
    fn execute(&mut self, m: Msg, rid: Rid, tag: &LockTag) {
        self.fault("forward_delivered");
        sync(&self.hcell, &self.holder);
        let done_before = crate::replica::Replica::completed_outcome(&self.holder.meta, rid)
            .ok()
            .flatten()
            .is_some();
        if !done_before
            && !tag.is_empty()
            && self.ops.get(&rid).is_some_and(|o| o.inos.contains(&10))
        {
            let margin = self.r.core.lock_margin_ms().max(0);
            let skew = i64::try_from(self.rng.below(u64::try_from(margin).unwrap_or(0) + 1))
                .unwrap_or(0)
                - margin / 2;
            let mut now = self.holder.clk();
            now.wall = Ms(now.wall.0 + skew);
            // (Stamped at its arrival; a token with no receipt, a replay's
            // from the queue, stays so: exact or refused.)
            let received = LockTag(
                tag.0
                    .iter()
                    .map(|t| LockToken {
                        recv: t.recv.map(|_| now.honour.0),
                        ..*t
                    })
                    .collect(),
            );
            if self.delegate.locks().check_tag(&received, now).is_ok() {
                self.fault("delegate_passed");
                self.check_i5(rid, "node 3 (delegate)", &received);
            } else {
                self.fault("delegate_refused");
            }
        }
        let stats = |h: &Harness| {
            let s = h.meta.locks().stats();
            (
                s.tokens_judged_exact.iter().sum::<u64>()
                    + s.tokens_judged_window.iter().sum::<u64>(),
                s.token_rejections,
            )
        };
        let (judged, rejected) = stats(&self.holder);
        let out = self.holder.step_archived(Event::Peer {
            from: m.from,
            msg: m.msg,
        });
        let (judged2, rejected2) = stats(&self.holder);
        if !done_before && !tag.is_empty() {
            if judged2 > judged && rejected2 == rejected {
                self.fault("executed");
                self.check_i5(rid, "node 1", tag);
                self.superseded_executed(rid, tag);
            } else if judged2 > judged {
                self.fault("token_refused");
                if self.superseded.contains_key(&rid) {
                    self.fault("superseded_refused");
                }
            } else {
                self.fault("forward_unjudged");
            }
        }
        self.take_holder(out);
    }

    /// The send of `rid` under `tag` passed the owner's token check. For a
    /// first send counted as under a superseded id (I1's exemption): the
    /// owner notes an id it replaced as ended, and the ended-floor of its
    /// minter refuses every older id of an ended lineage (ADR-91 I1), so a
    /// pass is left to an id of a table that never saw the lineage end: (b) a
    /// takeover's table before any newer id of the minter ended, (c) none
    /// else (an evicted note is covered by the floor); a restart is (a), by
    /// the lease's outwait. That is no hit only while the owner holds a live
    /// record of node 2 on the file that continues the old id's lineage here
    /// (the holder and the lineage unchanged: nothing conflicting was
    /// granted); a pass with none is one under an id nothing continues. A
    /// pass of the reissue (the entry was handed to its rid) is the op
    /// landing under the newer id.
    fn superseded_executed(&mut self, rid: Rid, tag: &LockTag) {
        let Some(sup) = self.superseded.get(&rid).copied() else {
            return;
        };
        if !tag.0.iter().any(|t| t.grant == sup.old) {
            self.superseded.remove(&rid);
            self.fault("superseded_reissue_landed");
            return;
        }
        if self.live(sup.old) {
            // (The old id live at the owner after all: judged exactly.)
            self.superseded.remove(&rid);
            self.fault("superseded_landed_live");
            return;
        }
        self.note_lineage();
        let continued = self.holder.meta.locks().grants_snapshot().iter().any(|g| {
            g.node == 2
                && g.ino == sup.ino
                && g.until > self.holder.clk().wait
                && self.lineage_of(g.id).contains(&sup.old)
        });
        if continued {
            self.superseded.remove(&rid);
            self.fault("superseded_landed_by_window_continued");
        } else {
            self.hit(
                "I1",
                format!(
                    "{rid:?} landed at the owner under the superseded id {:?} (file {}), with no \
                     live record of node 2's there that continues it",
                    sup.old, sup.ino
                ),
            );
        }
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
                    let out = self.rstep(Event::LaneRenewed {
                        from,
                        sent,
                        results,
                    });
                    self.take_r(out);
                }
                LaneAction::Unanswered { to } => {
                    let out = self.rstep(Event::LaneUnanswered { to });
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

    /// A write by `owner`: its scope's first sight of the inodes the op
    /// mutates captures the tag (with file tokens: the grant held on each
    /// one the owner locks, M3's lineage) after the lapsing wait, then
    /// counts them (S4); the submit goes to the core now or later.
    fn write(&mut self, owner: u64, give_up: bool) {
        sync(&self.cell, &self.r);
        if self.r.meta.locks().lockers_none() {
            // (The engine's scope is inert: no lock anywhere here.)
            return;
        }
        let op = match self.rng.below(10) {
            0..=5 => setattr_of([7u64, 8, 10][self.rng.below(3) as usize], 1),
            6..=7 => {
                if self.rng.chance(50) {
                    rename(7, 8)
                } else {
                    rename(8, 7)
                }
            }
            8 => rename(7 + self.rng.below(2), 10),
            _ => MutateOp::Link {
                ino: 7 + self.rng.below(2),
                parent: ROOT_INO,
                name: "l".into(),
            },
        };
        let inos: Vec<u64> = super::client::conflict_keys(&op, &self.r.meta)
            .inos
            .into_iter()
            .collect();
        let now = self.r.clk();
        let clock = self.r.core.config().clock_id;
        let Ok(mut tag) = self.r.meta.locks().owner_tag(&[owner], now, clock) else {
            self.fault("write_fenced");
            return;
        };
        let mut files: BTreeMap<u64, Option<GrantId>> = inos.iter().map(|i| (*i, None)).collect();
        if self.file_tokens {
            let Ok(tokens) = adr91::file_tokens(self.r.meta.locks(), owner, &inos, now, clock)
            else {
                self.fault("write_fenced");
                return;
            };
            for (ino, t) in tokens {
                files.insert(ino, Some(t.grant));
                if !tag.0.iter().any(|k| k.grant == t.grant) {
                    tag.0.push(t);
                }
            }
        }
        // I5′'s capture: the grant held on each inode the owner locks.
        let mut captured = Vec::new();
        for ino in &inos {
            let mine: Vec<LocalLock> = self
                .r
                .meta
                .locks()
                .local_locks(*ino)
                .into_iter()
                .filter(|l| l.owner == owner)
                .collect();
            if mine.is_empty() {
                continue;
            }
            let need = if mine.iter().any(|l| l.write) {
                LockMode::Exclusive
            } else {
                LockMode::Shared
            };
            if let Some(h) = self
                .r
                .meta
                .locks()
                .held(*ino)
                .filter(|h| h.until > now.honour)
            {
                captured.push((*ino, h.id, need, self.turn_of(*ino)));
            }
        }
        self.note_lineage();
        let rid = self.rid();
        self.ops.insert(
            rid,
            OpInfo {
                op: op.clone(),
                inos: inos.clone(),
                captured,
                tag: tag.clone(),
            },
        );
        self.note(format!(
            "write {rid:?} owner {owner} {op:?} inos {inos:?} give_up {give_up} tag {tag:?}"
        ));
        self.open_scope(rid, Kind::Write, Some(owner), tag.clone(), &inos, files);
        if self.rng.chance(10) {
            // The submit is still on its way to the core.
            self.fault("submit_in_transit");
            self.submits.push((rid, op, tag));
        } else {
            self.submit(rid, op, tag, Some(owner));
        }
        if give_up && self.scopes.contains_key(&rid) {
            self.close_scope(rid, true);
        }
    }

    /// The core gets the submit of `rid` (`fresh`: its writer, the tag
    /// built in this step: I7).
    fn submit(&mut self, rid: Rid, op: MutateOp, tag: LockTag, fresh: Option<u64>) {
        sync(&self.cell, &self.r);
        let inos: Vec<u64> = self
            .ops
            .get(&rid)
            .map(|o| o.inos.clone())
            .unwrap_or_default();
        let mut counted = self.mcount(&inos);
        // (An inode its scope pinned was counted already: the core takes the
        // hold over from the pin.)
        counted.extend(
            self.pins
                .iter()
                .filter(|p| p.rid == rid)
                .flat_map(|p| p.inos.iter().copied()),
        );
        self.reg_counted.entry(rid).or_default().extend(counted);
        let refusals = adr91::guard_refusals(self.r.meta.locks());
        let out = self.rstep(Event::Submit {
            policy: Policy::Client,
            rid,
            op,
            tag: tag.clone(),
        });
        let refused = adr91::guard_refusals(self.r.meta.locks()) > refusals;
        if refused {
            self.fault("guard_refused");
        } else {
            // R1(b): the core has it now.
            self.pins.retain(|p| p.rid != rid);
        }
        if fresh.is_some() && refused && self.file_tokens {
            // (The guard asks only the owners the op was tagged for, S-3:
            // the fixed builder's tag of its own writer is never refused.)
            self.hit(
                "I7",
                format!("the guard refused {rid:?}'s tag as the fixed builder built it: {tag:?}"),
            );
        }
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
        self.note(format!(
            "submit {rid:?} phase {phase:?} deferred {deferred}"
        ));
        self.take_r(out);
    }

    /// A submit on its way reaches the core.
    fn deliver_submit(&mut self) {
        if self.submits.is_empty() {
            return;
        }
        let i = self.rng.below(self.submits.len() as u64) as usize;
        let (rid, op, tag) = self.submits.remove(i);
        self.note(format!("submit of {rid:?} reaches the core"));
        self.submit(rid, op, tag, None);
    }

    /// A buffered write by `owner` to `ino`: the engine's fence first (a
    /// tainted file's data is discarded), then the data is stamped with
    /// the grant held here on the file (N1: any write while one is held and
    /// the data has none).
    fn buffered_write(&mut self, owner: u64, ino: u64) {
        sync(&self.cell, &self.r);
        let now = self.r.clk();
        match self.r.meta.locks().take_discard(ino, now, true) {
            constellation_meta::locks::Discard::Parked => {
                self.fault("buffered_parked");
                return;
            }
            constellation_meta::locks::Discard::Discard { .. } => {
                if self.dirty.remove(&ino).is_some() {
                    self.fault("buffered_discarded");
                }
            }
            constellation_meta::locks::Discard::Publish => {}
        }
        self.note_turns();
        let turn = self.turn_of(ino);
        let locks = self.r.meta.locks();
        let mine: Vec<LocalLock> = locks
            .local_locks(ino)
            .into_iter()
            .filter(|l| l.owner == owner)
            .collect();
        let need = if mine.iter().any(|l| l.write) {
            LockMode::Exclusive
        } else {
            LockMode::Shared
        };
        let held = locks
            .held(ino)
            .filter(|h| h.until > now.honour)
            .map(|h| h.id);
        let d = self.dirty.entry(ino).or_insert(Dirty {
            under: None,
            need,
            turn,
        });
        if d.under.is_none() {
            d.under = held;
            d.turn = turn;
        }
        if need == LockMode::Exclusive {
            d.need = need;
        }
        self.fault("buffered_write");
        self.note(format!("buffered write {ino} owner {owner} under {held:?}"));
    }

    /// The file's buffered data is flushed (write-back, a sync): the fence
    /// (`take_discard`), then the commit, tagged with the grant the data
    /// was written under (in its current lineage; another lineage: the data
    /// is discarded), or, without file tokens, with a caller's per-minter
    /// tag; its scope counts the file until the answer.
    fn data_flush(&mut self, ino: u64) {
        if !self.dirty.contains_key(&ino) {
            return;
        }
        sync(&self.cell, &self.r);
        let now = self.r.clk();
        let clock = self.r.core.config().clock_id;
        let discard = self.r.meta.locks().take_discard(ino, now, false);
        self.note_turns();
        match discard {
            constellation_meta::locks::Discard::Parked => return,
            constellation_meta::locks::Discard::Discard { .. } => {
                self.dirty.remove(&ino);
                self.fault("flush_discarded");
                return;
            }
            constellation_meta::locks::Discard::Publish => {}
        }
        let Some(d) = self.dirty.remove(&ino) else {
            return;
        };
        let tag = if self.file_tokens {
            match d.under {
                None => LockTag::NONE,
                Some(u) => {
                    let locks = self.r.meta.locks();
                    let current = locks
                        .held(ino)
                        .filter(|h| h.until > now.honour && locks.lineage(h.id).contains(&u));
                    let Some(h) = current else {
                        self.fault("flush_stamp_mismatch");
                        return;
                    };
                    LockTag(vec![LockToken::minted(h.id, h.until, now, clock)])
                }
            }
        } else {
            let caller = 5 + self.rng.below(2);
            match self.r.meta.locks().owner_tag(&[caller], now, clock) {
                Ok(t) => t,
                Err(_) => {
                    self.fault("flush_discarded");
                    return;
                }
            }
        };
        let rid = self.rid();
        let captured = d
            .under
            .map(|u| (ino, u, d.need, d.turn))
            .into_iter()
            .collect();
        self.ops.insert(
            rid,
            OpInfo {
                op: setattr_of(ino, 3),
                inos: vec![ino],
                captured,
                tag: tag.clone(),
            },
        );
        self.fault("data_flush");
        self.note(format!("data flush {rid:?} of {ino} tag {tag:?}"));
        self.open_scope(
            rid,
            Kind::DataFlush,
            None,
            tag.clone(),
            &[ino],
            BTreeMap::from([(ino, d.under)]),
        );
        self.submit(rid, setattr_of(ino, 3), tag, None);
    }

    /// Whether `owner` still waits for a write of its own (its unlock waits).
    fn owner_busy(&self, owner: u64) -> bool {
        self.scopes.values().any(|s| s.owner == Some(owner))
    }

    fn tick(&mut self, ms: u64) {
        // (A submit's way to the core takes no time: it arrives before the
        // clock moves, after whatever else the steps since did.)
        while !self.submits.is_empty() {
            self.deliver_submit();
        }
        self.r.advance(ms);
        self.holder.advance(ms);
        sync(&self.cell, &self.r);
        sync(&self.hcell, &self.holder);
        let out = self.rfire();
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
        // (I5′: a captured grant the mirror missed.)
        for op in self.ops.values() {
            for (_, g, _, _) in &op.captured {
                for id in self.lin.get(g).into_iter().flatten().chain([g]) {
                    if n3.meta.locks().get(*id).is_none() {
                        self.lost_in_takeover.insert(*id);
                    }
                }
            }
        }
        self.hcell = clocked(&n3);
        self.holder = n3;
        self.owner = 3;
        self.epoch = 2;
        self.queue.retain(|m| m.to != 1 && m.from != 1);
    }

    /// Ops the core has are queued for replay by rid (the queue a holder
    /// change leaves), now and then, before a restart.
    fn strand_some(&mut self) {
        let mine: Vec<Rid> = self
            .r
            .core
            .clients
            .keys()
            .copied()
            .filter(|rid| self.ops.contains_key(rid) && !self.replays.contains(rid))
            .collect();
        for rid in mine {
            if !self.rng.chance(50) {
                continue;
            }
            let Some(info) = self.ops.get(&rid).cloned() else {
                continue;
            };
            let tag = self
                .scopes
                .get(&rid)
                .map(|s| s.sent.clone())
                .or_else(|| self.copies.get(&rid).and_then(|c| c.last().cloned()))
                .unwrap_or(info.tag);
            if self.r.meta.queue_replay(rid, &info.op, &tag).is_ok() {
                self.fault("replay_queued");
                self.replays.insert(rid);
                self.note(format!("{rid:?} queued for replay, tag {tag:?}"));
            }
        }
    }

    /// An in-process restart of node 2's core (its table stays; the
    /// engine's waiting callers are answered in doubt; submits on their way
    /// to the old core are lost).
    fn restart(&mut self) {
        self.fault("restart");
        self.strand_some();
        self.flushed.clear();
        // (The earlier core's requests: their answers come to no one
        // here, as a lost answer; the engine renews through.)
        self.req_sent.clear();
        self.lane_reqs.clear();
        self.lane = RenewLane::new(i64::MAX / 4);
        self.note("restart".into());
        if !self.submits.is_empty() {
            self.fault("submit_lost");
        }
        self.submits.clear();
        let mut out = super::lockspan::restart_core(&mut self.r);
        self.r.core.lease.cached_holder = Some(self.owner);
        short_hold(&self.r);
        // (The start's drain of the replay queue: `Core::start` arms it.)
        let now = self.r.clk();
        self.r.core.arm_drain(now, &mut out);
        let open: Vec<Rid> = self.scopes.keys().copied().collect();
        for rid in open {
            self.close_scope(rid, true);
        }
        self.flushed.clear();
        sync(&self.cell, &self.r);
        self.take_r(out);
    }

    /// A full restart of node 2: the process is gone (its scopes, buffered
    /// data and local locks with it) and its table starts empty (every
    /// grant dropped, left to its owner's outwait).
    fn full_restart(&mut self) {
        self.fault("full_restart");
        self.strand_some();
        sync(&self.cell, &self.r);
        let now = self.r.clk();
        let open: Vec<Rid> = self.scopes.keys().copied().collect();
        for rid in open {
            if let Some(sc) = self.scopes.remove(&rid) {
                let locks = self.r.meta.locks();
                let last = if sc.sent.is_empty() { sc.tag } else { sc.sent };
                locks.tag_end(&last, false, now);
                adr91::ino_end(locks, &sc.counted, false, None, None, now);
            }
        }
        self.pins.clear();
        self.submits.clear();
        self.dirty.clear();
        self.flushed.clear();
        for ino in [7u64, 8] {
            for owner in [5u64, 6] {
                let _ = self.r.meta.locks().local_release_owner(ino, owner, now);
            }
        }
        for (ino, _) in self.r.meta.locks().held_all() {
            let _ = self.r.meta.locks().drop_held_any(ino);
        }
        self.note_turns();
        self.req_sent.clear();
        self.lane_reqs.clear();
        self.lane = RenewLane::new(i64::MAX / 4);
        self.note("full restart".into());
        let mut out = super::lockspan::restart_core(&mut self.r);
        self.r.core.lease.cached_holder = Some(self.owner);
        short_hold(&self.r);
        // (The start's drain of the replay queue: `Core::start` arms it.)
        let now = self.r.clk();
        self.r.core.arm_drain(now, &mut out);
        sync(&self.cell, &self.r);
        self.take_r(out);
    }

    /// A forward of a write that captured a file's grant waits in the
    /// queue (its scope ended: given up); every local lock on that file
    /// goes; the file's renewals are lost until the owner outwaits its
    /// grant (the others go on); then the forward is delivered: between the
    /// core's gate and the landing, with no local lock held.
    fn lapse_in_transit(&mut self) {
        let pick = self.queue.iter().position(|m| {
            m.to == self.owner
                && matches!(&m.msg, PeerMsg::MutateRequest { rid, settle: false, .. }
                    if !self.scopes.contains_key(rid)
                        && self.ops.get(rid).is_some_and(|o| !o.captured.is_empty()))
        });
        let Some(i) = pick else {
            return;
        };
        let PeerMsg::MutateRequest { rid, .. } = self.queue[i].msg else {
            return;
        };
        let ino = self.ops[&rid].captured[0].0;
        sync(&self.cell, &self.r);
        for owner in [5u64, 6] {
            if !self.owner_busy(owner) {
                let _ = self
                    .r
                    .meta
                    .locks()
                    .local_release_owner(ino, owner, self.r.clk());
            }
        }
        if !self.r.meta.locks().local_locks(ino).is_empty() {
            return;
        }
        self.fault("lapse_in_transit");
        self.note(format!("{ino}'s grant lapses while {rid:?} is queued"));
        let ids: BTreeSet<GrantId> = self
            .r
            .meta
            .locks()
            .held(ino)
            .map(|h| self.lineage_of(h.id))
            .unwrap_or_default();
        let span = self.r.core.lock_ttl_ms() + 2 * self.r.core.lock_margin_ms() + 1_000;
        for _ in 0..span.max(0) / 500 + 1 {
            self.tick(500);
            for m in &mut self.queue {
                if let PeerMsg::LockRenew { entries, .. } = &mut m.msg {
                    entries.retain(|e| !ids.contains(&e.grant));
                }
            }
            // (Bounded: the answers to what is delivered join the queue.)
            let mut j = 0;
            let mut budget = 400;
            while j < self.queue.len() && budget > 0 {
                budget -= 1;
                if matches!(self.queue[j].msg, PeerMsg::MutateRequest { .. }) {
                    j += 1;
                    continue;
                }
                let m = self.queue.remove(j);
                self.queue.insert(0, m);
                let lossy = std::mem::replace(&mut self.lossy, false);
                self.deliver_at(0);
                self.lossy = lossy;
            }
        }
        if ids.iter().any(|id| self.live(*id)) {
            self.fault("lapse_not_reached");
        }
        if let Some(i) = self
            .queue
            .iter()
            .position(|m| matches!(&m.msg, PeerMsg::MutateRequest { rid: r, .. } if *r == rid))
        {
            let lossy = std::mem::replace(&mut self.lossy, false);
            self.deliver_at(i);
            self.lossy = lossy;
        }
    }

    fn step(&mut self, quiet: bool) {
        self.steps += 1;
        let pick = if quiet { 0 } else { self.rng.below(24) };
        match pick {
            0..=2 => {
                let ms = 10 + self.rng.below(400);
                self.note(format!("tick {ms}"));
                self.tick(ms);
            }
            3..=4 => self.deliver_one(),
            5 | 22 => {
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
            10 if self.rng.chance(5) => self.restart(),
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
                let op = OpId(3_000_000 + self.steps);
                let out = self.rstep(Event::Control {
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
                self.node4_asks(ino);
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
            17 => {
                let owner = 5 + self.rng.below(2);
                let ino = 7 + self.rng.below(2);
                self.buffered_write(owner, ino);
            }
            18 => {
                let ino = 7 + self.rng.below(2);
                self.data_flush(ino);
            }
            19 => self.deliver_submit(),
            20 if self.rng.chance(30) => self.lapse_in_transit(),
            21 if self.rng.chance(2) => self.full_restart(),
            23 if self.rng.chance(40) => self.late_grant(),
            _ => self.deliver_one(),
        }
        self.after_step();
    }

    /// Node 4 asks the owner for `ino` exclusively (blocking): the owner
    /// recalls node 2's grant, if it has one recorded.
    fn node4_asks(&mut self, ino: u64) {
        self.note(format!("node 4 asks for {ino}"));
        sync(&self.hcell, &self.holder);
        let sent = self.holder.clk().honour;
        // (A scenario may ask twice in one step.)
        let asked = u64::try_from(self.node4_reqs.len()).expect("a count");
        let req = OpId(4_000_000 + asked);
        self.node4_reqs.insert(req, ino);
        let out = self.holder.step(Event::Peer {
            from: 4,
            msg: PeerMsg::LockRequest {
                req,
                ino,
                mode: LockMode::Exclusive,
                blocking: true,
                sent,
                clock: 1,
                incarnation: 1,
                waited_ms: 0,
            },
        });
        self.take_holder(out);
    }

    /// Takes the queued messages `pick` selects out of the queue.
    fn take_msgs(&mut self, pick: impl Fn(&Msg) -> bool) -> Vec<Msg> {
        let mut taken = Vec::new();
        let mut i = 0;
        while i < self.queue.len() {
            if pick(&self.queue[i]) {
                taken.push(self.queue.remove(i));
            } else {
                i += 1;
            }
        }
        taken
    }

    /// Delivers `m` now, whatever the queue's loss (the scenario decides
    /// what is lost by not delivering it), then checks I8 and I9.
    fn deliver_msg(&mut self, m: Msg) {
        self.queue.insert(0, m);
        let lossy = std::mem::replace(&mut self.lossy, false);
        self.deliver_at(0);
        self.lossy = lossy;
        self.check_inflight();
        self.report_flushes();
    }

    /// I8 and I9, after every step and every delivery of a scenario.
    ///
    /// - I8: while the owner has a live exclusive grant recorded for node 4
    ///   (or any grant, when node 2's is exclusive) on a file, node 2 holds
    ///   no live grant on it that conflicts (two writers). The owner frees
    ///   node 2's record only on its release or after its outwait; node 2's
    ///   window ends before that.
    /// - I9: an id node 2 sent a release for, or any older id of its minter
    ///   on the file, is never installed afterwards (a late answer or a
    ///   push of an in-flight request, once released): a hold new since the
    ///   last look is no older than the newest release of its minter's ids.
    fn check_inflight(&mut self) {
        let now_h = self.r.clk().honour;
        let now_w = self.holder.clk().wait;
        let held = self.r.meta.locks().held_all();
        for g in self.holder.meta.locks().grants_snapshot() {
            if g.node == 2 || g.until <= now_w {
                continue;
            }
            if let Some((_, h)) = held.iter().find(|(i, _)| *i == g.ino) {
                // (A takeover's table never saw what the one before it granted.)
                if h.until > now_h
                    && !self.lost_in_takeover.contains(&h.id)
                    && !self
                        .lineage_of(h.id)
                        .iter()
                        .any(|i| self.lost_in_takeover.contains(i))
                    && (h.mode == LockMode::Exclusive || g.mode == LockMode::Exclusive)
                {
                    self.hit(
                        "I8",
                        format!(
                            "node 2 holds {:?} on {} (until {:?}, now {now_h:?}) while the owner \
                             has {:?} live for node 4 ({:?})",
                            h.id, g.ino, h.until, g.id, g.mode
                        ),
                    );
                }
            }
        }
        let seen: BTreeSet<(u64, GrantId)> = held.iter().map(|(i, h)| (*i, h.id)).collect();
        for (ino, id) in seen
            .difference(&self.held_seen)
            .copied()
            .collect::<Vec<_>>()
        {
            if let Some(floor) = self.released_floor.get(&(ino, id.node)).copied() {
                if id.seq <= floor {
                    self.hit(
                        "I9",
                        format!(
                            "node 2 installed {id:?} on {ino} after it released {} of its \
                             minter's ids on it",
                            floor
                        ),
                    );
                }
            }
        }
        self.held_seen = seen;
    }

    /// Delivers the traffic of a scenario's file, in a random order.
    fn drain_file(&mut self, ino: u64, reqs: &[OpId]) {
        for _ in 0..60 {
            let at: Vec<usize> = self
                .queue
                .iter()
                .enumerate()
                .filter(|(_, m)| self.about(m, ino, reqs))
                .map(|(i, _)| i)
                .collect();
            if at.is_empty() {
                break;
            }
            let i = at[self.rng.below(at.len() as u64) as usize];
            let m = self.queue.remove(i);
            self.deliver_msg(m);
        }
    }

    /// Whether `m` concerns the lock traffic of a scenario's file: its
    /// recalls, releases, requests and answers, and the writes of its
    /// grant's release flush.
    fn about(&self, m: &Msg, ino: u64, reqs: &[OpId]) -> bool {
        let flush_of = |rid: &Rid| {
            self.scopes
                .get(rid)
                .is_some_and(|sc| matches!(sc.kind, Kind::ReleaseFlush { ino: i, .. } if i == ino))
        };
        match &m.msg {
            PeerMsg::LockRecall { ino: i, .. }
            | PeerMsg::LockReleased { ino: i, .. }
            | PeerMsg::LockGranted { ino: i, .. }
            | PeerMsg::LockRequest { ino: i, .. } => *i == ino,
            PeerMsg::LockReply { req, .. } => reqs.contains(req),
            PeerMsg::MutateRequest { rid, .. } => flush_of(rid),
            // (An answer names no rid: any, while the file's flush is open.)
            PeerMsg::MutateReply { .. } => self.scopes.keys().any(flush_of),
            _ => false,
        }
    }

    /// In-flight lock grants (Q-LOCK-LATE-GRANT-OUTWAIT, ADR-89): node 2
    /// asks the owner for a fresh file and its request is served (the
    /// owner records the grant), but the answer stays in flight; node 2
    /// gives the request up (a transport failure: delivery unknown; its
    /// retry is a second request, served or not); then node 4 asks for the
    /// file, so the owner recalls the grant; the answer(s), the recall, a
    /// duplicate of it and the releases are delivered in the order the
    /// variant names, none lost, no time passing. I8 and I9 hold at every
    /// delivery, and (I10) the owner has freed node 2's record and granted
    /// node 4 by the end of it: a late grant is released, not outwaited
    /// (the file is fresh: nothing was ever held there, so nothing may keep
    /// the release back).
    fn late_grant(&mut self) {
        // (Nothing is lost inside it: what it checks is the order.)
        let lossy = std::mem::replace(&mut self.lossy, false);
        // (A takeover happens once a run: rarely here, or most of a run
        // would be the successor's.)
        match self.rng.below(8) {
            6 => self.late_grant_older_id(),
            7 if self.owner == 1 && self.rng.chance(30) => self.late_grant_across_owners(),
            _ => self.late_grant_in_order(),
        }
        self.lossy = lossy;
    }

    /// Node 2 asks for `ino`; its request, taken off the wire.
    fn node2_asks(&mut self, ino: u64, blocking: bool) -> Option<Msg> {
        let op = OpId(5_000_000 + self.steps);
        let out = self.rstep(Event::Control {
            op,
            req: Control::Lock {
                ino,
                mode: LockMode::Exclusive,
                blocking,
                waited_ms: 0,
            },
        });
        self.take_r(out);
        self.lock_request(ino)
    }

    fn lock_request(&mut self, ino: u64) -> Option<Msg> {
        let owner = self.owner;
        self.take_msgs(move |m| {
            m.to == owner && matches!(&m.msg, PeerMsg::LockRequest { ino: i, .. } if *i == ino)
        })
        .into_iter()
        .next()
    }

    /// Node 2's next request for `ino`, once its backoff is over.
    fn next_lock_request(&mut self, ino: u64) -> Option<Msg> {
        for _ in 0..120 {
            if let Some(m) = self.lock_request(ino) {
                return Some(m);
            }
            self.tick(100);
        }
        None
    }

    /// The connection failed under `m`, a request of node 2: delivery
    /// unknown, the op asks again.
    fn give_up(&mut self, m: &Msg) {
        let PeerMsg::LockRequest { req, .. } = &m.msg else {
            return;
        };
        let out = self.rstep(Event::PeerFailed {
            req: *req,
            to: m.to,
            outage: true,
        });
        self.take_r(out);
    }

    /// The owner serves `m`, a request of node 2: the grant it answers with,
    /// taken off the wire.
    fn served(&mut self, m: Msg) -> Option<(GrantId, Msg)> {
        let PeerMsg::LockRequest { req, .. } = m.msg else {
            return None;
        };
        self.deliver_msg(m);
        self.take_msgs(
            move |m| matches!(&m.msg, PeerMsg::LockReply { req: r, .. } if m.to == 2 && *r == req),
        )
        .into_iter()
        .find_map(|m| match &m.msg {
            PeerMsg::LockReply {
                outcome: crate::event::LockOutcome::Granted { id, .. },
                ..
            } => Some((*id, m)),
            _ => None,
        })
    }

    /// Node 4 asks for `ino`; the owner's recall of node 2's grant reaches
    /// node 2, then the answer that carried it, to a request given up; node
    /// 2's release reaches the owner. Whether the owner has granted node 4.
    fn released_unheld(&mut self, ino: u64, answer: Msg) -> bool {
        self.node4_asks(ino);
        for m in self.take_msgs(move |m| {
            m.to == 2 && matches!(&m.msg, PeerMsg::LockRecall { ino: i, .. } if *i == ino)
        }) {
            self.deliver_msg(m);
        }
        self.deliver_msg(answer);
        for m in self.take_msgs(
            move |m| matches!(&m.msg, PeerMsg::LockReleased { ino: i, .. } if m.to != 2 && *i == ino),
        ) {
            self.deliver_msg(m);
        }
        let grants = self.holder.meta.locks().grants_snapshot();
        grants.iter().any(|g| g.ino == ino && g.node == 4)
    }

    /// A given-up request overtaken by its retry: the owner answers the
    /// retry with A and the late copy of the first with B, which continues A.
    /// B is recalled and released unheld, the owner grants node 4, and only
    /// then A's answer reaches the retry, which still waits for it.
    fn late_grant_older_id(&mut self) {
        let ino = 100 + self.late_n;
        self.late_n += 1;
        self.note(format!("late grant scenario older id on {ino}"));
        let ready = (|| {
            let first = self.node2_asks(ino, false)?;
            self.give_up(&first);
            let retry = self.next_lock_request(ino)?;
            let (a, answer_a) = self.served(retry)?;
            let (b, answer_b) = self.served(first)?;
            (a.node == b.node && a.seq < b.seq && self.released_unheld(ino, answer_b))
                .then_some(answer_a)
        })();
        let Some(answer_a) = ready else {
            self.fault("late_grant_older_id_unready");
            return;
        };
        self.fault("late_grant_older_id");
        self.deliver_msg(answer_a);
    }

    /// Node 1 pushes A to node 2, whose request waited, and is replaced; the
    /// push is still in flight. The successor has A's record; it answers node
    /// 2's next request with C, its own id. That request is given up, C is
    /// recalled and released unheld, the successor grants node 4, and only
    /// then node 1's push finds node 2's op, which still waits.
    fn late_grant_across_owners(&mut self) {
        let ino = 100 + self.late_n;
        self.late_n += 1;
        self.note(format!("late grant scenario across owners on {ino}"));
        let ready = (|| {
            self.node4_asks(ino);
            let first = self.node2_asks(ino, true)?;
            self.deliver_msg(first);
            // The owner holds the reply a moment, then says `Waiting`: only
            // then is the grant a push.
            self.tick(300);
            for m in
                self.take_msgs(move |m| matches!(&m.msg, PeerMsg::LockReply { .. } if m.to == 2))
            {
                self.deliver_msg(m);
            }
            let grants = self.holder.meta.locks().grants_snapshot();
            let held = grants.iter().find(|g| g.ino == ino && g.node == 4)?.id;
            let out = self.holder.step(Event::Peer {
                from: 4,
                msg: PeerMsg::LockReleased {
                    ino,
                    grant: held,
                    position: constellation_meta::Position::ZERO,
                },
            });
            self.take_holder(out);
            let push = self
                .take_msgs(
                    move |m| matches!(&m.msg, PeerMsg::LockGranted { ino: i, .. } if m.to == 2 && *i == ino),
                )
                .into_iter()
                .next()?;
            self.mirror = self.holder.meta.locks().grants_snapshot();
            self.takeover();
            let second = self.next_lock_request(ino)?;
            let copy = second.clone();
            let (c, answer_c) = self.served(second)?;
            self.give_up(&copy);
            self.next_lock_request(ino)?;
            (c.node == 3 && self.released_unheld(ino, answer_c)).then_some(push)
        })();
        let Some(push) = ready else {
            self.fault("late_grant_across_owners_unready");
            return;
        };
        self.fault("late_grant_across_owners");
        // (Straight to node 2: the model's wire drops what a replaced owner
        // sent, a real one may still bring it.)
        let out = self.rstep(Event::Peer {
            from: 1,
            msg: push.msg,
        });
        self.take_r(out);
        self.check_inflight();
    }

    fn late_grant_in_order(&mut self) {
        let ino = 100 + self.late_n;
        self.late_n += 1;
        let variant = self.rng.below(6);
        self.note(format!("late grant scenario {variant} on {ino}"));
        let owner = self.owner;
        let op = OpId(5_000_000 + self.steps);
        let out = self.rstep(Event::Control {
            op,
            req: Control::Lock {
                ino,
                mode: LockMode::Exclusive,
                blocking: false,
                waited_ms: 0,
            },
        });
        self.take_r(out);
        let is_req = move |m: &Msg| {
            m.to == owner && matches!(&m.msg, PeerMsg::LockRequest { ino: i, .. } if *i == ino)
        };
        let Some(m1) = self.take_msgs(is_req).into_iter().next() else {
            self.fault("late_grant_no_request");
            return;
        };
        let PeerMsg::LockRequest { req: req1, .. } = m1.msg else {
            return;
        };
        self.deliver_msg(m1);
        let answers_of = move |reqs: Vec<OpId>| {
            move |m: &Msg| {
                m.to == 2
                    && match &m.msg {
                        PeerMsg::LockReply { req, .. } => reqs.contains(req),
                        PeerMsg::LockGranted { ino: i, .. } => *i == ino,
                        _ => false,
                    }
            }
        };
        let reply1 = self.take_msgs(answers_of(vec![req1]));
        let granted = reply1.iter().any(|m| {
            matches!(
                &m.msg,
                PeerMsg::LockReply {
                    outcome: crate::event::LockOutcome::Granted { .. },
                    ..
                } | PeerMsg::LockGranted {
                    outcome: crate::event::LockOutcome::Granted { .. },
                    ..
                }
            )
        });
        if !granted {
            self.fault("late_grant_not_granted");
            self.queue.extend(reply1);
            return;
        }
        // The request is given up: delivery unknown, a retry is sent.
        let out = self.rstep(Event::PeerFailed {
            req: req1,
            to: owner,
            outage: true,
        });
        self.take_r(out);
        let mut m2 = self.take_msgs(is_req).into_iter().next();
        // (The retry waits for its backoff: time passes, nothing is
        // delivered, and the owner's record outlasts it.)
        for _ in 0..30 {
            if m2.is_some() || variant < 3 {
                break;
            }
            self.tick(100);
            m2 = self.take_msgs(is_req).into_iter().next();
        }
        let mut reqs = vec![req1];
        if let Some(Msg {
            msg: PeerMsg::LockRequest { req, .. },
            ..
        }) = &m2
        {
            reqs.push(*req);
        }
        let recalls = |w: &mut World| {
            w.take_msgs(move |m| {
                m.to == 2 && matches!(&m.msg, PeerMsg::LockRecall { ino: i, .. } if *i == ino)
            })
        };
        // (Which of the variants find their second request.)
        let variant = if m2.is_none() && variant >= 3 {
            self.fault("late_grant_no_retry");
            variant % 3
        } else {
            variant
        };
        self.fault("late_grant");
        match variant {
            // The answer first, then the recall.
            0 => {
                for m in reply1 {
                    self.deliver_msg(m);
                }
                self.node4_asks(ino);
            }
            // The recall first (and again), then the answer.
            1 | 2 => {
                self.node4_asks(ino);
                for m in recalls(self) {
                    if variant == 2 {
                        self.deliver_msg(m.clone());
                    }
                    self.deliver_msg(m);
                }
                for m in reply1 {
                    self.deliver_msg(m);
                }
            }
            // The retry is served too: its answer installs, the older
            // one comes after (or the other way round).
            3 => {
                let m2 = m2.expect("variant 3 has its retry");
                self.deliver_msg(m2);
                let reply2 = self.take_msgs(answers_of(reqs.clone()));
                let (first, second) = if self.rng.chance(50) {
                    (reply2, reply1)
                } else {
                    (reply1, reply2)
                };
                for m in first.into_iter().chain(second) {
                    self.deliver_msg(m);
                }
                self.node4_asks(ino);
            }
            // The retry is served; the recall (naming the newer id) comes
            // before either answer.
            4 => {
                let m2 = m2.expect("variant 4 has its retry");
                self.deliver_msg(m2);
                let reply2 = self.take_msgs(answers_of(reqs.clone()));
                self.node4_asks(ino);
                for m in recalls(self) {
                    self.deliver_msg(m);
                }
                let (first, second) = if self.rng.chance(50) {
                    (reply2, reply1)
                } else {
                    (reply1, reply2)
                };
                for m in first.into_iter().chain(second) {
                    self.deliver_msg(m);
                }
            }
            // The recall of the first id and its answer: released unheld.
            // The retry (sent before that) is served after, but before the
            // release reaches the owner: its answer comes to a node that
            // has released since.
            _ => {
                let m2 = m2.expect("variant 5 has its retry");
                self.node4_asks(ino);
                for m in recalls(self) {
                    self.deliver_msg(m);
                }
                for m in reply1 {
                    self.deliver_msg(m);
                }
                let releases = self.take_msgs(move |m| {
                    m.to == owner
                        && matches!(&m.msg, PeerMsg::LockReleased { ino: i, .. } if *i == ino)
                });
                self.deliver_msg(m2);
                let reply2 = self.take_msgs(answers_of(reqs.clone()));
                for m in releases {
                    self.deliver_msg(m);
                }
                for m in reply2 {
                    self.deliver_msg(m);
                }
            }
        }
        // Everything else of the file's traffic (the releases, their
        // flushes, the grant to node 4), in a random order, none lost.
        self.drain_file(ino, &reqs);
        if (3..=4).contains(&variant) {
            // An answer that installed (its request was alive) is released
            // by the node's own flush and release, which wait for the
            // lease read the model does not time (I3 covers that): only
            // I8 and I9 judge what follows.
            self.fault("late_grant_installed");
            return;
        }
        let grants = self.holder.meta.locks().grants_snapshot();
        let node2 = grants.iter().any(|g| g.ino == ino && g.node == 2);
        let node4 = grants.iter().any(|g| g.ino == ino && g.node == 4);
        if node4 && !node2 {
            self.fault("late_grant_prompt");
        } else {
            self.hit(
                "I10",
                format!(
                    "variant {variant}: after the answers, the recall and the releases of {ino} \
                     were delivered with no time passing, the owner still records node 2's grant \
                     ({node2}) or has none for node 4 ({node4}): {grants:?}"
                ),
            );
        }
    }

    fn after_step(&mut self) {
        self.check_inflight();
        self.report_flushes();
        self.check_registered();
        self.note_lineage();
        self.note_turns();
        let now_h = self.r.clk().honour.0;
        self.pins.retain(|p| p.until_h > now_h);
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
        let scopes: Vec<Rid> = self.scopes.keys().copied().collect();
        let clients: Vec<Rid> = self.r.core.clients.keys().copied().collect();
        let orphans: Vec<Rid> = locks
            .registered_ops()
            .into_iter()
            .filter(|rid| {
                !clients.contains(rid)
                    && !self
                        .r
                        .core
                        .lk
                        .rotation_deferred
                        .iter()
                        .any(|d| d.rid == *rid)
            })
            .collect();
        (held
            || rotating
            || flushing > 0
            || waiting > 0
            || !stuck.is_empty()
            || !gates
            || !scopes.is_empty()
            || !clients.is_empty()
            || !orphans.is_empty()
            || !self.submits.is_empty())
        .then(|| {
            format!(
                "held writes {held}, rotations {rotating}, flushing {flushing}, release waits \
                 {waiting}, recalled idle or releasing {stuck:?}, gates left {}, open scopes \
                 {scopes:?}, ops in the core {clients:?}, registrations of no op {orphans:?}, \
                 submits on their way {}",
                !gates,
                self.submits.len()
            )
        })
    }
}

/// `setattr(ino)` (`mark`: a write's, a release flush's or a data flush's).
fn setattr_of(ino: u64, mark: i64) -> MutateOp {
    MutateOp::Setattr {
        ino,
        mode: None,
        uid: None,
        gid: None,
        size: None,
        atime_ns: None,
        mtime_ns: Some(mark),
    }
}

/// File `from`'s name renamed over file `to`'s (it mutates both: the
/// moved file and the victim).
fn rename(from: u64, to: u64) -> MutateOp {
    MutateOp::Rename {
        parent: ROOT_INO,
        name: format!("f{from}"),
        new_parent: ROOT_INO,
        new_name: format!("f{to}"),
        noreplace: false,
    }
}

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

/// One seed: the random steps, then the quiet phase (I3). Its steps,
/// doubts, faults and hits.
fn run_seed(seed: u64, steps: u64) -> World {
    let mut w = World::new(seed);
    for _ in 0..steps {
        w.step(false);
    }
    // Quiet: nothing dropped, duplicated or failed, no new op; deliver
    // all and let time run. Everything held ends (I3).
    w.lossy = false;
    let bound_ms = 4 * w.r.core.dl_t().client_deadline + 120_000;
    let mut waited = 0;
    loop {
        while !w.submits.is_empty() {
            w.deliver_submit();
        }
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
    // (First sends under a superseded id whose op the model lost track of:
    // a restart took its scope. Counted.)
    for _ in 0..w.superseded.len() {
        w.fault("superseded_unresolved");
    }
    w
}

/// The invariant a failed seed's panic names.
fn invariant_of(msg: &str) -> &'static str {
    [
        "I1:", "I2:", "I3:", "I4(", "I5'", "I6", "I7", "I8", "I9", "I10",
    ]
    .into_iter()
    .find(|k| msg.contains(k))
    .unwrap_or("panic")
}

#[test]
fn lockspan_model_random_rotations_keep_the_invariants() {
    let start = env_u64("LOCKSPAN_MODEL_START", 0);
    let seeds = env_u64("LOCKSPAN_MODEL_SEEDS", 20);
    let steps = env_u64("LOCKSPAN_MODEL_STEPS", 600);
    let report = env_u64("LOCKSPAN_MODEL_REPORT", 0) != 0;
    let mut total = 0;
    let mut faults: BTreeMap<&'static str, u64> = BTreeMap::new();
    let mut hits: BTreeMap<&'static str, u64> = BTreeMap::new();
    let mut hit_seeds: BTreeMap<&'static str, u64> = BTreeMap::new();
    let mut first: BTreeMap<&'static str, String> = BTreeMap::new();
    let mut doubts = 0;
    let quiet = report.then(|| {
        let prev = std::panic::take_hook();
        std::panic::set_hook(Box::new(|_| {}));
        prev
    });
    for seed in start..start + seeds {
        if !report {
            let w = run_seed(seed, steps);
            doubts += w.doubted.len();
            total += w.steps;
            for (k, v) in &w.faults {
                *faults.entry(k).or_insert(0) += v;
            }
            continue;
        }
        match std::panic::catch_unwind(|| run_seed(seed, steps)) {
            Ok(w) => {
                doubts += w.doubted.len();
                total += w.steps;
                for (k, v) in &w.faults {
                    *faults.entry(k).or_insert(0) += v;
                }
                for (k, v) in &w.hits {
                    *hits.entry(k).or_insert(0) += v;
                    *hit_seeds.entry(k).or_insert(0) += 1;
                }
                for (k, v) in w.first_hit {
                    first.entry(k).or_insert(v);
                }
            }
            Err(e) => {
                let msg = e
                    .downcast_ref::<String>()
                    .cloned()
                    .or_else(|| e.downcast_ref::<&str>().map(|s| (*s).to_string()))
                    .unwrap_or_default();
                let inv = invariant_of(&msg);
                *hits.entry(inv).or_insert(0) += 1;
                *hit_seeds.entry(inv).or_insert(0) += 1;
                first.entry(inv).or_insert_with(|| {
                    let mut m = format!("seed {seed}: {}", msg.lines().next().unwrap_or(""));
                    m.truncate(600);
                    m
                });
            }
        }
    }
    if let Some(prev) = quiet {
        std::panic::set_hook(prev);
    }
    eprintln!(
        "LOCKSPAN-MODEL seeds {start}..{} steps {total} doubts {doubts} file_tokens {} guard {} \
         deliver {} hits {hits:?} hit_seeds {hit_seeds:?} faults {faults:?}",
        start + seeds,
        env_u64("LOCKSPAN_MODEL_FILE_TOKENS", 1),
        env_u64(
            "LOCKSPAN_MODEL_GUARD",
            u64::from(env_u64("LOCKSPAN_MODEL_FILE_TOKENS", 1) != 0)
        ),
        env_u64("LOCKSPAN_MODEL_DELIVER_PCT", 30),
    );
    for (k, v) in &first {
        eprintln!("LOCKSPAN-MODEL first {k}: {v}");
    }
}

/// An answer to a live request is refused once another id of the record it was
/// made from was released unheld (I8, I9), whichever guard does it: see the
/// scenarios. (Reached in the random runs too; here in every one.)
#[test]
fn an_answer_in_flight_across_an_unheld_release_is_never_installed() {
    let mut reached: BTreeMap<&'static str, u64> = BTreeMap::new();
    for seed in 0..8 {
        for across in [false, true] {
            let mut w = World::new(seed);
            w.lossy = false;
            if across {
                w.late_grant_across_owners();
            } else {
                w.late_grant_older_id();
            }
            for (k, v) in &w.faults {
                *reached.entry(k).or_insert(0) += v;
            }
        }
    }
    for scenario in ["late_grant_older_id", "late_grant_across_owners"] {
        assert_eq!(reached.get(scenario), Some(&8), "{scenario}: {reached:?}");
    }
}
