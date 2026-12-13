//! ADR-86 (Q-LOCK-DOUBT-HOLD-SPAN): a tagged op of this node left in doubt
//! holds new lock owners back while the core has it (a level hold, not a
//! timed one), and when the core ends it in doubt its grants are rotated:
//! the owner re-affirms each under a new id minted over its record, so a
//! late copy of the op (an inbox batch whose tombstone failed, a forward
//! delayed in transit) finds the old id dead, and new owners on the inodes
//! the op mutates wait until then. A child of `tests`; node 1 (the root,
//! `pair`'s holder) mints the grants, node 2 holds them.
//!
//! Approximations, stated per test: L1 records the op's inbox batch on its
//! client entry by hand (the inbox route records a key at its PUT); a batch
//! copy is judged by the owner's `check_tag_at_write` with no receipt, the
//! check every drain runs, not through a drain.

use super::qsla::{answer, deadline_timer, fire_due, settle_asks};
use super::*;
use constellation_meta::locks::{
    Grant, GrantId, HeldGrant, LocalLock, LocalOutcome, LockMode, LockTag, LockToken,
};

type Cell = std::sync::Arc<std::sync::Mutex<Now>>;

fn held_of(r: &Harness, id: GrantId) -> HeldGrant {
    HeldGrant {
        id,
        mode: LockMode::Exclusive,
        until: hm(r.now.plus(10_000_000)),
        renew_at: hm(r.now.plus(5_000_000)),
        owner: 1,
        recalled: false,
        position: constellation_meta::Position::ZERO,
        renewing: None,
        releasing: false,
        first_use: false,
        idle_since: None,
        installed: hm(r.now),
        lapsing: None,
        written: false,
        route: Some(1),
    }
}

/// The table reads the harness's clock, as the daemon's and the sim's do.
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

/// Owner `owner` asks for a write lock on `ino`, range `start..=end`.
fn lock(h: &Harness, cell: &Cell, ino: u64, owner: u64, (start, end): (u64, u64)) -> LocalOutcome {
    sync(cell, h);
    h.meta.locks().local_set(
        ino,
        LocalLock {
            owner,
            pid: 1,
            pid_start: 0,
            write: true,
            start,
            end,
        },
        h.clk(),
    )
}

fn setattr(ino: u64) -> MutateOp {
    MutateOp::Setattr {
        ino,
        mode: None,
        uid: None,
        gid: None,
        size: None,
        atime_ns: None,
        mtime_ns: Some(1),
    }
}

/// The rotation renewals in `out`: (to, req, the rotated entry).
pub(super) fn rotations(out: &[Action]) -> Vec<(NodeId, OpId, crate::event::LockRenewEntry)> {
    sends(out)
        .into_iter()
        .filter_map(|(to, m)| match m {
            PeerMsg::LockRenew { req, entries, .. } => {
                entries.iter().find(|e| e.rotate).map(|e| (to, *req, *e))
            }
            _ => None,
        })
        .collect()
}

/// Fire every timer due at `h`'s clock, on the wait clock and the honour
/// clock (the lock renewal tick is on the latter).
pub(super) fn fire_all(h: &mut Harness) -> Vec<Action> {
    let now = h.clk();
    let due: Vec<TimerId> = h
        .core
        .timers
        .iter()
        .filter(|(_, (_, at))| match at {
            TimerAt::Wait(w) => *w <= now.wait,
            TimerAt::Honour(x) => *x <= now.honour,
        })
        .map(|(id, _)| *id)
        .collect();
    let mut all = Vec::new();
    for id in due {
        all.extend(h.step(Event::Timer { id }));
    }
    all
}

/// Run `h` on in 10 ms steps for up to `ms`, firing what is due, until a
/// rotation renewal leaves.
fn until_rotation(
    h: &mut Harness,
    cell: &Cell,
    ms: u64,
) -> Option<(NodeId, OpId, crate::event::LockRenewEntry)> {
    for _ in 0..ms / 10 {
        h.advance(10);
        sync(cell, h);
        let out = fire_all(h);
        if let Some(r) = rotations(&out).into_iter().next() {
            return Some(r);
        }
    }
    None
}

/// Node 1's answer to node 2's renewal `req` of `entry` (stepped at node 1).
fn owner_answers(
    holder: &mut Harness,
    hcell: &Cell,
    req: OpId,
    entry: crate::event::LockRenewEntry,
    sent: HonourMs,
) -> PeerMsg {
    sync(hcell, holder);
    let out = holder.step(Event::Peer {
        from: 2,
        msg: PeerMsg::LockRenew {
            req,
            entries: vec![entry],
            sent,
            clock: 2,
        },
    });
    sends(&out)
        .into_iter()
        .find_map(|(to, m)| {
            (to == 2 && matches!(m, PeerMsg::LockRenewed { .. })).then(|| m.clone())
        })
        .unwrap_or_else(|| panic!("node 1 did not answer the renewal: {out:?}"))
}

fn renewed_id(msg: &PeerMsg) -> GrantId {
    match msg {
        PeerMsg::LockRenewed { results, .. } => match results.first() {
            Some((_, _, crate::event::LockRenewResult::Ok { id, .. })) => *id,
            other => panic!("not renewed: {other:?}"),
        },
        other => panic!("{other:?}"),
    }
}

/// Run until the core no longer has `rid`, firing what is due and
/// answering nothing (its forward and settle never reach node 1).
fn until_finished(h: &mut Harness, cell: &Cell, rid: Rid) -> Vec<Action> {
    let limit = 4 * h.core.dl_t().client_deadline;
    let mut all = Vec::new();
    let mut waited = 0;
    while h.core.clients.contains_key(&rid) {
        assert!(
            waited < limit,
            "{rid:?} still in the core after {waited} ms"
        );
        h.advance(10);
        waited += 10;
        sync(cell, h);
        all.extend(fire_all(h));
    }
    all
}

struct Doubt {
    holder: Harness,
    hcell: Cell,
    r: Harness,
    cell: Cell,
    /// The grants node 1 minted for node 2 on inodes 7 and 8.
    gx: GrantId,
    gy: GrantId,
    tag: LockTag,
    /// The op's first forward to node 1, never delivered (held in transit).
    fwd: PeerMsg,
}

/// Node 2 holds grants on files 7 (`gx`) and 8 (`gy`) minted by the root,
/// node 1; its writer (owner 5) holds a lock on both and a co-holder (owner
/// 6) one on another range of 7. The writer writes file `op_ino` under the
/// token of `token_of` (a tag names one grant per minter: possibly another
/// file's). Nothing reaches node 1: the op ends in doubt, unsettled.
/// `scope_open`: the writer's tag scope stays open past the in-doubt end
/// (it was waiting, not interrupted: `tag_end` after the answer); else it
/// gave up at once (an interrupt, the soft timeout).
fn doubted(op_ino: u64, token_of: u64, scope_open: bool) -> Doubt {
    doubted_with(op_ino, token_of, scope_open, false)
}

/// [`doubted`]; `drop_token_grant`: right after the submit (the writer gave
/// up and unlocked the token's file), the token's grant leaves this node
/// unreleased (as a recalled doubted grant does), before the in-doubt end.
fn doubted_with(op_ino: u64, token_of: u64, scope_open: bool, drop_token_grant: bool) -> Doubt {
    doubted_full(op_ino, token_of, scope_open, drop_token_grant, false).0
}

/// [`doubted_with`]; `behind`: before the in-doubt end, a co-holder (owner
/// 6) submits a write of the same file under the same token, held at the
/// core's gate behind the doubted op: its rid, and the actions from the
/// in-doubt end on.
fn doubted_full(
    op_ino: u64,
    token_of: u64,
    scope_open: bool,
    drop_token_grant: bool,
    behind: bool,
) -> (Doubt, Option<Rid>, Vec<Action>) {
    let (mut holder, mut r) = pair();
    holder
        .core
        .locks_start(holder.clk(), &holder.meta, &mut Vec::new());
    r.core.locks_start(r.clk(), &r.meta, &mut Vec::new());
    let hcell = clocked(&holder);
    let cell = clocked(&r);
    let until = holder.clk().wait.plus(10_000_000);
    let gx = holder
        .meta
        .locks()
        .grant(1, 2, 7, LockMode::Exclusive, until, 0);
    let gy = holder
        .meta
        .locks()
        .grant(1, 2, 8, LockMode::Exclusive, until, 0);
    r.meta.locks().install_held(7, held_of(&r, gx));
    r.meta.locks().install_held(8, held_of(&r, gy));
    assert_eq!(lock(&r, &cell, 7, 5, (0, 9)), LocalOutcome::Done);
    assert_eq!(lock(&r, &cell, 8, 5, (0, 9)), LocalOutcome::Done);
    assert_eq!(lock(&r, &cell, 7, 6, (20, 29)), LocalOutcome::Done);
    let grant = if token_of == 7 { gx } else { gy };
    let tag = LockTag(vec![LockToken::window(grant, 500)]);
    let rid = r.rid(1);
    sync(&cell, &r);
    r.meta.locks().tag_begin(&tag, r.clk());
    let out = r.step(Event::Submit {
        policy: Policy::Client,
        rid,
        op: setattr(op_ino),
        tag: tag.clone(),
    });
    let fwd = sends(&out)
        .into_iter()
        .find_map(|(to, m)| {
            (to == 1 && matches!(m, PeerMsg::MutateRequest { .. })).then(|| m.clone())
        })
        .unwrap_or_else(|| panic!("no forward to node 1: {out:?}"));
    assert!(
        r.meta.locks().has_op(rid),
        "the core's tagged op is registered"
    );
    if !scope_open {
        r.meta.locks().pin_in_doubt(&tag, Some(rid));
        r.meta.locks().tag_end(&tag, true, r.clk());
    }
    if drop_token_grant {
        let _woke = r.meta.locks().local_unlock(token_of, 5, 0, 9, r.clk());
        assert!(r.meta.locks().drop_unreleased(token_of, grant));
        assert!(r.meta.locks().held(token_of).is_none());
    }
    let second = behind.then(|| {
        // Submitted late in the doubted op's own attempts, so that its own
        // deadline comes after that op's finish.
        let dl = r.core.dl_t();
        let lead = dl.client_deadline.saturating_sub(dl.settle_window);
        let mut waited = 0;
        while waited + 300 < lead && r.core.clients.contains_key(&rid) {
            r.advance(10);
            waited += 10;
            sync(&cell, &r);
            let _ = fire_all(&mut r);
        }
        assert!(r.core.clients.contains_key(&rid), "finished too early");
        if drop_token_grant {
            // (Nothing held here any more: file 7's grant goes too.)
            sync(&cell, &r);
            let _woke = r.meta.locks().local_unlock(7, 5, 0, 9, r.clk());
            let _woke = r.meta.locks().local_unlock(7, 6, 20, 29, r.clk());
            assert!(r.meta.locks().drop_unreleased(7, gx));
        }
        let rid2 = r.rid(2);
        sync(&cell, &r);
        r.step(Event::Submit {
            policy: Policy::Client,
            rid: rid2,
            op: setattr(op_ino),
            tag: tag.clone(),
        });
        rid2
    });
    let end = until_finished(&mut r, &cell, rid);
    assert!(
        replies(&end)
            .iter()
            .any(|(x, a)| *x == rid && matches!(a, ClientReply::InDoubt)),
        "not ended in doubt: {end:?}"
    );
    assert!(!r.meta.locks().has_op(rid), "unregistered at the finish");
    (
        Doubt {
            holder,
            hcell,
            r,
            cell,
            gx,
            gy,
            tag,
            fwd,
        },
        second,
        end,
    )
}

/// The tag as an inbox batch carries it: no receipt (judged exactly or
/// refused).
fn batch_copy(tag: &LockTag) -> LockTag {
    let mut t = tag.clone();
    for k in &mut t.0 {
        k.recv = None;
    }
    t
}

/// L1: the engine gives up on a tagged write at once (an interrupt, the soft
/// timeout), so main's timed hold runs `attempts + settle_cap_span` from the
/// submit. The op also sits in an inbox batch. Its settle's tombstone never
/// lands, the withdrawal gives up at `f + w` into the settle and re-bases
/// the cap, and node 1 holds the settle with an outwait up to that cap.
/// Past the timed hold's end the core still runs the settle: the next turn
/// still waits (level hold). Red on main (`Done`).
#[test]
fn lockspan_l1_the_next_turn_waits_past_a_withdrawal_give_up() {
    let (_holder, mut r) = pair();
    r.core.locks_start(r.clk(), &r.meta, &mut Vec::new());
    let cell = clocked(&r);
    let id = GrantId { node: 1, seq: 1 };
    r.meta.locks().install_held(7, held_of(&r, id));
    let tag = LockTag(vec![LockToken::window(id, 500)]);
    let rid = r.rid(1);
    sync(&cell, &r);
    r.meta.locks().tag_begin(&tag, r.clk());
    let out = r.step(Event::Submit {
        policy: Policy::Client,
        rid,
        op: r.create("x"),
        tag: tag.clone(),
    });
    let first = deadline_timer(&r, &out);
    let since = r.clk().wait;
    r.meta.locks().pin_in_doubt(&tag, Some(rid));
    r.meta.locks().tag_end(&tag, true, r.clk());
    // (Approximation) the op's batch, recorded at its PUT.
    r.core.clients.get_mut(&rid).expect("op").inbox_keys.push(
        constellation_store_s3::inbox::InboxKey {
            epoch: 1,
            node: 2,
            n: 1,
        },
    );
    let dl = r.core.dl_t();
    r.advance(dl.attempts);
    let out = r.step(Event::Timer { id: first });
    for (to, req) in settle_asks(&out) {
        if to == 1 {
            answer(&mut r, 1, req, held_outwait());
        }
    }
    let c = &r.core.clients[&rid];
    assert!(c.settle && c.withdraw.is_some(), "{c:?}");
    let began = c.settle_began;
    held_for(&mut r, rid, dl.inbox_read_fresh + dl.settle_window + 20);
    let c = r.core.clients.get(&rid).expect("the settle runs on");
    assert!(
        c.settle_withdraw_failed,
        "the withdrawal did not give up: {c:?}"
    );
    assert!(
        c.settle_cap.since(began) > dl.settle_cap_span as i64,
        "the cap was not re-based: {c:?}"
    );
    let hold_end = since.plus(dl.attempts + dl.settle_cap_span);
    let left = u64::try_from(hold_end.since(r.clk().wait)).expect("before the hold's end");
    held_for(&mut r, rid, left - left % 10 + 10);
    assert!(r.clk().wait > hold_end);
    let c = r
        .core
        .clients
        .get(&rid)
        .expect("the settle still runs past the hold");
    assert!(c.settle_until > r.clk().wait, "{c:?}");
    assert_eq!(
        lock(&r, &cell, 7, 9, (0, 9)),
        LocalOutcome::Predecessor,
        "a new owner went on while the core still settles the op and its batch is live"
    );
}

fn held_outwait() -> MutateOutcome {
    MutateOutcome::Held {
        retry_ms: 10,
        outwait_ms: Some(10_000_000),
        lost_chunk: false,
        releasing: false,
        yours: false,
        kind: constellation_meta::HoldKind::Plain,
    }
}

/// Run on by `ms` answering every settle ask to node 1 `Held` with an
/// outwait, leaving every S3 op (the tombstones among them) unanswered.
fn held_for(h: &mut Harness, rid: Rid, ms: u64) {
    for _ in 0..ms / 10 {
        h.advance(10);
        let out = fire_due(h);
        for (to, req) in settle_asks(&out) {
            if to == 1 && h.core.clients.contains_key(&rid) {
                answer(h, 1, req, held_outwait());
            }
        }
    }
}

/// L2 (U1/U2 after the finish): the writer was still waiting under its lock
/// when the core ended its write in doubt. The core notes the doubt itself
/// (the engine never did), and a new owner on the file waits, also with a
/// co-holder there, until the grant is rotated. The rotation leaves only
/// once the op's own scope and a publication under the grant are over;
/// then node 1 re-affirms the grant under a new id, minted over its record:
/// a batch copy of the write (no receipt) that passed exactly before is
/// refused from then on. Node 2 goes on under the new id (the old one in
/// its lineage). Red on main: the new owner is `Done` at once.
#[test]
fn lockspan_l2_a_new_owner_waits_for_the_rotation_and_the_old_id_dies() {
    let mut d = doubted(7, 7, true);
    assert!(
        d.r.meta.locks().doubt_of(d.gx).is_some(),
        "the core noted the doubt itself"
    );
    sync(&d.cell, &d.r);
    let _woke = d.r.meta.locks().local_unlock(7, 5, 0, 9, d.r.clk());
    assert_eq!(
        lock(&d.r, &d.cell, 7, 9, (0, 9)),
        LocalOutcome::Predecessor,
        "a new owner went on before the grant was rotated"
    );
    // The op's own scope is still open (its caller has not seen the answer
    // yet): no reason to wait, the core has finished the op.
    let (to, req, entry) =
        until_rotation(&mut d.r, &d.cell, 200).expect("no rotation soon after the in-doubt end");
    sync(&d.cell, &d.r);
    d.r.meta.locks().tag_end(&d.tag, true, d.r.clk());
    assert_eq!((to, entry.grant, entry.ino), (1, d.gx, 7));
    assert!(
        until_rotation(&mut d.r, &d.cell, 300).is_none(),
        "a second rotation while one is outstanding"
    );
    assert_eq!(
        lock(&d.r, &d.cell, 7, 9, (0, 9)),
        LocalOutcome::Predecessor,
        "a new owner went on while the rotation is outstanding"
    );
    // At the owner, before: a batch copy of the write passes exactly.
    let copy = batch_copy(&d.tag);
    sync(&d.hcell, &d.holder);
    assert_eq!(
        d.holder
            .meta
            .locks()
            .check_tag_at_write(&copy, d.holder.clk()),
        Ok(())
    );
    d.holder.meta.locks().unpin(&copy);
    let reply = owner_answers(&mut d.holder, &d.hcell, req, entry, d.r.clk().honour);
    let new = renewed_id(&reply);
    assert_ne!(new, d.gx, "re-affirmed under the same id");
    assert_eq!(d.holder.core.stats.lock_rotations_served, 1);
    assert!(d.holder.meta.locks().get(d.gx).is_none());
    assert!(
        d.holder
            .meta
            .locks()
            .check_tag_at_write(&copy, d.holder.clk())
            .is_err(),
        "the batch copy still passes after the rotation"
    );
    sync(&d.cell, &d.r);
    d.r.step(Event::Peer {
        from: 1,
        msg: reply,
    });
    let h = d.r.meta.locks().held(7).expect("held");
    assert_eq!(h.id, new);
    assert!(d.r.meta.locks().lineage(new).contains(&d.gx));
    // (Counted done at the next renewal tick.)
    for _ in 0..200 {
        if d.r.core.stats.lock_rotations_done > 0 {
            break;
        }
        d.r.advance(10);
        sync(&d.cell, &d.r);
        fire_all(&mut d.r);
    }
    assert_eq!(d.r.core.stats.lock_rotations_done, 1);
    assert_eq!(lock(&d.r, &d.cell, 7, 9, (0, 9)), LocalOutcome::Done);
}

/// L2b (MUST-1): the writer holds files 7 and 8 under one minter and writes
/// 7 under 8's token. A new owner on 7 waits until 8's grant is rotated
/// (the token, not 7's own grant, is what a late copy passes on); 7's
/// grant is not rotated. Red on main, and with the gate on the token's own
/// inode only.
#[test]
fn lockspan_l2b_a_write_under_another_files_token_gates_its_own_file() {
    let mut d = doubted(7, 8, false);
    sync(&d.cell, &d.r);
    let _woke = d.r.meta.locks().local_unlock(7, 5, 0, 9, d.r.clk());
    assert_eq!(
        lock(&d.r, &d.cell, 7, 9, (0, 9)),
        LocalOutcome::Predecessor,
        "file 7 was not gated by the doubt on file 8's grant"
    );
    let (_, req, entry) = until_rotation(&mut d.r, &d.cell, 2_000).expect("no rotation");
    assert_eq!(
        (entry.grant, entry.ino),
        (d.gy, 8),
        "the token's grant is rotated"
    );
    let reply = owner_answers(&mut d.holder, &d.hcell, req, entry, d.r.clk().honour);
    let new = renewed_id(&reply);
    sync(&d.cell, &d.r);
    d.r.step(Event::Peer {
        from: 1,
        msg: reply,
    });
    assert_eq!(d.r.meta.locks().held(8).map(|h| h.id), Some(new));
    assert_eq!(
        d.r.meta.locks().held(7).map(|h| h.id),
        Some(d.gx),
        "file 7's own grant is not rotated"
    );
    assert_eq!(lock(&d.r, &d.cell, 7, 9, (0, 9)), LocalOutcome::Done);
}

/// L2d (MUST-3): the owner renews without re-affirming (here: answered as a
/// plain renewal of the same id). The node asks again at a later tick, and
/// the new owner keeps waiting until the rotation is done. Red with a
/// rotation sent once.
#[test]
fn lockspan_l2d_a_rotation_not_done_is_asked_again() {
    let mut d = doubted(7, 7, false);
    let (_, req, _entry) = until_rotation(&mut d.r, &d.cell, 2_000).expect("no rotation");
    let plain = PeerMsg::LockRenewed {
        req,
        results: vec![(
            7,
            d.gx,
            crate::event::LockRenewResult::Ok {
                ttl_ms: 1_500,
                recalled: false,
                id: d.gx,
                mode: LockMode::Exclusive,
            },
        )],
    };
    sync(&d.cell, &d.r);
    d.r.step(Event::Peer {
        from: 1,
        msg: plain,
    });
    assert!(d.r.meta.locks().rotation_wanted(d.gx));
    sync(&d.cell, &d.r);
    let _woke = d.r.meta.locks().local_unlock(7, 5, 0, 9, d.r.clk());
    assert_eq!(lock(&d.r, &d.cell, 7, 9, (0, 9)), LocalOutcome::Predecessor);
    let (_, req, entry) =
        until_rotation(&mut d.r, &d.cell, 2_000).expect("the rotation was not asked again");
    assert_eq!(entry.grant, d.gx);
    let reply = owner_answers(&mut d.holder, &d.hcell, req, entry, d.r.clk().honour);
    sync(&d.cell, &d.r);
    d.r.step(Event::Peer {
        from: 1,
        msg: reply,
    });
    assert!(d.r.core.stats.lock_rotations_sent >= 2);
    assert_eq!(lock(&d.r, &d.cell, 7, 9, (0, 9)), LocalOutcome::Done);
}

/// L6 (U2, S6): the write's forward is held in transit past the in-doubt
/// end; the root executes a forward on arrival (no echo binds it). After the
/// rotation it is refused (`LockLapsed`): its grant is dead at node 1 and its
/// window long over. Red on main: it passes the token check.
#[test]
fn lockspan_l6_a_forward_delayed_past_the_end_is_refused_after_the_rotation() {
    let mut d = doubted(7, 7, false);
    let (_, req, entry) = until_rotation(&mut d.r, &d.cell, 2_000).expect("no rotation");
    let reply = owner_answers(&mut d.holder, &d.hcell, req, entry, d.r.clk().honour);
    sync(&d.cell, &d.r);
    d.r.step(Event::Peer {
        from: 1,
        msg: reply,
    });
    sync(&d.hcell, &d.holder);
    let out = d.holder.step_archived(Event::Peer {
        from: 2,
        msg: d.fwd.clone(),
    });
    let outcome = sends(&out)
        .into_iter()
        .find_map(|(to, m)| match m {
            PeerMsg::MutateReply { outcome, .. } if to == 2 => Some(outcome.clone()),
            _ => None,
        })
        .unwrap_or_else(|| panic!("node 1 did not answer the forward: {out:?}"));
    assert_eq!(outcome, MutateOutcome::LockLapsed, "{out:?}");
}

/// L7 (MUST-4): while the rotation is outstanding, a co-holder's new tagged
/// write under the grant is held in the core (nothing sent: an inbox copy
/// under the old id would be refused once the owner mints), then sent
/// tagged with the new id. Red without the hold.
#[test]
fn lockspan_l7_a_write_during_the_rotation_waits_and_goes_under_the_new_id() {
    let mut d = doubted(7, 7, false);
    let (_, req, entry) = until_rotation(&mut d.r, &d.cell, 2_000).expect("no rotation");
    let tag = LockTag(vec![LockToken::window(d.gx, 1_000_000)]);
    let rid = d.r.rid(2);
    sync(&d.cell, &d.r);
    let out = d.r.step(Event::Submit {
        policy: Policy::Client,
        rid,
        op: setattr(7),
        tag,
    });
    assert!(
        !sends(&out)
            .iter()
            .any(|(_, m)| matches!(m, PeerMsg::MutateRequest { rid: x, .. } if *x == rid)),
        "sent while the rotation is outstanding: {out:?}"
    );
    assert_eq!(d.r.core.stats.lock_rotation_deferred_ops, 1);
    let reply = owner_answers(&mut d.holder, &d.hcell, req, entry, d.r.clk().honour);
    let new = renewed_id(&reply);
    sync(&d.cell, &d.r);
    let out = d.r.step(Event::Peer {
        from: 1,
        msg: reply,
    });
    let sent = sends(&out)
        .into_iter()
        .find_map(|(_, m)| match m {
            PeerMsg::MutateRequest { rid: x, tag, .. } if *x == rid => Some(tag.clone()),
            _ => None,
        })
        .unwrap_or_else(|| panic!("the held write was not sent: {out:?}"));
    assert_eq!(sent.0.first().map(|t| t.grant), Some(new));
}

/// Control (m7, m2 at the answered exit): a tagged op answered `Accepted`
/// rotates nothing, and the core's registration ends with it.
#[test]
fn lockspan_ctl_an_answered_op_rotates_nothing() {
    let (mut holder, mut r) = pair();
    holder
        .core
        .locks_start(holder.clk(), &holder.meta, &mut Vec::new());
    r.core.locks_start(r.clk(), &r.meta, &mut Vec::new());
    let hcell = clocked(&holder);
    let cell = clocked(&r);
    let g = holder.meta.locks().grant(
        1,
        2,
        7,
        LockMode::Exclusive,
        holder.clk().wait.plus(10_000_000),
        0,
    );
    r.meta.locks().install_held(7, held_of(&r, g));
    let tag = LockTag(vec![LockToken::window(g, 1_000_000)]);
    let rid = r.rid(1);
    let op = r.create("x");
    sync(&cell, &r);
    let out = r.step(Event::Submit {
        policy: Policy::Client,
        rid,
        op,
        tag,
    });
    let fwd = sends(&out)
        .into_iter()
        .find_map(|(to, m)| (to == 1).then(|| m.clone()))
        .expect("forwarded");
    sync(&hcell, &holder);
    let out = holder.step_archived(Event::Peer { from: 2, msg: fwd });
    let reply = sends(&out)
        .into_iter()
        .find_map(|(to, m)| {
            (to == 2 && matches!(m, PeerMsg::MutateReply { .. })).then(|| m.clone())
        })
        .expect("answered");
    sync(&cell, &r);
    let out = r.step(Event::Peer {
        from: 1,
        msg: reply,
    });
    assert!(
        replies(&out)
            .iter()
            .any(|(x, a)| *x == rid
                && matches!(a, ClientReply::Outcome(MutateOutcome::Accepted { .. }))),
        "{out:?}"
    );
    assert!(!r.meta.locks().has_op(rid));
    assert!(!r.meta.locks().rotation_wanted(g));
    assert!(until_rotation(&mut r, &cell, 1_000).is_none());
    assert_eq!(lock(&r, &cell, 7, 9, (0, 9)), LocalOutcome::Done);
}

/// m4: an untagged op is not registered (nothing to hold).
#[test]
fn lockspan_ctl_an_untagged_op_is_not_registered() {
    let (_holder, mut r) = pair();
    r.core.locks_start(r.clk(), &r.meta, &mut Vec::new());
    let rid = r.rid(1);
    let op = r.create("x");
    r.step(Event::Submit {
        policy: Policy::Client,
        rid,
        op,
        tag: Default::default(),
    });
    assert!(r.core.clients.contains_key(&rid));
    assert!(!r.meta.locks().has_op(rid));
}

/// The m13 check itself: a registration the core does not have is counted.
#[test]
fn lockspan_ctl_an_orphaned_registration_is_counted() {
    let (_holder, r) = pair();
    r.meta
        .locks()
        .register_op(r.rid(9), vec![7], &LockTag::NONE);
    assert_eq!(r.core.lock_holds_orphaned(&r.meta), 1);
}

/// A core restarted in-process (incarnation + 1, the lock table kept)
/// forgets the earlier core's registrations at `locks_start` (m25).
#[test]
fn lockspan_ctl_a_restarted_core_forgets_the_old_registrations() {
    let (_holder, mut r) = pair();
    r.core.locks_start(r.clk(), &r.meta, &mut Vec::new());
    let old = r.rid(9);
    r.meta.locks().register_op(old, vec![7], &LockTag::NONE);
    let mut cfg = r.core.config().clone();
    cfg.incarnation += 1;
    r.core = Core::new(cfg);
    r.core.locks_start(r.clk(), &r.meta, &mut Vec::new());
    assert!(!r.meta.locks().has_op(old));
}

/// An in-process restart of `h`'s core (incarnation + 1, the lock table
/// kept): it learns the peers and the lease holder again, as [`pair`] set
/// them up, and starts its locks. Returns the start's actions.
pub(super) fn restart_core(h: &mut Harness) -> Vec<Action> {
    let mut cfg = h.core.config().clone();
    cfg.incarnation += 1;
    h.core = Core::new(cfg);
    h.step(Event::Peers {
        registry_complete: true,
        links: [1, 3]
            .into_iter()
            .map(|node| crate::event::PeerLink {
                node,
                connected: true,
                last_seen: None,
                rtt_ms: Some(1),
                since: Some(WaitMs(0)),
            })
            .collect(),
        lapses: 0,
    });
    h.core.lease.cached_holder = Some(1);
    let mut out = Vec::new();
    let now = h.clk();
    h.core.locks_start(now, &h.meta, &mut out);
    out
}

/// Review 4 model test: a restart that rotates the earlier core's doubted
/// grants sends those rotations on its own renewal tick, armed at the
/// start (an idle grant's renewal point may be far off). Red before the
/// fix: no tick was armed and the rotation never left.
#[test]
fn lockspan_r1_a_restart_sends_the_old_ops_rotations() {
    let mut d = doubted(7, 7, true);
    sync(&d.cell, &d.r);
    let _ = restart_core(&mut d.r);
    assert!(
        d.r.meta.locks().rotation_wanted(d.gx),
        "the restart rotates the earlier core's op's grant"
    );
    assert!(
        until_rotation(&mut d.r, &d.cell, 2_000).is_some(),
        "the restart's rotation never left"
    );
}

/// Review 7 S1: the rotations-out set lives in the lock table, which
/// outlives an in-process restart; the restarted core (its flag fresh: it
/// has set nothing) has none of the earlier core's requests out, so the
/// set starts empty (`restart_ops`). Left over, an id would stay
/// unconfirmed until some rotation went out again (confirm pins, held
/// writes waiting to their deadline).
#[test]
fn lockspan_s1_a_restart_clears_the_earlier_cores_rotations_out() {
    let mut d = doubted(7, 7, true);
    sync(&d.cell, &d.r);
    d.r.meta
        .locks()
        .set_rotations_out([d.gx].into_iter().collect());
    assert!(!d.r.meta.locks().rotations_out().is_empty());
    let _ = restart_core(&mut d.r);
    assert!(
        d.r.meta.locks().rotations_out().is_empty(),
        "the earlier core's set stayed: {}",
        d.r.meta.locks().rotation_state_debug()
    );
}

/// The token memory a gate of a grant gone unrotated stands for (`TTL + 2 ×
/// margin`, as the core sets it), plus a step.
fn past_token_memory(h: &mut Harness, cell: &Cell) {
    let keep = h.core.lock_ttl_ms() + 2 * h.core.lock_margin_ms();
    h.advance(u64::try_from(keep).expect("a positive span") + 20);
    sync(cell, h);
}

/// L2e (review MUST-2): after the in-doubt end, the token's grant (file 8's,
/// the write was to file 7) leaves the node unrotated, dropped unreleased as
/// a recalled doubted grant is: its record may live at the owner up to its
/// window. A new owner on 7 still waits, for a token memory, then goes on.
/// Red before the fix: the gate went with the grant.
#[test]
fn lockspan_l2e_the_cross_file_gate_outlives_a_dropped_token_grant() {
    let d = doubted(7, 8, false);
    sync(&d.cell, &d.r);
    let _woke = d.r.meta.locks().local_unlock(8, 5, 0, 9, d.r.clk());
    let _woke = d.r.meta.locks().local_unlock(7, 5, 0, 9, d.r.clk());
    assert!(d.r.meta.locks().drop_unreleased(8, d.gy));
    assert_eq!(
        lock(&d.r, &d.cell, 7, 9, (0, 9)),
        LocalOutcome::Predecessor,
        "file 7 went free while file 8's grant may still be live at its owner"
    );
    let mut r = d.r;
    past_token_memory(&mut r, &d.cell);
    assert_eq!(lock(&r, &d.cell, 7, 9, (0, 9)), LocalOutcome::Done);
}

/// L2f (review MUST-2, the give-up shape): the token's grant left the node
/// before the in-doubt end (nothing to rotate here). File 7 is gated for a
/// token memory from the end all the same. Red before the fix.
#[test]
fn lockspan_l2f_a_token_grant_gone_before_the_end_still_gates() {
    let d = doubted_with(7, 8, false, true);
    sync(&d.cell, &d.r);
    let _woke = d.r.meta.locks().local_unlock(7, 5, 0, 9, d.r.clk());
    assert!(!d.r.meta.locks().rotation_wanted(d.gy));
    assert_eq!(
        lock(&d.r, &d.cell, 7, 9, (0, 9)),
        LocalOutcome::Predecessor,
        "file 7 went free while file 8's grant may still be live at its owner"
    );
    let mut r = d.r;
    past_token_memory(&mut r, &d.cell);
    assert_eq!(lock(&r, &d.cell, 7, 9, (0, 9)), LocalOutcome::Done);
}

/// L7b (review MUST-3 a): the rotation renewal times out (its answer slow,
/// not lost: the owner minted). The rotation's outcome is unknown, so a
/// co-holder's new write under the grant stays held; the late answer renames
/// the grant and the write goes out under the new id. Red before the fix:
/// the timeout let the write out under the dying id.
#[test]
fn lockspan_l7b_a_rotation_timeout_keeps_writes_held() {
    let mut d = doubted(7, 7, false);
    let (_, req, entry) = until_rotation(&mut d.r, &d.cell, 2_000).expect("no rotation");
    let reply = owner_answers(&mut d.holder, &d.hcell, req, entry, d.r.clk().honour);
    let new = renewed_id(&reply);
    // The renewal's timeout fires with the answer still in transit; the
    // rotation is asked again a forward timeout after it left.
    let f = d.r.core.config().forward_timeout_ms;
    let mut resent = false;
    for _ in 0..(f / 10 + 30) {
        d.r.advance(10);
        sync(&d.cell, &d.r);
        resent |= !rotations(&fire_all(&mut d.r)).is_empty();
    }
    assert!(resent, "the rotation was not asked again");
    let rid = d.r.rid(2);
    let out = d.r.step(Event::Submit {
        policy: Policy::Client,
        rid,
        op: setattr(7),
        tag: LockTag(vec![LockToken::window(d.gx, 1_000_000)]),
    });
    let mut all = out;
    for _ in 0..20 {
        d.r.advance(10);
        sync(&d.cell, &d.r);
        all.extend(fire_all(&mut d.r));
    }
    assert!(
        !sends(&all)
            .iter()
            .any(|(_, m)| matches!(m, PeerMsg::MutateRequest { rid: x, .. } if *x == rid)),
        "sent under the dying id after a timeout: {all:?}"
    );
    sync(&d.cell, &d.r);
    let mut all = d.r.step(Event::Peer {
        from: 1,
        msg: reply,
    });
    assert_eq!(d.r.meta.locks().held(7).map(|h| h.id), Some(new));
    // (The rotation was sent twice: the id is confirmed by a renewal first.)
    // (A request of the lineage is still out: settled when its late entry
    // ages out, then the id is confirmed.)
    all.extend(serve_renewals(&mut d, rid, 70_000));
    let sent = sends(&all)
        .into_iter()
        .find_map(|(_, m)| match m {
            PeerMsg::MutateRequest { rid: x, tag, .. } if *x == rid => Some(tag.clone()),
            _ => None,
        })
        .unwrap_or_else(|| panic!("the held write never left: {all:?}"));
    assert_eq!(sent.0.first().map(|t| t.grant), Some(new));
}

/// L7c (review MUST-3 b): the engine built a write's tag under the old id
/// before the rename, and the core handles its submit after it: it goes
/// out under the new id. Red before the fix.
#[test]
fn lockspan_l7c_a_write_tagged_before_the_rename_goes_under_the_new_id() {
    let mut d = doubted(7, 7, false);
    let (_, req, entry) = until_rotation(&mut d.r, &d.cell, 2_000).expect("no rotation");
    let reply = owner_answers(&mut d.holder, &d.hcell, req, entry, d.r.clk().honour);
    let new = renewed_id(&reply);
    sync(&d.cell, &d.r);
    d.r.step(Event::Peer {
        from: 1,
        msg: reply,
    });
    let rid = d.r.rid(2);
    let out = d.r.step(Event::Submit {
        policy: Policy::Client,
        rid,
        op: setattr(7),
        tag: LockTag(vec![LockToken::window(d.gx, 1_000_000)]),
    });
    let sent = sends(&out)
        .into_iter()
        .find_map(|(_, m)| match m {
            PeerMsg::MutateRequest { rid: x, tag, .. } if *x == rid => Some(tag.clone()),
            _ => None,
        })
        .unwrap_or_else(|| panic!("not sent: {out:?}"));
    assert_eq!(sent.0.first().map(|t| t.grant), Some(new));
}

/// S-3 (review): an orphaned registration (a removal site that skipped
/// `end_lock_hold`) is counted and ended at the step's end, so it does not
/// hold new owners for good. Release builds only: debug builds assert on it.
#[cfg(not(debug_assertions))]
#[test]
fn lockspan_s3_an_orphaned_registration_is_ended() {
    let (_holder, mut r) = pair();
    r.core.locks_start(r.clk(), &r.meta, &mut Vec::new());
    let cell = clocked(&r);
    let g = GrantId { node: 1, seq: 1 };
    r.meta.locks().install_held(7, held_of(&r, g));
    let rid = r.rid(9);
    r.meta.locks().register_op(rid, vec![7], &LockTag::NONE);
    r.meta
        .locks()
        .pin_in_doubt(&LockTag(vec![LockToken::window(g, 50)]), Some(rid));
    assert_eq!(lock(&r, &cell, 7, 9, (0, 9)), LocalOutcome::Predecessor);
    r.advance(10);
    sync(&cell, &r);
    r.step(Event::Peer {
        from: 1,
        msg: PeerMsg::LockRenewed {
            req: OpId(424242),
            results: Vec::new(),
        },
    });
    assert_eq!(r.core.stats.lock_holds_orphaned_max, 1);
    assert!(!r.meta.locks().has_op(rid));
    assert_eq!(lock(&r, &cell, 7, 9, (0, 9)), LocalOutcome::Done);
}

/// L7d (review S-2): a co-holder's write under the grant arrives while the
/// rotation is wanted but not yet sent (the doubted op's scope still
/// open): it is held, and the rotation still goes out once that scope
/// ends (the held write is in flight under the grant, but the core holds
/// it for the rotation). Red if held writes count as in flight.
#[test]
fn lockspan_l7d_a_write_held_before_the_send_does_not_block_the_rotation() {
    let mut d = doubted(7, 7, true);
    let tag = LockTag(vec![LockToken::window(d.gx, 1_000_000)]);
    let rid = d.r.rid(2);
    sync(&d.cell, &d.r);
    d.r.meta.locks().tag_begin(&tag, d.r.clk());
    let out = d.r.step(Event::Submit {
        policy: Policy::Client,
        rid,
        op: setattr(7),
        tag,
    });
    assert!(
        !sends(&out)
            .iter()
            .any(|(_, m)| matches!(m, PeerMsg::MutateRequest { rid: x, .. } if *x == rid)),
        "sent while the rotation is wanted: {out:?}"
    );
    sync(&d.cell, &d.r);
    d.r.meta.locks().tag_end(&d.tag, true, d.r.clk());
    assert!(
        until_rotation(&mut d.r, &d.cell, 200).is_some(),
        "the held write kept the rotation from leaving"
    );
}

/// Recall grant `g` on file `ino` at both ends: the owner's record (node 1)
/// and the holder (node 2), whose local locks keep it until they go.
fn recall_both(d: &mut Doubt, ino: u64, g: GrantId) {
    assert!(d.holder.meta.locks().mark_recalled(g));
    sync(&d.cell, &d.r);
    d.r.step(Event::Peer {
        from: 1,
        msg: PeerMsg::LockRecall {
            req: OpId(77),
            ino,
            grant: g,
        },
    });
    assert!(d.r.meta.locks().held(ino).is_some_and(|h| h.recalled));
}

/// Answer the rotation at node 1 and apply it at node 2: the new id, and
/// node 1's actions (its re-sent recall among them).
fn rotate_through(
    d: &mut Doubt,
    req: OpId,
    entry: crate::event::LockRenewEntry,
) -> (GrantId, Vec<Action>) {
    sync(&d.hcell, &d.holder);
    let out = d.holder.step(Event::Peer {
        from: 2,
        msg: PeerMsg::LockRenew {
            req,
            entries: vec![entry],
            sent: d.r.clk().honour,
            clock: 2,
        },
    });
    let reply = sends(&out)
        .into_iter()
        .find_map(|(to, m)| {
            (to == 2 && matches!(m, PeerMsg::LockRenewed { .. })).then(|| m.clone())
        })
        .unwrap_or_else(|| panic!("node 1 did not answer the rotation: {out:?}"));
    let new = renewed_id(&reply);
    sync(&d.cell, &d.r);
    d.r.step(Event::Peer {
        from: 1,
        msg: reply,
    });
    (new, out)
}

/// C1 (MUST-1, the user's decision; and the recalled cycle): an owner that
/// already holds a range on the file waits too while the grant is not
/// rotated, and the grant is rotated although it is recalled (its release
/// waits for that very owner's unlock: waiting for the release would wait
/// on itself). The owner keeps the new id recalled and recalls it again.
/// Red on the base (the co-holder goes on at once) and with recalled
/// grants skipped (no rotation within the bound: the wait never ends).
#[test]
fn lockspan_c1_a_coholder_waits_and_a_recalled_grant_still_rotates() {
    let mut d = doubted(7, 7, false);
    let gx = d.gx;
    recall_both(&mut d, 7, gx);
    assert_eq!(
        lock(&d.r, &d.cell, 7, 6, (40, 49)),
        LocalOutcome::Predecessor,
        "a co-holder went on before the grant was rotated"
    );
    let (_, req, entry) = until_rotation(&mut d.r, &d.cell, 2_000)
        .expect("a recalled grant was never rotated: the co-holder would wait for good");
    let (new, out) = rotate_through(&mut d, req, entry);
    assert!(
        d.holder.meta.locks().get(new).is_some_and(|g| g.recalled),
        "the new id is not recalled"
    );
    assert!(
        sends(&out)
            .iter()
            .any(|(to, m)| *to == 2
                && matches!(m, PeerMsg::LockRecall { grant, .. } if *grant == new)),
        "the recall was not sent again for the new id: {out:?}"
    );
    assert!(d
        .r
        .meta
        .locks()
        .held(7)
        .is_some_and(|h| h.id == new && h.recalled));
    assert_eq!(lock(&d.r, &d.cell, 7, 6, (40, 49)), LocalOutcome::Done);
    assert!(d.r.meta.locks().stats().coholder_gate_waits >= 1);
}

/// C2 (the cross-file cycle): the writer holds file 8 under a recalled
/// grant whose token its write to file 7 carried; it unlocked 7 and asks
/// for it again. It waits on 7 until 8's grant is rotated, and that
/// happens although 8's grant is recalled (its release waits for this
/// writer's unlock of 8). Red on the base (no wait) and with recalled
/// grants skipped (the wait never ends).
#[test]
fn lockspan_c2_a_cross_file_wait_does_not_wait_on_its_own_recalled_grant() {
    let mut d = doubted(7, 8, false);
    let gy = d.gy;
    recall_both(&mut d, 8, gy);
    sync(&d.cell, &d.r);
    let _woke = d.r.meta.locks().local_unlock(7, 5, 0, 9, d.r.clk());
    assert_eq!(lock(&d.r, &d.cell, 7, 5, (0, 9)), LocalOutcome::Predecessor);
    let (_, req, entry) = until_rotation(&mut d.r, &d.cell, 2_000)
        .expect("8's recalled grant was never rotated: the writer would wait for good");
    assert_eq!(entry.grant, gy);
    let (new, _) = rotate_through(&mut d, req, entry);
    assert_eq!(d.r.meta.locks().held(8).map(|h| h.id), Some(new));
    assert_eq!(lock(&d.r, &d.cell, 7, 5, (0, 9)), LocalOutcome::Done);
}

/// C3 (the SQLite WAL shape): the doubted write went to the `-wal` file
/// (8) under the `-shm` file's token (7); a connection holding a read mark
/// on `-shm` asks for the write-lock byte there: it waits until the grant
/// is rotated, then goes on. Red on the base.
#[test]
fn lockspan_c3_a_shm_reader_asking_for_the_write_lock_waits() {
    let mut d = doubted(8, 7, false);
    assert_eq!(
        lock(&d.r, &d.cell, 7, 6, (120, 120)),
        LocalOutcome::Predecessor,
        "the write-lock byte was granted before the grant was rotated"
    );
    let (_, req, entry) = until_rotation(&mut d.r, &d.cell, 2_000).expect("no rotation");
    let (new, _) = rotate_through(&mut d, req, entry);
    assert_eq!(d.r.meta.locks().held(7).map(|h| h.id), Some(new));
    assert_eq!(lock(&d.r, &d.cell, 7, 6, (120, 120)), LocalOutcome::Done);
    let st = d.r.meta.locks().stats();
    assert!(st.coholder_gate_waits >= 1);
}

/// Owner `owner` asks for a lock on `ino`, read or write.
fn lock_rw(
    h: &Harness,
    cell: &Cell,
    ino: u64,
    owner: u64,
    (start, end): (u64, u64),
    write: bool,
) -> LocalOutcome {
    sync(cell, h);
    h.meta.locks().local_set(
        ino,
        LocalLock {
            owner,
            pid: 1,
            pid_start: 0,
            write,
            start,
            end,
        },
        h.clk(),
    )
}

/// A tagged write of node 2 to `op_ino` under `tag`, forwarded to node 1
/// (never delivered): its rid.
fn submit_tagged(r: &mut Harness, cell: &Cell, seq: u64, op_ino: u64, tag: &LockTag) -> Rid {
    let rid = r.rid(seq);
    sync(cell, r);
    r.meta.locks().tag_begin(tag, r.clk());
    r.step(Event::Submit {
        policy: Policy::Client,
        rid,
        op: setattr(op_ino),
        tag: tag.clone(),
    });
    rid
}

/// A1 (review 2 MUST-A, before the in-doubt end): SQLite WAL. The writer
/// holds the `-shm` file's grant (7) and writes `-wal` (8) under it; its
/// caller gives up (the engine's in-doubt answer). While the core still
/// settles the write, a connection holding a read mark on `-shm` asks for
/// the write-lock byte: it waits. Red before the fix (only the op's own
/// inodes were held).
#[test]
fn lockspan_a1_the_token_grants_file_is_held_while_the_core_has_the_op() {
    let (_holder, mut r) = pair();
    r.core.locks_start(r.clk(), &r.meta, &mut Vec::new());
    let cell = clocked(&r);
    let gs = GrantId { node: 1, seq: 1 };
    r.meta.locks().install_held(7, held_of(&r, gs));
    assert_eq!(
        lock_rw(&r, &cell, 7, 5, (120, 120), true),
        LocalOutcome::Done
    );
    assert_eq!(
        lock_rw(&r, &cell, 7, 6, (100, 100), false),
        LocalOutcome::Done
    );
    let tag = LockTag(vec![LockToken::window(gs, 500)]);
    let rid = submit_tagged(&mut r, &cell, 1, 8, &tag);
    r.meta.locks().pin_in_doubt(&tag, Some(rid));
    r.meta.locks().tag_end(&tag, true, r.clk());
    let _woke = r.meta.locks().local_unlock(7, 5, 120, 120, r.clk());
    assert!(r.core.clients.contains_key(&rid));
    assert_eq!(
        lock_rw(&r, &cell, 7, 6, (120, 120), true),
        LocalOutcome::Predecessor,
        "the -shm write byte went to another connection while the core settles the write"
    );
}

/// A2 (review 2 MUST-A, after the in-doubt end): the writer's token names
/// the db file's grant (9, its window ends first); it writes `-wal` (8) and
/// holds the `-shm` write byte (7). Every file its lock owner works on is
/// gated, `-shm` included. Red before the fix.
#[test]
fn lockspan_a2_every_file_of_the_writers_owners_is_gated() {
    let (mut holder, mut r) = pair();
    holder
        .core
        .locks_start(holder.clk(), &holder.meta, &mut Vec::new());
    r.core.locks_start(r.clk(), &r.meta, &mut Vec::new());
    let cell = clocked(&r);
    let until = holder.clk().wait.plus(10_000_000);
    let gs = holder
        .meta
        .locks()
        .grant(1, 2, 7, LockMode::Exclusive, until, 0);
    let gd = holder
        .meta
        .locks()
        .grant(1, 2, 9, LockMode::Exclusive, until, 0);
    r.meta.locks().install_held(7, held_of(&r, gs));
    let mut hd = held_of(&r, gd);
    hd.until = hm(r.now.plus(5_000_000));
    r.meta.locks().install_held(9, hd);
    assert_eq!(
        lock_rw(&r, &cell, 9, 5, (0, u64::MAX), false),
        LocalOutcome::Done
    );
    assert_eq!(
        lock_rw(&r, &cell, 7, 5, (120, 120), true),
        LocalOutcome::Done
    );
    assert_eq!(
        lock_rw(&r, &cell, 7, 6, (100, 100), false),
        LocalOutcome::Done
    );
    sync(&cell, &r);
    let tag = r
        .meta
        .locks()
        .owner_tag(&[5], r.clk(), 2)
        .expect("the writer's tag");
    assert_eq!(tag.0.len(), 1);
    assert_eq!(tag.0[0].grant, gd, "the db grant's window ends first");
    let rid = submit_tagged(&mut r, &cell, 1, 8, &tag);
    r.meta.locks().pin_in_doubt(&tag, Some(rid));
    r.meta.locks().tag_end(&tag, true, r.clk());
    until_finished(&mut r, &cell, rid);
    let _woke = r.meta.locks().local_unlock(7, 5, 120, 120, r.clk());
    assert_eq!(
        lock_rw(&r, &cell, 7, 6, (120, 120), true),
        LocalOutcome::Predecessor,
        "-shm was not gated by the doubt on the db grant"
    );
}

/// B1 (review 2 MUST-B): after the in-doubt end the writer closes the file
/// (a co-holder still holds a lock there): the close's publication starts
/// and its commit is held for the rotation. The rotation still goes out
/// (a publication is not a reason to wait: its commits are held or in
/// flight), and the commit then leaves under the new id. Red before the fix:
/// no rotation, the close hangs.
#[test]
fn lockspan_b1_a_close_during_a_pending_rotation_is_not_stuck() {
    let mut d = doubted(7, 7, false);
    sync(&d.cell, &d.r);
    d.r.meta.locks().publish_begin(d.gx);
    let tag = LockTag(vec![LockToken::window(d.gx, 1_000_000)]);
    let rid = submit_tagged(&mut d.r, &d.cell, 2, 7, &tag);
    assert!(
        !d.r.core.clients.contains_key(&rid),
        "the close's commit was not held"
    );
    let (_, req, entry) = until_rotation(&mut d.r, &d.cell, 2_000)
        .expect("the close's publication kept the rotation from leaving");
    let reply = owner_answers(&mut d.holder, &d.hcell, req, entry, d.r.clk().honour);
    let new = renewed_id(&reply);
    sync(&d.cell, &d.r);
    let out = d.r.step(Event::Peer {
        from: 1,
        msg: reply,
    });
    let sent = sends(&out)
        .into_iter()
        .find_map(|(_, m)| match m {
            PeerMsg::MutateRequest { rid: x, tag, .. } if *x == rid => Some(tag.clone()),
            _ => None,
        })
        .unwrap_or_else(|| panic!("the close's commit never left: {out:?}"));
    assert_eq!(sent.0.first().map(|t| t.grant), Some(new));
}

/// B2 (review 6 F-5, model seed 206; replaces review 2's "not held"): the
/// grant with a rotation wanted, none sent yet, is recalled and its owners
/// unlock, so its release flush starts. The flush's commit is held for the
/// rotation, which goes out on the released grant's renewals (kept renewed
/// for it, recalled and unpinned), and it leaves under the new id within a
/// few forward timeouts. Red before the fix: it left under the old id at
/// once, while a copy of the doubted op could still land after it, over
/// what the unlocking owners wrote.
#[test]
fn lockspan_b2_a_release_flush_waits_for_the_rotation() {
    let mut d = doubted(7, 7, false);
    let gx = d.gx;
    recall_both(&mut d, 7, gx);
    sync(&d.cell, &d.r);
    let _woke = d.r.meta.locks().local_unlock(7, 5, 0, 9, d.r.clk());
    let _woke = d.r.meta.locks().local_unlock(7, 6, 20, 29, d.r.clk());
    assert!(d.r.meta.locks().begin_release(7).is_some());
    let tag = LockTag(vec![LockToken::window(gx, 1_000_000)]);
    let rid = d.r.rid(2);
    sync(&d.cell, &d.r);
    let out = d.r.step(Event::Submit {
        policy: Policy::Client,
        rid,
        op: setattr(7),
        tag,
    });
    assert!(
        !sends(&out)
            .iter()
            .any(|(_, m)| matches!(m, PeerMsg::MutateRequest { rid: x, .. } if *x == rid)),
        "the release flush left under the id being rotated: {out:?}"
    );
    let bound = 3 * d.r.core.config().forward_timeout_ms;
    let all = serve_renewals(&mut d, rid, bound);
    assert_resent_while_releasing(&all, gx);
    assert_left_under_a_live_id(&d, &all, rid);
    assert_ne!(left_under(&all, rid), gx, "left under the rotated id");
}

/// CD (review 2 MUST-C): a write to another file (9) under the rotating
/// grant's token is held in the core; its caller gives up and unlocks 9.
/// A new owner on 9 waits: the held op is registered, so the doubt holds on
/// its file. Red before the fix (not registered: nothing held 9).
#[test]
fn lockspan_cd_a_held_write_given_up_still_holds_its_file() {
    let mut d = doubted(7, 7, false);
    let gz = d.holder.meta.locks().grant(
        1,
        2,
        9,
        LockMode::Exclusive,
        d.holder.clk().wait.plus(10_000_000),
        0,
    );
    d.r.meta.locks().install_held(9, held_of(&d.r, gz));
    assert_eq!(
        lock_rw(&d.r, &d.cell, 9, 5, (0, 9), true),
        LocalOutcome::Done
    );
    let tag = LockTag(vec![LockToken::window(d.gx, 1_000_000)]);
    let rid = submit_tagged(&mut d.r, &d.cell, 2, 9, &tag);
    assert!(!d.r.core.clients.contains_key(&rid), "not held");
    d.r.meta.locks().pin_in_doubt(&tag, Some(rid));
    d.r.meta.locks().tag_end(&tag, true, d.r.clk());
    let _woke = d.r.meta.locks().local_unlock(9, 5, 0, 9, d.r.clk());
    assert_eq!(
        lock_rw(&d.r, &d.cell, 9, 8, (0, 9), true),
        LocalOutcome::Predecessor,
        "file 9 went free while the held write can still go out"
    );
}

/// S1 (review 2 S-1): while gated, an owner re-asserting or downgrading a
/// range it already holds goes on (SQLite rollback mode reads a refused
/// downgrade to SHARED as an I/O error, not BUSY); a new range waits.
/// Red before the fix.
#[test]
fn lockspan_s1_a_downgrade_of_an_own_range_is_not_held() {
    let d = doubted(7, 7, false);
    assert_eq!(
        lock_rw(&d.r, &d.cell, 7, 6, (20, 29), false),
        LocalOutcome::Done,
        "a downgrade of an own range was held"
    );
    assert_eq!(
        lock_rw(&d.r, &d.cell, 7, 6, (20, 25), false),
        LocalOutcome::Done
    );
    assert_eq!(
        lock_rw(&d.r, &d.cell, 7, 6, (40, 49), false),
        LocalOutcome::Predecessor
    );
}

/// G1 (review 2 S-3): the owner inside a grace renews without minting (a
/// mint is settled); the node asks again.
#[test]
fn lockspan_g1_the_owner_puts_a_rotation_off_in_a_grace() {
    let mut d = doubted(7, 7, false);
    let (_, req, entry) = until_rotation(&mut d.r, &d.cell, 2_000).expect("no rotation");
    sync(&d.hcell, &d.holder);
    d.holder
        .meta
        .locks()
        .set_quarantine(d.holder.clk().wait.plus(1_000_000));
    let reply = owner_answers(&mut d.holder, &d.hcell, req, entry, d.r.clk().honour);
    assert_eq!(renewed_id(&reply), d.gx, "minted inside a grace");
    assert_eq!(d.holder.core.stats.lock_rotations_deferred, 1);
}

/// D1 (review 3 MUST-D, SQLite WAL): a rotation of the db file's grant (7)
/// is pending; the writer holds the db and the `-shm` byte (8) and its
/// fsync commit of `-wal` (10) is held; the fsync gives up (EIO) and the
/// writer unlocks the `-shm` byte. The rotation is answered and the held
/// commit is submitted under the new id: `-shm` stays held while the core
/// has the commit, so a second connection cannot write `-wal` over it. Red
/// before the fix (the commit's registration was narrowed at its submit).
#[test]
fn lockspan_d1_a_held_commit_keeps_every_file_held_after_its_release() {
    let mut d = doubted(7, 7, false);
    sync(&d.cell, &d.r);
    let tag =
        d.r.meta
            .locks()
            .owner_tag(&[5], d.r.clk(), 2)
            .expect("the writer's tag");
    assert_eq!(tag.0.first().map(|t| t.grant), Some(d.gx));
    let rid = submit_tagged(&mut d.r, &d.cell, 2, 10, &tag);
    assert!(
        !d.r.core.clients.contains_key(&rid),
        "the commit was not held"
    );
    d.r.meta.locks().pin_in_doubt(&tag, Some(rid));
    d.r.meta.locks().tag_end(&tag, true, d.r.clk());
    let _woke = d.r.meta.locks().local_unlock(8, 5, 0, 9, d.r.clk());
    let (_, req, entry) = until_rotation(&mut d.r, &d.cell, 2_000).expect("no rotation");
    let reply = owner_answers(&mut d.holder, &d.hcell, req, entry, d.r.clk().honour);
    sync(&d.cell, &d.r);
    d.r.step(Event::Peer {
        from: 1,
        msg: reply,
    });
    for _ in 0..20 {
        d.r.advance(10);
        sync(&d.cell, &d.r);
        fire_all(&mut d.r);
    }
    assert!(
        d.r.core.clients.contains_key(&rid),
        "the held commit was not submitted"
    );
    assert_eq!(
        lock_rw(&d.r, &d.cell, 8, 6, (0, 9), true),
        LocalOutcome::Predecessor,
        "-shm went free while the core has the given-up commit"
    );
}

/// E1 (review 3 MUST-E): the recalled grant's rotation is sent; then its
/// owners unlock and its release begins: the release flush's commit is held
/// until the rotation's answer and leaves under the new id (not under the id
/// the mint kills, which would divert the writes). Red before the fix.
#[test]
fn lockspan_e1_a_release_begun_after_the_rotation_left_holds_its_flush() {
    let mut d = doubted(7, 7, false);
    let gx = d.gx;
    recall_both(&mut d, 7, gx);
    let (_, req, entry) = until_rotation(&mut d.r, &d.cell, 2_000).expect("no rotation");
    sync(&d.cell, &d.r);
    let _woke = d.r.meta.locks().local_unlock(7, 5, 0, 9, d.r.clk());
    let _woke = d.r.meta.locks().local_unlock(7, 6, 20, 29, d.r.clk());
    assert!(d.r.meta.locks().begin_release(7).is_some());
    let rid = d.r.rid(2);
    let out = d.r.step(Event::Submit {
        policy: Policy::Client,
        rid,
        op: setattr(7),
        tag: LockTag(vec![LockToken::window(gx, 1_000_000)]),
    });
    assert!(
        !sends(&out)
            .iter()
            .any(|(_, m)| matches!(m, PeerMsg::MutateRequest { rid: x, .. } if *x == rid)),
        "the flush left under the id the mint kills: {out:?}"
    );
    let reply = owner_answers(&mut d.holder, &d.hcell, req, entry, d.r.clk().honour);
    let new = renewed_id(&reply);
    sync(&d.cell, &d.r);
    let out = d.r.step(Event::Peer {
        from: 1,
        msg: reply,
    });
    let sent = sends(&out)
        .into_iter()
        .find_map(|(_, m)| match m {
            PeerMsg::MutateRequest { rid: x, tag, .. } if *x == rid => Some(tag.clone()),
            _ => None,
        })
        .unwrap_or_else(|| panic!("the flush never left: {out:?}"));
    assert_eq!(sent.0.first().map(|t| t.grant), Some(new));
}

/// F1 (review 3 MUST-F): a close of the same file in the same process has
/// its tag scope open (blocked behind the held fsync commit, never
/// submitted): the rotation still goes out. Red before the fix (open engine
/// scopes counted as in flight: both hung).
#[test]
fn lockspan_f1_an_open_scope_not_yet_sent_does_not_hold_the_rotation() {
    let mut d = doubted(7, 7, false);
    let tag = LockTag(vec![LockToken::window(d.gx, 1_000_000)]);
    let rid = submit_tagged(&mut d.r, &d.cell, 2, 7, &tag);
    assert!(
        !d.r.core.clients.contains_key(&rid),
        "the fsync commit was not held"
    );
    sync(&d.cell, &d.r);
    d.r.meta.locks().tag_begin(&tag, d.r.clk());
    assert!(
        until_rotation(&mut d.r, &d.cell, 2_000).is_some(),
        "an open scope kept the rotation from leaving"
    );
}

/// F2 (review 3 MUST-F, the guard kept): an op of the core's own, sent under
/// the grant before the rotation was wanted and not finished, holds the
/// rotation until it finishes.
#[test]
fn lockspan_f2_a_sent_unfinished_op_holds_the_rotation() {
    let mut d = doubted(7, 7, false);
    let rid2 = d.r.rid(5);
    let tag = LockTag(vec![LockToken::window(d.gx, 1_000_000)]);
    // (Approximation: an op sent before the rotation was wanted, put in the
    // core's map by the real submit path as a settle, which is never held.)
    assert!(
        d.r.meta.locks().rotation_pending(d.gx),
        "the rotation is wanted"
    );
    let mut out = Vec::new();
    let now = d.r.clk();
    d.r.core.submit_as(
        now,
        rid2,
        setattr(7),
        Policy::Client,
        tag,
        (crate::core::client::Origin::Client, true),
        &d.r.meta,
        &mut out,
    );
    assert!(d.r.core.clients.contains_key(&rid2));
    assert!(
        until_rotation(&mut d.r, &d.cell, 300).is_none(),
        "a rotation left with an op of the core's own under way"
    );
}

/// S2 (review 3 S-2; model test): the rotation is sent twice (its answer
/// was slow). The owner mints once: the second request names an id the
/// record no longer has and is answered with the first's new id, G'. The
/// first answer renames the node's grant to G'; a write held for the
/// rotation leaves under G', live at the owner (no refusal). Red before the
/// fix: the second request minted G'' over G'.
#[test]
fn lockspan_s2_a_held_write_waits_for_the_latest_id() {
    let mut d = doubted(7, 7, false);
    let (_, req1, e1) = until_rotation(&mut d.r, &d.cell, 2_000).expect("no rotation");
    let f = d.r.core.config().forward_timeout_ms;
    let mut second = None;
    for _ in 0..(f / 10 + 40) {
        d.r.advance(10);
        sync(&d.cell, &d.r);
        if let Some(x) = rotations(&fire_all(&mut d.r)).into_iter().next() {
            second = Some(x);
            break;
        }
    }
    let (_, req2, e2) = second.expect("the rotation was not sent again");
    let reply1 = owner_answers(&mut d.holder, &d.hcell, req1, e1, d.r.clk().honour);
    let g1 = renewed_id(&reply1);
    let reply2 = owner_answers(&mut d.holder, &d.hcell, req2, e2, d.r.clk().honour);
    let g2 = renewed_id(&reply2);
    assert_eq!(
        g1, g2,
        "a re-sent rotation minted again over the first's id"
    );
    let tag = LockTag(vec![LockToken::window(d.gx, 1_000_000)]);
    let rid = submit_tagged(&mut d.r, &d.cell, 2, 7, &tag);
    assert!(!d.r.core.clients.contains_key(&rid));
    // The first answer arrives (late); the second is lost.
    sync(&d.cell, &d.r);
    let mut all = d.r.step(Event::Peer {
        from: 1,
        msg: reply1,
    });
    assert_eq!(d.r.meta.locks().held(7).map(|h| h.id), Some(g1));
    // Renewals go on through the owner (the lost second request ages out).
    for _ in 0..7_000 {
        d.r.advance(10);
        sync(&d.cell, &d.r);
        let out = fire_all(&mut d.r);
        let renews: Vec<(OpId, Vec<crate::event::LockRenewEntry>)> = sends(&out)
            .into_iter()
            .filter_map(|(to, m)| match m {
                PeerMsg::LockRenew { req, entries, .. } if to == 1 => Some((*req, entries.clone())),
                _ => None,
            })
            .collect();
        all.extend(out);
        for (req, entries) in renews {
            for e in entries {
                let reply = owner_answers(&mut d.holder, &d.hcell, req, e, d.r.clk().honour);
                sync(&d.cell, &d.r);
                all.extend(d.r.step(Event::Peer {
                    from: 1,
                    msg: reply,
                }));
            }
        }
        if sends(&all)
            .iter()
            .any(|(_, m)| matches!(m, PeerMsg::MutateRequest { rid: x, .. } if *x == rid))
        {
            break;
        }
    }
    let tags: Vec<GrantId> = sends(&all)
        .into_iter()
        .filter_map(|(_, m)| match m {
            PeerMsg::MutateRequest { rid: x, tag, .. } if *x == rid => {
                tag.0.first().map(|t| t.grant)
            }
            _ => None,
        })
        .collect();
    assert_eq!(
        tags,
        vec![g1],
        "the held write left under a dead id or not at all"
    );
    assert!(
        d.holder.meta.locks().get(g1).is_some(),
        "G' died at the owner"
    );
}

/// Model test seed 57: a rotation request delivered twice (one send, the
/// network duplicated it). The owner mints once and answers the copy with
/// that id; a write the node sends under the first answer's id is live at
/// the owner. Red before the fix: the copy minted again over it.
#[test]
fn lockspan_s2b_a_duplicated_rotation_request_mints_once() {
    let mut d = doubted(7, 7, false);
    let (_, req, e) = until_rotation(&mut d.r, &d.cell, 2_000).expect("no rotation");
    let sent = d.r.clk().honour;
    let reply1 = owner_answers(&mut d.holder, &d.hcell, req, e, sent);
    let g1 = renewed_id(&reply1);
    let reply2 = owner_answers(&mut d.holder, &d.hcell, req, e, sent);
    assert_eq!(renewed_id(&reply2), g1, "the duplicate minted again");
    sync(&d.cell, &d.r);
    d.r.step(Event::Peer {
        from: 1,
        msg: reply1,
    });
    assert_eq!(d.r.meta.locks().held(7).map(|h| h.id), Some(g1));
    assert!(
        d.holder.meta.locks().get(g1).is_some(),
        "the id the node renamed to is dead at the owner"
    );
    assert_eq!(d.holder.core.stats.lock_rotations_stale, 1);
}

/// D2 (review 3 MUST-D, the rename): the writer's tag is built before the
/// grant is rotated and its write submitted after the rename (not held):
/// the owners the old id stood for go with the grant, so the write still
/// holds every file of theirs once its caller gives up. Red without the
/// owners following the rename.
#[test]
fn lockspan_d2_an_op_tagged_before_a_rename_still_holds_its_owners_files() {
    let mut d = doubted(7, 7, false);
    sync(&d.cell, &d.r);
    let tag =
        d.r.meta
            .locks()
            .owner_tag(&[5], d.r.clk(), 2)
            .expect("the writer's tag");
    let (_, req, entry) = until_rotation(&mut d.r, &d.cell, 2_000).expect("no rotation");
    let reply = owner_answers(&mut d.holder, &d.hcell, req, entry, d.r.clk().honour);
    sync(&d.cell, &d.r);
    d.r.step(Event::Peer {
        from: 1,
        msg: reply,
    });
    let rid = submit_tagged(&mut d.r, &d.cell, 2, 10, &tag);
    assert!(d.r.core.clients.contains_key(&rid), "not submitted");
    d.r.meta.locks().pin_in_doubt(&tag, Some(rid));
    d.r.meta.locks().tag_end(&tag, true, d.r.clk());
    let _woke = d.r.meta.locks().local_unlock(8, 5, 0, 9, d.r.clk());
    assert_eq!(
        lock_rw(&d.r, &d.cell, 8, 6, (0, 9), true),
        LocalOutcome::Predecessor,
        "file 8 went free while the core has the given-up write"
    );
}

/// Run node 2 on for up to `ms`, serving every renewal it sends through node
/// 1 and applying the answers, until a request of `rid` leaves. Every
/// action of node 2.
fn serve_renewals(d: &mut Doubt, rid: Rid, ms: u64) -> Vec<Action> {
    let mut all = Vec::new();
    for _ in 0..ms / 10 {
        d.r.advance(10);
        sync(&d.cell, &d.r);
        let out = fire_all(&mut d.r);
        let renews: Vec<(OpId, Vec<crate::event::LockRenewEntry>)> = sends(&out)
            .into_iter()
            .filter_map(|(to, m)| match m {
                PeerMsg::LockRenew { req, entries, .. } if to == 1 => Some((*req, entries.clone())),
                _ => None,
            })
            .collect();
        all.extend(out);
        for (req, entries) in renews {
            for e in entries {
                let reply = owner_answers(&mut d.holder, &d.hcell, req, e, d.r.clk().honour);
                sync(&d.cell, &d.r);
                all.extend(d.r.step(Event::Peer {
                    from: 1,
                    msg: reply,
                }));
            }
        }
        if sends(&all)
            .iter()
            .any(|(_, m)| matches!(m, PeerMsg::MutateRequest { rid: x, .. } if *x == rid))
        {
            break;
        }
    }
    all
}

/// The recalled grant's rotation leaves while a co-holder pins it; then the
/// owners unlock, the release begins, and the release flush is submitted
/// (held). Returns the first rotation request, the flush's rid.
fn release_with_rotation_out(d: &mut Doubt) -> (OpId, crate::event::LockRenewEntry, Rid) {
    let gx = d.gx;
    recall_both(d, 7, gx);
    let (_, req, entry) = until_rotation(&mut d.r, &d.cell, 2_000).expect("no rotation");
    sync(&d.cell, &d.r);
    let _woke = d.r.meta.locks().local_unlock(7, 5, 0, 9, d.r.clk());
    let _woke = d.r.meta.locks().local_unlock(7, 6, 20, 29, d.r.clk());
    assert!(d.r.meta.locks().begin_release(7).is_some());
    let rid = d.r.rid(2);
    let out = d.r.step(Event::Submit {
        policy: Policy::Client,
        rid,
        op: setattr(7),
        tag: LockTag(vec![LockToken::window(gx, 1_000_000)]),
    });
    assert!(
        !sends(&out)
            .iter()
            .any(|(_, m)| matches!(m, PeerMsg::MutateRequest { rid: x, .. } if *x == rid)),
        "the flush left before the rotation's answer: {out:?}"
    );
    (req, entry, rid)
}

/// The flush left under the grant's live id at the owner (node 1).
fn assert_left_under_a_live_id(d: &Doubt, all: &[Action], rid: Rid) {
    let sent = sends(all)
        .into_iter()
        .find_map(|(_, m)| match m {
            PeerMsg::MutateRequest { rid: x, tag, .. } if *x == rid => Some(tag.clone()),
            _ => None,
        })
        .unwrap_or_else(|| panic!("the flush never left"));
    let id = sent.0.first().map(|t| t.grant).expect("tagged");
    assert!(
        d.holder.meta.locks().get(id).is_some(),
        "the flush left under {id:?}, dead at the owner (its writes would go to a conflict copy)"
    );
}

/// G1 (review 4 MUST-G, a lost rotation request): the release of the
/// recalled grant began after its rotation left, and that request is lost.
/// The rotation is sent again (the grant stays renewed, recalled and
/// unpinned), and the held flush leaves under the owner's live new id, well
/// before a lost request's late entry ages out (review 5 S-G). Red before
/// the fix (nothing left; the flush would go under the dead id after the
/// lapse).
#[test]
fn lockspan_g1_a_lost_rotation_request_is_sent_again_while_releasing() {
    let mut d = doubted(7, 7, false);
    let gx = d.gx;
    let (_lost, _, rid) = release_with_rotation_out(&mut d);
    let bound = 3 * d.r.core.config().forward_timeout_ms;
    let all = serve_renewals(&mut d, rid, bound);
    assert_resent_while_releasing(&all, gx);
    assert_left_under_a_live_id(&d, &all, rid);
    assert_ne!(left_under(&all, rid), gx, "left under the rotated id");
}

/// The rotation of `g` was sent again (the releasing grant is renewed).
fn assert_resent_while_releasing(all: &[Action], g: GrantId) {
    assert!(
        rotations(all).iter().any(|(_, _, e)| e.grant == g),
        "the releasing grant's rotation was not sent again"
    );
}

/// The grant `rid`'s write left under.
fn left_under(all: &[Action], rid: Rid) -> GrantId {
    sends(all)
        .into_iter()
        .find_map(|(_, m)| match m {
            PeerMsg::MutateRequest { rid: x, tag, .. } if *x == rid => {
                tag.0.first().map(|t| t.grant)
            }
            _ => None,
        })
        .unwrap_or_else(|| panic!("{rid:?} never left"))
}

/// G2 (review 4 MUST-G, a lost answer): the owner minted for the first
/// rotation request but its answer is lost; the request sent again names
/// the id the record no longer has and is answered with the minted one,
/// and the held flush leaves under it. Red before the fix.
#[test]
fn lockspan_g2_a_lost_rotation_answer_still_ends_under_a_live_id() {
    let mut d = doubted(7, 7, false);
    let gx = d.gx;
    let (req, entry, rid) = release_with_rotation_out(&mut d);
    let lost = owner_answers(&mut d.holder, &d.hcell, req, entry, d.r.clk().honour);
    let minted = renewed_id(&lost);
    let bound = 3 * d.r.core.config().forward_timeout_ms;
    let all = serve_renewals(&mut d, rid, bound);
    assert_resent_while_releasing(&all, gx);
    assert_left_under_a_live_id(&d, &all, rid);
    assert_eq!(left_under(&all, rid), minted, "not under the first mint");
}

/// R2 (model test seed 608): the core restarts while the rotation of a
/// grant being released is out (the owner minted; its answer went with the
/// earlier core). The restarted core asks for the flush again; that flush
/// waits for the rotation, which is sent again, and leaves under the
/// owner's live id. Red before the fix: the restart forgot the rotation
/// had left, and the flush went out at once under the dead id.
#[test]
fn lockspan_r2_a_restart_with_a_rotation_out_holds_the_release_flush() {
    let mut d = doubted(7, 7, false);
    let (req, entry, _) = release_with_rotation_out(&mut d);
    let _lost = owner_answers(&mut d.holder, &d.hcell, req, entry, d.r.clk().honour);
    let out = restart_core(&mut d.r);
    let grant = out
        .iter()
        .find_map(|a| match a {
            Action::LockFlush { ino: 7, grant } => Some(*grant),
            _ => None,
        })
        .unwrap_or_else(|| panic!("the restart did not ask for the flush: {out:?}"));
    let rid = d.r.rid(3);
    sync(&d.cell, &d.r);
    let out = d.r.step(Event::Submit {
        policy: Policy::Client,
        rid,
        op: setattr(7),
        tag: LockTag(vec![LockToken::window(grant, 1_000_000)]),
    });
    assert!(
        !sends(&out)
            .iter()
            .any(|(_, m)| matches!(m, PeerMsg::MutateRequest { rid: x, .. } if *x == rid)),
        "the flush left before the rotation's answer: {out:?}"
    );
    let all = serve_renewals(&mut d, rid, 70_000);
    assert_left_under_a_live_id(&d, &all, rid);
}

/// J1 (review 5 MUST-J): the rotation's renewal fails at the transport;
/// the rotation is sent again and minted. The renamed id awaits
/// confirmation, and the next renewal confirms it: nothing of the failed
/// request is left counted. A write held for the rotation leaves under the
/// new id within a few polls. Red before the fix (the failed request stayed
/// counted out, the id was never confirmed and the write never left).
#[test]
fn lockspan_j1_a_rotation_failed_at_the_transport_holds_nothing_for_ever() {
    let mut d = doubted(7, 7, false);
    let (_, req1, _) = until_rotation(&mut d.r, &d.cell, 2_000).expect("no rotation");
    sync(&d.cell, &d.r);
    let out = d.r.step(Event::PeerFailed {
        req: req1,
        to: 1,
        outage: true,
    });
    answer_lease_reads(&mut d, out);
    let f = d.r.core.config().forward_timeout_ms;
    let mut second = None;
    for _ in 0..(3 * f / 10) {
        d.r.advance(10);
        sync(&d.cell, &d.r);
        let out = fire_all(&mut d.r);
        if let Some(x) = rotations(&out).into_iter().next() {
            second = Some(x);
            break;
        }
        answer_lease_reads(&mut d, out);
    }
    let (_, req2, e2) = second.expect("the rotation was not sent again");
    let reply = owner_answers(&mut d.holder, &d.hcell, req2, e2, d.r.clk().honour);
    let g1 = renewed_id(&reply);
    let tag = LockTag(vec![LockToken::window(d.gx, 1_000_000)]);
    let rid = submit_tagged(&mut d.r, &d.cell, 2, 7, &tag);
    assert!(!d.r.core.clients.contains_key(&rid), "not held");
    sync(&d.cell, &d.r);
    let mut all = d.r.step(Event::Peer {
        from: 1,
        msg: reply,
    });
    assert_eq!(d.r.meta.locks().held(7).map(|h| h.id), Some(g1));
    let poll = d.r.core.dl_t().lock_poll.clamp(1, 1_000);
    all.extend(serve_renewals(&mut d, rid, 4 * poll + 100));
    assert_eq!(
        left_under(&all, rid),
        g1,
        "the held write did not leave under the new id"
    );
}

/// J1b (review 5 MUST-J, with a takeover): the rotation's renewal to node 1
/// fails at the transport (node 1 is gone); node 3 takes over with a mirror
/// listing the grant, the rotation is sent again to node 3 and minted there.
/// The renamed id is confirmed by node 3's next renewal answer: the failed
/// request to node 1 is not counted as out. A write held for the rotation
/// leaves under node 3's id well within the late-renewal aging. Red if a
/// request failed at the transport stays out (its late entry kept).
#[test]
fn lockspan_j1b_a_failed_rotation_to_a_gone_owner_holds_nothing_after_a_takeover() {
    let mut d = doubted(7, 7, false);
    let old = d.holder.meta.locks().get(d.gx).expect("the old record");
    let (_, req1, _) = until_rotation(&mut d.r, &d.cell, 2_000).expect("no rotation");
    let (mut n3, c3) = node3_with(&old);
    sync(&d.cell, &d.r);
    let _ = d.r.step(Event::PeerFailed {
        req: req1,
        to: 1,
        outage: true,
    });
    d.r.core.lease.cached_holder = Some(3);
    let f = d.r.core.config().forward_timeout_ms;
    let tag = LockTag(vec![LockToken::window(d.gx, 1_000_000)]);
    let rid = submit_tagged(&mut d.r, &d.cell, 2, 7, &tag);
    let mut all = Vec::new();
    for _ in 0..(3 * f / 10) {
        d.r.advance(10);
        sync(&d.cell, &d.r);
        let out = fire_all(&mut d.r);
        let renews: Vec<(OpId, Vec<crate::event::LockRenewEntry>)> = sends(&out)
            .into_iter()
            .filter_map(|(to, m)| match m {
                PeerMsg::LockRenew { req, entries, .. } if to == 3 => Some((*req, entries.clone())),
                _ => None,
            })
            .collect();
        all.extend(out);
        for (req, entries) in renews {
            for e in entries {
                let reply = owner_answers(&mut n3, &c3, req, e, d.r.clk().honour);
                sync(&d.cell, &d.r);
                all.extend(d.r.step(Event::Peer {
                    from: 3,
                    msg: reply,
                }));
            }
        }
        if sends(&all)
            .iter()
            .any(|(_, m)| matches!(m, PeerMsg::MutateRequest { rid: x, .. } if *x == rid))
        {
            break;
        }
    }
    assert!(
        rotations(&all)
            .iter()
            .any(|(to, _, e)| *to == 3 && e.grant == d.gx),
        "the rotation was not sent again to node 3"
    );
    let id = left_under(&all, rid);
    assert!(
        id != d.gx && n3.meta.locks().get(id).is_some(),
        "the held write left under {id:?}, not node 3's live id"
    );
}

/// Node 3, the lease holder, with `old` (node 1's record of node 2's
/// grant) installed from a non-final mirror (unconfirmed, unsettled).
fn node3_with(old: &Grant) -> (Harness, Cell) {
    let mut n3 = Harness::new(3);
    n3.hold(3, None);
    n3.core.locks_start(n3.clk(), &n3.meta, &mut Vec::new());
    let c3 = clocked(&n3);
    n3.meta.locks().install(Grant {
        confirmed: Grant::UNCONFIRMED,
        settled: false,
        until: n3.clk().wait.plus(10_000_000),
        ..*old
    });
    (n3, c3)
}

/// The lease reads in `out` answered with node 1 (node 2 relearns its
/// owner after a transport failure).
fn answer_lease_reads(d: &mut Doubt, out: Vec<Action>) {
    for (op, req) in s3_ops(&out) {
        if matches!(req, S3Op::LeaseGet) {
            let body = lease_of(1, 1, d.r.now.0 + 1_000_000_000);
            sync(&d.cell, &d.r);
            let more = d.r.step(Event::S3 {
                op,
                result: S3Result::LeaseGet(Ok(Some((body, tag())))),
            });
            answer_lease_reads(d, more);
        }
    }
}

/// S2c (review 5 S-J): a takeover between the first rotation's mint and
/// the re-sent one. Node 1 mints G' for the first request (its answer is
/// slow); node 3 takes over with a non-final mirror listing the grant
/// under its old id, and the re-sent request reaches node 3, which mints
/// G''. G' is unknown at node 3. The first answer renames the node to G'
/// while the re-sent request is out to node 3; a write held for the
/// rotation stays held (G' awaits confirmation) and leaves under node 3's
/// live id. Red if a re-sent rename is not held for confirmation, or if the
/// confirmation ignores a request out to another owner.
#[test]
fn lockspan_s2c_a_takeover_between_two_mints_ends_under_the_new_owners_id() {
    let mut d = doubted(7, 7, false);
    let (_, req1, e1) = until_rotation(&mut d.r, &d.cell, 2_000).expect("no rotation");
    // Node 3's mirror is taken before the mint.
    let old = d.holder.meta.locks().get(d.gx).expect("the old record");
    let reply1 = owner_answers(&mut d.holder, &d.hcell, req1, e1, d.r.clk().honour);
    let g1 = renewed_id(&reply1);
    // Node 3 takes over.
    let (mut n3, c3) = node3_with(&old);
    d.r.core.lease.cached_holder = Some(3);
    let f = d.r.core.config().forward_timeout_ms;
    let mut second = None;
    for _ in 0..(3 * f / 10) {
        d.r.advance(10);
        sync(&d.cell, &d.r);
        if let Some(x) = rotations(&fire_all(&mut d.r)).into_iter().next() {
            second = Some(x);
            break;
        }
    }
    let (to2, req2, e2) = second.expect("the rotation was not sent again");
    assert_eq!(to2, 3, "the re-send goes to the new owner");
    let tag = LockTag(vec![LockToken::window(d.gx, 1_000_000)]);
    let rid = submit_tagged(&mut d.r, &d.cell, 2, 7, &tag);
    // The first answer arrives while the re-send is out to node 3.
    sync(&d.cell, &d.r);
    let mut all = d.r.step(Event::Peer {
        from: 1,
        msg: reply1,
    });
    assert_eq!(d.r.meta.locks().held(7).map(|h| h.id), Some(g1));
    // Node 3 answers the re-send (a mint over the old id it has).
    let reply2 = owner_answers(&mut n3, &c3, req2, e2, d.r.clk().honour);
    let g2 = renewed_id(&reply2);
    assert_ne!(g2, g1);
    sync(&d.cell, &d.r);
    all.extend(d.r.step(Event::Peer {
        from: 3,
        msg: reply2,
    }));
    // Renewals go to node 3 now.
    for _ in 0..(3 * f / 10) {
        d.r.advance(10);
        sync(&d.cell, &d.r);
        let out = fire_all(&mut d.r);
        let renews: Vec<(OpId, Vec<crate::event::LockRenewEntry>)> = sends(&out)
            .into_iter()
            .filter_map(|(to, m)| match m {
                PeerMsg::LockRenew { req, entries, .. } if to == 3 => Some((*req, entries.clone())),
                _ => None,
            })
            .collect();
        all.extend(out);
        for (req, entries) in renews {
            for e in entries {
                let reply = owner_answers(&mut n3, &c3, req, e, d.r.clk().honour);
                sync(&d.cell, &d.r);
                all.extend(d.r.step(Event::Peer {
                    from: 3,
                    msg: reply,
                }));
            }
        }
        if sends(&all)
            .iter()
            .any(|(_, m)| matches!(m, PeerMsg::MutateRequest { rid: x, .. } if *x == rid))
        {
            break;
        }
    }
    let id = left_under(&all, rid);
    assert!(
        n3.meta.locks().get(id).is_some(),
        "the held write left under {id:?}, unknown at the new owner (G' {g1:?}, G'' {g2:?})"
    );
}

/// K1 (model test): a co-holder's write of the same file, submitted before
/// the in-doubt end, waits at the core's gate behind the doubted op. Let go
/// by that op's finish, it is not sent under the id being rotated: it waits
/// for the rotation and leaves under the new id (or reaches its own
/// deadline unsent). Red before the fix (sent under the old id in the
/// in-doubt end's own step).
#[test]
fn lockspan_k1_a_write_gated_behind_the_doubted_op_waits_for_the_rotation() {
    let (mut d, rid2, end) = doubted_full(7, 7, false, false, true);
    let rid2 = rid2.expect("submitted");
    let gx = d.gx;
    let early: Vec<GrantId> = sends(&end)
        .into_iter()
        .filter_map(|(_, m)| match m {
            PeerMsg::MutateRequest { rid, tag, .. } if *rid == rid2 => {
                tag.0.first().map(|t| t.grant)
            }
            _ => None,
        })
        .collect();
    assert!(
        !early.contains(&gx),
        "the gated write left under the id being rotated: {early:?}"
    );
    let bound = 3 * d.r.core.config().forward_timeout_ms;
    let all = serve_renewals(&mut d, rid2, bound);
    // (It may also reach its own deadline unsent: it waited behind the
    // doubted op's attempts. What leaves goes under the new id.)
    for (_, m) in sends(&all) {
        if let PeerMsg::MutateRequest { rid, tag, .. } = m {
            if *rid == rid2 {
                let id = tag.0.first().map(|t| t.grant).expect("tagged");
                assert!(
                    id != gx && d.holder.meta.locks().get(id).is_some(),
                    "left under {id:?}"
                );
            }
        }
    }
}

/// L2g (model test seed 20736): the doubted op's token grant left the node
/// unrotated (dropped before the in-doubt end), so its record may live at
/// the owner up to a token memory. A write under that id (a release flush
/// held at the gate behind the doubted op, here submitted after it) is held
/// in the core until the gate ends: sent meanwhile, it could be judged
/// exactly there, before or after a copy of the doubted op. Red before the
/// fix (sent at once).
#[test]
fn lockspan_l2g_a_write_under_a_grant_gone_unrotated_waits_for_its_gate() {
    let d = doubted_with(7, 8, false, true);
    let tag = LockTag(vec![LockToken::window(d.gy, 1_000_000)]);
    let mut r = d.r;
    // No grant is left here at all (nothing else keeps the tick going).
    sync(&d.cell, &r);
    let _woke = r.meta.locks().local_unlock(7, 5, 0, 9, r.clk());
    let _woke = r.meta.locks().local_unlock(7, 6, 20, 29, r.clk());
    assert!(r.meta.locks().drop_unreleased(7, d.gx));
    assert_eq!(r.meta.locks().held_count(), 0);
    let rid = submit_tagged(&mut r, &d.cell, 2, 8, &tag);
    assert!(
        !r.core.clients.contains_key(&rid),
        "a write under the doubted id gone unrotated was not held"
    );
    past_token_memory(&mut r, &d.cell);
    // (Within a poll of the gate's end: the tick polls while it stands.)
    let poll = r.core.dl_t().lock_poll.clamp(1, 1_000);
    let mut out = Vec::new();
    for _ in 0..(poll / 10 + 5) {
        r.advance(10);
        sync(&d.cell, &r);
        out.extend(fire_all(&mut r));
        if r.core.clients.contains_key(&rid) {
            break;
        }
    }
    assert!(
        sends(&out)
            .iter()
            .any(|(_, m)| matches!(m, PeerMsg::MutateRequest { rid: x, .. } if *x == rid))
            || r.core.clients.contains_key(&rid),
        "not let go once the gate ended (now {:?}): {}",
        r.clk().honour,
        r.meta.locks().rotation_state_debug()
    );
}

/// H1 (review 4 MUST-H): a rotation sent twice; the first answer renames
/// to an id that awaits confirmation, and the renewal of that id is
/// answered Lost (the grant goes). The held write is let go in that same
/// step (and refused), and the lost id no longer awaits confirmation after
/// a tick. Red before the fix.
#[test]
fn lockspan_h1_a_lost_id_awaiting_confirmation_does_not_hang_a_held_write() {
    let mut d = doubted(7, 7, false);
    let (_, req1, e1) = until_rotation(&mut d.r, &d.cell, 2_000).expect("no rotation");
    let f = d.r.core.config().forward_timeout_ms;
    let mut second = None;
    for _ in 0..(f / 10 + 40) {
        d.r.advance(10);
        sync(&d.cell, &d.r);
        if let Some(x) = rotations(&fire_all(&mut d.r)).into_iter().next() {
            second = Some(x);
            break;
        }
    }
    let (_, req2, e2) = second.expect("the rotation was not sent again");
    let reply1 = owner_answers(&mut d.holder, &d.hcell, req1, e1, d.r.clk().honour);
    let g1 = renewed_id(&reply1);
    let _reply2 = owner_answers(&mut d.holder, &d.hcell, req2, e2, d.r.clk().honour);
    let tag = LockTag(vec![LockToken::window(d.gx, 1_000_000)]);
    let rid = submit_tagged(&mut d.r, &d.cell, 2, 7, &tag);
    sync(&d.cell, &d.r);
    d.r.step(Event::Peer {
        from: 1,
        msg: reply1,
    });
    assert_eq!(d.r.meta.locks().held(7).map(|h| h.id), Some(g1));
    // A write submitted after the rename names g1 itself (awaiting
    // confirmation): held too.
    let rid_b = submit_tagged(&mut d.r, &d.cell, 3, 7, &tag);
    assert!(
        !d.r.core.clients.contains_key(&rid_b),
        "not held for the confirmation"
    );
    // The renewal of g1 leaves at once and is answered Lost.
    let mut renewal = None;
    for _ in 0..200 {
        d.r.advance(10);
        sync(&d.cell, &d.r);
        let out = fire_all(&mut d.r);
        if let Some(req) = sends(&out).into_iter().find_map(|(to, m)| match m {
            PeerMsg::LockRenew { req, entries, .. }
                if to == 1 && entries.iter().any(|e| e.grant == g1) =>
            {
                Some(*req)
            }
            _ => None,
        }) {
            renewal = Some(req);
            break;
        }
    }
    let req = renewal.expect("no renewal of the renamed id");
    sync(&d.cell, &d.r);
    let mut all = d.r.step(Event::Peer {
        from: 1,
        msg: PeerMsg::LockRenewed {
            req,
            results: vec![(7, g1, crate::event::LockRenewResult::Lost)],
        },
    });
    // Let go in the very step that loses the grant (review 5 S-J), both
    // the one held for the rotation and the one held for the confirmation.
    assert!(
        sends(&all)
            .iter()
            .any(|(_, m)| matches!(m, PeerMsg::MutateRequest { rid: x, .. } if *x == rid)),
        "the held write was not let go when its grant was lost: {all:?}"
    );
    // (The second is submitted: it waits at the gate behind the first, a
    // write of the same file.)
    assert!(
        d.r.core.clients.contains_key(&rid_b),
        "the write held for the confirmation was not let go when its grant was lost"
    );
    // Nothing of the lost id stays awaiting confirmation (the tick would
    // poll for ever).
    let poll = d.r.core.dl_t().lock_poll.clamp(1, 1_000);
    d.r.advance(poll + 1);
    sync(&d.cell, &d.r);
    all.extend(fire_all(&mut d.r));
    assert!(
        !d.r.meta.locks().rotation_any(d.r.clk()),
        "a lost id still awaits confirmation: {}",
        d.r.meta.locks().rotation_state_debug()
    );
}

/// I1/I2 setup: node 2 holds files 7 (`gx`) and 8 (`gy`) minted by node 1,
/// owner 5 locks both and builds its tag (token gx).
fn owners_tagged() -> (Harness, Harness, Cell, GrantId, LockTag) {
    let (mut holder, mut r) = pair();
    holder
        .core
        .locks_start(holder.clk(), &holder.meta, &mut Vec::new());
    r.core.locks_start(r.clk(), &r.meta, &mut Vec::new());
    let cell = clocked(&r);
    let until = holder.clk().wait.plus(10_000_000);
    let gx = holder
        .meta
        .locks()
        .grant(1, 2, 7, LockMode::Exclusive, until, 0);
    let gy = holder
        .meta
        .locks()
        .grant(1, 2, 8, LockMode::Exclusive, until, 0);
    r.meta.locks().install_held(7, held_of(&r, gx));
    r.meta.locks().install_held(8, held_of(&r, gy));
    assert_eq!(lock(&r, &cell, 7, 5, (0, 9)), LocalOutcome::Done);
    assert_eq!(lock(&r, &cell, 8, 5, (0, 9)), LocalOutcome::Done);
    sync(&cell, &r);
    let tag = r.meta.locks().owner_tag(&[5], r.clk(), 2).expect("tag");
    assert_eq!(tag.0.first().map(|t| t.grant), Some(gx));
    (holder, r, cell, gx, tag)
}

/// After the rename: the write is submitted, its caller gives up and
/// unlocks file 8; a new owner on 8 waits while the core has the write.
fn owners_still_held(mut r: Harness, cell: Cell, tag: LockTag) {
    let rid = submit_tagged(&mut r, &cell, 1, 10, &tag);
    assert!(r.core.clients.contains_key(&rid));
    r.meta.locks().pin_in_doubt(&tag, Some(rid));
    r.meta.locks().tag_end(&tag, true, r.clk());
    let _woke = r.meta.locks().local_unlock(8, 5, 0, 9, r.clk());
    assert_eq!(
        lock(&r, &cell, 8, 6, (0, 9)),
        LocalOutcome::Predecessor,
        "file 8 went free: the owners did not follow the rename"
    );
}

/// I1 (review 4 MUST-I): the token's grant is renamed by an install of the
/// owner's newer id (a re-affirmation, an upgrade in place): the owners its
/// tags stood for go with it. Red before the fix.
#[test]
fn lockspan_i1_owners_follow_a_continued_install() {
    let (_holder, r, cell, gx, tag) = owners_tagged();
    let gx2 = GrantId {
        node: gx.node,
        seq: gx.seq + 100,
    };
    r.meta.locks().install_held(7, held_of(&r, gx2));
    assert_eq!(r.meta.locks().held(7).map(|h| h.id), Some(gx2));
    owners_still_held(r, cell, tag);
}

/// I2 (review 4 MUST-I): renamed by a recall adopting the owner's newer id.
/// Red before the fix.
#[test]
fn lockspan_i2_owners_follow_a_recall_adopting_a_newer_id() {
    let (_holder, r, cell, gx, tag) = owners_tagged();
    let gx2 = GrantId {
        node: gx.node,
        seq: gx.seq + 100,
    };
    assert!(r.meta.locks().recall_held(7, gx2).is_some());
    assert_eq!(r.meta.locks().held(7).map(|h| h.id), Some(gx2));
    owners_still_held(r, cell, tag);
}

/// Q-UPGRADE-DROP setup: node 2 holds file 7 shared (`gs`, minted by node 1)
/// under owner 5's read lock, and asks to upgrade it (exclusive). The request
/// `r1` leaves; returned with node 2's harness and the request.
fn upgrade_asked() -> (Harness, Harness, Cell, Cell, GrantId, PeerMsg) {
    let (mut holder, mut r) = pair();
    holder
        .core
        .locks_start(holder.clk(), &holder.meta, &mut Vec::new());
    r.core.locks_start(r.clk(), &r.meta, &mut Vec::new());
    let hcell = clocked(&holder);
    let cell = clocked(&r);
    let until = holder.clk().wait.plus(10_000_000);
    let gs = holder
        .meta
        .locks()
        .grant(1, 2, 7, LockMode::Shared, until, 0);
    r.meta.locks().install_held(
        7,
        HeldGrant {
            mode: LockMode::Shared,
            ..held_of(&r, gs)
        },
    );
    assert_eq!(lock_rw(&r, &cell, 7, 5, (0, 9), false), LocalOutcome::Done);
    sync(&cell, &r);
    let out = r.step(Event::Control {
        op: OpId(5),
        req: Control::Lock {
            ino: 7,
            mode: LockMode::Exclusive,
            blocking: false,
            waited_ms: 0,
        },
    });
    let r1 = sends(&out)
        .into_iter()
        .find_map(|(to, m)| {
            (to == 1 && matches!(m, PeerMsg::LockRequest { .. })).then(|| m.clone())
        })
        .unwrap_or_else(|| panic!("no upgrade request: {out:?}"));
    (holder, r, hcell, cell, gs, r1)
}

/// Node 1 serves `req` (from node 2): its answer to node 2.
fn owner_serves(holder: &mut Harness, hcell: &Cell, req: PeerMsg) -> PeerMsg {
    sync(hcell, holder);
    let mut out = holder.step(Event::Peer { from: 2, msg: req });
    // (A reply the holder holds a moment comes with its timer.)
    for _ in 0..100 {
        if sends(&out).iter().any(|(to, _)| *to == 2) {
            break;
        }
        holder.advance(10);
        sync(hcell, holder);
        out.extend(fire_all(holder));
    }
    sends(&out)
        .into_iter()
        .find_map(|(to, m)| {
            (to == 2
                && matches!(
                    m,
                    PeerMsg::LockReply { .. }
                        | PeerMsg::LockRenewed { .. }
                        | PeerMsg::MutateReply { .. }
                ))
            .then(|| m.clone())
        })
        .unwrap_or_else(|| panic!("node 1 did not answer: {out:?}"))
}

/// Q1 (Q-UPGRADE-DROP, model test seed 7): the upgrade request times out at
/// node 2 and is re-sent; node 1 serves the first one late (an exclusive
/// grant replacing node 2's shared record). Its answer, though superseded
/// by the re-send, is installed over the grant held here: node 2 writes
/// under the owner's id. Red before the fix: dropped as superseded, node 2
/// went on honouring the replaced id, its commits were refused and a
/// release flush became a conflict copy.
#[test]
fn lockspan_q1_a_superseded_upgrade_answer_is_installed() {
    let (mut holder, mut r, hcell, cell, gs, r1) = upgrade_asked();
    let f = r.core.config().forward_timeout_ms;
    for _ in 0..(f / 10 + 5) {
        r.advance(10);
        sync(&cell, &r);
        let _ = fire_all(&mut r);
    }
    let reply = owner_serves(&mut holder, &hcell, r1);
    let PeerMsg::LockReply {
        outcome: crate::event::LockOutcome::Granted { id: gx, .. },
        ..
    } = reply.clone()
    else {
        panic!("not granted: {reply:?}");
    };
    assert!(
        holder.meta.locks().get(gs).is_none(),
        "the shared record stays"
    );
    sync(&cell, &r);
    r.step(Event::Peer {
        from: 1,
        msg: reply,
    });
    assert_eq!(
        r.meta.locks().held(7).map(|h| (h.id, h.mode)),
        Some((gx, LockMode::Exclusive)),
        "the superseded answer was dropped: node 2 still honours the replaced id"
    );
}

/// Q6 (ADR-89, review 7 M1, model test seed 6375): as Q1, but the grant
/// held here names another owner than the node that answers (a grant a
/// takeover's successor renamed in place keeps the earlier owner in its
/// record): the late answer is the same minter's newer id and is installed
/// all the same. Red when the late answer must come from the record's
/// owner.
#[test]
fn lockspan_q6_a_late_answer_is_matched_by_minter_not_by_the_records_owner() {
    let (mut holder, mut r, hcell, cell, gs, r1) = upgrade_asked();
    let mut h = r.meta.locks().held(7).expect("held");
    assert_eq!(h.id, gs);
    h.owner = 3;
    r.meta.locks().install_held(7, h);
    assert_eq!(r.meta.locks().held(7).map(|h| h.owner), Some(3));
    let f = r.core.config().forward_timeout_ms;
    for _ in 0..(f / 10 + 5) {
        r.advance(10);
        sync(&cell, &r);
        let _ = fire_all(&mut r);
    }
    let reply = owner_serves(&mut holder, &hcell, r1);
    let PeerMsg::LockReply {
        outcome: crate::event::LockOutcome::Granted { id: gx, .. },
        ..
    } = reply.clone()
    else {
        panic!("not granted: {reply:?}");
    };
    sync(&cell, &r);
    r.step(Event::Peer {
        from: 1,
        msg: reply,
    });
    assert_eq!(
        r.meta.locks().held(7).map(|h| (h.id, h.mode)),
        Some((gx, LockMode::Exclusive)),
        "the late answer was dropped for the record's owner"
    );
}

/// Q4 (ADR-89, review 7 M3): the upgrade request fails at the transport
/// (delivery unknown) and the op asks again; node 1 had received it and
/// serves it. Its answer, though its request was given up, is installed over
/// the grant held here. Red without the request kept: dropped, node 2 went
/// on honouring the replaced id.
#[test]
fn lockspan_q4_an_answer_to_a_request_failed_at_the_transport_is_installed() {
    let (mut holder, mut r, hcell, cell, _gs, r1) = upgrade_asked();
    let PeerMsg::LockRequest { req, .. } = r1.clone() else {
        panic!("{r1:?}");
    };
    sync(&cell, &r);
    let _ = r.step(Event::PeerFailed {
        req,
        to: 1,
        outage: false,
    });
    let reply = owner_serves(&mut holder, &hcell, r1);
    let PeerMsg::LockReply {
        outcome: crate::event::LockOutcome::Granted { id: gx, .. },
        ..
    } = reply.clone()
    else {
        panic!("not granted: {reply:?}");
    };
    sync(&cell, &r);
    r.step(Event::Peer {
        from: 1,
        msg: reply,
    });
    assert_eq!(
        r.meta.locks().held(7).map(|h| (h.id, h.mode)),
        Some((gx, LockMode::Exclusive)),
        "the answer to the failed request was dropped"
    );
}

/// Q5 (ADR-89, model test seed 9): the upgrade request is delivered twice
/// and served twice, the second time minting over the first. The first
/// answer is installed in time; the second, to a request already answered,
/// is installed late over it: node 2 holds the owner's live id. Red without
/// the answered request kept: the second answer was dropped and node 2
/// went on honouring the replaced id.
#[test]
fn lockspan_q5_a_twice_served_requests_later_answer_is_installed() {
    let (mut holder, mut r, hcell, cell, _gs, r1) = upgrade_asked();
    let a1 = owner_serves(&mut holder, &hcell, r1.clone());
    let a2 = owner_serves(&mut holder, &hcell, r1);
    let id_of = |m: &PeerMsg| match m {
        PeerMsg::LockReply {
            outcome: crate::event::LockOutcome::Granted { id, .. },
            ..
        } => *id,
        other => panic!("not granted: {other:?}"),
    };
    let (first, second) = (id_of(&a1), id_of(&a2));
    assert!(second.seq > first.seq, "{first:?} {second:?}");
    assert!(holder.meta.locks().get(second).is_some());
    for m in [a1, a2] {
        sync(&cell, &r);
        r.step(Event::Peer { from: 1, msg: m });
    }
    assert_eq!(
        r.meta.locks().held(7).map(|h| h.id),
        Some(second),
        "the later answer was dropped: node 2 honours a replaced id"
    );
}

/// Q2 (Q-UPGRADE-DROP, the answer lost): node 1 serves the upgrade and its
/// answer never comes. A commit of node 2 under the replaced shared id is
/// refused at node 1; the refusal renews that grant at once, and the
/// answer renames it to the owner's id, under which the engine sends the
/// commit again (`reissue_after_lapse`) instead of keeping it as a conflict
/// copy. Red before the fix: no renewal until the grant's renewal point.
#[test]
fn lockspan_q2_a_commit_refused_under_a_replaced_id_renews_it_at_once() {
    let (mut holder, mut r, hcell, cell, gs, r1) = upgrade_asked();
    let _lost = owner_serves(&mut holder, &hcell, r1);
    let tag = LockTag(vec![LockToken::window(gs, 1_000_000)]);
    let rid = r.rid(20);
    sync(&cell, &r);
    r.meta.locks().tag_begin(&tag, r.clk());
    let out = r.step(Event::Submit {
        policy: Policy::Client,
        rid,
        op: setattr(7),
        tag: tag.clone(),
    });
    let fwd = sends(&out)
        .into_iter()
        .find_map(|(to, m)| {
            (to == 1 && matches!(m, PeerMsg::MutateRequest { .. })).then(|| m.clone())
        })
        .unwrap_or_else(|| panic!("no forward: {out:?}"));
    // Node 1's answer to the forward, as a refusal for its token (the
    // executor's verdict once the replaced id's window is over or it is
    // ended there: `LockLapsed`).
    let mut refusal = owner_serves(&mut holder, &hcell, fwd);
    let PeerMsg::MutateReply { outcome, .. } = &mut refusal else {
        panic!("{refusal:?}");
    };
    *outcome = MutateOutcome::LockLapsed;
    sync(&cell, &r);
    let mut all = r.step(Event::Peer {
        from: 1,
        msg: refusal,
    });
    let poll = r.core.dl_t().lock_poll.clamp(1, 1_000);
    for _ in 0..(poll / 10 + 5) {
        if sends(&all)
            .iter()
            .any(|(to, m)| *to == 1 && matches!(m, PeerMsg::LockRenew { .. }))
        {
            break;
        }
        r.advance(10);
        sync(&cell, &r);
        all.extend(fire_all(&mut r));
    }
    let renew = sends(&all)
        .into_iter()
        .find_map(|(to, m)| (to == 1 && matches!(m, PeerMsg::LockRenew { .. })).then(|| m.clone()))
        .unwrap_or_else(|| panic!("the refused grant was not renewed at once"));
    let answer = owner_serves(&mut holder, &hcell, renew);
    sync(&cell, &r);
    r.step(Event::Peer {
        from: 1,
        msg: answer,
    });
    let now_id = r.meta.locks().held(7).map(|h| h.id).expect("held");
    assert_ne!(now_id, gs, "not renamed to the owner's id");
    assert!(holder.meta.locks().get(now_id).is_some());
    // The engine's re-send takes its token afresh: under the owner's id.
    let fresh = r.meta.locks().refresh_tag(&tag, r.clk());
    assert_eq!(fresh.0.first().map(|t| t.grant), Some(now_id));
}

/// L2h (review 6 S-M): the doubted op's token grant (file 8's) left the node
/// unrotated before the in-doubt end, and so did file 7's: nothing is held.
/// A second write under the same token, at the core's gate behind the
/// doubted op since before its end, waits for the gate (L2g), and leaves
/// once the gate ends: the tick polls while a gate stands, though nothing is
/// held. Red without the gates kept in `rotation_any` (never sent).
#[test]
fn lockspan_l2h_a_gated_write_leaves_when_the_gate_ends_with_nothing_held() {
    let (mut d, rid2, end) = doubted_full(7, 8, false, true, true);
    let rid2 = rid2.expect("submitted");
    assert_eq!(d.r.meta.locks().held_count(), 0);
    assert!(
        !sends(&end)
            .iter()
            .any(|(_, m)| matches!(m, PeerMsg::MutateRequest { rid, .. } if *rid == rid2)),
        "the gated write left under the doubted id at the in-doubt end"
    );
    assert!(d.r.core.clients.contains_key(&rid2), "not held at the gate");
    let keep =
        u64::try_from(d.r.core.lock_ttl_ms() + 2 * d.r.core.lock_margin_ms()).expect("positive");
    let poll = d.r.core.dl_t().lock_poll.clamp(1, 1_000);
    let mut sent = false;
    for _ in 0..((keep + 2 * poll + 200) / 10) {
        d.r.advance(10);
        sync(&d.cell, &d.r);
        let out = fire_all(&mut d.r);
        if sends(&out)
            .iter()
            .any(|(_, m)| matches!(m, PeerMsg::MutateRequest { rid, .. } if *rid == rid2))
        {
            sent = true;
            break;
        }
    }
    assert!(sent, "the gated write never left after its gate ended");
}

/// Q3 (ADR-89, model test seed 11): the upgrade request times out and is
/// re-sent; node 1 serves the re-send first, then the first request, so
/// the first request's grant is the newer one there. Its answer (installed
/// late, Q1) comes first; the re-send's answer, older, comes last and is
/// not installed over it: node 2 holds the owner's live id. Red before the
/// fix: the older answer put node 2 back on a replaced id.
#[test]
fn lockspan_q3_a_reordered_older_grant_answer_is_not_installed() {
    let (mut holder, mut r, hcell, cell, _gs, r1) = upgrade_asked();
    let f = r.core.config().forward_timeout_ms;
    let mut r2 = None;
    for _ in 0..(3 * f / 10) {
        r.advance(10);
        sync(&cell, &r);
        let out = fire_all(&mut r);
        if let Some(m) = sends(&out).into_iter().find_map(|(to, m)| {
            (to == 1 && matches!(m, PeerMsg::LockRequest { .. })).then(|| m.clone())
        }) {
            r2 = Some(m);
            break;
        }
    }
    let r2 = r2.expect("the upgrade request was not sent again");
    let a2 = owner_serves(&mut holder, &hcell, r2);
    let a1 = owner_serves(&mut holder, &hcell, r1);
    let id_of = |m: &PeerMsg| match m {
        PeerMsg::LockReply {
            outcome: crate::event::LockOutcome::Granted { id, .. },
            ..
        } => *id,
        other => panic!("not granted: {other:?}"),
    };
    let (older, newer) = (id_of(&a2), id_of(&a1));
    assert!(newer.seq > older.seq);
    assert!(holder.meta.locks().get(newer).is_some());
    for m in [a1, a2] {
        sync(&cell, &r);
        r.step(Event::Peer { from: 1, msg: m });
    }
    assert_eq!(
        r.meta.locks().held(7).map(|h| h.id),
        Some(newer),
        "an older answer was installed over the owner's live id"
    );
}

/// L2i (model test seed 93): the doubted op wrote file 8 under file 7's
/// token (`gx`). File 8's own grant (`gy`) is recalled and its owner
/// unlocks: its release waits while the doubt's gate stands on file 8 (a
/// copy of the op could still land on it under `gx`, live at the owner,
/// over the next holder's writes), and `gy` stays renewed meanwhile. Once
/// `gx` is rotated (the gate goes), the release goes. Red before the fix:
/// released at once.
#[test]
fn lockspan_l2i_a_release_waits_for_a_cross_file_doubt_gate() {
    let mut d = doubted(8, 7, false);
    let (gx, gy) = (d.gx, d.gy);
    recall_both(&mut d, 8, gy);
    sync(&d.cell, &d.r);
    let _woke = d.r.meta.locks().local_unlock(8, 5, 0, 9, d.r.clk());
    assert!(d.r.meta.locks().begin_release(8).is_some());
    let released = |out: &[Action]| {
        sends(out)
            .iter()
            .any(|(_, m)| matches!(m, PeerMsg::LockReleased { ino: 8, grant, .. } if *grant == gy))
    };
    let out = d.r.step(Event::LockFlushed {
        ino: 8,
        grant: gy,
        ok: true,
    });
    assert!(
        !released(&out),
        "released while the doubt's gate stands on file 8"
    );
    let bound = 3 * d.r.core.config().forward_timeout_ms;
    let mut all = Vec::new();
    for _ in 0..bound / 10 {
        d.r.advance(10);
        sync(&d.cell, &d.r);
        let out = fire_all(&mut d.r);
        let renews: Vec<(OpId, Vec<crate::event::LockRenewEntry>)> = sends(&out)
            .into_iter()
            .filter_map(|(to, m)| match m {
                PeerMsg::LockRenew { req, entries, .. } if to == 1 => Some((*req, entries.clone())),
                _ => None,
            })
            .collect();
        all.extend(out);
        for (req, entries) in renews {
            for e in entries {
                let reply = owner_answers(&mut d.holder, &d.hcell, req, e, d.r.clk().honour);
                sync(&d.cell, &d.r);
                all.extend(d.r.step(Event::Peer {
                    from: 1,
                    msg: reply,
                }));
            }
        }
        if released(&all) {
            break;
        }
    }
    assert!(
        rotations(&all).iter().any(|(_, _, e)| e.grant == gx),
        "file 7's grant was not rotated"
    );
    assert!(
        released(&all),
        "the release never went once the gate was gone"
    );
}

/// ADR-87 U12g (review S-7, M35): a tagged op in a fresh archive wait (a node
/// that is alive answered it `AwaitingArchive`) that reaches
/// `finish_in_doubt` is not ended in doubt: no rotation is wanted, the op
/// stays registered in the core, and its lock hold stays. Rotating for an op
/// still in flight would gate new owners on the wrong premise. Fails when the
/// archive-wait check sits after `lock_rotate_doubted`, and on the plumbing
/// commit (the answer is heard as an expiry there: no wait starts).
#[test]
fn ackfix_u12g_an_op_in_an_archive_wait_pins_no_doubt_and_wants_no_rotation() {
    let (mut holder, mut r) = pair();
    holder
        .core
        .locks_start(holder.clk(), &holder.meta, &mut Vec::new());
    r.core.locks_start(r.clk(), &r.meta, &mut Vec::new());
    let cell = clocked(&r);
    let g = holder.meta.locks().grant(
        1,
        2,
        7,
        LockMode::Exclusive,
        holder.clk().wait.plus(10_000_000),
        0,
    );
    r.meta.locks().install_held(7, held_of(&r, g));
    let tag = LockTag(vec![LockToken::window(g, 1_000_000)]);
    let rid = r.rid(1);
    let op = r.create("x");
    sync(&cell, &r);
    let out = r.step(Event::Submit {
        policy: Policy::Client,
        rid,
        op,
        tag,
    });
    let req = sends(&out)
        .into_iter()
        .find_map(|(to, m)| match m {
            PeerMsg::MutateRequest { req, .. } if to == 1 => Some(*req),
            _ => None,
        })
        .expect("forwarded to node 1");
    assert!(r.meta.locks().has_op(rid), "the tagged op is registered");
    sync(&cell, &r);
    r.step(Event::Peer {
        from: 1,
        msg: PeerMsg::MutateReply {
            req,
            outcome: MutateOutcome::AwaitingArchive {
                gen: 0,
                retry_ms: 50,
            },
            base: None,
            position: constellation_meta::Position::ZERO,
            gen: 0,
            own_chunks: OwnChunks::None,
            own_rows: None,
            committed: false,
            non_stealable: false,
            stamp: None,
        },
    });
    assert!(
        r.core
            .clients
            .get(&rid)
            .is_some_and(|c| c.archive_wait.is_some()),
        "the wait did not start"
    );
    let mut out = Vec::new();
    let now = r.clk();
    r.core.finish_in_doubt(now, rid, &r.meta, &mut out);
    assert!(
        r.core.clients.contains_key(&rid),
        "the op was ended in doubt while a node that is alive holds it"
    );
    assert!(r.meta.locks().has_op(rid), "the registration was dropped");
    assert!(
        !r.meta.locks().rotation_wanted(g),
        "a rotation is wanted for an op still in flight"
    );
}


// ------------------------------------------- Q-LOCK-CROSSFILE-INFLIGHT

/// Node 1 minted `gx` (file 7), `gy` (file 8) and `gz` (file 9) for node 2.
struct Xf {
    holder: Harness,
    hcell: Cell,
    r: Harness,
    cell: Cell,
    gx: GrantId,
    gy: GrantId,
    gz: GrantId,
}

/// The grants of [`Xf`], node 1's lease made to last (the harness has no
/// bucket to renew it in). Node 2 holds `gx` with a shorter window than
/// `gy`, so a tag built per minter names `gx` only. `writer`: 5 locks files
/// 7 and 8 (it writes file 8 under its own lock); 6 locks only file 7 (file
/// 8 is locked by owner 5). `gy_lapses`: `gy` is short at both ends (its
/// renewals will fail); `gx`'s record at node 1 is long (renewed).
fn xf_setup(writer: u64, gy_lapses: bool) -> Xf {
    let (mut holder, mut r) = pair();
    holder
        .core
        .locks_start(holder.clk(), &holder.meta, &mut Vec::new());
    r.core.locks_start(r.clk(), &r.meta, &mut Vec::new());
    {
        let (mut lease, ltag) = holder
            .core
            .lease
            .held
            .clone()
            .expect("node 1 holds the lease");
        let far = 1_000_000_000;
        lease.expires_unix_ms += far;
        lease.holder_expires_ms += far;
        lease.holder_wait_ms += far;
        let now = holder.clk();
        holder.core.lease.adopt(now, lease, ltag, None);
    }
    let hcell = clocked(&holder);
    let cell = clocked(&r);
    let long = holder.clk().wait.plus(10_000_000);
    let gy_until = if gy_lapses { 6_000 } else { 9_000_000 };
    let gx = holder
        .meta
        .locks()
        .grant(1, 2, 7, LockMode::Exclusive, long, 0);
    let gy = holder.meta.locks().grant(
        1,
        2,
        8,
        LockMode::Exclusive,
        holder.clk().wait.plus(gy_until),
        0,
    );
    let gz = holder
        .meta
        .locks()
        .grant(1, 2, 9, LockMode::Exclusive, long, 0);
    let held = |id: GrantId, ms: u64| HeldGrant {
        until: hm(r.now.plus(ms)),
        renew_at: hm(r.now.plus(ms / 2)),
        ..held_of(&r, id)
    };
    r.meta.locks().install_held(7, held(gx, 5_000));
    r.meta.locks().install_held(8, held(gy, gy_until));
    r.meta.locks().install_held(9, held(gz, 9_000_000));
    match writer {
        5 => {
            assert_eq!(lock(&r, &cell, 7, 5, (0, 9)), LocalOutcome::Done);
            assert_eq!(lock(&r, &cell, 8, 5, (0, 9)), LocalOutcome::Done);
        }
        6 => {
            assert_eq!(lock(&r, &cell, 7, 6, (20, 29)), LocalOutcome::Done);
            assert_eq!(lock(&r, &cell, 8, 5, (0, 9)), LocalOutcome::Done);
        }
        _ => panic!("writer 5 or 6"),
    }
    Xf {
        holder,
        hcell,
        r,
        cell,
        gx,
        gy,
        gz,
    }
}

/// The writer's tag as the engine builds it today (one token per minter,
/// the window that ends first), counted in flight, and `setattr(8)`
/// submitted with it. Its rid, tag and the first forward to node 1 (`None`:
/// none left).
fn xf_write(x: &mut Xf, writer: u64) -> (Rid, LockTag, Option<PeerMsg>) {
    sync(&x.cell, &x.r);
    let tag = x
        .r
        .meta
        .locks()
        .owner_tag(&[writer], x.r.clk(), 2)
        .expect("the writer holds honoured grants");
    x.r.meta.locks().tag_begin(&tag, x.r.clk());
    let rid = x.r.rid(1);
    let out = x.r.step(Event::Submit {
        policy: Policy::Client,
        rid,
        op: setattr(8),
        tag: tag.clone(),
    });
    let fwd = sends(&out).into_iter().find_map(|(to, m)| {
        (to == 1 && matches!(m, PeerMsg::MutateRequest { .. })).then(|| m.clone())
    });
    (rid, tag, fwd)
}

/// Node 1 handles `fwd`: its answer to node 2, and whether the op's token
/// passed node 1's check (no token rejection counted; N1: not inferred from
/// the outcome).
fn xf_judge(x: &mut Xf, fwd: &PeerMsg) -> (MutateOutcome, bool) {
    let before = x.holder.meta.locks().stats().token_rejections;
    sync(&x.hcell, &x.holder);
    let hout = x.holder.step_archived(Event::Peer {
        from: 2,
        msg: fwd.clone(),
    });
    let passed = x.holder.meta.locks().stats().token_rejections == before;
    let outcome = sends(&hout)
        .into_iter()
        .find_map(|(to, m)| match m {
            PeerMsg::MutateReply { outcome, .. } if to == 2 => Some(outcome.clone()),
            _ => None,
        })
        .unwrap_or_else(|| panic!("node 1 did not answer the forward: {hout:?}"));
    (outcome, passed)
}

/// File 8 recalled at both ends; `unlocker` unlocks it; its release begins
/// and its flush is reported: the `LockReleased` it sent, if any.
fn xf_release_8(x: &mut Xf, unlocker: u64) -> (Option<PeerMsg>, Vec<Action>) {
    assert!(x.holder.meta.locks().mark_recalled(x.gy));
    sync(&x.cell, &x.r);
    x.r.step(Event::Peer {
        from: 1,
        msg: PeerMsg::LockRecall {
            req: OpId(77),
            ino: 8,
            grant: x.gy,
        },
    });
    sync(&x.cell, &x.r);
    let _woke = x.r.meta.locks().local_unlock(8, unlocker, 0, 9, x.r.clk());
    assert!(x.r.meta.locks().begin_release(8).is_some());
    sync(&x.cell, &x.r);
    let out = x.r.step(Event::LockFlushed {
        ino: 8,
        grant: x.gy,
        ok: true,
    });
    (xf_released(&out, x.gy), out)
}

fn xf_released(out: &[Action], gy: GrantId) -> Option<PeerMsg> {
    sends(out).into_iter().find_map(|(_, m)| match m {
        PeerMsg::LockReleased { ino: 8, grant, .. } if *grant == gy => Some(m.clone()),
        _ => None,
    })
}

/// X1 / X1n body. The writer's forward of `setattr(8)` is in transit; its
/// caller gives up (an interrupt: the scope ends in doubt) while the core
/// still has the op. File 8 is recalled and owner 5 unlocks it. The release
/// must wait while the core has an op that mutates file 8; then, once node
/// 1 answers the op, it goes. On main: released at once, node 1 ends `gy`,
/// and the forward then passes node 1's token check under `gx` (live,
/// judged exactly) on file 8, which node 1 may have granted elsewhere.
fn xf_x1(writer: u64) {
    let mut x = xf_setup(writer, false);
    let (rid, tag, fwd) = xf_write(&mut x, writer);
    let fwd = fwd.expect("forwarded to node 1");
    assert!(
        tag.0.iter().all(|t| t.grant != x.gy) || writer == 5,
        "a writer with no lock on file 8 named its grant: {tag:?}"
    );
    sync(&x.cell, &x.r);
    x.r.meta.locks().pin_in_doubt(&tag, Some(rid));
    x.r.meta.locks().tag_end(&tag, true, x.r.clk());
    let (rel, _) = xf_release_8(&mut x, 5);
    assert!(x.r.core.clients.contains_key(&rid), "the core still has the op");
    if let Some(rel) = rel {
        sync(&x.hcell, &x.holder);
        x.holder.step(Event::Peer { from: 2, msg: rel });
        let gone = x.holder.meta.locks().get(x.gy).is_none();
        let (outcome, passed) = xf_judge(&mut x, &fwd);
        panic!(
            "file 8's grant was released while the core still has an own write of file 8 \
             (tag {tag:?}); node 1 ended it (record gone: {gone}), then judged the forward: \
             token passed {passed}, {outcome:?}"
        );
    }
    let (outcome, passed) = xf_judge(&mut x, &fwd);
    assert!(passed, "the forward was refused for its token: {outcome:?}");
    let reply = PeerMsg::MutateReply {
        req: match &fwd {
            PeerMsg::MutateRequest { req, .. } => *req,
            _ => unreachable!("a forward"),
        },
        outcome,
        base: None,
        position: constellation_meta::Position::ZERO,
        gen: 0,
        own_chunks: OwnChunks::None,
        own_rows: None,
        committed: false,
        non_stealable: false,
        stamp: None,
    };
    sync(&x.cell, &x.r);
    let mut all = x.r.step(Event::Peer {
        from: 1,
        msg: reply,
    });
    assert!(!x.r.core.clients.contains_key(&rid), "the op did not end");
    // N4: the release goes within the poll that follows the op's end.
    // (`RELEASE_WAIT_POLL_MS`, 250 ms, in 10 ms steps, plus two.)
    for _ in 0..27 {
        if xf_released(&all, x.gy).is_some() {
            break;
        }
        x.r.advance(10);
        sync(&x.cell, &x.r);
        all.extend(fire_all(&mut x.r));
    }
    assert!(
        xf_released(&all, x.gy).is_some(),
        "the release did not go within a poll of the op's end"
    );
}

/// X1: the writer (owner 5) holds file 8's lock itself. Red on main.
#[test]
fn xfile_x1_a_release_waits_for_an_own_op_in_flight_on_its_file() {
    xf_x1(5);
}

/// X1n: the writer (owner 6) holds no lock on file 8 (owner 5 does): R1
/// alone orders this release (S9: killer of `x_r1_off`). Red on main.
#[test]
fn xfile_x1n_a_release_waits_for_a_non_holders_op_in_flight_on_its_file() {
    xf_x1(6);
}

/// X2 / X2d body. Owner 5 writes file 8 under its own lock; `gy`'s renewals
/// fail, it lapses, and node 1 outwaits it (its record expires; node 1 may
/// grant file 8 elsewhere). The write may not pass node 1's token check
/// after that: either nothing left without file 8's grant in its tag (the
/// core refused or re-tagged it), or the forward is refused there. On main
/// the forward carries `gx` only (live at node 1: judged exactly) and passes.
/// `in_doubt` (N2): node 2's core ends the op in doubt first (its rotation
/// of `gx` wanted, never answered: nothing reaches node 1).
fn xf_x2(in_doubt: bool) {
    let mut x = xf_setup(5, true);
    let (rid, _tag, fwd) = xf_write(&mut x, 5);
    if in_doubt {
        let end = until_finished(&mut x.r, &x.cell, rid);
        assert!(
            replies(&end)
                .iter()
                .any(|(r, a)| *r == rid && matches!(a, ClientReply::InDoubt)),
            "not ended in doubt: {end:?}"
        );
    }
    let Some(fwd) = fwd else {
        // Refused at the submit (M1's core guard): nothing can land.
        return;
    };
    x.holder.advance(6_000 + 1_000);
    sync(&x.hcell, &x.holder);
    let _ = fire_all(&mut x.holder);
    let wait = x.holder.clk().wait;
    assert!(
        x.holder
            .meta
            .locks()
            .get(x.gy)
            .is_none_or(|g| g.until <= wait),
        "file 8's grant is not outwaited at node 1"
    );
    assert!(
        x.holder
            .meta
            .locks()
            .get(x.gx)
            .is_some_and(|g| g.until > wait),
        "file 7's grant ended at node 1"
    );
    let (outcome, passed) = xf_judge(&mut x, &fwd);
    assert!(
        !passed,
        "a write of file 8 passed node 1's token check after file 8's grant was outwaited \
         there: {outcome:?}"
    );
    assert_eq!(outcome, MutateOutcome::LockLapsed);
}

/// X2 (H2, review 7 S5): the core still has the op. Red on main.
#[test]
fn xfile_x2_an_exact_cross_file_token_does_not_outlive_its_files_lapsed_grant() {
    xf_x2(false);
}

/// X2d (N2): the core ended the op in doubt, `gx`'s rotation pending.
/// Red on main.
#[test]
fn xfile_x2d_a_doubted_cross_file_write_does_not_outlive_its_files_lapsed_grant() {
    xf_x2(true);
}

/// X2c (controls, M7; green on main): after file 8's grant is outwaited at
/// node 1, a forward of `setattr(8)` whose tag names it is refused whatever
/// the order of the tokens and however many one minter has (a check that
/// reads only the first or the last token per minter passes `gx`).
#[test]
fn xfile_x2c_a_forward_naming_its_files_lapsed_grant_is_refused() {
    let x0 = xf_setup(5, true);
    let (gx, gy, gz) = (x0.gx, x0.gy, x0.gz);
    drop(x0);
    for order in [vec![gx, gy], vec![gy, gx], vec![gx, gy, gz], vec![gz, gx, gy]] {
        let mut x = xf_setup(5, true);
        assert_eq!((x.gx, x.gy, x.gz), (gx, gy, gz), "grant ids differ per setup");
        let tag = LockTag(order.iter().map(|g| LockToken::window(*g, 500)).collect());
        let rid = x.r.rid(1);
        sync(&x.cell, &x.r);
        let out = x.r.step(Event::Submit {
            policy: Policy::Client,
            rid,
            op: setattr(8),
            tag,
        });
        let fwd = sends(&out)
            .into_iter()
            .find_map(|(to, m)| {
                (to == 1 && matches!(m, PeerMsg::MutateRequest { .. })).then(|| m.clone())
            })
            .unwrap_or_else(|| panic!("no forward: {out:?}"));
        x.holder.advance(6_000 + 1_000);
        sync(&x.hcell, &x.holder);
        let _ = fire_all(&mut x.holder);
        let (outcome, passed) = xf_judge(&mut x, &fwd);
        assert!(!passed, "order {order:?}: token passed ({outcome:?})");
        assert_eq!(outcome, MutateOutcome::LockLapsed, "order {order:?}");
    }
}
