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
use std::collections::BTreeSet;

type Cell = std::sync::Arc<std::sync::Mutex<Now>>;

pub(super) fn held_of(r: &Harness, id: GrantId) -> HeldGrant {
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
        turns: 0,
        laundered: None,
        relaunders: 0,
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
    // ADR-91 R2: a holder of the file it writes names that file's grant, so
    // a write under another file's token alone is a non-holder's: its writer
    // locks only the token's file (owner 6 on 7, owner 12 on 8), and the
    // token's grant was minted for it.
    if op_ino != token_of {
        let writer = if token_of == 7 {
            6
        } else {
            assert_eq!(lock(&r, &cell, 8, 12, (40, 49)), LocalOutcome::Done);
            12
        };
        let _ = r.meta.locks().owner_tag(&[writer], r.clk(), 2);
    }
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
        if op_ino != token_of && token_of == 8 {
            let _woke = r.meta.locks().local_unlock(8, 12, 40, 49, r.clk());
        }
        assert_eq!(
            r.meta.locks().drop_unreleased(token_of, grant),
            constellation_meta::locks::EndHeld::Ended
        );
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
            assert_eq!(
                r.meta.locks().drop_unreleased(7, gx),
                constellation_meta::locks::EndHeld::Ended
            );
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

/// ADR-101: the write names what its client could read when it was submitted,
/// not when the rotation is over. Red when the position is taken as it leaves.
#[test]
fn a_write_held_for_a_rotation_names_the_journal_as_at_its_submission() {
    let mut d = doubted(7, 7, false);
    let (_, req, entry) = until_rotation(&mut d.r, &d.cell, 2_000).expect("no rotation");
    let hears_of = |r: &Harness, jseq: u64| {
        let mut p = constellation_meta::Position::ZERO;
        p.pending = Some(constellation_meta::JournalPos { epoch: 1, jseq });
        r.meta.session().note_frontier(&p);
        p.pending
    };
    let early = hears_of(&d.r, 1_010);
    let rid = d.r.rid(2);
    sync(&d.cell, &d.r);
    d.r.step(Event::Submit {
        policy: Policy::Client,
        rid,
        op: setattr(7),
        tag: LockTag(vec![LockToken::window(d.gx, 1_000_000)]),
    });
    assert_eq!(d.r.core.stats.lock_rotation_deferred_ops, 1, "premise");
    let late = hears_of(&d.r, 1_025);
    let reply = owner_answers(&mut d.holder, &d.hcell, req, entry, d.r.clk().honour);
    sync(&d.cell, &d.r);
    let out = d.r.step(Event::Peer {
        from: 1,
        msg: reply,
    });
    let named = sends(&out).into_iter().find_map(|(_, m)| match m {
        PeerMsg::MutateRequest {
            rid: x, deps, df, ..
        } if *x == rid => Some((deps.pending, df.rests_on)),
        _ => None,
    });
    assert_eq!(named, Some((late, early)), "{out:?}");
}

/// ADR-91 R2 (F1): a write held for a rotation was registered at its
/// submit; when the rotation is done and it goes out, the guard refuses it
/// (a co-owner locked the file it writes, under a grant its tag does not
/// name, while it was held). Refused, it is answered `LockLapsed`, nothing
/// is sent, and its registration ends with it: no orphan (debug: the core's
/// end-of-step assertion).
#[test]
fn xfile_f1_a_held_write_refused_when_it_goes_out_ends_its_registration() {
    let mut d = doubted(7, 7, false);
    let (_, req, entry) = until_rotation(&mut d.r, &d.cell, 2_000).expect("no rotation");
    // Nothing is held on file 9 yet: the guard lets the write through.
    let tag = LockTag(vec![LockToken::window(d.gx, 1_000_000)]);
    let rid = d.r.rid(2);
    sync(&d.cell, &d.r);
    let out = d.r.step(Event::Submit {
        policy: Policy::Client,
        rid,
        op: setattr(9),
        tag,
    });
    assert!(
        !sends(&out)
            .iter()
            .any(|(_, m)| matches!(m, PeerMsg::MutateRequest { rid: x, .. } if *x == rid)),
        "sent while the rotation is outstanding: {out:?}"
    );
    assert_eq!(d.r.core.stats.lock_rotation_deferred_ops, 1);
    assert!(d.r.meta.locks().has_op(rid), "registered at its submit");
    // While it is held, the co-owner locks file 9 under a grant held here.
    let until = d.holder.clk().wait.plus(10_000_000);
    let gz = d
        .holder
        .meta
        .locks()
        .grant(1, 2, 9, LockMode::Exclusive, until, 0);
    d.r.meta.locks().install_held(9, held_of(&d.r, gz));
    assert_eq!(lock(&d.r, &d.cell, 9, 6, (0, 9)), LocalOutcome::Done);
    let reply = owner_answers(&mut d.holder, &d.hcell, req, entry, d.r.clk().honour);
    sync(&d.cell, &d.r);
    let out = d.r.step(Event::Peer {
        from: 1,
        msg: reply,
    });
    assert!(
        replies(&out).iter().any(|(x, a)| *x == rid
            && matches!(a, ClientReply::Outcome(MutateOutcome::LockLapsed))),
        "the held write was not refused: {out:?}"
    );
    assert!(
        !sends(&out)
            .iter()
            .any(|(_, m)| matches!(m, PeerMsg::MutateRequest { rid: x, .. } if *x == rid)),
        "a refused write was sent: {out:?}"
    );
    assert_eq!(
        d.r.core.stats.lock_holds_orphaned_max, 0,
        "the refused write's registration was left behind"
    );
    assert!(!d.r.meta.locks().has_op(rid), "still registered");
}

/// F2 (I3): file 7's grant `a` (minted by node 1) is recalled and its
/// release flush is out when a new owner (node 3, after a takeover)
/// re-grants file 7 here under an id of its own, recalled too. Its release
/// flush is answered and the release waits for an own op mutating file 7;
/// then the late answer to `a`'s flush arrives. It is not this release's:
/// once the op ends, `b`'s release goes. (Approximation: the takeover's
/// re-grant is installed on the table directly.)
#[test]
fn xfile_f2_a_late_flush_answer_of_a_replaced_grant_keeps_the_release_wait() {
    let (holder, mut r) = pair();
    r.core.locks_start(r.clk(), &r.meta, &mut Vec::new());
    let cell = clocked(&r);
    let until = holder.clk().wait.plus(10_000_000);
    let a = holder
        .meta
        .locks()
        .grant(1, 2, 7, LockMode::Exclusive, until, 0);
    let mut ha = held_of(&r, a);
    ha.recalled = true;
    r.meta.locks().install_held(7, ha);
    // (A local lock used it: no longer `first_use`.)
    assert_eq!(lock(&r, &cell, 7, 5, (0, 9)), LocalOutcome::Done);
    let _woke = r.meta.locks().local_unlock(7, 5, 0, 9, r.clk());
    assert!(r.meta.locks().begin_release(7).is_some(), "a's release");
    let b = GrantId { node: 3, seq: 1 };
    let mut hb = held_of(&r, b);
    hb.recalled = true;
    r.meta.locks().install_held(7, hb);
    assert!(
        r.meta.locks().held(7).is_some_and(|h| h.id == b),
        "b not held"
    );
    assert_eq!(lock(&r, &cell, 7, 5, (0, 9)), LocalOutcome::Done);
    // An own op on file 7 in the core while owner 5 still holds its lock (it
    // counts toward the release's hold); then the unlock and the release.
    let rid = r.rid(1);
    sync(&cell, &r);
    r.step(Event::Submit {
        policy: Policy::Client,
        rid,
        op: setattr(7),
        tag: LockTag(vec![]),
    });
    let _woke = r.meta.locks().local_unlock(7, 5, 0, 9, r.clk());
    assert!(r.meta.locks().begin_release(7).is_some(), "b's release");
    assert!(
        r.meta.locks().release_held_by_ino(7, r.clk()),
        "the op holds nothing of file 7"
    );
    let released_b = |out: &[Action]| {
        sends(out)
            .iter()
            .any(|(_, m)| matches!(m, PeerMsg::LockReleased { ino: 7, grant, .. } if *grant == b))
    };
    sync(&cell, &r);
    let out = r.step(Event::LockFlushed {
        ino: 7,
        grant: b,
        ok: true,
        kernel: crate::event::KernelState::Clean,
    });
    assert!(
        !released_b(&out),
        "released with the op in the core: {out:?}"
    );
    sync(&cell, &r);
    let out = r.step(Event::LockFlushed {
        ino: 7,
        grant: a,
        ok: true,
        kernel: crate::event::KernelState::Clean,
    });
    assert!(
        !released_b(&out),
        "released with the op in the core: {out:?}"
    );
    let mut all = until_finished(&mut r, &cell, rid);
    let mut waited = 0;
    while !released_b(&all) && waited < 60_000 {
        r.advance(10);
        waited += 10;
        sync(&cell, &r);
        all.extend(fire_all(&mut r));
    }
    assert!(
        released_b(&all),
        "b's release never went after the op ended (held {:?})",
        r.meta.locks().held(7)
    );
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
        .register_op(r.rid(9), vec![7], &[], &LockTag::NONE)
        .expect("no file token is required");
    assert_eq!(r.core.lock_holds_orphaned(&r.meta), 1);
}

/// A core restarted in-process (incarnation + 1, the lock table kept)
/// forgets the earlier core's registrations at `locks_start` (m25).
#[test]
fn lockspan_ctl_a_restarted_core_forgets_the_old_registrations() {
    let (_holder, mut r) = pair();
    r.core.locks_start(r.clk(), &r.meta, &mut Vec::new());
    let old = r.rid(9);
    r.meta
        .locks()
        .register_op(old, vec![7], &[], &LockTag::NONE)
        .expect("no file token is required");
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
    // (The writer's own lock on 8: `doubted_full`.)
    let _woke = d.r.meta.locks().local_unlock(8, 12, 40, 49, d.r.clk());
    let _woke = d.r.meta.locks().local_unlock(7, 5, 0, 9, d.r.clk());
    assert_eq!(
        d.r.meta.locks().drop_unreleased(8, d.gy),
        constellation_meta::locks::EndHeld::Ended
    );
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
    r.meta
        .locks()
        .register_op(rid, vec![7], &[], &LockTag::NONE)
        .expect("no file token is required");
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
    // ADR-91 R2: under file 7's token alone, the writer of 9 is one with no
    // lock on 9 (owner 6, whose lock is on 7).
    let _ = d.r.meta.locks().owner_tag(&[6], d.r.clk(), 2);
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
        None,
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
    assert_eq!(
        r.meta.locks().drop_unreleased(7, d.gx),
        constellation_meta::locks::EndHeld::Ended
    );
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
    // (Let go: sent, or refused at once as lapsed by the core's guard, which
    // finds a local lock on a file whose grant is gone, ADR-91 M-1: either
    // ends the hold.)
    let let_go = |rid: Rid, all: &[Action]| {
        sends(all)
            .iter()
            .any(|(_, m)| matches!(m, PeerMsg::MutateRequest { rid: x, .. } if *x == rid))
            || replies(all).iter().any(|(r, a)| {
                *r == rid && matches!(a, ClientReply::Outcome(MutateOutcome::LockLapsed))
            })
    };
    assert!(
        let_go(rid, &all),
        "the held write was not let go when its grant was lost: {all:?}"
    );
    // (The second is submitted: it waits at the gate behind the first, a
    // write of the same file, or is refused like it.)
    assert!(
        d.r.core.clients.contains_key(&rid_b) || let_go(rid_b, &all),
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
        kernel: crate::event::KernelState::Clean,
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
    let tag =
        x.r.meta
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
    xf_release_8_begin(x, unlocker);
    let out = x.r.step(Event::LockFlushed {
        ino: 8,
        grant: x.gy,
        ok: true,
        kernel: crate::event::KernelState::Clean,
    });
    (xf_released(&out, x.gy), out)
}

/// [`xf_release_8`] up to the release's begin (its flush not reported yet).
fn xf_release_8_begin(x: &mut Xf, unlocker: u64) {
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
    let Some(fwd) = fwd else {
        // ADR-91 R2 (S9): a holder of file 8 whose tag lacks file 8's grant
        // is refused at the submit, nothing sent: nothing can land. (The
        // fixed builder's variant is X1f.) A non-holder's op goes.
        assert_eq!(writer, 5, "a non-holder's op was not sent");
        assert!(!x.r.core.clients.contains_key(&rid), "the refused op stays");
        return;
    };
    assert!(
        tag.0.iter().all(|t| t.grant != x.gy) || writer == 5,
        "a writer with no lock on file 8 named its grant: {tag:?}"
    );
    sync(&x.cell, &x.r);
    x.r.meta.locks().pin_in_doubt(&tag, Some(rid));
    x.r.meta.locks().tag_end(&tag, true, x.r.clk());
    let (rel, _) = xf_release_8(&mut x, 5);
    assert!(
        x.r.core.clients.contains_key(&rid),
        "the core still has the op"
    );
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
    if fwd.is_none() {
        // Refused at the submit (M1's core guard): nothing can land, and
        // nothing ends in doubt (the fixed builder's variant is X2df).
        return;
    }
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
        unreachable!("checked above");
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
    for order in [
        vec![gx, gy],
        vec![gy, gx],
        vec![gx, gy, gz],
        vec![gz, gx, gy],
    ] {
        let mut x = xf_setup(5, true);
        assert_eq!(
            (x.gx, x.gy, x.gz),
            (gx, gy, gz),
            "grant ids differ per setup"
        );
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

// ------------------------------------- Q-LOCK-CROSSFILE-INFLIGHT, the fix

/// The tag the fixed engine builds for `writer`'s mutation of `inos` (ADR-91
/// R2: `current_tag_for`): one token per minter (`owner_tag`), plus the
/// grant held here on each of `inos` the writer locks (`file_tokens`).
fn xf_fixed_tag(x: &Xf, writer: u64, inos: &[u64]) -> LockTag {
    let locks = x.r.meta.locks();
    let mut tag = locks
        .owner_tag(&[writer], x.r.clk(), 2)
        .expect("the writer holds honoured grants");
    for (_, t) in locks
        .file_tokens(&[writer], inos, x.r.clk(), 2)
        .expect("the writer's file grants are honoured")
    {
        if !tag.0.iter().any(|k| k.grant == t.grant) {
            tag.0.push(t);
        }
    }
    tag
}

/// `setattr(ino)` submitted at node 2 with `tag`: its rid, what the step
/// did, and its first forward to node 1 (`None`: none left).
fn xf_submit(x: &mut Xf, seq: u64, ino: u64, tag: &LockTag) -> (Rid, Vec<Action>, Option<PeerMsg>) {
    sync(&x.cell, &x.r);
    let rid = x.r.rid(seq);
    let out = x.r.step(Event::Submit {
        policy: Policy::Client,
        rid,
        op: setattr(ino),
        tag: tag.clone(),
    });
    let fwd = sends(&out).into_iter().find_map(|(to, m)| {
        (to == 1 && matches!(m, PeerMsg::MutateRequest { .. })).then(|| m.clone())
    });
    (rid, out, fwd)
}

/// Node 1's answer to `fwd`, as node 2 receives it.
fn xf_reply(fwd: &PeerMsg, outcome: MutateOutcome) -> PeerMsg {
    PeerMsg::MutateReply {
        req: match fwd {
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
    }
}

/// Node 1 judges `fwd` and node 2 gets its answer: the actions of that
/// step at node 2.
fn xf_answer(x: &mut Xf, fwd: &PeerMsg) -> Vec<Action> {
    let (outcome, passed) = xf_judge(x, fwd);
    assert!(passed, "the forward was refused for its token: {outcome:?}");
    sync(&x.cell, &x.r);
    x.r.step(Event::Peer {
        from: 1,
        msg: xf_reply(fwd, outcome),
    })
}

/// Run node 2 on in 10 ms steps for `ms`, firing what is due: the actions.
fn xf_run(x: &mut Xf, ms: u64) -> Vec<Action> {
    let mut all = Vec::new();
    for _ in 0..ms / 10 {
        x.r.advance(10);
        sync(&x.cell, &x.r);
        all.extend(fire_all(&mut x.r));
    }
    all
}

/// The inodes `LockTables::set_release_wake` is called with at node 2.
fn xf_wakes(x: &Xf) -> std::sync::Arc<std::sync::Mutex<Vec<u64>>> {
    let calls = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let c = calls.clone();
    x.r.meta
        .locks()
        .set_release_wake(std::sync::Arc::new(move |ino| c.lock().unwrap().push(ino)));
    calls
}

fn xf_refused_lapsed(out: &[Action], rid: Rid) -> bool {
    replies(out)
        .iter()
        .any(|(r, a)| *r == rid && matches!(a, ClientReply::Outcome(MutateOutcome::LockLapsed)))
}

/// X1f (S9, the fixed builder): owner 5 writes file 8 under `[gx, gy]`; its
/// scope is open (the op waits for its answer). File 8's release waits
/// while the op is in flight, and goes within a poll of its answer. Red
/// before the fix: the tag names `gx` only, and the release goes at once.
#[test]
fn xfile_x1f_a_release_waits_for_a_fixed_tags_op_in_flight() {
    let mut x = xf_setup(5, false);
    let tag = xf_fixed_tag(&x, 5, &[8]);
    x.r.meta.locks().tag_begin(&tag, x.r.clk());
    let (rid, _, fwd) = xf_submit(&mut x, 1, 8, &tag);
    let fwd = fwd.unwrap_or_else(|| panic!("not sent (tag {tag:?})"));
    let (rel, _) = xf_release_8(&mut x, 5);
    assert!(
        rel.is_none(),
        "file 8's grant was released with an own write of file 8 in flight (tag {tag:?})"
    );
    assert!(
        tag.0.iter().any(|t| t.grant == x.gy),
        "the fixed tag names file 8's grant: {tag:?}"
    );
    let mut all = xf_answer(&mut x, &fwd);
    assert!(!x.r.core.clients.contains_key(&rid), "the op did not end");
    sync(&x.cell, &x.r);
    x.r.meta.locks().tag_end(&tag, false, x.r.clk());
    all.extend(xf_run(&mut x, 270));
    assert!(
        xf_released(&all, x.gy).is_some(),
        "the release did not go within a poll of the op's end"
    );
}

/// X2df (S9, the fixed builder): owner 5's write of file 8 under `[gx, gy]`
/// ends in doubt (nothing reaches node 1): file 8's grant is doubted and its
/// rotation wanted, as `gx`'s (killer of `x_file_token_not_pinned`). Red
/// before the fix: the tag names `gx` only.
#[test]
fn xfile_x2df_a_doubted_fixed_tags_file_grant_is_pinned_and_rotated() {
    let mut x = xf_setup(5, false);
    let tag = xf_fixed_tag(&x, 5, &[8]);
    x.r.meta.locks().tag_begin(&tag, x.r.clk());
    let (rid, _, fwd) = xf_submit(&mut x, 1, 8, &tag);
    assert!(fwd.is_some(), "not sent (tag {tag:?})");
    let end = until_finished(&mut x.r, &x.cell, rid);
    assert!(
        replies(&end)
            .iter()
            .any(|(r, a)| *r == rid && matches!(a, ClientReply::InDoubt)),
        "not ended in doubt: {end:?}"
    );
    let locks = x.r.meta.locks();
    assert!(
        locks.rotation_wanted(x.gx),
        "file 7's grant is not to be rotated: {}",
        locks.rotation_state_debug()
    );
    assert!(
        locks.rotation_wanted(x.gy),
        "file 8's grant is not to be rotated (tag {tag:?}): {}",
        locks.rotation_state_debug()
    );
}

/// X3 (S1): a non-holder's write of file 8 (owner 6, tag `[gx]`) gives up
/// before the core has it: its scope ends in doubt, file 8 is recalled and
/// flushed — the release waits (the scope's inode pin) — then the submit
/// reaches the core (the pin goes, the registration holds), and the release
/// goes only after the op's answer. Red before the fix (released at once).
#[test]
fn xfile_x3_a_give_up_before_the_core_has_the_op_holds_the_release() {
    let mut x = xf_setup(6, false);
    let tag =
        x.r.meta
            .locks()
            .owner_tag(&[6], x.r.clk(), 2)
            .expect("owner 6 holds an honoured grant");
    let rid = x.r.rid(1);
    sync(&x.cell, &x.r);
    let counted = x.r.meta.locks().ino_begin(&[8]);
    assert_eq!(counted, vec![8], "file 8 counted for the op");
    let until = tag.0.iter().map(|t| t.until_h).max();
    x.r.meta
        .locks()
        .ino_end(&counted, true, Some(rid), until, x.r.clk());
    let (rel, _) = xf_release_8(&mut x, 5);
    assert!(
        rel.is_none(),
        "file 8's grant was released while a given-up write of it may still reach the core"
    );
    let (rid2, _, fwd) = xf_submit(&mut x, 1, 8, &tag);
    assert_eq!(rid2, rid);
    let fwd = fwd.expect("a non-holder's op goes");
    let all = xf_run(&mut x, 300);
    assert!(
        xf_released(&all, x.gy).is_none(),
        "released while the core has the op"
    );
    let mut all = xf_answer(&mut x, &fwd);
    all.extend(xf_run(&mut x, 270));
    assert!(
        xf_released(&all, x.gy).is_some(),
        "the release did not go within a poll of the op's end"
    );
}

/// X4: the core's finish of an own write of file 8 wakes file 8's waiting
/// release once (`end_hold`), and not file 7's, recalled too, which the op
/// does not mutate (killer of `x_core_mut_gate_set`: the gate set holds 7,
/// whose lock owner 5 writes 8 under). Red before the fix (no wake).
#[test]
fn xfile_x4_the_cores_finish_wakes_only_the_files_the_op_mutates() {
    let mut x = xf_setup(5, false);
    let wakes = xf_wakes(&x);
    let tag = xf_fixed_tag(&x, 5, &[8]);
    let (_rid, _, fwd) = xf_submit(&mut x, 1, 8, &tag);
    let fwd = fwd.unwrap_or_else(|| panic!("not sent (tag {tag:?})"));
    assert_eq!(x.r.meta.locks().recall_held(7, x.gx), Some(true));
    let (rel, _) = xf_release_8(&mut x, 5);
    assert!(rel.is_none(), "released with the op in the core");
    wakes.lock().unwrap().clear();
    let out = xf_answer(&mut x, &fwd);
    assert_eq!(
        *wakes.lock().unwrap(),
        vec![8],
        "the op's finish woke these releases ({out:?})"
    );
}

/// X5: X1 with the scope open (no give-up), by a non-holder of file 8
/// (owner 6, tag `[gx]`): file 8's release waits for the op's answer and
/// then for its scope's end, which wakes it at once (killer of
/// `x_tag_end_no_wake`); it is released, not dropped unreleased. Red
/// before the fix.
#[test]
fn xfile_x5_an_open_scope_holds_the_release_and_its_end_wakes_it() {
    let mut x = xf_setup(6, false);
    let wakes = xf_wakes(&x);
    let (rid, tag, fwd) = xf_write(&mut x, 6);
    let fwd = fwd.expect("a non-holder's op goes");
    let counted = x.r.meta.locks().ino_begin(&[8]);
    let (rel, _) = xf_release_8(&mut x, 5);
    assert!(rel.is_none(), "released with the op in flight");
    let mut all = xf_answer(&mut x, &fwd);
    assert!(!x.r.core.clients.contains_key(&rid), "the op did not end");
    all.extend(xf_run(&mut x, 300));
    assert!(
        xf_released(&all, x.gy).is_none(),
        "released while the op's scope is open"
    );
    wakes.lock().unwrap().clear();
    sync(&x.cell, &x.r);
    x.r.meta.locks().tag_end(&tag, false, x.r.clk());
    x.r.meta
        .locks()
        .ino_end(&counted, false, None, None, x.r.clk());
    assert!(
        wakes.lock().unwrap().contains(&8),
        "the scope's end did not wake file 8's release"
    );
    let out = x.r.step(Event::Control {
        op: OpId(90),
        req: Control::LockReleaseWake { ino: 8 },
    });
    assert!(
        xf_released(&out, x.gy).is_some(),
        "the wake did not release file 8 (not dropped unreleased): {out:?}"
    );
}

/// X6 (R1(d)): an own queued replay of `setattr(8)` under `[gx]` (a
/// non-holder's) holds file 8's release up to its token's window, then the
/// grant is dropped unreleased (left to its owner's outwait). Red before
/// the fix (released at once).
#[test]
fn xfile_x6_an_own_replay_of_a_file_holds_its_release_then_drops_it() {
    let mut x = xf_setup(6, false);
    let window = 2_000;
    let tag = LockTag(vec![LockToken::minted(
        x.gx,
        hm(x.r.now.plus(window)),
        x.r.clk(),
        2,
    )]);
    x.r.meta
        .queue_replay(x.r.rid(40), &setattr(8), &tag)
        .expect("queued");
    let (rel, _) = xf_release_8(&mut x, 5);
    assert!(
        rel.is_none(),
        "released with an own replay of file 8 queued"
    );
    assert!(
        x.r.meta.locks().held(8).is_some(),
        "file 8's grant left inside the replay's window"
    );
    let all = xf_run(&mut x, window + 600);
    assert!(
        xf_released(&all, x.gy).is_none(),
        "released past the replay's window: it may still execute"
    );
    assert!(
        x.r.meta.locks().held(8).is_none(),
        "file 8's grant is still held past the replay's window"
    );
}

/// X8 (meta, S9; a control, green before the fix): a tagged op in flight
/// under `[gx, gy]` holds `gy`'s release.
#[test]
fn xfile_x8_a_two_token_tag_holds_each_grants_release() {
    let x = xf_setup(5, false);
    let tag = LockTag(vec![
        LockToken::window(x.gx, 500),
        LockToken::window(x.gy, 500),
    ]);
    x.r.meta.locks().tag_begin(&tag, x.r.clk());
    assert_eq!(
        x.r.meta.locks().release_blocked(x.gy, x.r.clk()),
        Some(None)
    );
}

/// X9 (M1): the core refuses a holder of file 8's write of it whose tag
/// lacks file 8's grant (`LockLapsed`, nothing sent, nothing registered);
/// with `[gx, gy]` it goes. Red before the fix (sent under `[gx]`).
#[test]
fn xfile_x9_the_core_refuses_a_holders_write_without_its_files_token() {
    let mut x = xf_setup(5, false);
    let tag = x.r.meta.locks().owner_tag(&[5], x.r.clk(), 2).unwrap();
    assert!(tag.0.iter().all(|t| t.grant != x.gy), "{tag:?}");
    let (rid, out, fwd) = xf_submit(&mut x, 1, 8, &tag);
    assert!(fwd.is_none(), "sent without file 8's token: {out:?}");
    assert!(
        xf_refused_lapsed(&out, rid),
        "not refused as lapsed: {out:?}"
    );
    assert!(!x.r.core.clients.contains_key(&rid));
    assert!(!x.r.meta.locks().has_op(rid), "registered though refused");
    let fixed = xf_fixed_tag(&x, 5, &[8]);
    let (rid, out, fwd) = xf_submit(&mut x, 2, 8, &fixed);
    assert!(fwd.is_some(), "the fixed tag's op was not sent: {out:?}");
    assert!(x.r.meta.locks().has_op(rid));
}

/// M1 (verify, round 2): a tag whose grants were minted for no known owner
/// (none here, or pruned) is judged as if any lock on the file were its
/// owners': a write of file 8 (locked by owner 5) under `[gx]` alone is
/// refused, and with file 8's grant it goes — also after file 8's grant went
/// on under a new id here (the token names the old one: `refresh_tag`'s
/// lineage). Red before the fix.
#[test]
fn xfile_m1_a_tag_of_unknown_owners_fails_closed() {
    let mut x = xf_setup(5, false);
    let bare = LockTag(vec![LockToken::window(x.gx, 500)]);
    let (rid, out, fwd) = xf_submit(&mut x, 1, 8, &bare);
    assert!(fwd.is_none(), "sent: {out:?}");
    assert!(xf_refused_lapsed(&out, rid), "{out:?}");
    // File 8's grant goes on under a newer id (a re-affirmation installed
    // over it): the token naming the old id is of its lineage.
    let gy2 = GrantId {
        node: 1,
        seq: x.gy.seq + 1000,
    };
    x.r.meta.locks().note_continues(
        &x.holder.meta.locks().get(x.gy).expect("node 1 has gy"),
        gy2,
    );
    let _ = x.r.meta.locks().install_held(8, held_of(&x.r, gy2));
    let two = LockTag(vec![
        LockToken::window(x.gx, 500),
        LockToken::window(x.gy, 500),
    ]);
    let (_rid, out, fwd) = xf_submit(&mut x, 2, 8, &two);
    assert!(
        fwd.is_some(),
        "a token of file 8's grant's lineage was refused: {out:?}"
    );
}

/// X10 (M3): `gy` lapsed here and owner 5 locked file 8 again under a new
/// grant `gy2`: a reissue naming the captured `gy` is refused (no op under
/// `gy2` leaves). Red before the fix.
#[test]
fn xfile_x10_a_reissue_after_the_file_was_locked_again_is_refused() {
    let mut x = xf_setup(5, false);
    let tag = xf_fixed_tag(&x, 5, &[8]);
    let _woke = x.r.meta.locks().local_unlock(8, 5, 0, 9, x.r.clk());
    assert!(x.r.meta.locks().drop_held(8, x.gy));
    let gy2 = x.holder.meta.locks().grant(
        1,
        2,
        8,
        LockMode::Exclusive,
        x.holder.clk().wait.plus(9_000_000),
        0,
    );
    let _ = x.r.meta.locks().install_held(8, held_of(&x.r, gy2));
    let _ = x.r.meta.locks().take_discard(8, x.r.clk(), true);
    assert_eq!(lock(&x.r, &x.cell, 8, 5, (0, 9)), LocalOutcome::Done);
    let (rid, out, fwd) = xf_submit(&mut x, 1, 8, &tag);
    assert!(
        fwd.is_none(),
        "a reissue under the lapsed lineage left: {out:?}"
    );
    assert!(xf_refused_lapsed(&out, rid), "{out:?}");
}

/// X11 (S3, S10): file 8 is recalled with an own write of it in flight: its
/// release waits, and its grant stays renewed meanwhile (no lapse), until
/// the op's answer; then the release goes. Red before the fix (released at
/// once).
#[test]
fn xfile_x11_a_held_release_keeps_its_grant_renewed() {
    // (File 8's grant short at both ends: its renewal point comes inside
    // the hold's bound.)
    let mut x = xf_setup(5, true);
    let tag = xf_fixed_tag(&x, 5, &[8]);
    let (_rid, _, fwd) = xf_submit(&mut x, 1, 8, &tag);
    let fwd = fwd.expect("sent");
    let (rel, _) = xf_release_8(&mut x, 5);
    assert!(rel.is_none(), "released with the op in flight");
    // Past its renewal point, inside the hold's bound: renewed though
    // recalled with no local lock.
    let h = x.r.meta.locks().held(8).expect("held");
    let to = u64::try_from(h.renew_at.0 - x.r.clk().honour.0).expect("ahead") + 20;
    x.r.advance(to);
    sync(&x.cell, &x.r);
    let due = x.r.meta.locks().due_renewals(x.r.clk());
    assert!(
        due.iter().any(|(ino, _)| *ino == 8),
        "file 8's grant held by R1 is not renewed: {due:?}"
    );
    let mut all = xf_answer(&mut x, &fwd);
    all.extend(xf_run(&mut x, 270));
    assert!(xf_released(&all, x.gy).is_some(), "not released");
}

/// X11b (S10, killer of `x_r1_renew_unbounded`; green before the fix, which
/// renews no recalled grant for R1): past the bound (`attempts +
/// settle_cap_span` from the hold's first poll) a grant R1 holds is renewed
/// no more.
#[test]
fn xfile_x11b_a_held_releases_renewal_stops_at_the_bound() {
    let mut x = xf_setup(5, false);
    let tag = xf_fixed_tag(&x, 5, &[8]);
    let (_rid, _, fwd) = xf_submit(&mut x, 1, 8, &tag);
    assert!(fwd.is_some());
    let (rel, _) = xf_release_8(&mut x, 5);
    assert!(rel.is_none());
    let dl = x.r.core.dl_t();
    let bound = dl.attempts + dl.settle_cap_span;
    // File 8's renewal point (far) comes past the bound, its window open.
    let h = x.r.meta.locks().held(8).expect("held");
    let to = u64::try_from(h.renew_at.0 - x.r.clk().honour.0).expect("ahead") + 20;
    assert!(to > bound, "the renewal point is inside the bound");
    x.r.advance(to);
    sync(&x.cell, &x.r);
    assert!(
        x.r.meta.locks().release_held_by_ino(8, x.r.clk()),
        "the op still holds file 8"
    );
    let h = x.r.meta.locks().held(8).expect("held");
    assert!(h.renewing.is_none() && h.until > x.r.clk().honour);
    let due = x.r.meta.locks().due_renewals(x.r.clk());
    assert!(
        !due.iter().any(|(ino, _)| *ino == 8),
        "renewed past the bound: {due:?}"
    );
}

/// X12 (M4): file 8's grant upgraded (a new id over the record, the old one
/// of its lineage here) during an in-flight write named under the old id:
/// the core takes the write's token as the grant's lineage (not refused at
/// the submit). Green before the fix (a control for the guard).
#[test]
fn xfile_x12_an_upgrade_keeps_the_writes_token_in_the_lineage() {
    let mut x = xf_setup(5, false);
    let tag = xf_fixed_tag(&x, 5, &[8]);
    let gy2 = GrantId {
        node: 1,
        seq: x.gy.seq + 1000,
    };
    x.r.meta.locks().note_continues(
        &x.holder.meta.locks().get(x.gy).expect("node 1 has gy"),
        gy2,
    );
    let _ = x.r.meta.locks().install_held(8, held_of(&x.r, gy2));
    let (_rid, out, fwd) = xf_submit(&mut x, 1, 8, &tag);
    assert!(fwd.is_some(), "refused under its grant's lineage: {out:?}");
}

/// M4 (verify, round 2): a recall of file 8 whose writer keeps a shared
/// local lock under the exclusive grant (a local downgrade) runs the whole
/// release chain once it unlocks: an own write of 8 in flight holds it.
#[test]
fn xfile_m4_a_recall_with_a_residual_shared_lock_runs_the_release_chain() {
    let mut x = xf_setup(5, false);
    let _woke = x.r.meta.locks().local_unlock(8, 5, 0, 9, x.r.clk());
    sync(&x.cell, &x.r);
    assert_eq!(
        x.r.meta.locks().local_set(
            8,
            LocalLock {
                owner: 5,
                pid: 1,
                pid_start: 0,
                write: false,
                start: 0,
                end: 9,
            },
            x.r.clk(),
        ),
        LocalOutcome::Done
    );
    let tag = xf_fixed_tag(&x, 5, &[8]);
    assert!(tag.0.iter().any(|t| t.grant == x.gy), "{tag:?}");
    let (_rid, _, fwd) = xf_submit(&mut x, 1, 8, &tag);
    let fwd = fwd.expect("sent");
    let (rel, _) = xf_release_8(&mut x, 5);
    assert!(rel.is_none(), "released with the op in flight");
    let mut all = xf_answer(&mut x, &fwd);
    all.extend(xf_run(&mut x, 270));
    assert!(xf_released(&all, x.gy).is_some(), "not released");
}

/// X13 (M6): an own tagged replay queued by an incarnation before file
/// tokens is held for a token memory from the core's start, across a
/// second restart inside it (still unmarked); then it goes. Red before the
/// fix (sent at once).
#[test]
fn xfile_x13_an_unmarked_replay_is_held_for_a_token_memory() {
    let mut x = xf_setup(5, false);
    let old = Rid {
        node: 2,
        incarnation: 0,
        seq: 77,
    };
    let tag = LockTag(vec![LockToken::window(x.gx, 1_000)]);
    x.r.meta
        .queue_replay(old, &setattr(8), &tag)
        .expect("queued");
    let sent = |out: &[Action]| {
        sends(out)
            .iter()
            .any(|(_, m)| matches!(m, PeerMsg::MutateRequest { rid, .. } if *rid == old))
    };
    let memory = u64::try_from(x.r.core.lock_ttl_ms() + 2 * x.r.core.lock_margin_ms())
        .expect("a positive token memory");
    sync(&x.cell, &x.r);
    let mut out = Vec::new();
    x.r.core.locks_start(x.r.clk(), &x.r.meta, &mut out);
    out.extend(xf_run(&mut x, memory / 2));
    assert!(!sent(&out), "an unmarked replay left inside the hold");
    // A second start inside the hold: still unmarked, held from there.
    sync(&x.cell, &x.r);
    let mut out = Vec::new();
    x.r.core.locks_start(x.r.clk(), &x.r.meta, &mut out);
    out.extend(xf_run(&mut x, memory / 2 + 500));
    assert!(!sent(&out), "the replay left inside the second hold");
    assert!(x.r.core.stats.replays_held_unmarked > 0);
    let out = xf_run(&mut x, memory / 2 + 2_000);
    assert!(
        sent(&out)
            || x.r
                .meta
                .pending_replays()
                .unwrap()
                .iter()
                .all(|q| q.rid != old || q.refused.is_some()),
        "the replay was held past its hold"
    );
}

/// X13b (review 9 NIT, M6 drain): an unmarked replay held for the token
/// memory holds back only the entries on its own keys: a later own replay on
/// the same file waits behind it, one on another file goes on. Red before the
/// change (the drain stopped at the held head).
#[test]
fn xfile_x13b_an_unmarked_replay_holds_back_only_its_keys() {
    let mut x = xf_setup(5, false);
    let old = Rid {
        node: 2,
        incarnation: 0,
        seq: 77,
    };
    let (same, other) = (x.r.rid(78), x.r.rid(79));
    let tag = LockTag(vec![LockToken::window(x.gx, 1_000)]);
    for (rid, ino) in [(old, 8), (same, 8), (other, 9)] {
        x.r.meta
            .queue_replay(rid, &setattr(ino), &tag)
            .expect("queued");
    }
    let sent_of = |out: &[Action], rid: Rid| {
        sends(out)
            .iter()
            .any(|(_, m)| matches!(m, PeerMsg::MutateRequest { rid: r, .. } if *r == rid))
    };
    sync(&x.cell, &x.r);
    let mut out = Vec::new();
    x.r.core.locks_start(x.r.clk(), &x.r.meta, &mut out);
    out.extend(xf_run(&mut x, 500));
    assert!(
        !sent_of(&out, old),
        "the unmarked replay left inside its hold"
    );
    assert!(
        !sent_of(&out, same),
        "a replay of the same file left ahead of the held one"
    );
    assert!(
        sent_of(&out, other),
        "a replay of another file was held behind the held one: {out:?}"
    );
}

/// M7 (round 2; `x_replay_two_tokens_reload`): a replay tagged `[gx, gy]`
/// is persisted and reloaded with both tokens; after `gy` is outwaited at
/// node 1 the replay is refused there. Green before the fix (a control).
#[test]
fn xfile_x_replay_two_tokens_reload() {
    let mut x = xf_setup(5, true);
    let tag = LockTag(vec![
        LockToken::window(x.gx, 9_000),
        LockToken::window(x.gy, 9_000),
    ]);
    x.r.meta
        .queue_replay(x.r.rid(30), &setattr(8), &tag)
        .expect("queued");
    let q = x.r.meta.pending_replays().unwrap();
    let back = &q
        .iter()
        .find(|q| q.rid == x.r.rid(30))
        .expect("queued")
        .lock_tag;
    let grants: Vec<GrantId> = back.0.iter().map(|t| t.grant).collect();
    assert_eq!(grants, vec![x.gx, x.gy], "reloaded with its tokens");
    // The drain sends it (its rid is of this incarnation: no hold).
    let rid = x.r.rid(30);
    let out = xf_run(&mut x, 1_000);
    let fwd = sends(&out)
        .into_iter()
        .find_map(|(to, m)| {
            (to == 1 && matches!(m, PeerMsg::MutateRequest { rid: r, .. } if *r == rid))
                .then(|| m.clone())
        })
        .unwrap_or_else(|| panic!("the replay was not sent: {out:?}"));
    x.holder.advance(7_000);
    sync(&x.hcell, &x.holder);
    let _ = fire_all(&mut x.holder);
    let (outcome, passed) = xf_judge(&mut x, &fwd);
    assert!(
        !passed,
        "a replay naming an outwaited grant passed: {outcome:?}"
    );
}

/// X15 (S6; green before the fix): with no op of the file in flight, a
/// release whose flush published dirty data goes in the step that reports
/// the flush — the flush's own scope has ended by then.
#[test]
fn xfile_x15_a_flushed_release_goes_in_the_flush_step() {
    let mut x = xf_setup(5, false);
    // The release flush's scope (`fixed_tag_scope`): counted, then ended.
    let counted = x.r.meta.locks().ino_begin(&[8]);
    x.r.meta
        .locks()
        .ino_end(&counted, false, None, None, x.r.clk());
    let (rel, out) = xf_release_8(&mut x, 5);
    assert!(rel.is_some(), "not released in the flush's step: {out:?}");
}

/// X17 (S9): a mutation of files 7 and 8 by their holder names both grants,
/// and the core holds the release of either while it has the op.
#[test]
fn xfile_x17_a_two_file_mutation_names_and_holds_both_grants() {
    let x = xf_setup(5, false);
    let locks = x.r.meta.locks();
    let tokens = locks
        .file_tokens(&[5], &[7, 8], x.r.clk(), 2)
        .expect("honoured");
    let grants: BTreeSet<GrantId> = tokens.iter().map(|(_, t)| t.grant).collect();
    assert_eq!(grants, BTreeSet::from([x.gx, x.gy]), "{tokens:?}");
    let tag = LockTag(tokens.into_iter().map(|(_, t)| t).collect());
    locks
        .register_op(x.r.rid(3), vec![7, 8], &[7, 8], &tag)
        .expect("both files' tokens");
    assert!(locks.release_held_by_ino(7, x.r.clk()));
    assert!(locks.release_held_by_ino(8, x.r.clk()));
}

/// X18 (S9, the accepted case pinned; green before the fix): a non-holder's
/// write of file 8 (owner 6, tag `[gx]`) is not refused for file 8's grant:
/// it lands after file 8's grant lapsed at node 1. A write by a process
/// with no lock on the file makes no exclusion claim.
#[test]
fn xfile_x18_a_non_holders_write_after_its_files_lapse_is_allowed() {
    let mut x = xf_setup(6, true);
    let (_rid, _tag, fwd) = xf_write(&mut x, 6);
    let fwd = fwd.expect("a non-holder's op goes");
    x.holder.advance(7_000);
    sync(&x.hcell, &x.holder);
    let _ = fire_all(&mut x.holder);
    let (outcome, passed) = xf_judge(&mut x, &fwd);
    assert!(passed, "refused: {outcome:?}");
}

// ----------------------------------------------- ADR-91, Fable review 3

/// M-1: the core's guard fails closed when a lock owner of the tag holds a
/// local lock on a file whose grant is not held here any more (dropped at a
/// lapse, `drop_held`): the lock is left fenced, and a write of the file
/// under another file's token must not pass. Known owners (`[gx]` as
/// `owner_tag` mints it) and unknown ones (a bare token) are both refused,
/// nothing is sent and nothing registered. Red before the fix (the guard
/// skipped a file with no held grant: the forward left).
#[test]
fn xfile_m1c_the_guard_refuses_a_local_lock_on_a_file_with_no_held_grant() {
    let mut x = xf_setup(5, false);
    let tag = x.r.meta.locks().owner_tag(&[5], x.r.clk(), 2).unwrap();
    assert!(tag.0.iter().all(|t| t.grant != x.gy), "{tag:?}");
    assert!(x.r.meta.locks().drop_held(8, x.gy));
    assert!(x.r.meta.locks().held(8).is_none(), "gy is still held");
    assert!(
        !x.r.meta.locks().local_locks(8).is_empty(),
        "owner 5's lock on file 8 is gone: the test lost its premise"
    );
    let (rid, out, fwd) = xf_submit(&mut x, 1, 8, &tag);
    assert!(fwd.is_none(), "sent for a file with no held grant: {out:?}");
    assert!(
        xf_refused_lapsed(&out, rid),
        "not refused as lapsed: {out:?}"
    );
    assert!(!x.r.meta.locks().has_op(rid), "registered though refused");

    let mut x = xf_setup(5, false);
    let bare = LockTag(vec![LockToken::window(x.gx, 500)]);
    assert!(x.r.meta.locks().drop_held(8, x.gy));
    let (rid, out, fwd) = xf_submit(&mut x, 1, 8, &bare);
    assert!(fwd.is_none(), "an unknown owner's op was sent: {out:?}");
    assert!(xf_refused_lapsed(&out, rid), "{out:?}");
}

/// X2g (M-1, the X2 variant): `gy` is outwaited at node 1 and dropped at
/// node 2, owner 5's lock on file 8 stays (fenced). Its write of file 8
/// under `[gx]` (live at node 1: judged exactly) is not sent. Red before the
/// fix: it left and passed node 1's token check.
#[test]
fn xfile_x2g_a_write_after_its_files_grant_was_dropped_here_is_not_sent() {
    let mut x = xf_setup(5, true);
    let tag = x.r.meta.locks().owner_tag(&[5], x.r.clk(), 2).unwrap();
    assert!(tag.0.iter().all(|t| t.grant != x.gy), "{tag:?}");
    assert!(x.r.meta.locks().drop_held(8, x.gy));
    x.holder.advance(6_000 + 1_000);
    sync(&x.hcell, &x.holder);
    let _ = fire_all(&mut x.holder);
    let (rid, out, fwd) = xf_submit(&mut x, 1, 8, &tag);
    if let Some(fwd) = fwd {
        let (outcome, passed) = xf_judge(&mut x, &fwd);
        panic!(
            "a write of file 8 left after its grant was dropped here and outwaited at node 1: \
             token passed {passed}, {outcome:?}"
        );
    }
    assert!(xf_refused_lapsed(&out, rid), "{out:?}");
}

/// I1 (follow-up): the old id of a superseded grant has no record at the
/// minter (a same-node re-grant replaced it, no ended-note). Once the
/// continuing record is forgotten (released), a send under the old id,
/// inside its window, must be refused (`LockLapsed`): the lineage no longer
/// has a live record.
#[test]
fn xfile_i1_the_old_id_is_refused_once_the_continuing_record_is_gone() {
    let mut x = xf_setup(5, false);
    let tag = xf_fixed_tag(&x, 5, &[8]);
    assert!(tag.0.iter().any(|t| t.grant == x.gy), "{tag:?}");
    let (_rid, _, fwd) = xf_submit(&mut x, 1, 8, &tag);
    let fwd = fwd.expect("sent under gy");
    let old = x.holder.meta.locks().get(x.gy).expect("node 1 has gy");
    let gy2 = x.holder.meta.locks().grant(
        1,
        2,
        8,
        LockMode::Exclusive,
        x.holder.clk().wait.plus(9_000_000),
        0,
    );
    x.holder.meta.locks().note_continues(&old, gy2);
    assert!(x.holder.meta.locks().get(x.gy).is_none(), "gy has a record");
    // The continuing record is released at the owner.
    assert!(x.holder.meta.locks().forget(gy2).is_some());
    let (outcome, passed) = xf_judge(&mut x, &fwd);
    assert!(
        !passed && outcome == MutateOutcome::LockLapsed,
        "a send under the old id landed after the continuing record was released: \
         passed {passed}, {outcome:?}"
    );
}

/// N-1: the replay queue a release decision read (`replay_cache`) does not
/// outlive the decision: after a `LockFlushed` step that consulted it (a
/// tagged own replay of file 8 holds the release) no snapshot is held, and a
/// replay queued afterwards is seen by the next decision. Approximates a
/// caller outside the decision by the invariant: no reader outside it exists
/// today, so this is a regression guard only. Red
/// before the fix (the snapshot stayed until the next decision cleared it).
#[test]
fn xfile_n1_the_replay_snapshot_does_not_outlive_the_release_decision() {
    let mut x = xf_setup(6, false);
    let tag = LockTag(vec![LockToken::minted(
        x.gx,
        hm(x.r.now.plus(60_000)),
        x.r.clk(),
        2,
    )]);
    x.r.meta
        .queue_replay(x.r.rid(40), &setattr(8), &tag)
        .expect("queued");
    let (rel, _) = xf_release_8(&mut x, 5);
    assert!(rel.is_none(), "the replay did not hold the release");
    assert!(
        !x.r.core.lock_replay_cache_held(),
        "the snapshot of the replay queue outlived the decision"
    );
}

/// N-3: an op's resend names each grant under its current id: a grant the
/// owner replaced since the op was tagged (an upgrade, a re-affirmation) is
/// named by its newer id, not the dead one the owner now refuses (a resend
/// has no engine reissue behind it: a flush commit became a conflict copy).
/// Red before the fix (the resend kept the id it was tagged with).
#[test]
fn xfile_n3_a_resend_names_the_grants_current_id() {
    let mut x = xf_setup(5, false);
    let tag = xf_fixed_tag(&x, 5, &[8]);
    let (rid, _, fwd) = xf_submit(&mut x, 1, 8, &tag);
    assert!(fwd.is_some(), "not sent");
    let old = x.holder.meta.locks().get(x.gy).expect("node 1 has gy");
    let gy2 = x.holder.meta.locks().grant(
        1,
        2,
        8,
        LockMode::Exclusive,
        x.holder.clk().wait.plus(9_000_000),
        0,
    );
    x.holder.meta.locks().note_continues(&old, gy2);
    let _ = x.r.meta.locks().install_held(8, held_of(&x.r, gy2));
    let out = xf_run(&mut x, 2_000);
    let resent: Vec<LockTag> = sends(&out)
        .into_iter()
        .filter_map(|(to, m)| match m {
            PeerMsg::MutateRequest { rid: r, tag, .. } if to == 1 && *r == rid => Some(tag.clone()),
            _ => None,
        })
        .collect();
    assert!(!resent.is_empty(), "the op was not sent again: {out:?}");
    for t in &resent {
        assert!(
            t.0.iter().any(|k| k.grant == gy2) && t.0.iter().all(|k| k.grant != x.gy),
            "a resend names the dead id: {t:?}"
        );
    }
}

/// N-3: a persisted replay of an op tagged with a grant the owner replaced
/// since (an upgrade, a re-affirmation) names the current id when it is sent
/// (it has no engine reissue behind it: refused as lapsed it was dropped).
/// Red before the fix (the replay left under the dead id).
#[test]
fn xfile_n3_a_persisted_replay_names_the_current_id() {
    let mut x = xf_setup(5, false);
    let old = x.holder.meta.locks().get(x.gy).expect("node 1 has gy");
    let gy2 = x.holder.meta.locks().grant(
        1,
        2,
        8,
        LockMode::Exclusive,
        x.holder.clk().wait.plus(9_000_000),
        0,
    );
    x.holder.meta.locks().note_continues(&old, gy2);
    let _ = x.r.meta.locks().install_held(8, held_of(&x.r, gy2));
    let tag = LockTag(vec![LockToken::minted(
        x.gy,
        hm(x.r.now.plus(60_000)),
        x.r.clk(),
        2,
    )]);
    let rid = x.r.rid(41);
    x.r.meta
        .queue_replay(rid, &setattr(8), &tag)
        .expect("queued");
    let out = xf_run(&mut x, 1_500);
    let sent: Vec<LockTag> = sends(&out)
        .into_iter()
        .filter_map(|(to, m)| match m {
            PeerMsg::MutateRequest { rid: r, tag, .. } if to == 1 && *r == rid => Some(tag.clone()),
            _ => None,
        })
        .collect();
    assert!(!sent.is_empty(), "the replay was not sent: {out:?}");
    for t in &sent {
        assert!(
            t.0.iter().any(|k| k.grant == gy2) && t.0.iter().all(|k| k.grant != x.gy),
            "the replay names the dead id: {t:?}"
        );
    }
}

/// Takeover (ADR-91 I1): the taker's ended-notes and floor are not the old
/// owner's, so when its takeover floor is armed (the marker landed) an id of
/// another minter with no record in its table is refused, not judged by its
/// window; this node's own record passes. Red before the fix.
#[test]
fn xfile_i1_a_takeover_refuses_an_unrecorded_id_of_the_former_minter() {
    let mut x = xf_setup(5, false);
    let tag = LockTag(vec![LockToken::minted(
        GrantId { node: 1, seq: 99 },
        hm(x.r.now.plus(60_000)),
        x.r.clk(),
        2,
    )]);
    sync(&x.cell, &x.r);
    assert_eq!(
        x.r.meta.locks().check_tag(&tag, x.r.clk()),
        Ok(()),
        "unknown here: the window judges before the takeover"
    );
    x.r.core.ack.pending_floor = true;
    let mut out = Vec::new();
    let now = x.r.clk();
    x.r.core.note_marker_landed(now, &x.r.meta, &mut out);
    assert!(
        x.r.meta.locks().check_tag(&tag, x.r.clk()).is_err(),
        "an unrecorded id of the former minter passed by its window after a takeover"
    );
}

/// Liveness (ADR-91 I1, rr2 §3): a release whose flush is refused every time
/// (a commit under a refused id: the engine answers `LockFlushed(ok=false)`
/// for each attempt, `authority_driver` sends it whatever the outcome) ends:
/// the attempts run out, the grant is ended (tainted) and neither `flushing`
/// nor a release wait is left.
#[test]
fn xfile_i1_a_release_whose_flush_is_refused_every_time_ends() {
    let mut x = xf_setup(6, false);
    xf_release_8_begin(&mut x, 5);
    // (The core asks for the flush up to five times, `LOCK_FLUSH_ATTEMPTS`,
    // and ends the release without one after the last.)
    for attempt in 1..=6 {
        sync(&x.cell, &x.r);
        let out = x.r.step(Event::LockFlushed {
            ino: 8,
            grant: x.gy,
            ok: false,
            kernel: crate::event::KernelState::Clean,
        });
        let asked = out
            .iter()
            .any(|a| matches!(a, Action::LockFlush { ino: 8, .. }));
        assert_eq!(asked, attempt < 5, "attempt {attempt}: {out:?}");
        if attempt >= 5 {
            break;
        }
    }
    assert_eq!(
        x.r.core.lock_releases_pending(),
        (0, 0),
        "a refused flush left the release pending"
    );
    assert!(
        x.r.meta.locks().held(8).is_none(),
        "the grant was not ended"
    );
    // The data the failed flush left dirty is never published: the end
    // tainted the file, and its next publication point discards it.
    assert!(
        matches!(
            x.r.meta.locks().take_discard(8, x.r.clk(), false),
            constellation_meta::locks::Discard::Discard { .. }
        ),
        "the release ended without a flush and left the file untainted"
    );
}

/// N-3: the settle probes of an op that reached its settle window name each
/// grant under its current id (a probe has no engine reissue behind it).
#[test]
fn xfile_n3_a_settle_probe_names_the_current_id() {
    let mut x = xf_setup(5, false);
    let tag = xf_fixed_tag(&x, 5, &[8]);
    let (rid, _, fwd) = xf_submit(&mut x, 1, 8, &tag);
    assert!(fwd.is_some(), "not sent");
    let old = x.holder.meta.locks().get(x.gy).expect("node 1 has gy");
    let gy2 = x.holder.meta.locks().grant(
        1,
        2,
        8,
        LockMode::Exclusive,
        x.holder.clk().wait.plus(9_000_000),
        0,
    );
    x.holder.meta.locks().note_continues(&old, gy2);
    let _ = x.r.meta.locks().install_held(8, held_of(&x.r, gy2));
    let out = xf_run(&mut x, 20_000);
    let probes: Vec<LockTag> = sends(&out)
        .into_iter()
        .filter_map(|(to, m)| match m {
            PeerMsg::MutateRequest {
                rid: r,
                tag,
                settle: true,
                ..
            } if to == 1 && *r == rid => Some(tag.clone()),
            _ => None,
        })
        .collect();
    assert!(!probes.is_empty(), "no settle probe was sent");
    for t in &probes {
        assert!(
            t.0.iter().any(|k| k.grant == gy2) && t.0.iter().all(|k| k.grant != x.gy),
            "a settle probe names the dead id: {t:?}"
        );
    }
}

/// Takeover, stale mirror (ADR-91 I1): a record the taker installed from the
/// mirror (unconfirmed) whose grant the predecessor released since (the inode
/// then granted on) admits no token by its window once the takeover floor is
/// armed: a late write under it would land over the new holder's. Red before
/// the fix.
#[test]
fn xfile_i1_a_takeover_refuses_a_token_of_an_unconfirmed_mirrored_record() {
    let mut x = xf_setup(5, false);
    let id = GrantId {
        node: 1,
        seq: 4_000_000,
    };
    let rec = constellation_meta::locks::Grant {
        id,
        node: 4,
        ino: 21,
        mode: LockMode::Exclusive,
        until: x.r.clk().wait.plus(60_000),
        recalled: false,
        gen: 0,
        confirmed: constellation_meta::locks::Grant::UNCONFIRMED,
        settled: false,
    };
    assert!(x.r.meta.locks().install_if_consistent(rec, x.r.clk().wait));
    let tag = LockTag(vec![LockToken::minted(
        id,
        hm(x.r.now.plus(60_000)),
        x.r.clk(),
        2,
    )]);
    sync(&x.cell, &x.r);
    assert_eq!(
        x.r.meta.locks().check_tag(&tag, x.r.clk()),
        Ok(()),
        "unarmed: the window judges"
    );
    x.r.core.ack.pending_floor = true;
    let mut out = Vec::new();
    let now = x.r.clk();
    x.r.core.note_marker_landed(now, &x.r.meta, &mut out);
    assert!(
        x.r.meta.locks().check_tag(&tag, x.r.clk()).is_err(),
        "a stale mirrored record admitted a token by its window after a takeover"
    );
}

/// Driven takeover through the mirror path (ADR-91 I1, rr4 §3): the old root
/// granted file 21 to node 4 (`g`), mirrored it, then node 4 released `g` and
/// the file went to node 5: the mirror is stale. The taker installs it
/// (`lock_install_mirror`, unconfirmed), its takeover floor arms, and node 4's
/// late write under `g` is refused there, also after a renewal of `g` that
/// was sent before the release reaches the taker (it keeps the record alive
/// and confirms nothing while armed). Red before the fix.
#[test]
fn xfile_i1_a_driven_takeover_refuses_a_released_grants_late_write() {
    let mut x = xf_setup(5, false);
    let g = x.holder.meta.locks().grant(
        1,
        4,
        21,
        LockMode::Exclusive,
        x.holder.clk().wait.plus(60_000),
        0,
    );
    let snapshot = x.holder.meta.locks().final_snapshot(x.holder.clk());
    x.r.core
        .on_lock_mirror(1, 1, snapshot, constellation_meta::Position::ZERO, None);
    // The release and the next grant at the old root: the mirror knows neither.
    x.holder.meta.locks().forget(g);
    let _c = x.holder.meta.locks().grant(
        1,
        5,
        21,
        LockMode::Exclusive,
        x.holder.clk().wait.plus(60_000),
        0,
    );
    sync(&x.cell, &x.r);
    let now = x.r.clk();
    x.r.core.lock_install_mirror(now, &x.r.meta);
    assert!(
        x.r.meta.locks().get(g).is_some(),
        "the stale record was not installed"
    );
    // The floor arms from the lease takeover (`note_fast_takeover`: the
    // predecessor served delegations) and its marker (`note_marker_landed`).
    x.r.core.note_fast_takeover(
        &replicix_objcas::Lease::granted("p0", 1, 1, 60_000).with_granted_delegations(),
        None,
    );
    let mut out = Vec::new();
    x.r.core.note_marker_landed(x.r.clk(), &x.r.meta, &mut out);
    assert!(
        x.r.meta.locks().get(g).unwrap().confirmed.is_none(),
        "a mirrored record is installed unconfirmed"
    );
    let tag = LockTag(vec![LockToken::minted(
        g,
        hm(x.r.now.plus(60_000)),
        x.r.clk(),
        2,
    )]);
    assert!(
        x.r.meta.locks().check_tag(&tag, x.r.clk()).is_err(),
        "a late write under the released grant passed at the taker (unconfirmed record)"
    );
    // The renewal node 4 sent before it released `g`, delivered now.
    assert!(x
        .r
        .meta
        .locks()
        .extend(g, 4, x.r.clk().wait.plus(60_000), (2, 50))
        .is_some());
    assert!(
        x.r.meta.locks().check_tag(&tag, x.r.clk()).is_err(),
        "a renewal delivered while armed confirmed the stale record"
    );
}

/// The reclaim path while armed (ADR-91 I1, rr5): the taker's mirror holds
/// nothing on file 21 (it predates `g`), node 4's pre-release renewal of `g`
/// reaches the taker during its grace and is reclaimed (nothing it knows
/// conflicts: the file's later grant is at the old root only). The record
/// keeps the holder alive but is unconfirmed: node 4's late write under `g`
/// is refused. Red before the fix (the reclaim confirmed it at the renewal).
#[test]
fn xfile_i1_a_reclaim_while_armed_admits_no_token() {
    let mut x = xf_setup(5, false);
    let now = x.holder.clk();
    x.holder.core.note_fast_takeover(
        &replicix_objcas::Lease::granted("p0", 1, 1, 60_000).with_granted_delegations(),
        None,
    );
    let mut out = Vec::new();
    x.holder
        .core
        .note_marker_landed(now, &x.holder.meta, &mut out);
    let g = GrantId { node: 1, seq: 3 };
    sync(&x.hcell, &x.holder);
    let out = x.holder.step(Event::Peer {
        from: 4,
        msg: PeerMsg::LockRenew {
            req: OpId(1),
            entries: vec![crate::event::LockRenewEntry {
                ino: 21,
                grant: g,
                mode: LockMode::Exclusive,
                late: false,
                rotate: false,
            }],
            sent: x.holder.clk().honour,
            clock: 2,
        },
    });
    // (The answer waits for the lease read; the record is decided now.)
    let _ = out;
    let rec = x.holder.meta.locks().get(g).expect("the reclaimed record");
    assert!(rec.confirmed.is_none(), "a reclaim confirmed while armed");
    let tag = LockTag(vec![LockToken::minted(
        g,
        hm(x.holder.now.plus(60_000)),
        x.holder.clk(),
        2,
    )]);
    assert!(
        x.holder
            .meta
            .locks()
            .check_tag(&tag, x.holder.clk())
            .is_err(),
        "a late write under a reclaimed, unconfirmed id passed while armed"
    );
}

/// M-2: every end of an own op that holds no lock (`register_mut`) ends its
/// registration: the core's answer, its deadline (in doubt), and the orphan
/// path (`end_hold`). A release of file 8 is held back by the registration
/// and goes free at each end. (Verified fine: a regression test; the row
/// `x_untagged_end_skipped` kills a removal site that skips it.)
#[test]
fn xfile_m2_an_untagged_own_ops_every_end_unregisters_it() {
    let mut x = xf_setup(6, false);
    let held = |x: &Xf| x.r.meta.locks().release_held_by_ino(8, x.r.clk());
    // The core's answer.
    let (rid, _, fwd) = xf_submit(&mut x, 1, 8, &LockTag::NONE);
    let fwd = fwd.expect("an untagged op goes");
    assert!(x.r.meta.locks().registered_ops().contains(&rid));
    assert!(held(&x), "file 8's release is not held by the registration");
    let _ = xf_answer(&mut x, &fwd);
    assert!(
        x.r.meta.locks().registered_ops().is_empty(),
        "left by the answer"
    );
    assert!(!held(&x));
    // Its deadline: ended in doubt, nothing reaching node 1.
    let (rid, _, _) = xf_submit(&mut x, 2, 8, &LockTag::NONE);
    assert!(held(&x));
    let end = until_finished(&mut x.r, &x.cell, rid);
    assert!(
        replies(&end)
            .iter()
            .any(|(r, a)| *r == rid && matches!(a, ClientReply::InDoubt)),
        "not ended in doubt: {end:?}"
    );
    assert!(
        x.r.meta.locks().registered_ops().is_empty(),
        "left by the doubt"
    );
    assert!(!held(&x));
    // The orphan path: the end-of-step check ends it with `end_hold`.
    let orphan = x.r.rid(3);
    x.r.meta.locks().register_mut(orphan, &[8]);
    assert!(held(&x));
    x.r.meta.locks().end_hold(orphan);
    assert!(
        x.r.meta.locks().registered_ops().is_empty(),
        "left by end_hold"
    );
    assert!(!held(&x), "end_hold left the count");
    // (The core's end-of-step orphan sweep would end a registration a
    // removal site left: counted, and a debug assertion. None was needed.)
    assert_eq!(
        x.r.core.stats.lock_holds_orphaned_max, 0,
        "a registration outlived its op until the end-of-step sweep"
    );
}

/// S-1: an own op that reaches the core after the release of its file began
/// (no local lock left on it) registers but is not counted toward the
/// release's hold: a stream of them cannot keep a recall waiting (R1(c),
/// S10 as `ino_begin`). Tagged (a non-holder's `[gx]`) and untagged. Red
/// before the fix: each held the release.
#[test]
fn xfile_s1_an_own_op_arriving_during_the_release_does_not_hold_it() {
    for tagged in [false, true] {
        let mut x = xf_setup(6, false);
        let tag = if tagged {
            x.r.meta.locks().owner_tag(&[6], x.r.clk(), 2).unwrap()
        } else {
            LockTag::NONE
        };
        xf_release_8_begin(&mut x, 5);
        let (rid, _, fwd) = xf_submit(&mut x, 1, 8, &tag);
        assert!(fwd.is_some(), "tagged {tagged}: not sent");
        assert!(
            x.r.meta.locks().registered_ops().contains(&rid),
            "tagged {tagged}: the op is not registered"
        );
        let out = x.r.step(Event::LockFlushed {
            ino: 8,
            grant: x.gy,
            ok: true,
            kernel: crate::event::KernelState::Clean,
        });
        assert!(
            xf_released(&out, x.gy).is_some(),
            "tagged {tagged}: a late own op held the release: {out:?}"
        );
    }
}

/// S-2: an untagged own replay of a file neither holds its release nor makes
/// it drop unreleased (it can land at any time whatever the grant: the
/// accepted case), while a tagged one still does (X6). Red before the fix
/// (unresolved by inode: dropped unreleased).
#[test]
fn xfile_s2_an_untagged_own_replay_neither_holds_nor_drops_a_release() {
    let mut x = xf_setup(6, false);
    x.r.meta
        .queue_replay(x.r.rid(40), &setattr(8), &LockTag::NONE)
        .expect("queued");
    let (rel, _) = xf_release_8(&mut x, 5);
    assert!(
        rel.is_some(),
        "the release did not go (dropped unreleased) with an untagged replay of file 8 queued"
    );
}

/// S-3 (F3): the guard asks for file 8's token only of the owners the op was
/// tagged for. Owner 6, which shares file 7's grant `gx` with owner 5, locks
/// file 8; owner 5 locks 7 only: its write of 8 under `[gx]` (`owner_tag` of
/// owner 5) is not refused for owner 6's lock. Red before the fix
/// (`tag_owners[gx]` holds both: the op was refused as lapsed).
#[test]
fn xfile_s3_the_guard_asks_only_the_owners_the_op_was_tagged_for() {
    let mut x = xf_setup(5, false);
    // Owner 5 holds file 7 only; owner 6 holds 7 (another range) and 8.
    let _woke = x.r.meta.locks().local_unlock(8, 5, 0, 9, x.r.clk());
    assert_eq!(lock(&x.r, &x.cell, 7, 6, (20, 29)), LocalOutcome::Done);
    assert_eq!(lock(&x.r, &x.cell, 8, 6, (0, 9)), LocalOutcome::Done);
    // Owner 6 minted `gx` first (as a co-tenant of the grant), then owner 5.
    let t6 = x.r.meta.locks().owner_tag(&[6], x.r.clk(), 2).unwrap();
    let tag = x.r.meta.locks().owner_tag(&[5], x.r.clk(), 2).unwrap();
    assert!(t6.0.iter().all(|t| t.grant == x.gx), "{t6:?}");
    assert!(tag.0.iter().all(|t| t.grant == x.gx), "{tag:?}");
    let (rid, out, fwd) = xf_submit(&mut x, 1, 8, &tag);
    assert!(
        fwd.is_some(),
        "owner 5's write was refused for owner 6's lock on file 8: {out:?} ({rid:?})"
    );
}

/// I1 (review 9, the superseded id): the owner re-made file 8's record under
/// a newer id that node 2 has learned, after the core sent the write under
/// the old one. Whether the owner ended the old id (`forget`: rotation,
/// release) or replaced the record by a grant of the same node
/// (`LockTables::grant`, which notes the replaced id as ended), the old id
/// is refused at the owner (`LockLapsed`), node 2 answers the client lapsed,
/// the engine's reissue (`refresh_tag`: the windows differ by the id) names
/// the newer id, and the op lands: no `EIO`, no conflict copy. Green control
/// of the exemption the model counts (`left_under_superseded_id`).
#[test]
fn xfile_i1_a_superseded_first_send_is_refused_and_its_reissue_lands() {
    for ended in [true, false] {
        let mut x = xf_setup(5, false);
        let tag = xf_fixed_tag(&x, 5, &[8]);
        assert!(tag.0.iter().any(|t| t.grant == x.gy), "{tag:?}");
        let (rid, _, fwd) = xf_submit(&mut x, 1, 8, &tag);
        let fwd = fwd.expect("sent under gy");
        let old = x.holder.meta.locks().get(x.gy).expect("node 1 has gy");
        if ended {
            x.holder.meta.locks().forget(x.gy);
        }
        let gy2 = x.holder.meta.locks().grant(
            1,
            2,
            8,
            LockMode::Exclusive,
            x.holder.clk().wait.plus(9_000_000),
            0,
        );
        x.holder.meta.locks().note_continues(&old, gy2);
        assert_ne!(gy2, x.gy);
        let _ = x.r.meta.locks().install_held(8, held_of(&x.r, gy2));
        assert!(x.r.meta.locks().lineage(gy2).contains(&x.gy));
        let (outcome, passed) = xf_judge(&mut x, &fwd);
        assert!(!passed, "an ended id passed node 1's token check");
        assert_eq!(outcome, MutateOutcome::LockLapsed);
        sync(&x.cell, &x.r);
        let out = x.r.step(Event::Peer {
            from: 1,
            msg: xf_reply(&fwd, outcome),
        });
        assert!(xf_refused_lapsed(&out, rid), "{out:?}");
        // The engine's reissue names the newer id and is honoured.
        let now = x.r.clk();
        let fresh = x.r.meta.locks().refresh_tag(&tag, now);
        assert!(fresh.0.iter().any(|t| t.grant == gy2), "{fresh:?}");
        assert!(fresh.0.iter().all(|t| t.grant != x.gy), "{fresh:?}");
        assert_ne!(fresh.windows(), tag.windows());
        assert!(x.r.meta.locks().tag_honoured(&fresh, now));
        let (rid2, out, fwd2) = xf_submit(&mut x, 2, 8, &fresh);
        let fwd2 = fwd2.unwrap_or_else(|| panic!("the reissue was not sent: {out:?}"));
        let answer = xf_answer(&mut x, &fwd2);
        let reply = replies(&answer)
            .into_iter()
            .find_map(|(r, a)| (r == rid2).then_some(a))
            .unwrap_or_else(|| panic!("no answer to the reissue: {answer:?}"));
        assert!(
            matches!(reply, ClientReply::Outcome(o) if *o != MutateOutcome::LockLapsed),
            "the reissue did not land: {reply:?}"
        );
    }
}

/// X11d (S-4, killer of `x_r1_no_lapse_end`): a grant R1 holds back whose
/// renewals are never answered (node 1 does not hear node 2) lapses at its
/// window's end like any, and its hold ends with it: file 8's grant is
/// dropped here, the release wait is gone, and nothing keeps polling for it,
/// while the op that held it is still in the core. (A hold that outlived the
/// grant would wait for ever on a record that is gone.)
#[test]
fn xfile_x11d_a_held_releases_grant_lapses_and_the_hold_ends_with_it() {
    let mut x = xf_setup(5, true);
    let tag = xf_fixed_tag(&x, 5, &[8]);
    let (rid, _, fwd) = xf_submit(&mut x, 1, 8, &tag);
    assert!(fwd.is_some(), "not sent (tag {tag:?})");
    let (rel, _) = xf_release_8(&mut x, 5);
    assert!(rel.is_none(), "released with the op in flight");
    assert!(x.r.meta.locks().held(8).is_some());
    assert_eq!(
        x.r.core.lock_releases_pending().1,
        1,
        "no release wait: the test lost its premise"
    );
    // Its window (6 s) ends while the op is still in the core (its deadline
    // is 15 s): the grant is dropped then, not once the op's end frees it.
    let _ = xf_run(&mut x, 9_000);
    assert!(
        x.r.core.clients.contains_key(&rid),
        "the op ended before the window check: the test lost its premise"
    );
    assert!(
        x.r.meta.locks().held(8).is_none(),
        "file 8's grant is still held after its window ended, with the op in flight: {:?}",
        x.r.meta.locks().held(8)
    );
    let _ = xf_run(&mut x, 111_000);
    assert_eq!(
        x.r.core.lock_releases_pending().1,
        0,
        "a release wait is left for a grant that lapsed"
    );
}

/// M5: the inodes an op mutates are one function's answer
/// (`TouchSet::mutated`): the core's conflict keys, its registration and
/// the engine's scope agree for every op kind here, and a flush's
/// `SetManifest` mutates its file.
#[test]
fn xfile_m5_one_mutated_set_for_every_op_kind() {
    let (_holder, r) = pair();
    let f = r.meta.allocate_ino(ROOT_INO).unwrap();
    let d = r.meta.allocate_ino(ROOT_INO).unwrap();
    let ops = vec![
        setattr(f),
        MutateOp::Create {
            parent: ROOT_INO,
            name: "a".into(),
            ino: f,
            mode: 0o644,
            uid: 0,
            gid: 0,
        },
        MutateOp::Mkdir {
            parent: ROOT_INO,
            name: "d".into(),
            ino: d,
            mode: 0o755,
            uid: 0,
            gid: 0,
        },
        MutateOp::Unlink {
            parent: ROOT_INO,
            name: "a".into(),
        },
        MutateOp::Rmdir {
            parent: ROOT_INO,
            name: "d".into(),
        },
        MutateOp::Rename {
            parent: ROOT_INO,
            name: "a".into(),
            new_parent: ROOT_INO,
            new_name: "b".into(),
            noreplace: false,
        },
        MutateOp::SetManifest {
            ino: f,
            base_manifest: None,
            manifest: Vec::new(),
            size: 0,
            mtime_ns: None,
            ctime_ns: None,
        },
    ];
    for op in &ops {
        let core = super::client::conflict_keys(op, &r.meta).inos;
        let engine = constellation_meta::TouchSet::mutated(
            op,
            &|p, n| r.meta.child_ino(p, n).ok().flatten(),
            &|i, limit| r.meta.names_of_ino(i, limit),
        )
        .inos;
        assert_eq!(core, engine, "{op:?}");
        if let MutateOp::SetManifest { ino, .. } = op {
            assert_eq!(core, BTreeSet::from([*ino]), "a flush mutates its file");
        }
    }
}

/// S10 (round 2): once file 8's release is under way with no local lock left
/// on it, a new own op's scope does not count file 8 (a stream of unlocked
/// writes cannot hold the recall); before, it does. Red before the fix (no
/// count at all).
#[test]
fn xfile_s10_no_new_count_once_the_release_is_under_way() {
    let mut x = xf_setup(5, false);
    let locks = x.r.meta.locks();
    let counted = locks.ino_begin(&[8]);
    assert_eq!(counted, vec![8], "not counted before the release");
    locks.ino_end(&counted, false, None, None, x.r.clk());
    let tag = xf_fixed_tag(&x, 5, &[8]);
    let (_rid, _, fwd) = xf_submit(&mut x, 1, 8, &tag);
    assert!(fwd.is_some());
    let (rel, _) = xf_release_8(&mut x, 5);
    assert!(rel.is_none(), "released with the op in flight");
    assert!(x.r.meta.locks().held(8).is_some_and(|h| h.releasing));
    assert_eq!(
        x.r.meta.locks().ino_begin(&[8]),
        Vec::<u64>::new(),
        "counted while the release is under way"
    );
}

/// ADR-91 R1(c) (killer of `x_restart_not_cleared`): an own op the core
/// registered for its inodes goes with the core that registered it (a
/// restarted core's incarnation differs). Red before the fix (nothing is
/// registered).
#[test]
fn xfile_a_restart_forgets_the_old_cores_registered_inodes() {
    let x = xf_setup(5, false);
    let locks = x.r.meta.locks();
    let old = Rid {
        node: 2,
        incarnation: 1,
        seq: 9,
    };
    locks.register_mut(old, &[8]);
    assert!(locks.release_held_by_ino(8, x.r.clk()), "not held");
    let _ = locks.restart_ops(2, x.r.clk());
    assert!(
        !locks.release_held_by_ino(8, x.r.clk()),
        "a dead core's op still holds file 8"
    );
}

/// `ino` 8's release at node 2 under `grant` (recalled at both ends here;
/// `unlocker` unlocks): the `LockReleased` it sent, if any, and the
/// actions.
fn xf_release_8_as(x: &mut Xf, grant: GrantId, unlocker: u64) -> (Option<PeerMsg>, Vec<Action>) {
    sync(&x.cell, &x.r);
    x.r.step(Event::Peer {
        from: 1,
        msg: PeerMsg::LockRecall {
            req: OpId(78),
            ino: 8,
            grant,
        },
    });
    sync(&x.cell, &x.r);
    let _woke = x.r.meta.locks().local_unlock(8, unlocker, 0, 9, x.r.clk());
    assert!(x.r.meta.locks().begin_release(8).is_some());
    sync(&x.cell, &x.r);
    let out = x.r.step(Event::LockFlushed {
        ino: 8,
        grant,
        ok: true,
        kernel: crate::event::KernelState::Clean,
    });
    (xf_released(&out, grant), out)
}

/// X14 (S7, killer of `x_pin_exact_id`): the core ended an own write of file
/// 8 in doubt (its registration is gone; only the doubt's pin, to its
/// token's window end, holds the release), then the owner renamed file 8's
/// grant (a minter move). The renamed grant's release still waits to the
/// old token's window end, and then neither is released nor kept: the op
/// may have executed under the old id until then. Red on a pin read by the
/// exact id.
#[test]
fn xfile_x14_a_renamed_grants_release_waits_for_the_old_tokens_window() {
    let mut x = xf_setup(5, false);
    let window = 3 * x.r.core.dl_t().client_deadline;
    let until = hm(x.r.now.plus(window));
    let tag = LockTag(vec![LockToken::minted(x.gy, until, x.r.clk(), 2)]);
    x.r.meta.locks().tag_begin(&tag, x.r.clk());
    let (rid, _, fwd) = xf_submit(&mut x, 1, 8, &tag);
    assert!(fwd.is_some(), "not sent (tag {tag:?})");
    let end = until_finished(&mut x.r, &x.cell, rid);
    assert!(
        replies(&end)
            .iter()
            .any(|(r, a)| *r == rid && matches!(a, ClientReply::InDoubt)),
        "not ended in doubt: {end:?}"
    );
    sync(&x.cell, &x.r);
    x.r.meta.locks().tag_end(&tag, true, x.r.clk());
    let locks = x.r.meta.locks();
    assert!(
        !locks.release_held_by_ino(8, x.r.clk()),
        "the core's registration outlived the op"
    );
    assert!(
        matches!(locks.release_blocked(x.gy, x.r.clk()), Some(Some(_))),
        "the doubt's pin is not there"
    );
    // The minter move: file 8's grant is `gy2` here, `gy` its lineage.
    let gy2 = GrantId {
        node: 1,
        seq: x.gy.seq + 1000,
    };
    locks.note_continues(
        &x.holder.meta.locks().get(x.gy).expect("node 1 has gy"),
        gy2,
    );
    let _ = locks.install_held(8, held_of(&x.r, gy2));
    let (rel, _) = xf_release_8_as(&mut x, gy2, 5);
    assert!(
        rel.is_none(),
        "the renamed grant was released inside the old token's window"
    );
    let end_h = until.0;
    let mut all = Vec::new();
    while x.r.clk().honour.0 + 200 < end_h {
        assert!(
            x.r.meta.locks().held(8).is_some(),
            "the renamed grant left inside the old token's window"
        );
        all.extend(xf_run(&mut x, 50));
    }
    assert!(
        xf_released(&all, gy2).is_none(),
        "released inside the old token's window"
    );
    all.extend(xf_run(&mut x, 1_000));
    assert!(
        xf_released(&all, gy2).is_none(),
        "a doubted grant was released, not left to its owner's outwait"
    );
    assert!(
        x.r.meta.locks().held(8).is_none(),
        "the renamed grant is still held past the old token's window"
    );
}

/// X11c (S3, the O1-doubted-rotation part of X11): owner 5's write (O1,
/// tag `[gx, gy]`) ended in doubt, so file 8's grant wants a rotation; file
/// 8 is recalled with a second own write of it (O2) in flight, which holds
/// its release. The rotation is not held behind the release (the release
/// waits for O2, O2 for the rotation's gate: no cycle): the rotation and
/// the release both end within `3 × forward_timeout`, the grant never
/// lapses and O2 is not refused. Red before the fix (the release goes at
/// once, or the rotation never ends).
#[test]
fn xfile_x11c_a_doubted_rotation_and_a_held_release_both_end_without_a_lapse() {
    let mut x = xf_setup(5, false);
    // (File 7's grant is long here too: O1 ends in doubt only after the
    // client deadline, far past the fixture's short window for it.)
    let _ = x.r.meta.locks().install_held(7, held_of(&x.r, x.gx));
    // O1's windows are over long before its in-doubt end: no pin holds the
    // release, only the doubt's rotation is left.
    let short = |g| LockToken::minted(g, hm(x.r.now.plus(500)), x.r.clk(), 2);
    let tag1 = LockTag(vec![short(x.gx), short(x.gy)]);
    x.r.meta.locks().tag_begin(&tag1, x.r.clk());
    let (rid1, _, fwd1) = xf_submit(&mut x, 1, 8, &tag1);
    assert!(fwd1.is_some(), "O1 not sent (tag {tag1:?})");
    let end = until_finished(&mut x.r, &x.cell, rid1);
    assert!(
        replies(&end)
            .iter()
            .any(|(r, a)| *r == rid1 && matches!(a, ClientReply::InDoubt)),
        "O1 not ended in doubt: {end:?}"
    );
    sync(&x.cell, &x.r);
    x.r.meta.locks().tag_end(&tag1, true, x.r.clk());
    assert!(
        x.r.meta.locks().rotation_wanted(x.gy),
        "file 8's grant is not to be rotated: {}",
        x.r.meta.locks().rotation_state_debug()
    );
    let bound = 3 * x.r.core.cfg.forward_timeout_ms;
    // (O2 is held behind the doubt's gate until the rotation, registered
    // all the same: R1(c) holds file 8's release for it.)
    let tag = xf_fixed_tag(&x, 5, &[8]);
    let (rid2, _, _) = xf_submit(&mut x, 2, 8, &tag);
    assert!(
        x.r.meta.locks().release_held_by_ino(8, x.r.clk()),
        "O2 holds nothing of file 8"
    );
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
    let _woke = x.r.meta.locks().local_unlock(8, 5, 0, 9, x.r.clk());
    assert!(x.r.meta.locks().begin_release(8).is_some());
    sync(&x.cell, &x.r);
    let out = x.r.step(Event::LockFlushed {
        ino: 8,
        grant: x.gy,
        ok: true,
        kernel: crate::event::KernelState::Clean,
    });
    assert!(
        !sends(&out)
            .iter()
            .any(|(_, m)| matches!(m, PeerMsg::LockReleased { ino: 8, .. })),
        "released with O2 in the core: {out:?}"
    );
    let (mut answered, mut rotation_reqs) = (Vec::new(), Vec::new());
    let (mut rotated, mut ended_at) = (None, None);
    let (mut released, mut refused, mut o2_answered) = (false, false, false);
    let mut o2_at = None;
    let mut all = out;
    let mut t = 0;
    while t <= bound {
        let forwards: Vec<PeerMsg> = sends(&all)
            .into_iter()
            .filter(|(_, m)| matches!(m, PeerMsg::MutateRequest { .. }))
            .map(|(_, m)| m.clone())
            .collect();
        for m in forwards {
            let PeerMsg::MutateRequest { req, .. } = &m else {
                continue;
            };
            if answered.contains(req) {
                continue;
            }
            answered.push(*req);
            let (outcome, _) = xf_judge(&mut x, &m);
            sync(&x.cell, &x.r);
            let more = x.r.step(Event::Peer {
                from: 1,
                msg: xf_reply(&m, outcome),
            });
            all.extend(more);
        }
        let renewals: Vec<(OpId, Vec<crate::event::LockRenewEntry>)> = sends(&all)
            .into_iter()
            .filter_map(|(_, m)| match m {
                PeerMsg::LockRenew { req, entries, .. } if entries.iter().any(|e| e.rotate) => {
                    Some((*req, entries.clone()))
                }
                _ => None,
            })
            .collect();
        for (req, entries) in renewals {
            if rotation_reqs.contains(&req) {
                continue;
            }
            rotation_reqs.push(req);
            sync(&x.hcell, &x.holder);
            let hout = x.holder.step(Event::Peer {
                from: 2,
                msg: PeerMsg::LockRenew {
                    req,
                    entries: entries.clone(),
                    sent: x.r.clk().honour,
                    clock: 2,
                },
            });
            // Node 1's answer, then what it sent besides (the recall of the
            // new id, again).
            let mut back: Vec<PeerMsg> = sends(&hout)
                .into_iter()
                .filter(|(to, _)| *to == 2)
                .map(|(_, m)| m.clone())
                .collect();
            back.sort_by_key(|m| !matches!(m, PeerMsg::LockRenewed { .. }));
            for m in back {
                if matches!(m, PeerMsg::LockRenewed { .. })
                    && entries.iter().any(|e| e.grant == x.gy)
                {
                    rotated = Some(());
                }
                sync(&x.cell, &x.r);
                let more = x.r.step(Event::Peer { from: 1, msg: m });
                all.extend(more);
            }
        }
        let flushes: Vec<GrantId> = all
            .iter()
            .filter_map(|a| match a {
                Action::LockFlush { ino: 8, grant } => Some(*grant),
                _ => None,
            })
            .collect();
        for grant in flushes {
            sync(&x.cell, &x.r);
            let more = x.r.step(Event::LockFlushed {
                ino: 8,
                grant,
                ok: true,
                kernel: crate::event::KernelState::Clean,
            });
            all.extend(more);
        }
        released |= xf_any_release(&all);
        refused |= xf_refused_lapsed(&all, rid2);
        if !o2_answered && replies(&all).iter().any(|(r, _)| *r == rid2) {
            o2_answered = true;
            o2_at = Some(t);
        }
        match x.r.meta.locks().held(8) {
            Some(h) => assert!(
                h.until > x.r.clk().honour,
                "file 8's grant lapsed at {t} ms"
            ),
            None => {
                ended_at.get_or_insert(t);
            }
        }
        if rotated.is_some() && o2_answered && (released || ended_at.is_some()) {
            break;
        }
        all = xf_run(&mut x, 10);
        t += 10;
    }
    assert!(
        rotated.is_some(),
        "the doubted grant was not rotated within {bound} ms: {}",
        x.r.meta.locks().rotation_state_debug()
    );
    assert!(
        o2_answered,
        "O2 got no answer within {bound} ms (rotated {rotated:?}, released {released}, ended {ended_at:?}): {}",
        x.r.meta.locks().rotation_state_debug()
    );
    assert!(
        released || ended_at.is_some(),
        "the release did not end within {bound} ms (o2 at {o2_at:?}, rotated {rotated:?}): {:?} {}",
        x.r.meta.locks().held(8),
        {
            let l = x.r.meta.locks();
            let id = l.held(8).map(|h| h.id).unwrap_or(x.gy);
            format!(
                "blocked {:?} ino {} ops {} t {t}",
                l.release_blocked(id, x.r.clk()),
                l.release_held_by_ino(8, x.r.clk()),
                l.release_held_by_ops(8, x.r.clk())
            )
        }
    );
    assert!(!refused, "O2 was refused for a lapsed grant");
}

fn xf_any_release(out: &[Action]) -> bool {
    sends(out)
        .iter()
        .any(|(_, m)| matches!(m, PeerMsg::LockReleased { ino: 8, .. }))
}

/// Carry the messages between node 2 and node 1 (from `out` on), firing what is
/// due, until node 2's program is answered for `rid`: the answer. The log
/// brings `rows` to node 2 after a while.
fn xf_until_told(x: &mut Xf, rid: Rid, mut out: Vec<Action>, rows: &[LogRecord]) -> ClientReply {
    for round in 0..20_000 {
        if let Some((_, reply)) = replies(&out).into_iter().find(|(r, _)| *r == rid) {
            return reply.clone();
        }
        let mut next = Vec::new();
        sync(&x.hcell, &x.holder);
        for (to, msg) in sends(&out) {
            if to != 1 {
                continue;
            }
            let msg = msg.clone();
            let answers = x.holder.step_archived(Event::Peer { from: 2, msg });
            for (to, msg) in sends(&answers) {
                if to == 2 {
                    let msg = msg.clone();
                    next.extend(x.r.step(Event::Peer { from: 1, msg }));
                }
            }
        }
        x.holder.advance(10);
        next.extend(xf_run(x, 10));
        if round == 10 && !rows.is_empty() {
            let seq = Replica::applied_seq(&x.r.meta).unwrap() + 1;
            next.extend(apply_foreign_segment(&mut x.r, 1, seq, rows));
            let now = x.r.clk();
            x.r.core.answer_awaiting_log(now, &x.r.meta, &mut next);
        }
        out = next;
    }
    panic!("{rid:?} was never answered");
}

/// `op` of a program of node 2 runs at node 1 and its answer is lost; then
/// `newer` runs at node 1. File 8 was locked anew at node 2 meanwhile, so the
/// tag lacks its grant when node 2 asks again for the same rid (ADR-91's
/// guard). Told `LockLapsed` ("nothing ran"), the engine issues the op again
/// under a new rid, as here. Returns what the program is told.
fn xf_asked_again(x: &mut Xf, before: &[MutateOp], op: MutateOp, newer: MutateOp) -> ClientReply {
    let author = Meta::open_in_memory().unwrap();
    for op in before {
        constellation_meta::execute_mutate(&author, op, None).unwrap();
    }
    let rows = Replica::take_journal(&author, usize::MAX).unwrap();
    let rows: Vec<LogRecord> = rows.into_iter().map(|(_, r)| r).collect();
    for m in [&x.holder.meta, &x.r.meta] {
        let next = Replica::applied_seq(m).unwrap() + 1;
        Replica::apply_segment(m, next, 1, 0, &[], &[], &rows).unwrap();
    }
    let submit = |x: &mut Xf, rid, tag: &LockTag| {
        x.r.meta.locks().tag_begin(tag, x.r.clk());
        sync(&x.cell, &x.r);
        x.r.step(Event::Submit {
            policy: Policy::Client,
            rid,
            op: op.clone(),
            tag: tag.clone(),
        })
    };
    let tag = xf_fixed_tag(x, 5, &[8]);
    let rid = x.r.rid(1);
    let sent = submit(x, rid, &tag);
    let fwd = sends(&sent)
        .into_iter()
        .find(|(to, m)| *to == 1 && matches!(m, PeerMsg::MutateRequest { .. }))
        .map(|(_, m)| m.clone())
        .expect("sent to node 1");
    let (first, _) = xf_judge(x, &fwd);
    let MutateOutcome::Accepted { records, .. } = first else {
        panic!("{first:?}");
    };
    let mut doubted = Vec::new();
    let now = x.r.clk();
    x.r.core.finish_in_doubt(now, rid, &x.r.meta, &mut doubted);
    constellation_meta::execute_mutate(&x.holder.meta, &newer, None).unwrap();
    let until = hm(x.r.now.plus(1_000));
    let old = LockTag(vec![LockToken::minted(x.gx, until, x.r.clk(), 2)]);
    // (With what the doubt sent: the rotation of the grants.)
    let mut out: Vec<Action> = doubted
        .into_iter()
        .filter(|a| matches!(a, Action::Send { .. }))
        .collect();
    out.extend(submit(x, rid, &old));
    let deferred = x.r.core.stats.lock_rotation_deferred_ops;
    assert_eq!(deferred, 0, "the question waits for a rotation");
    let told = xf_until_told(x, rid, out, &records);
    if matches!(told, ClientReply::Outcome(MutateOutcome::LockLapsed)) {
        let again = x.r.rid(2);
        let out = submit(x, again, &tag);
        xf_until_told(x, again, out, &[]);
    }
    told
}

fn xf_file(name: &str, ino: u64) -> MutateOp {
    MutateOp::Create {
        parent: ROOT_INO,
        name: name.into(),
        ino,
        mode: 0o644,
        uid: 0,
        gid: 0,
    }
}

fn xf_attr(size: Option<u64>, mtime_ns: Option<i64>) -> MutateOp {
    MutateOp::Setattr {
        ino: 8,
        mode: None,
        uid: None,
        gid: None,
        size,
        atime_ns: None,
        mtime_ns,
    }
}

/// ADR-91: a write that ran, asked again under a tag that lacks its file's
/// grant, does not run once more over what was written since: node 1 says that
/// it took effect.
#[test]
fn a_write_asked_again_does_not_replace_a_newer_one() {
    let mut x = xf_setup(5, false);
    let ops = (xf_attr(None, Some(1)), xf_attr(None, Some(2)));
    let told = xf_asked_again(&mut x, &[xf_file("f", 8)], ops.0, ops.1);
    let (attr, _) = x.holder.meta.getattr_stamped(8).unwrap().unwrap();
    assert_eq!(attr.mtime_ns, 2, "the newer write is gone");
    assert!(
        matches!(told, ClientReply::Outcome(MutateOutcome::Accepted { .. })),
        "{told:?}"
    );
}

/// The same for a truncation: it does not cut what was written since.
#[test]
fn a_truncation_asked_again_does_not_cut_a_newer_write() {
    let mut x = xf_setup(5, false);
    let ops = (xf_attr(Some(0), None), xf_attr(Some(10), None));
    let told = xf_asked_again(&mut x, &[xf_file("f", 8)], ops.0, ops.1);
    let (attr, _) = x.holder.meta.getattr_stamped(8).unwrap().unwrap();
    assert_eq!(attr.size, 10, "the newer content is gone");
    assert!(
        matches!(told, ClientReply::Outcome(MutateOutcome::Accepted { .. })),
        "{told:?}"
    );
}

/// The same for a rename: a file created since under the old name does not take
/// the place of the renamed one.
#[test]
fn a_rename_asked_again_does_not_replace_its_target() {
    use constellation_meta::MetaStore;
    let mut x = xf_setup(5, false);
    let rename = MutateOp::Rename {
        parent: ROOT_INO,
        name: "f".into(),
        new_parent: ROOT_INO,
        new_name: "g".into(),
        noreplace: false,
    };
    let told = xf_asked_again(&mut x, &[xf_file("f", 8)], rename, xf_file("f", 9));
    let at = |name| {
        let attr = x.holder.meta.lookup(ROOT_INO, name).unwrap();
        attr.map(|a| a.ino)
    };
    assert_eq!((at("f"), at("g")), (Some(9), Some(8)));
    assert!(
        matches!(told, ClientReply::Outcome(MutateOutcome::Accepted { .. })),
        "{told:?}"
    );
}

/// Node 2, whose owner 5 locks files 7 and 8, and a tag of that owner which
/// names only file 7's grant: the guard refuses it for file 8.
fn xf_lapsed() -> (Harness, Cell, LockTag) {
    let (_holder, mut r) = pair();
    r.core.locks_start(r.clk(), &r.meta, &mut Vec::new());
    let cell = clocked(&r);
    let grant = |seq| GrantId { node: 1, seq };
    for (ino, seq) in [(7, 1), (8, 2)] {
        r.meta.locks().install_held(ino, held_of(&r, grant(seq)));
        assert_eq!(lock(&r, &cell, ino, 5, (0, 9)), LocalOutcome::Done);
    }
    let tag = LockTag(vec![LockToken::window(grant(1), 1_000_000)]);
    r.meta.locks().tag_begin(&tag, r.clk());
    (r, cell, tag)
}

/// ADR-91's guard at the submission: refused at once is only an op that nobody
/// asked before. Otherwise its outcome is told if it is known here, and the op
/// is in doubt at its deadline if nobody answers. It is never run from here.
#[test]
fn an_op_asked_before_is_not_refused_for_its_token() {
    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Before {
        Never,
        /// Its outcome is in the log.
        InTheLog,
        /// Nobody says what became of it.
        InDoubt,
        /// The same, and a batch with it is in an inbox.
        InAnInbox,
        /// Under an earlier process of this node.
        EarlierProcess,
    }
    for before in [
        Before::Never,
        Before::InTheLog,
        Before::InDoubt,
        Before::InAnInbox,
        Before::EarlierProcess,
    ] {
        let (mut r, cell, tag) = xf_lapsed();
        let mut rid = r.rid(1);
        match before {
            Before::Never => {}
            Before::InTheLog => {
                r.core.note_in_doubt(rid);
                let next = Replica::applied_seq(&r.meta).unwrap() + 1;
                let row = [LogRecord::Completed { rid }];
                Replica::apply_segment(&r.meta, next, 1, 0, &[], &[], &row).unwrap();
            }
            Before::InDoubt => r.core.note_in_doubt(rid),
            Before::InAnInbox => {
                r.core.note_in_doubt(rid);
                let key = constellation_store_s3::inbox::InboxKey {
                    epoch: 1,
                    node: 2,
                    n: 1,
                };
                r.core.in_doubt_batches.insert(rid, vec![key]);
            }
            Before::EarlierProcess => rid.incarnation -= 1,
        }
        let mut out = r.step(Event::Submit {
            policy: Policy::Client,
            rid,
            op: setattr(8),
            tag,
        });
        let mut waited = 0;
        while replies(&out).is_empty() {
            let c = r.core.clients.get(&rid).expect("the op goes on");
            assert!(c.settle, "{before:?}: it may run");
            let withdraws = c.withdraw.is_some();
            assert!(
                waited > 0 || withdraws == (before == Before::InAnInbox),
                "{before:?}: withdraws its batch: {withdraws}"
            );
            assert!(waited < 1_000_000, "{before:?}: never answered");
            r.advance(100);
            sync(&cell, &r);
            waited += 100;
            out = fire_all(&mut r);
        }
        let answers = replies(&out);
        let [(answered, reply)] = answers.as_slice() else {
            panic!("{before:?}: {out:?}");
        };
        assert_eq!(*answered, rid);
        let ok = match before {
            Before::Never => {
                waited == 0 && matches!(reply, ClientReply::Outcome(MutateOutcome::LockLapsed))
            }
            Before::InTheLog => {
                waited == 0 && matches!(reply, ClientReply::Outcome(MutateOutcome::Accepted { .. }))
            }
            Before::InDoubt | Before::EarlierProcess => {
                waited >= r.core.dl_t().client_deadline && matches!(reply, ClientReply::InDoubt)
            }
            // (No tombstone can be written here: that ends a settle earlier.)
            Before::InAnInbox => waited > 0 && matches!(reply, ClientReply::InDoubt),
        };
        assert!(ok, "{before:?}: {reply:?} after {waited} ms");
        assert_eq!(
            r.core.stats.lapsed_submits_settled,
            u64::from(before != Before::Never)
        );
    }
}

/// An op of an earlier process comes back with a tag that no longer covers its
/// directory, which was delegated to this node since. The root may have run it,
/// so this node's delegation does not settle it as one that never ran: the root
/// is asked.
#[test]
fn an_op_of_an_earlier_process_is_not_settled_by_the_own_delegation() {
    let (mut h, dir) = under_a_root_with_a_dir();
    install_designated_grant(&mut h, dir);
    h.core.locks_start(h.clk(), &h.meta, &mut Vec::new());
    let cell = clocked(&h);
    let grant = |seq| GrantId { node: 2, seq };
    for (ino, seq) in [(7, 1), (dir, 2)] {
        h.meta.locks().install_held(ino, held_of(&h, grant(seq)));
        assert_eq!(lock(&h, &cell, ino, 5, (0, 9)), LocalOutcome::Done);
    }
    let tag = LockTag(vec![LockToken::window(grant(1), 1_000_000)]);
    h.meta.locks().tag_begin(&tag, h.clk());
    let mut rid = h.rid(1);
    rid.incarnation -= 1;
    let out = h.step(Event::Submit {
        policy: Policy::Client,
        rid,
        op: setattr(dir),
        tag,
    });
    assert_eq!(h.core.stats.lapsed_submits_settled, 1, "premise: refused");
    assert!(replies(&out).is_empty(), "{:?}", replies(&out));
    assert!(
        sends(&out)
            .iter()
            .any(|(to, m)| *to == 2
                && matches!(m, PeerMsg::MutateRequest { rid: r, .. } if *r == rid)),
        "the root is not asked: {out:?}"
    );
}

/// The outcome of an op asked before cannot be read when it comes back with a
/// tag that no longer covers its file. It is asked for all the same: it neither
/// runs here once this node has the lease, nor leaves as an op while S3 stalls.
#[test]
fn an_op_asked_before_never_runs_when_its_outcome_cannot_be_read() {
    use constellation_meta::{armed_read_faults_for_tests, fail_reads_on_this_thread_for_tests};
    const ROW: &str = "completed_outcome";
    for s3_stalls in [false, true] {
        let (mut r, cell, tag) = xf_lapsed();
        let before = r.meta.before_the_core_for_tests();
        constellation_meta::execute_mutate(&r.meta, &xf_file("f", 8), None).unwrap();
        drop(before);
        r.archive_lands();
        let rid = r.rid(1);
        r.core.note_in_doubt(rid);
        fail_reads_on_this_thread_for_tests(ROW, 0, 1_000);
        let mut out = r.step(Event::Submit {
            policy: Policy::Client,
            rid,
            op: xf_attr(None, Some(1)),
            tag,
        });
        assert!(armed_read_faults_for_tests(ROW) < 1_000, "no read failed");
        fail_reads_on_this_thread_for_tests(ROW, 0, 0);
        if s3_stalls {
            out.extend(r.step(Event::OwnS3 {
                stalled: true,
                peers_reach_s3: Some(true),
            }));
        } else {
            r.hold(2, None);
            let now = r.clk();
            r.core.lease_path(now, rid, &r.meta, &mut out);
            r.core.on_acquire_finished(now, true, &r.meta, &mut out);
        }
        for _ in 0..200 {
            r.advance(100);
            sync(&cell, &r);
            out.extend(fire_all(&mut r));
            out.extend(r.archive_lands());
        }
        let sent: Vec<bool> = sends(&out)
            .into_iter()
            .filter_map(|(_, m)| match m {
                PeerMsg::MutateRequest { rid: x, settle, .. } if *x == rid => Some(*settle),
                _ => None,
            })
            .collect();
        assert!(sent.iter().all(|settle| *settle), "sent as an op: {sent:?}");
        assert!(!s3_stalls || !sent.is_empty(), "nobody was asked");
        let (attr, _) = r.meta.getattr_stamped(8).unwrap().unwrap();
        assert_ne!(attr.mtime_ns, 1, "it ran (S3 stalls: {s3_stalls})");
        let told = replies(&out).into_iter().find(|(x, _)| *x == rid);
        assert!(
            s3_stalls
                || matches!(
                    told,
                    Some((_, ClientReply::Outcome(MutateOutcome::Abandoned)))
                ),
            "{told:?}"
        );
    }
}

/// An op of an earlier process of this node is asked for (its tag lacks file 8's
/// grant), and the caller gives up. A copy of it, sent before, may still land:
/// file 8's grant is not released until node 1 has answered. (Nothing else holds
/// it: ADR-86's gates are those of a doubt that this process noted.)
#[test]
fn a_lapsed_op_asked_for_holds_its_files_release() {
    let mut x = xf_setup(5, false);
    let window = 200;
    let until = hm(x.r.now.plus(window));
    let tag = LockTag(vec![LockToken::minted(x.gx, until, x.r.clk(), 2)]);
    let mut rid = x.r.rid(1);
    rid.incarnation -= 1;
    let counted = x.r.meta.locks().ino_begin(&[8]);
    x.r.meta.locks().tag_begin(&tag, x.r.clk());
    sync(&x.cell, &x.r);
    let out = x.r.step(Event::Submit {
        policy: Policy::Client,
        rid,
        op: setattr(8),
        tag: tag.clone(),
    });
    let ask = sends(&out)
        .into_iter()
        .find_map(|(to, m)| (to == 1).then(|| m.clone()))
        .expect("node 1 is asked");
    let mut copy = ask.clone();
    let PeerMsg::MutateRequest { settle, req, .. } = &mut copy else {
        panic!("{ask:?}");
    };
    assert!(*settle, "sent as an op");
    (*settle, *req) = (false, OpId(1));
    let locks = x.r.meta.locks();
    locks.tag_end(&tag, false, x.r.clk());
    locks.ino_end(&counted, true, Some(rid), Some(until.0), x.r.clk());

    let (rel, _) = xf_release_8(&mut x, 5);
    assert!(rel.is_none(), "released at once");
    let all = xf_run(&mut x, 2 * window);
    assert!(x.r.core.clients.contains_key(&rid), "the asking ended");
    let released = xf_released(&all, x.gy).is_some();
    let (outcome, passed) = xf_judge(&mut x, &copy);
    assert!(passed, "the copy did not land: {outcome:?}");
    assert!(!released, "released, and the copy landed after it");
    let mut all = xf_answer(&mut x, &ask);
    all.extend(xf_run(&mut x, 1_000));
    assert!(xf_released(&all, x.gy).is_some(), "not released: {all:?}");
}
