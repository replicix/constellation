//! Q-ABANDON-STALE-READ: a holder of a non-stealable stream (sticky or
//! designated) answers its own node's strict reads from its own replica only
//! inside the window of its last granted renewal, and the root's abandon of
//! the stream ends it only after that window. Before, the holder's read
//! authority had no time bound (`DelegateState::until` is unbounded for the
//! stream's writes), so a holder the root had abandoned went on reading its
//! replica, past what the root completed for peers, until the log's end
//! reached it.
//!
//! The tests drive the core by its events and read what it answers; a test
//! compares the read's answer by the name of its `Debug` form (`Holder`,
//! `Degraded`, `Unserved`), so that the file compiles on the parent, where
//! `ReadAnswer::Unserved` does not exist yet, and fails there by the answer.
//! Node 3 is the holder of sticky stream 7 over `/a`; node 1 is the root.

use super::step4_sticky::{abandon_node, answer_of, root_with_a_silent_sticky_holder, void_reqs};
use super::*;
use crate::action::ControlOk;
use crate::event::{Control, ReadAhead, ReadIndexOutcome};
use constellation_fs_core::Ino;
use constellation_meta::delegation::Ownership;
use constellation_meta::{Position, SubtreeGrant, SubtreeKind};

const GEN: u64 = 7;

/// Node 3, holder of stream `GEN` over `/a` (of `kind`), installed; the root
/// is node 1 and has answered no renewal yet. The directory, and the
/// renewal the install sent.
fn holder(kind: SubtreeKind) -> (Harness, Ino, OpId) {
    holder_at(kind, 1)
}

/// `holder` for a process of node 3 whose incarnation is `incarnation` (the
/// engine bumps it, durably, once per start, and builds the core's config with
/// it).
fn holder_at(kind: SubtreeKind, incarnation: u32) -> (Harness, Ino, OpId) {
    let mut h = Harness::new(3);
    if incarnation != 1 {
        let mut cfg = h.core.cfg.clone();
        cfg.incarnation = incarnation;
        h.core = Core::new(cfg);
    }
    h.core.cfg.delegation = true;
    h.core.cfg.p2p = true;
    h.core.cfg.read_delegations = true;
    h.core.roster.set_write_eligible_for_test(vec![1, 2, 3]);
    h.core.roster.mark_seen_for_test(true);
    h.core.lease.cached_holder = Some(1);
    let dir = h.meta.allocate_ino(ROOT_INO).unwrap();
    let records = vec![
        LogRecord::Mkdir {
            parent: ROOT_INO,
            name: "a".into(),
            ino: dir,
            mode: 0o755,
            uid: 0,
            gid: 0,
            time_ns: 1,
        },
        LogRecord::DelegateNode {
            node: 3,
            gen: GEN,
            dirs: vec![SubtreeGrant { dir, kind }],
        },
    ];
    Replica::install_streamed(&h.meta, 1, 1, 1, 2, &records, true, (0, 0)).unwrap();
    let mut out = Vec::new();
    h.core.delegation_sync(h.clk(), &h.meta, &mut out);
    assert!(
        h.core.dl.mine[&GEN].non_stealable,
        "not a non-stealable stream"
    );
    let renew = renew_req(&out, GEN).expect("the install asks for a renewal");
    (h, dir, renew)
}

thread_local! {
    /// When the read a test follows through a tail began.
    static BEGAN_OF_A: std::cell::Cell<Option<WaitMs>> = const { std::cell::Cell::new(None) };
    /// When the last read of this test began (the wait clock), for the
    /// exact arithmetic of its deadline timers.
    static BEGAN: std::cell::Cell<Option<WaitMs>> = const { std::cell::Cell::new(None) };
}

/// A strict lookup of `a/f` by this node's own client.
fn read(h: &mut Harness, op: u64, dir: Ino) -> Vec<Action> {
    BEGAN.with(|b| b.set(Some(h.clk().wait)));
    h.step(Event::Control {
        op: OpId(op),
        req: Control::ReadIndex {
            ino: dir,
            dir: true,
            name: Some("f".into()),
            ahead: ReadAhead::None,
        },
    })
}

/// How read `op` was answered in `out`, by the name of the answer.
fn answered(out: &[Action], op: u64) -> Option<String> {
    out.iter().find_map(|a| match a {
        Action::ControlDone {
            op: o,
            result: Ok(ControlOk::ReadIndex(answer)),
        } if *o == OpId(op) => Some(format!("{answer:?}")),
        _ => None,
    })
}

fn is(out: &[Action], op: u64, answer: &str) -> bool {
    answered(out, op).is_some_and(|a| a.starts_with(answer))
}

fn margin(h: &Harness) -> i64 {
    h.core.cfg.expiry_margin_ms as i64
}

/// Moves the clock to honour reading `at`.
fn advance_to(h: &mut Harness, at: i64) {
    let left = at - h.honour().0;
    assert!(left >= 0, "the clock is already past {at}");
    h.advance(left as u64);
}

/// Where a ReadIndex of this node's was sent.
fn read_index_sent_to(out: &[Action]) -> Vec<NodeId> {
    sends(out)
        .into_iter()
        .filter(|(_, m)| matches!(m, PeerMsg::ReadIndex { .. }))
        .map(|(to, _)| to)
        .collect()
}

/// The deadline timer of the read `out` started, and the retry timer.
fn read_timers(out: &[Action]) -> (TimerId, TimerId) {
    let deadline = timers(out, TimerKind::ReadIndexDeadline);
    let retry = timers(out, TimerKind::ReadIndexRetry);
    assert_eq!((deadline.len(), retry.len()), (1, 1), "{out:?}");
    (deadline[0], retry[0])
}

/// The stream's renewal timer fires: the renewal it sends.
fn next_renewal(h: &mut Harness) -> OpId {
    let mut out = Vec::new();
    h.core.on_deleg_renew_timer(h.clk(), GEN, &mut out);
    renew_req(&out, GEN).expect("the stream's renewal timer sent none")
}

/// What a peer's read is still owed of the bound (`read_span`) at `now`.
fn bound_left(h: &Harness) -> u64 {
    let began = BEGAN.with(|b| b.get()).expect("no read began");
    let spent = u64::try_from(h.clk().wait.since(began)).expect("the clock went back");
    h.core.dl_t().read_span.saturating_sub(spent)
}

/// The read's deadline fires, when it is due: a budget after the read began
/// or was armed again, or at the bound, whichever is first.
fn deadline_fires(h: &mut Harness, deadline: TimerId) -> Vec<Action> {
    h.advance(h.core.cfg.read_index_deadline_ms.min(bound_left(h)));
    h.step(Event::Timer { id: deadline })
}

/// U1: the holder has no read authority until the root granted a renewal:
/// the own strict read waits for one (a granted renewal answers it from the
/// replica). Fails on the parent: answered from the replica at once, under
/// the stream's unbounded grant.
#[test]
fn an_own_strict_read_waits_for_a_renewal_the_root_granted() {
    let (mut h, dir, renew) = holder(SubtreeKind::Sticky);
    let out = read(&mut h, 60, dir);
    assert!(
        answered(&out, 60).is_none(),
        "answered with no renewal granted: {out:?}"
    );
    let (_, retry) = read_timers(&out);
    h.step(renewed(&h, renew, GEN, 5_000));
    h.advance(h.core.dl_t().lock_poll);
    let out = h.step(Event::Timer { id: retry });
    assert!(is(&out, 60, "Holder"), "{out:?}");
    assert_eq!(h.core.stats.read_index_degraded, 0);
}

/// U1 boundary: the window is `sent + ttl - margin`; a read at its last
/// millisecond is answered, one at its end is not. Fails on the parent (the
/// second), and on a window computed with the opposite sign.
#[test]
fn the_read_window_ends_at_the_renewals_send_plus_ttl_less_the_margin() {
    let (mut h, dir, renew) = holder(SubtreeKind::Sticky);
    let sent = h.honour().0;
    h.step(renewed(&h, renew, GEN, 5_000));
    let end = sent + 5_000 - margin(&h);
    advance_to(&mut h, end - 1);
    let out = read(&mut h, 61, dir);
    assert!(is(&out, 61, "Holder"), "inside the window: {out:?}");
    h.advance(1);
    let out = read(&mut h, 62, dir);
    assert!(
        answered(&out, 62).is_none(),
        "answered at the end of the window: {out:?}"
    );
}

/// U2: no renewal comes: the read is refused (`EIO`) at its deadline, not
/// answered from the replica as a degraded read (the user's decision of
/// 2026-12-12 for `--cto strict`). Fails on the parent: answered `Holder`.
#[test]
fn a_parked_own_strict_read_ends_unserved_at_its_deadline() {
    let (mut h, dir, _renew) = holder(SubtreeKind::Sticky);
    let out = read(&mut h, 63, dir);
    assert!(answered(&out, 63).is_none(), "{out:?}");
    let (deadline, _) = read_timers(&out);
    let out = deadline_fires(&mut h, deadline);
    assert_eq!(answered(&out, 63).as_deref(), Some("Unserved"), "{out:?}");
    assert_eq!(h.core.stats.read_index_degraded, 0, "answered degraded");
}

/// The same for a designated stream (the other non-stealable kind).
#[test]
fn a_designated_holder_parks_its_own_strict_read_too() {
    let (mut h, dir, _renew) = holder(SubtreeKind::Designated);
    let out = read(&mut h, 64, dir);
    assert!(answered(&out, 64).is_none(), "{out:?}");
    let (deadline, _) = read_timers(&out);
    let out = deadline_fires(&mut h, deadline);
    assert_eq!(answered(&out, 64).as_deref(), Some("Unserved"), "{out:?}");
}

/// A holder past its window answers the read by the stream's own renewal
/// (the read asks for none: that would move the renewal timer and the
/// holder's other ops with it): the renewal comes at its period, its grant
/// answers the read.
#[test]
fn a_read_past_the_window_is_answered_by_the_streams_next_renewal() {
    let (mut h, dir, renew) = holder(SubtreeKind::Sticky);
    let sent = h.honour().0;
    h.step(renewed(&h, renew, GEN, 5_000));
    advance_to(&mut h, sent + 5_000);
    let out = read(&mut h, 65, dir);
    assert!(answered(&out, 65).is_none(), "{out:?}");
    assert!(
        renew_req(&out, GEN).is_none(),
        "the read asked for a renewal: {out:?}"
    );
    let (_, retry) = read_timers(&out);
    let mut out = Vec::new();
    h.core.on_deleg_renew_timer(h.clk(), GEN, &mut out);
    let ask = renew_req(&out, GEN).expect("the stream's renewal timer sent none");
    h.step(renewed(&h, ask, GEN, 5_000));
    let out = h.step(Event::Timer { id: retry });
    assert!(is(&out, 65, "Holder"), "{out:?}");
}

/// U4: the root refuses the renewals of an abandoned stream with the
/// holder not told that it ends (`ends` false: the root only cannot grant);
/// the holder never applies a cut. The own read stays parked and ends
/// `EIO`. Fails on the parent: answered from the replica.
#[test]
fn a_read_at_an_abandon_pending_holder_ends_unserved() {
    let (mut h, dir, renew) = holder(SubtreeKind::Sticky);
    let sent = h.honour().0;
    h.step(renewed(&h, renew, GEN, 5_000));
    advance_to(&mut h, sent + 5_000);
    let out = read(&mut h, 67, dir);
    assert!(answered(&out, 67).is_none(), "{out:?}");
    let (deadline, retry) = read_timers(&out);
    let ask = next_renewal(&mut h);
    let mut refusal = renewed(&h, ask, GEN, 0);
    if let Event::Peer {
        msg: PeerMsg::DelegRenewed { ends, .. },
        ..
    } = &mut refusal
    {
        *ends = false;
    }
    h.step(refusal);
    h.advance(h.core.dl_t().lock_poll);
    let out = h.step(Event::Timer { id: retry });
    assert!(answered(&out, 67).is_none(), "{out:?}");
    let out = deadline_fires(&mut h, deadline);
    assert_eq!(answered(&out, 67).as_deref(), Some("Unserved"), "{out:?}");
}

/// U4: the root says the stream ends (its renewal answer `ends`): the
/// holder stops it. The read goes to the root, which still names this node
/// the holder (the end is not in the log yet): no answer is read from the
/// replica, the read ends `EIO` (not degraded). Fails on the parent:
/// degraded.
#[test]
fn a_read_at_a_stopped_holder_the_root_still_names_ends_unserved() {
    let (mut h, dir, renew) = holder(SubtreeKind::Sticky);
    let sent = h.honour().0;
    h.step(renewed(&h, renew, GEN, 5_000));
    advance_to(&mut h, sent + 5_000);
    let out = read(&mut h, 68, dir);
    let ask = next_renewal(&mut h);
    let (deadline, retry) = read_timers(&out);
    h.step(renewed(&h, ask, GEN, 0));
    assert!(h.core.dl.mine[&GEN].stopped, "the refusal did not stop it");
    h.advance(h.core.dl_t().lock_poll);
    let out = h.step(Event::Timer { id: retry });
    assert_eq!(read_index_sent_to(&out), vec![1], "{out:?}");
    let Some(PeerMsg::ReadIndex { req, .. }) = sends(&out)
        .into_iter()
        .find_map(|(_, m)| matches!(m, PeerMsg::ReadIndex { .. }).then_some(m))
    else {
        panic!("no ReadIndex: {out:?}");
    };
    // The root names this node: the stream is live there until the abandon
    // ends it.
    h.step(Event::Peer {
        from: 1,
        msg: PeerMsg::ReadIndexReply {
            req: *req,
            outcome: ReadIndexOutcome::NotHolder {
                holder: 3,
                gen: GEN,
            },
        },
    });
    let out = deadline_fires(&mut h, deadline);
    assert_eq!(answered(&out, 68).as_deref(), Some("Unserved"), "{out:?}");
    assert_eq!(h.core.stats.read_index_degraded, 0);
}

/// U4 (the cut applied): once the log's end of the stream reached the
/// holder (`void_cut`), its read is the root's to answer, even inside the
/// last window. Fails on the parent: answered from the replica.
#[test]
fn a_read_at_a_holder_whose_stream_the_log_ended_goes_to_the_root() {
    let (mut h, dir, renew) = holder(SubtreeKind::Sticky);
    h.step(renewed(&h, renew, GEN, 5_000));
    let out = read(&mut h, 69, dir);
    assert!(is(&out, 69, "Holder"), "inside the window: {out:?}");
    Replica::void_stream(&h.meta, GEN, 0);
    Replica::note_void_cut(&h.meta, GEN, 0);
    let out = read(&mut h, 70, dir);
    assert!(answered(&out, 70).is_none(), "{out:?}");
    assert_eq!(read_index_sent_to(&out), vec![1], "{out:?}");
}

/// A reader of the keys at another node never sees this: the read of a
/// subtree the table does not give this node is the root's, as before (a
/// guard for the route's other arms).
#[test]
fn a_read_outside_the_holders_subtrees_is_the_roots() {
    let (mut h, _dir, _renew) = holder(SubtreeKind::Sticky);
    let other = h.meta.allocate_ino(ROOT_INO).unwrap();
    let out = h.step(Event::Control {
        op: OpId(71),
        req: Control::ReadIndex {
            ino: other,
            dir: true,
            name: Some("f".into()),
            ahead: ReadAhead::None,
        },
    });
    assert_eq!(read_index_sent_to(&out), vec![1], "{out:?}");
}

/// SHOULD-2: an answer to a request of a previous incarnation of this node
/// (its ids are reused) says nothing about this grant: it raises no read
/// window.
#[test]
fn an_answer_to_no_request_of_this_incarnation_opens_no_read_window() {
    let (mut h, dir, renew) = holder(SubtreeKind::Sticky);
    assert_ne!(renew, OpId(9_999));
    h.step(renewed(&h, OpId(9_999), GEN, 5_000));
    let out = read(&mut h, 72, dir);
    assert!(answered(&out, 72).is_none(), "{out:?}");
}

/// U7: a renewal whose answer came after its request timed out (a late
/// answer) is a granted renewal sent when it was sent: it opens the window
/// as an answer in time does (an availability guard: without it the holder
/// would park every read until a renewal in time).
#[test]
fn a_late_granted_renewal_opens_the_read_window() {
    let (mut h, dir, renew) = holder(SubtreeKind::Sticky);
    let timeout = h.core.deleg_request_timeout_ms();
    h.advance(timeout + 1);
    let mut out = Vec::new();
    h.core.on_deleg_renew_timer(h.clk(), GEN, &mut out);
    assert!(
        renew_req(&out, GEN).is_some_and(|again| again != renew),
        "the timed-out renewal was not sent again: {out:?}"
    );
    h.step(renewed(&h, renew, GEN, 5_000));
    let out = read(&mut h, 73, dir);
    assert!(is(&out, 73, "Holder"), "{out:?}");
}

/// U3: a read that began as a lease read, when the table did not give this
/// node the keys, is re-routed once the table does: the holder's own read
/// window decides, not the tail of the log in S3 and not the replica.
/// Fails on the parent: answered from the replica.
#[test]
fn a_lease_read_re_routed_to_an_unrenewed_own_stream_parks() {
    let mut h = Harness::new(3);
    h.core.cfg.delegation = true;
    h.core.cfg.p2p = true;
    let d = h.meta.allocate_ino(ROOT_INO).unwrap();
    let out = read(&mut h, 74, d);
    let (get, req) = only_s3(&out);
    assert!(matches!(req, S3Op::LeaseGet), "{req:?}");
    Replica::apply_segment(
        &h.meta,
        1,
        1,
        0,
        &[],
        &[],
        &[
            LogRecord::Mkdir {
                parent: ROOT_INO,
                name: "d".into(),
                ino: d,
                mode: 0o755,
                uid: 0,
                gid: 0,
                time_ns: 1,
            },
            LogRecord::delegate_one(3, GEN, d, SubtreeKind::Sticky),
        ],
    )
    .unwrap();
    let mut out = Vec::new();
    h.core.delegation_sync(h.clk(), &h.meta, &mut out);
    assert!(h.core.dl.mine[&GEN].non_stealable);
    let out = h.step(Event::S3 {
        op: get,
        result: S3Result::LeaseGet(Ok(None)),
    });
    assert!(answered(&out, 74).is_none(), "{out:?}");
    assert_eq!(h.core.stats.read_index_tailed, 0, "the read tailed S3");
}

/// U5 and the MUST-2 regression: a peer's ReadIndex at a holder past its
/// window gets no index and no grant: it is sent to the root
/// (`NotHolder`), which answers it fresh once it ends the stream, as for a
/// stealable delegate that lapsed. Not `Busy`: that would have the peer ask
/// the holder again until its deadline and read degraded. Fails on the
/// parent: the holder answers with its position.
#[test]
fn a_peers_read_at_an_unrenewed_holder_is_sent_to_the_root() {
    let (mut h, dir, renew) = holder(SubtreeKind::Sticky);
    assert!(
        h.deleg_read_index(h.clk(), 2, dir, Some("x")).is_none(),
        "answered with no renewal granted"
    );
    let ask = |h: &mut Harness, req: u64| -> ReadIndexOutcome {
        let out = h.step(Event::Peer {
            from: 2,
            msg: PeerMsg::ReadIndex {
                req: OpId(req),
                ino: dir,
                dir: true,
                name: Some("x".into()),
                ahead: ReadAhead::None,
            },
        });
        match sends(&out).as_slice() {
            [(2, PeerMsg::ReadIndexReply { outcome, .. })] => outcome.clone(),
            other => panic!("expected one ReadIndexReply: {other:?}"),
        }
    };
    assert!(
        matches!(
            ask(&mut h, 1),
            ReadIndexOutcome::NotHolder { holder: 1, .. }
        ),
        "not sent to the root"
    );
    h.step(renewed(&h, renew, GEN, 5_000));
    assert!(
        matches!(ask(&mut h, 2), ReadIndexOutcome::Ok { .. }),
        "not answered inside the window"
    );
    // The log's end reached the holder: the root's again, whatever the window.
    Replica::void_stream(&h.meta, GEN, 0);
    Replica::note_void_cut(&h.meta, GEN, 0);
    assert!(
        matches!(
            ask(&mut h, 3),
            ReadIndexOutcome::NotHolder { holder: 1, .. }
        ),
        "answered under an ended stream"
    );
}

/// U6: a read delegation the holder grants runs no longer than its window:
/// close to the window's end the grant is short. Fails on the parent: the
/// full read ttl, which outlives the root's abandon of the stream.
#[test]
fn a_read_grant_never_outlives_the_holders_read_window() {
    let (mut h, dir, renew) = holder(SubtreeKind::Sticky);
    let sent = h.honour().0;
    h.step(renewed(&h, renew, GEN, 5_000));
    let m = margin(&h);
    let end = sent + 5_000 - m;
    let left = 2 * m;
    assert!(
        h.core.cfg.read_delegation_ttl_ms as i64 > left - m,
        "the read ttl does not exceed what is left: nothing to cap"
    );
    advance_to(&mut h, end - left);
    let Some(ReadIndexOutcome::Ok { grant, .. }) = h.deleg_read_index(h.clk(), 2, dir, Some("x"))
    else {
        panic!("no index inside the window");
    };
    let grant = grant.expect("no grant inside the window");
    assert!(
        grant.ttl_ms as i64 <= left - m,
        "a grant of {} ms with {left} ms of window left",
        grant.ttl_ms
    );
}

/// U13: a reader that applied the root's abandon of a stream
/// (`DelegReadVoid`, ended) asks the root for the keys of its subtrees,
/// not the holder its table still names. Fails on the parent: asks the
/// holder.
#[test]
fn a_reader_that_applied_the_abandon_asks_the_root() {
    let mut r = Harness::new(2);
    r.core.cfg.delegation = true;
    r.core.cfg.p2p = true;
    r.core.lease.cached_holder = Some(1);
    let dir = r.meta.allocate_ino(ROOT_INO).unwrap();
    delegated_dir_to(&r.meta, 3, dir);
    let out = read(&mut r, 75, dir);
    assert_eq!(read_index_sent_to(&out), vec![3], "{out:?}");
    r.step(Event::Peer {
        from: 1,
        msg: PeerMsg::DelegReadVoid {
            req: OpId(500),
            gen: GEN,
            scope: crate::event::VoidScope::Ended,
        },
    });
    let out = read(&mut r, 76, dir);
    assert_eq!(read_index_sent_to(&out), vec![1], "{out:?}");
}

/// Drives the abandon of node 3's stream (`gen`, no reader to void) from the
/// moment the root accepts the command, answering the void requests; the
/// command is answered once the stream ended.
fn abandon_answered(h: &mut Harness, op: u64) -> Vec<Action> {
    let started = abandon_node(h, op, 3, None, true);
    let voids: Vec<(NodeId, OpId)> = void_reqs(&started)
        .into_iter()
        .map(|(to, req, _)| (to, req))
        .collect();
    let mut out = started;
    for (from, req) in voids {
        out = h.step(Event::Peer {
            from,
            msg: PeerMsg::DelegationRecalled { req },
        });
    }
    out
}

fn tick_abandon(h: &mut Harness) -> Vec<Action> {
    h.hold(2, None);
    let mut out = Vec::new();
    h.core.on_abandon_timer(h.clk(), &h.meta, &mut out);
    out
}

/// U9 (and the review's MUST-1): the root journals the end of an abandoned
/// stream only after the end of the holder's last renewal's window, though
/// every reader answered its void at once, and though a seal or a release
/// shortened the window table's `until` (the end of what the root outwaits,
/// which a renewal's grant does not set again). Fails on the parent: ended
/// at once.
#[test]
fn an_abandon_ends_a_stream_only_after_its_holders_last_window() {
    let (mut h, gen) = root_with_a_silent_sticky_holder();
    let floor = h.core.dw.renewed_until(gen).expect("the generation's slot");
    // `until` shortened, as a prev-root clear or a seal does (on a closed slot).
    h.core.dw.close(gen);
    assert!(h.core.dw.set_until_closed(gen, h.clk().wait));
    assert!(
        h.clk().wait < floor,
        "the window is over already: {floor:?}"
    );
    let out = abandon_answered(&mut h, 910);
    assert!(
        answer_of(&out, 910).is_none(),
        "ended inside the window: {out:?}"
    );
    assert!(!h.core.dl.gens[&gen].ended);
    h.advance((floor.0 - h.clk().wait.0 - 1) as u64);
    let out = tick_abandon(&mut h);
    assert!(answer_of(&out, 910).is_none(), "{out:?}");
    assert!(!h.core.dl.gens[&gen].ended, "ended a millisecond early");
    h.advance(1);
    let out = tick_abandon(&mut h);
    assert!(matches!(answer_of(&out, 910), Some(Ok(_))), "{out:?}");
    assert!(h.core.dl.gens[&gen].ended);
}

/// U10: a stream the root inherited from its predecessor (the takeover
/// seeds its window with the reclaim horizon and, after a fast takeover, the
/// takeover slack: the predecessor may have granted up to then) is ended by
/// an abandon right after the takeover only past that horizon. Fails on the
/// parent: ended at once.
fn abandon_after_a_takeover(slack_ms: u64) {
    let mut h = Harness::new(1);
    h.core.cfg.delegation = true;
    h.core.cfg.p2p = true;
    let dir = h.meta.allocate_ino(ROOT_INO).unwrap();
    Replica::apply_segment(
        &h.meta,
        1,
        1,
        0,
        &[],
        &[],
        &[
            LogRecord::Mkdir {
                parent: ROOT_INO,
                name: "d".into(),
                ino: dir,
                mode: 0o755,
                uid: 0,
                gid: 0,
                time_ns: 1,
            },
            LogRecord::delegate_one(3, GEN, dir, SubtreeKind::Sticky),
        ],
    )
    .unwrap();
    h.step(roster_ev(vec![1, 2, 3], WaitMs(i64::MAX)));
    h.hold(2, None);
    let inherited_at = h.clk().wait;
    h.core.dl.inherit_slack_ms = slack_ms;
    let mut out = Vec::new();
    h.core.delegation_sync(h.clk(), &h.meta, &mut out);
    assert!(
        h.core.dl.gens[&GEN].inherited && !h.core.dl.gens[&GEN].ended,
        "the stream was not inherited"
    );
    // What the takeover seeded the stream's window with.
    let span = (h.core.reclaim_horizon_ms() + slack_ms) as i64;
    h.advance(100);
    let out = abandon_answered(&mut h, 911);
    assert!(
        answer_of(&out, 911).is_none(),
        "ended right after the takeover: {out:?}"
    );
    // Every reader answered: only the window is waited for.
    assert!(!h.core.dl.abandons[0].audience_unknown);
    assert!(h.core.dl.abandons[0].asked.is_empty());
    h.advance((inherited_at.0 + span - h.clk().wait.0 - 1) as u64);
    let out = tick_abandon(&mut h);
    assert!(answer_of(&out, 911).is_none(), "{out:?}");
    assert!(!h.core.dl.gens[&GEN].ended, "ended a millisecond early");
    h.advance(1);
    let out = tick_abandon(&mut h);
    assert!(matches!(answer_of(&out, 911), Some(Ok(_))), "{out:?}");
}

#[test]
fn an_abandon_right_after_a_takeover_outwaits_the_predecessors_grants() {
    abandon_after_a_takeover(0);
}

/// After a fast takeover the window also holds the takeover slack (the
/// predecessor may have granted within it of a proof older than this
/// tenure): the review's MUST-1.
#[test]
fn an_abandon_right_after_a_fast_takeover_outwaits_the_takeover_slack_too() {
    abandon_after_a_takeover(750);
}

/// U8: the abandon closes the stream's window slot, so that the root's
/// off-core answerer extends nothing while it waits (rule 2). The slot of a
/// sticky stream is open only under the simulation's negative control
/// `ttl_reclaims_sticky`, which the test sets; in the product it is closed
/// from the start, and this is a guard. Fails on the parent: still open.
#[test]
fn an_abandon_closes_the_streams_window_slot() {
    let (mut h, d1, _d2) = super::step4_sticky::root_with_two_dirs();
    h.core.cfg.ttl_reclaims_sticky = true;
    h.step(roster_ev(vec![1, 2, 3], WaitMs(i64::MAX)));
    h.core.roster.rebuild_audience_for_test();
    let (ok, out) = super::step4_sticky::control_delegate(&mut h, 900, d1, 3, true);
    assert!(ok, "{out:?}");
    let gen = super::step4_sticky::sticky_gen_of(&h, d1);
    assert!(
        h.core.dw.get(gen).is_some_and(|w| w.open),
        "the slot is not open: the knob did not make it eligible"
    );
    h.advance(h.core.cfg.delegation_ttl_ms + 1);
    let out = abandon_node(&mut h, 910, 3, None, true);
    assert!(answer_of(&out, 910).is_none(), "{out:?}");
    assert!(
        h.core.dw.get(gen).is_some_and(|w| !w.open),
        "the abandon left the slot open"
    );
}

/// U11: the root's own sticky stream is read as the root reads: a fenced
/// lease (a release in its last section) answers a peer's strict read at
/// the stream with `Busy`, as at the root's own path; it is not served
/// under the stream's unbounded grant. Fails on the parent: the stream
/// answers with its position.
#[test]
fn a_peers_read_at_the_roots_own_stream_follows_the_roots_lease() {
    use super::root_own_sticky::{archive_and_step, own_grant_of, root_dominates, root_with_peer};
    let (mut h, dirs) = root_with_peer(Some(500));
    h.core.cfg.read_delegations = true;
    root_dominates(&mut h, dirs[0]);
    let d = own_grant_of(&h, dirs[0]).expect("the root holds a sticky grant on /w1");
    archive_and_step(&mut h);
    assert!(h.core.dl.mine.contains_key(&d.gen), "not installed");
    let ask = |h: &mut Harness, req: u64| -> ReadIndexOutcome {
        let out = h.step(Event::Peer {
            from: 2,
            msg: PeerMsg::ReadIndex {
                req: OpId(req),
                ino: dirs[0],
                dir: true,
                name: Some("f".into()),
                ahead: ReadAhead::None,
            },
        });
        sends(&out)
            .into_iter()
            .find_map(|(to, m)| match m {
                PeerMsg::ReadIndexReply { outcome, .. } if to == 2 => Some(outcome.clone()),
                _ => None,
            })
            .unwrap_or_else(|| panic!("no reply: {out:?}"))
    };
    assert!(
        matches!(ask(&mut h, 1), ReadIndexOutcome::Ok { .. }),
        "not answered while the lease is open"
    );
    h.core.lease.releasing = true;
    assert!(
        matches!(ask(&mut h, 2), ReadIndexOutcome::Busy),
        "answered under a fenced lease"
    );
}

/// T4: several reads parked on one stream ask for one renewal, and one granted
/// renewal answers them all.
#[test]
fn several_parked_reads_share_one_renewal() {
    let (mut h, dir, renew) = holder(SubtreeKind::Sticky);
    let out = read(&mut h, 80, dir);
    let (_, retry_a) = read_timers(&out);
    let out = read(&mut h, 81, dir);
    let (_, retry_b) = read_timers(&out);
    assert!(
        answered(&out, 80).is_none() && answered(&out, 81).is_none(),
        "{out:?}"
    );
    assert!(renew_req(&out, GEN).is_none(), "a second renewal: {out:?}");
    h.step(renewed(&h, renew, GEN, 5_000));
    h.advance(h.core.dl_t().lock_poll);
    let a = h.step(Event::Timer { id: retry_a });
    let b = h.step(Event::Timer { id: retry_b });
    assert!(is(&a, 80, "Holder") && is(&b, 81, "Holder"), "{a:?} {b:?}");
}

/// T4: once a read ended at its deadline nothing of it is left to answer
/// it again (the retry timer that was pending finds no read).
#[test]
fn a_read_that_ended_at_its_deadline_is_not_answered_again() {
    let (mut h, dir, renew) = holder(SubtreeKind::Sticky);
    let out = read(&mut h, 82, dir);
    let (deadline, retry) = read_timers(&out);
    let out = deadline_fires(&mut h, deadline);
    assert_eq!(answered(&out, 82).as_deref(), Some("Unserved"), "{out:?}");
    h.step(renewed(&h, renew, GEN, 5_000));
    let out = h.step(Event::Timer { id: retry });
    assert!(answered(&out, 82).is_none(), "answered twice: {out:?}");
}

/// A read that began under the stream ends `EIO` also if the stream is gone
/// from this node's state by its deadline (the log's end applied, the table
/// dropped it) and the root and S3 could not be reached: it is not then
/// answered degraded, as an ordinary cut reader is.
#[test]
fn a_read_begun_under_the_stream_ends_unserved_though_the_stream_ended() {
    let (mut h, dir, _renew) = holder(SubtreeKind::Sticky);
    let out = read(&mut h, 83, dir);
    assert!(answered(&out, 83).is_none(), "{out:?}");
    let (deadline, _) = read_timers(&out);
    h.core.dl.mine.remove(&GEN);
    let out = deadline_fires(&mut h, deadline);
    assert_eq!(answered(&out, 83).as_deref(), Some("Unserved"), "{out:?}");
}

/// S1: `Config::holder_reads_unbounded` is the sim's negative control and
/// restores the bug in every read path. No source of any crate but the core's
/// own may mention it (the engine, CLI and harness build `Config` from their
/// settings and the environment: none maps to it). The simulation under
/// `tests/` is not product code.
#[test]
fn no_product_code_sets_the_unbounded_holder_reads_control() {
    fn rust_files(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
        for entry in std::fs::read_dir(dir).expect("read a source directory") {
            let path = entry.expect("read a directory entry").path();
            if path.is_dir() {
                rust_files(&path, out);
            } else if path.extension().is_some_and(|e| e == "rs") {
                out.push(path);
            }
        }
    }
    let crates = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
    let own_core = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("src/core")
        .canonicalize()
        .expect("the core's source directory");
    let mut scanned = 0;
    let mut found = Vec::new();
    for krate in std::fs::read_dir(&crates).expect("read the crates directory") {
        let src = krate.expect("read a crate entry").path().join("src");
        if !src.is_dir() {
            continue;
        }
        let mut files = Vec::new();
        rust_files(&src, &mut files);
        for f in files {
            scanned += 1;
            let text = std::fs::read_to_string(&f).expect("read a source file");
            let f = f.canonicalize().expect("a source path");
            if text.contains("holder_reads_unbounded") && !f.starts_with(&own_core) {
                found.push(f);
            }
        }
    }
    assert!(
        scanned > 100,
        "scanned only {scanned} sources: the walk is wrong"
    );
    assert!(
        found.is_empty(),
        "product code mentions the control: {found:?}"
    );
}

// ---- the second round (review MUST-A, S2, S5, S7) ----

/// The deadline timer of the read `out` started (no retry timer: the read
/// went to the root).
fn deadline_timer(out: &[Action]) -> TimerId {
    let deadline = timers(out, TimerKind::ReadIndexDeadline);
    assert_eq!(deadline.len(), 1, "{out:?}");
    deadline[0]
}

/// The ReadIndex request `out` sent to the root (node 1): its id.
fn read_index_req(out: &[Action]) -> OpId {
    sends(out)
        .into_iter()
        .find_map(|(to, m)| match m {
            PeerMsg::ReadIndex { req, .. } if to == 1 => Some(*req),
            _ => None,
        })
        .unwrap_or_else(|| panic!("no ReadIndex to the root: {out:?}"))
}

/// The root's answer to ReadIndex `req`: a position, with a read grant.
fn root_position(h: &mut Harness, req: OpId, grant: bool) -> Vec<Action> {
    h.step(Event::Peer {
        from: 1,
        msg: PeerMsg::ReadIndexReply {
            req,
            outcome: ReadIndexOutcome::Ok {
                position: Position {
                    seq: 3,
                    pending: None,
                    streams: Default::default(),
                },
                grant: grant.then_some(crate::event::ReadGrantMsg {
                    id: 9,
                    ttl_ms: 5_000,
                    epoch: 1,
                }),
                ahead: None,
            },
        },
    })
}

/// The log's end of the stream reached this node (the table still names it:
/// the route goes to the root through `void_cut`, as after the sync).
fn log_ended_the_stream(h: &Harness) {
    Replica::void_stream(&h.meta, GEN, 0);
    Replica::note_void_cut(&h.meta, GEN, 0);
}

/// The log's end of the stream is applied here as a segment: the table gives
/// the keys to the root, `void_cut` is known, and `mine` still holds the
/// stream (the table sync that drops it has not run).
fn log_ended_the_stream_by_a_segment(h: &Harness, dir: Ino) {
    Replica::apply_segment(
        &h.meta,
        2,
        1,
        0,
        &[],
        &[],
        &[LogRecord::DelegateNodeEnded {
            node: 3,
            gen: GEN,
            through: 0,
        }],
    )
    .expect("the segment with the stream's end");
    assert!(Replica::void_cut(&h.meta, GEN).is_some(), "no void cut");
    assert!(
        matches!(
            Replica::resolve_ownership(&h.meta, &Core::read_keys(dir, Some("f"))),
            Ownership::Root
        ),
        "the table still gives the keys to the stream"
    );
}

/// MUST-A, exit 2: the log's end of the stream is applied here, the strand of
/// its rows not yet run (`mine` holds the stream until the table sync). The
/// root answers the read with a position; the replica, cut from the log, may
/// never reach it: the engine ends the read `EIO` then, not degraded
/// (`eio_on_timeout`). Fails on the parent: the answer has no such flag.
#[test]
fn a_position_for_a_read_under_the_ended_stream_ends_eio_if_the_wait_times_out() {
    let (mut h, dir, renew) = holder(SubtreeKind::Sticky);
    h.step(renewed(&h, renew, GEN, 5_000));
    log_ended_the_stream_by_a_segment(&h, dir);
    let out = read(&mut h, 90, dir);
    assert_eq!(read_index_sent_to(&out), vec![1], "{out:?}");
    let out = root_position(&mut h, read_index_req(&out), false);
    let answer = answered(&out, 90).expect("answered");
    assert!(
        answer.starts_with("Position") && answer.contains("eio_on_timeout: true"),
        "{answer}"
    );
}

/// Q-STRICT-READ-EIO: every position answer carries the flag, an ordinary
/// reader's too: its wait that times out ends `EIO`, never degraded. The read
/// delegation the root granted is still installed (only a stream's reads are
/// refused one).
#[test]
fn a_position_for_a_read_outside_the_own_stream_carries_the_flag_and_its_grant() {
    let (mut h, _dir, renew) = holder(SubtreeKind::Sticky);
    h.step(renewed(&h, renew, GEN, 5_000));
    log_ended_the_stream(&h);
    let other = h.meta.allocate_ino(ROOT_INO).unwrap();
    let out = read(&mut h, 91, other);
    let out = root_position(&mut h, read_index_req(&out), true);
    let answer = answered(&out, 91).expect("answered");
    assert!(
        answer.starts_with("Position")
            && answer.contains("eio_on_timeout: true")
            && answer.contains("delegated: true"),
        "{answer}"
    );
}

/// A read that began under the live stream and was parked ends `EIO` on a
/// position too, if the stream is gone from this node's state by then
/// (the table sync dropped it): the read began as the holder's.
#[test]
fn a_position_for_a_read_that_began_under_the_stream_ends_eio_if_the_wait_times_out() {
    let (mut h, dir, _renew) = holder(SubtreeKind::Sticky);
    let out = read(&mut h, 92, dir);
    let (_, retry) = read_timers(&out);
    assert!(answered(&out, 92).is_none(), "{out:?}");
    h.core.dl.mine.remove(&GEN);
    h.advance(h.core.dl_t().lock_poll);
    let out = h.step(Event::Timer { id: retry });
    let out = root_position(&mut h, read_index_req(&out), false);
    let answer = answered(&out, 92).expect("answered");
    assert!(
        answer.starts_with("Position") && answer.contains("eio_on_timeout: true"),
        "{answer}"
    );
}

/// No read delegation is installed from such an answer: a later read of the
/// inode would be served under it from the same replica, with only the
/// position's session wait (which may time out) between it and the read.
#[test]
fn a_position_under_the_ended_stream_installs_no_read_delegation() {
    let (mut h, dir, renew) = holder(SubtreeKind::Sticky);
    h.step(renewed(&h, renew, GEN, 5_000));
    log_ended_the_stream_by_a_segment(&h, dir);
    let out = read(&mut h, 93, dir);
    let out = root_position(&mut h, read_index_req(&out), true);
    let answer = answered(&out, 93).expect("answered");
    assert!(answer.contains("delegated: false"), "{answer}");
    assert!(
        h.meta.read_delegations().valid(dir, h.honour()).is_none(),
        "a delegation was installed"
    );
}

/// MUST-A, exit 2, the deadline: the log's end is applied here, the read began
/// after it, and neither the root nor S3 answers: `EIO`, not degraded (the
/// table resolves the keys to the root, and `mine` still holds the stream's
/// unstranded rows). Fails on the parent: degraded.
#[test]
fn a_read_after_the_logs_end_reached_this_node_ends_unserved_without_an_answer() {
    let (mut h, dir, renew) = holder(SubtreeKind::Sticky);
    h.step(renewed(&h, renew, GEN, 5_000));
    log_ended_the_stream_by_a_segment(&h, dir);
    let out = read(&mut h, 94, dir);
    assert!(answered(&out, 94).is_none(), "{out:?}");
    let deadline = deadline_timer(&out);
    let out = deadline_fires(&mut h, deadline);
    assert_eq!(answered(&out, 94).as_deref(), Some("Unserved"), "{out:?}");
    assert_eq!(h.core.stats.read_index_degraded, 0);
}

/// Once the strand ran and the state is gone, a read of the keys is an
/// ordinary reader's: refused at its deadline (Q-STRICT-READ-EIO; the replica
/// no longer holds the stream's rows).
#[test]
fn a_read_after_the_stream_was_dropped_is_an_ordinary_readers() {
    let (mut h, dir, renew) = holder(SubtreeKind::Sticky);
    h.step(renewed(&h, renew, GEN, 5_000));
    log_ended_the_stream(&h);
    h.core.dl.mine.remove(&GEN);
    let out = read(&mut h, 95, dir);
    let deadline = deadline_timer(&out);
    let out = deadline_fires(&mut h, deadline);
    assert_eq!(answered(&out, 95).as_deref(), Some("Unserved"), "{out:?}");
}

/// S5: request ids carry the incarnation in their high bits, so an answer to
/// a request of this node's previous process (the same low bits) is no
/// answer to any request of this one: it opens no read window.
#[test]
fn an_answer_to_a_previous_incarnations_request_with_the_same_sequence_opens_no_read_window() {
    let (mut h, dir, renew) = holder(SubtreeKind::Sticky);
    let previous = OpId(renew.0 ^ (1 << 40));
    assert_ne!(previous, renew);
    h.step(renewed(&h, previous, GEN, 5_000));
    let out = read(&mut h, 97, dir);
    assert!(answered(&out, 97).is_none(), "{out:?}");
}

/// S2: the abandon's floor, where a generation has no window slot, is read
/// from now (the longest a grant given by now can run), not from the
/// generation's original grant, which may be long past: the end is not
/// journaled while the holder may still be inside a window. Fails on the
/// parent: ended at once (it has no floor).
#[test]
fn an_abandon_of_a_generation_with_no_window_slot_waits_from_now() {
    let (mut h, gen) = root_with_a_silent_sticky_holder();
    // The original grant is long past.
    h.core
        .dl
        .gens
        .get_mut(&gen)
        .expect("the generation")
        .granted = WaitMs(-1_000_000_000);
    h.core.dw.remove(gen);
    let reach = h.clk().wait.0 + (h.core.reclaim_horizon_ms() + h.core.dl.inherit_slack_ms) as i64;
    let out = abandon_answered(&mut h, 920);
    assert!(answer_of(&out, 920).is_none(), "ended at once: {out:?}");
    h.advance((reach - h.clk().wait.0 - 1) as u64);
    let out = tick_abandon(&mut h);
    assert!(answer_of(&out, 920).is_none(), "{out:?}");
    assert!(!h.core.dl.gens[&gen].ended, "ended a millisecond early");
    h.advance(1);
    let out = tick_abandon(&mut h);
    assert!(matches!(answer_of(&out, 920), Some(Ok(_))), "{out:?}");
}

/// S7: a stealable delegate's read authority is its `until`, as it was: the
/// window the non-stealable streams have is not required of it, so a stealable
/// delegate that has had no renewal granted answers a peer's read while its
/// `until` holds (a guard: green on the parent).
#[test]
fn a_stealable_delegate_without_a_read_window_still_answers_a_peers_read() {
    let (mut h, dir, _renew) = holder(SubtreeKind::Sticky);
    h.core
        .dl
        .mine
        .get_mut(&GEN)
        .expect("the stream")
        .non_stealable = false;
    assert!(
        h.deleg_read_index(h.clk(), 2, dir, Some("x")).is_some(),
        "a stealable delegate refused a peer's read for want of a read window"
    );
}

/// S2: the abandon's floor is only raised, in release builds too (a debug
/// build asserts it): a window slot lowered by a bug elsewhere must not end
/// the stream inside a window it had given. (Release only: the debug assertion
/// is the check there.)
#[cfg(not(debug_assertions))]
#[test]
fn a_lowered_window_slot_never_lowers_the_abandons_floor() {
    let (mut h, gen) = root_with_a_silent_sticky_holder();
    let floor = h.core.dw.renewed_until(gen).expect("the generation's slot");
    let out = abandon_answered(&mut h, 930);
    assert!(answer_of(&out, 930).is_none(), "{out:?}");
    let now = h.clk().wait;
    assert!(now < floor, "the window is over already: {floor:?}");
    h.core.dw.insert(gen, 3, now, now, false);
    h.advance((floor.0 - now.0 - 1) as u64);
    let out = tick_abandon(&mut h);
    assert!(answer_of(&out, 930).is_none(), "{out:?}");
    assert!(!h.core.dl.gens[&gen].ended, "ended inside the window");
}

/// MUST-A, exit 2, the order: the log's end of a stream is applied in one
/// transaction (`Meta::apply_segment_rows`) that writes the table row, notes
/// the void and strands the holder's rows past the cut; `mine` is dropped only
/// by the table sync after it. So `mine` holding the stream while the rows are
/// still here is not a state: the rows are gone when the state is, and the
/// read refused in between (`own_voided_unstranded_covers`) sees none of them.
#[test]
fn the_ends_apply_strands_the_holders_rows_before_the_table_sync_drops_its_stream() {
    let (mut h, dir, renew) = holder(SubtreeKind::Sticky);
    h.step(renewed(&h, renew, GEN, 5_000));
    let op = constellation_meta::MutateOp::Create {
        parent: dir,
        name: "f".into(),
        ino: h.meta.allocate_ino(dir).unwrap(),
        mode: 0o644,
        uid: 0,
        gid: 0,
    };
    let rid = constellation_meta::Rid {
        node: 3,
        incarnation: 1,
        seq: 1,
    };
    let tag = constellation_meta::locks::LockTag::NONE;
    h.meta
        .delegate_execute(&op, Some(rid), GEN, Default::default(), &tag, Now::same(0))
        .expect("the holder's own row past the end's cut");
    assert!(
        Replica::lookup_ino(&h.meta, dir, "f").is_some(),
        "the holder's row is not in its replica"
    );
    log_ended_the_stream_by_a_segment(&h, dir);
    // The apply that made `void_cut` known has stranded the row.
    assert!(
        Replica::lookup_ino(&h.meta, dir, "f").is_none(),
        "void_cut is known while the stream's row is still in the replica"
    );
    // `mine` outlives the strand, never the other way round.
    assert!(
        h.core.dl.mine.contains_key(&GEN),
        "mine went before the sync"
    );
    let mut out = Vec::new();
    h.core.delegation_sync(h.clk(), &h.meta, &mut out);
    assert!(
        !h.core.dl.mine.contains_key(&GEN),
        "the sync kept the state"
    );
    assert!(Replica::lookup_ino(&h.meta, dir, "f").is_none());
}

/// S2: a window slot that appears after the abandon read its fallback floor
/// (no slot then) may be lower than it: no lowering, no assertion; the
/// fallback stands.
#[test]
fn a_slot_inserted_after_the_fallback_floor_trips_nothing_and_the_fallback_stands() {
    let (mut h, gen) = root_with_a_silent_sticky_holder();
    h.core.dw.remove(gen);
    let reach = h.clk().wait.0 + (h.core.reclaim_horizon_ms() + h.core.dl.inherit_slack_ms) as i64;
    let out = abandon_answered(&mut h, 940);
    assert!(answer_of(&out, 940).is_none(), "{out:?}");
    let now = h.clk().wait;
    h.core.dw.insert(gen, 3, now, now, false);
    h.advance(1);
    let out = tick_abandon(&mut h);
    assert!(answer_of(&out, 940).is_none(), "{out:?}");
    assert!(
        !h.core.dl.gens[&gen].ended,
        "ended inside the fallback window"
    );
    h.advance((reach - h.clk().wait.0) as u64);
    let out = tick_abandon(&mut h);
    assert!(matches!(answer_of(&out, 940), Some(Ok(_))), "{out:?}");
}

/// S5: request ids carry the incarnation in their high bits (`Core::new`:
/// `incarnation << 40`), and the engine hands every start a bumped one
/// (`Meta::adopt_mount`, durable), so a restart's first renewal request
/// differs from the previous process's in those bits.
#[test]
fn a_restarted_cores_first_renewal_request_differs_in_the_incarnation_bits() {
    let (_h1, _dir1, first) = holder_at(SubtreeKind::Sticky, 1);
    let (_h2, _dir2, second) = holder_at(SubtreeKind::Sticky, 2);
    assert_eq!(first.0 >> 40, 1);
    assert_eq!(second.0 >> 40, 2);
    assert_ne!(first, second);
}

/// S9: a repeated `repair abandon` of a stream whose abandon waits for the
/// holder's window takes over the wait (the code is `abandon` in the core's
/// control handler): the earlier command is answered with an error at once,
/// the repeat gets the answer at the end; one wait is kept.
#[test]
fn a_repeated_abandon_takes_over_the_wait_and_the_first_command_is_told() {
    let (mut h, gen) = root_with_a_silent_sticky_holder();
    let out = abandon_answered(&mut h, 950);
    assert!(answer_of(&out, 950).is_none(), "{out:?}");
    assert!(!h.core.dl.gens[&gen].ended);
    let out = abandon_node(&mut h, 951, 3, None, true);
    match answer_of(&out, 950) {
        Some(Err(e)) => assert!(e.contains("taken over"), "{e}"),
        other => panic!("{other:?}\n{out:?}"),
    }
    assert!(answer_of(&out, 951).is_none(), "{out:?}");
    assert_eq!(h.core.dl.abandons.len(), 1, "one wait is kept");
    assert_eq!(h.core.dl.abandons[0].op, OpId(951));
}

/// S9: the root is deposed while the abandon waits for the holder's window:
/// the command is answered with an error at the abandon's next timer (at the
/// latest at the window's end), not left waiting; nothing is journaled.
#[test]
fn an_abandon_waiting_for_a_window_when_the_root_is_deposed_ends_in_an_error() {
    let (mut h, gen) = root_with_a_silent_sticky_holder();
    let floor = h.core.dw.renewed_until(gen).expect("the generation's slot");
    let out = abandon_answered(&mut h, 960);
    assert!(answer_of(&out, 960).is_none(), "{out:?}");
    h.core.lease.lost = true;
    h.advance((floor.0 - h.clk().wait.0) as u64);
    let out = tick_abandon(&mut h);
    match answer_of(&out, 960) {
        Some(Err(e)) => assert!(e.contains("no longer the root"), "{e}"),
        other => panic!("{other:?}\n{out:?}"),
    }
    assert!(!h.core.dl.gens[&gen].ended);
    assert!(h.core.dl.abandons.is_empty());
}

/// The lock outcomes `out` answers to a peer.
fn lock_outcomes(out: &[Action]) -> Vec<crate::event::LockOutcome> {
    sends(out)
        .into_iter()
        .filter_map(|(_, m)| match m {
            PeerMsg::LockReply { outcome, .. } | PeerMsg::LockGranted { outcome, .. } => {
                Some(outcome.clone())
            }
            _ => None,
        })
        .collect()
}

/// Node `from` asks the holder for an exclusive lock on `ino` now.
fn peer_lock_from(
    h: &mut Harness,
    from: NodeId,
    req: u64,
    ino: Ino,
    blocking: bool,
) -> Vec<Action> {
    h.step(Event::Peer {
        from,
        msg: PeerMsg::LockRequest {
            req: OpId(req),
            ino,
            mode: constellation_meta::locks::LockMode::Exclusive,
            blocking,
            sent: h.honour(),
            clock: 1,
            incarnation: 1,
            waited_ms: 0,
        },
    })
}

/// Node 2's non-blocking request: the outcomes it was answered.
fn peer_lock(h: &mut Harness, req: u64, ino: Ino) -> Vec<crate::event::LockOutcome> {
    let out = peer_lock_from(h, 2, req, ino, false);
    let outcomes = lock_outcomes(&out);
    assert!(!outcomes.is_empty(), "no answer to the request: {out:?}");
    outcomes
}

fn is_granted(o: &crate::event::LockOutcome) -> bool {
    matches!(o, crate::event::LockOutcome::Granted { .. })
}

/// The holder refused to mint (no authority): `NotOwner { 0 }`, not a grant,
/// not a wait that a grant could follow.
fn is_no_authority(o: &crate::event::LockOutcome) -> bool {
    matches!(o, crate::event::LockOutcome::NotOwner { owner: 0, gen: 0 })
}

/// The ttl of the one grant in `outcomes`.
fn granted_ttl(outcomes: &[crate::event::LockOutcome]) -> i64 {
    outcomes
        .iter()
        .find_map(|o| match o {
            crate::event::LockOutcome::Granted { ttl_ms, .. } => i64::try_from(*ttl_ms).ok(),
            _ => None,
        })
        .unwrap_or_else(|| panic!("not granted: {outcomes:?}"))
}

/// The grant id of the one grant in `outcomes`.
fn granted_id(outcomes: &[crate::event::LockOutcome]) -> constellation_meta::locks::GrantId {
    outcomes
        .iter()
        .find_map(|o| match o {
            crate::event::LockOutcome::Granted { id, .. } => Some(*id),
            _ => None,
        })
        .unwrap_or_else(|| panic!("not granted: {outcomes:?}"))
}

/// The holder's own client asks for an exclusive lock on `ino` now: whether
/// it was granted.
fn own_lock_granted(h: &mut Harness, op: u64, ino: Ino) -> bool {
    h.step(Event::Control {
        op: OpId(op),
        req: Control::Lock {
            ino,
            mode: constellation_meta::locks::LockMode::Exclusive,
            blocking: false,
            waited_ms: 0,
        },
    })
    .iter()
    .any(|a| {
        matches!(
            a,
            Action::ControlDone {
                result: Ok(ControlOk::Lock(crate::action::LockAnswer::Granted { .. })),
                ..
            }
        )
    })
}

/// Node 2 renews (or, `late`, re-admits; `rotate`, rotates) its grant `id` on
/// `ino` now: the one result.
fn lock_renew(
    h: &mut Harness,
    req: u64,
    ino: Ino,
    id: constellation_meta::locks::GrantId,
    late: bool,
    rotate: bool,
) -> crate::event::LockRenewResult {
    let out = h.step(Event::Peer {
        from: 2,
        msg: PeerMsg::LockRenew {
            req: OpId(req),
            entries: vec![crate::event::LockRenewEntry {
                ino,
                grant: id,
                mode: constellation_meta::locks::LockMode::Exclusive,
                late,
                rotate,
            }],
            sent: h.honour(),
            clock: 1,
        },
    });
    sends(&out)
        .into_iter()
        .find_map(|(_, m)| match m {
            PeerMsg::LockRenewed { results, .. } => results.first().map(|r| r.2),
            _ => None,
        })
        .unwrap_or_else(|| panic!("no renewal answer: {out:?}"))
}

fn is_renew_no_authority(r: &crate::event::LockRenewResult) -> bool {
    matches!(
        r,
        crate::event::LockRenewResult::NotOwner { owner: 0, gen: 0 }
    )
}

/// A holder with its first granting renewal answered (window of `ttl`):
/// the harness, the directory and the window's end on the honour clock.
fn holder_with_window(ttl: u64) -> (Harness, Ino, i64) {
    let (mut h, dir, renew) = holder(SubtreeKind::Sticky);
    let sent = h.honour().0;
    h.step(renewed(&h, renew, GEN, ttl));
    assert!(
        !h.core.deleg_lock_waits(dir, GEN, &h.meta),
        "the first granting answer did not open the subtree's locks"
    );
    let end = h.core.dl.mine[&GEN].read_until.0;
    assert_eq!(end, sent + ttl as i64 - margin(&h), "the read window");
    (h, dir, end)
}

/// SHOULD-7 (lock twin): the holder is cut off from its root after its last
/// granted renewal; the root's abandon outwaits that window and then grants
/// the same inode elsewhere. Past the window the holder must not mint a lock
/// grant either (its table is not the root's any more), or two nodes hold
/// the exclusive lock at once. A peer asks the holder for an exclusive lock
/// two lock TTLs after the window's end; the holder has no authority
/// (`NotOwner { 0 }`: the requester asks the lease).
#[test]
fn a_cut_off_holder_grants_no_lock_past_its_last_renewals_window() {
    let (mut h, dir, end) = holder_with_window(5_000);
    let late = end + 2 * h.core.lock_ttl_ms();
    advance_to(&mut h, late);
    let outcomes = peer_lock(&mut h, 900, dir);
    assert!(
        outcomes.iter().all(is_no_authority),
        "a holder cut off past its window answered: {outcomes:?}"
    );
}

/// The grant just inside the window ends with it: its ttl is exactly what
/// is left of the window less the margin (the cap binds: the lock ttl is
/// longer), so it lapses before the root's abandon can end the stream. At
/// the window's last millisecond and in the last margin (cap at or below
/// zero, which must neither wrap nor grant) and at its end: no grant.
#[test]
fn a_lock_granted_inside_the_window_ends_with_it() {
    let (mut h, dir, end) = holder_with_window(5_000);
    let at = end - 3 * margin(&h);
    assert!(
        h.core.lock_ttl_ms() > end - at - margin(&h),
        "the lock ttl does not exceed the cap: the test would not bind it"
    );
    advance_to(&mut h, at);
    let outcomes = peer_lock(&mut h, 901, dir);
    assert_eq!(
        granted_ttl(&outcomes),
        end - at - margin(&h),
        "{outcomes:?}"
    );
    for (req, left) in [(902, margin(&h) + 1), (903, margin(&h)), (904, 1), (905, 0)] {
        let (mut h, dir, end) = holder_with_window(5_000);
        advance_to(&mut h, end - left);
        let outcomes = peer_lock(&mut h, req, dir);
        assert!(
            !outcomes.iter().any(is_granted),
            "granted {left} ms before the window's end: {outcomes:?}"
        );
    }
}

/// The holder's own client: granted inside the window with a grant that ends
/// within it (the record in the holder's table is what the client holds: it
/// counts no ttl of its own from the answer, so a stall before delivery
/// cannot stretch it), refused past it.
#[test]
fn a_cut_off_holder_grants_its_own_client_no_lock_past_the_window() {
    let (mut h, dir, end) = holder_with_window(5_000);
    let at = end - 3 * margin(&h);
    advance_to(&mut h, at);
    assert!(
        own_lock_granted(&mut h, 910, dir),
        "refused inside the window"
    );
    let grant = h
        .meta
        .locks()
        .own_grant(dir, 3, h.clk().wait)
        .expect("the own client's grant is in the holder's table");
    assert!(
        grant.until.since(h.clk().wait) <= end - at,
        "the own grant ends {} ms after now, the window {} ms",
        grant.until.since(h.clk().wait),
        end - at
    );
    let (mut h, dir, end) = holder_with_window(5_000);
    let late = end + 2 * h.core.lock_ttl_ms();
    advance_to(&mut h, late);
    assert!(
        !own_lock_granted(&mut h, 911, dir),
        "the cut-off holder granted its own client a lock"
    );
}

/// A renewal of a held lock takes the same route: capped by what is left of
/// the window, refused at its end (the grant then lapses at its holder).
#[test]
fn a_lock_renewal_is_capped_by_the_window_and_refused_at_its_end() {
    let (mut h, dir, end) = holder_with_window(15_000);
    let outcomes = peer_lock(&mut h, 940, dir);
    let id = granted_id(&outcomes);
    let renew = |h: &mut Harness, req: u64| lock_renew(h, req, dir, id, false, false);
    let mut req = 941;
    while h.honour().0 + 2_000 < end - 3 * margin(&h) {
        h.advance(2_000);
        let at = h.honour().0;
        match renew(&mut h, req) {
            crate::event::LockRenewResult::Ok { ttl_ms, .. } => {
                assert!(
                    at + ttl_ms as i64 + margin(&h) <= end,
                    "renewed at {at} for {ttl_ms}: past the window's end {end}"
                );
            }
            other => panic!("refused inside the window: {other:?}"),
        }
        req += 1;
    }
    // The last grant is still live (it ends with the window): half a margin
    // before the end the cap is below zero, so no renewal.
    let half = margin(&h) / 2;
    advance_to(&mut h, end - half);
    assert!(
        h.meta
            .locks()
            .own_grant(dir, 2, h.clk().wait)
            .is_some_and(|g| g.until.since(h.clk().wait) > 0),
        "the last grant lapsed before the probe: the probe would be vacuous"
    );
    let near_end = renew(&mut h, req);
    assert!(
        matches!(
            near_end,
            crate::event::LockRenewResult::NotOwner { owner: 0, gen: 0 }
        ),
        "renewed half a margin before the window's end: {near_end:?}"
    );
    advance_to(&mut h, end);
    let at_end = renew(&mut h, req + 1);
    assert!(
        !matches!(at_end, crate::event::LockRenewResult::Ok { .. }),
        "renewed at the window's end: {at_end:?}"
    );
}

/// S2: a blocking request that parked behind a grant inside the window is
/// not granted when it is woken after the window: the wake judges the route
/// anew. Node 4 parks behind node 2's grant; the window closes and the
/// grant lapses; nothing is granted to node 4.
#[test]
fn a_parked_waiter_woken_after_the_window_is_not_granted() {
    let (mut h, dir, end) = holder_with_window(5_000);
    let at = end - 3 * margin(&h);
    advance_to(&mut h, at);
    let first = peer_lock(&mut h, 950, dir);
    assert!(first.iter().any(is_granted), "{first:?}");
    let out = peer_lock_from(&mut h, 4, 951, dir, true);
    assert!(
        !lock_outcomes(&out).iter().any(is_granted),
        "node 4 was granted beside node 2: {out:?}"
    );
    assert_eq!(h.core.lock_waiters(), 1, "node 4's request did not park");
    // One millisecond past the window: node 2's grant (ending with it) is
    // gone and node 4's request is still young enough to be granted over
    // (older than half the lock ttl it is asked to ask again instead).
    advance_to(&mut h, end + 1);
    let mut all = super::lockspan::fire_all(&mut h);
    h.core.on_lock_waiter_tick(h.clk(), &h.meta, &mut all);
    let to_4: Vec<_> = sends(&all).into_iter().filter(|(to, _)| *to == 4).collect();
    assert!(
        !lock_outcomes(&all).iter().any(is_granted),
        "a waiter woken after the window was granted: {all:?}"
    );
    // Node 4 is told to ask the lease (`NotOwner { 0 }`), or is left to ask
    // again; never answered by anything else.
    assert!(
        lock_outcomes(&all).iter().all(is_no_authority),
        "node 4 was answered {to_4:?}"
    );
    assert_eq!(
        h.core.lock_waiters(),
        0,
        "the waiter is still parked: {all:?}"
    );
}

/// A stream the log has ended (`void_cut`) has no lock authority, even inside
/// the window of its last renewal: the root grants its subtrees now. Both
/// a peer and the holder's own client.
#[test]
fn a_holder_whose_stream_the_log_ended_grants_no_lock() {
    let (mut h, dir, _end) = holder_with_window(5_000);
    let outcomes = peer_lock(&mut h, 930, dir);
    assert!(
        outcomes.iter().any(is_granted),
        "not granted inside: {outcomes:?}"
    );
    let (mut h, dir, _end) = holder_with_window(5_000);
    Replica::void_stream(&h.meta, GEN, 0);
    Replica::note_void_cut(&h.meta, GEN, 0);
    let outcomes = peer_lock(&mut h, 931, dir);
    assert!(
        outcomes.iter().all(is_no_authority),
        "answered after the log ended the stream: {outcomes:?}"
    );
    assert!(!own_lock_granted(&mut h, 932, dir), "own client granted");
}

/// S6 (fail closed, direct): the subtree's locks are open (`lock_wait`
/// empty) but no renewal was ever granted (no window): no grant, though the
/// stream's `until` is unbounded.
#[test]
fn a_holder_with_open_locks_and_no_window_grants_no_lock() {
    let (mut h, dir, _renew) = holder(SubtreeKind::Sticky);
    h.core
        .dl
        .mine
        .get_mut(&GEN)
        .expect("the stream")
        .lock_wait
        .clear();
    assert!(!h.core.deleg_lock_waits(dir, GEN, &h.meta));
    assert_eq!(h.core.dl.mine[&GEN].read_until.0, 0, "a window is set");
    let outcomes = peer_lock(&mut h, 960, dir);
    assert!(outcomes.iter().all(is_no_authority), "{outcomes:?}");
    assert!(!own_lock_granted(&mut h, 961, dir), "own client granted");
}

/// A renewal answered late opens the locks' window anchored at its own send
/// (not the retry's): `sent + ttl - margin`, never later than the root's
/// receipt of that request plus its ttl.
#[test]
fn a_late_granted_renewal_opens_the_locks_window() {
    let (mut h, dir, renew) = holder(SubtreeKind::Sticky);
    let sent = h.honour().0;
    let outcomes = peer_lock(&mut h, 920, dir);
    assert!(
        outcomes.iter().all(|o| !is_granted(o)),
        "granted before any renewal: {outcomes:?}"
    );
    let timeout = h.core.deleg_request_timeout_ms();
    h.advance(timeout + 1);
    let mut out = Vec::new();
    h.core.on_deleg_renew_timer(h.clk(), GEN, &mut out);
    assert!(renew_req(&out, GEN).is_some_and(|again| again != renew));
    h.step(renewed(&h, renew, GEN, 5_000));
    assert!(
        !h.core.deleg_lock_waits(dir, GEN, &h.meta),
        "the late answer did not open the subtree's locks"
    );
    assert_eq!(
        h.core.dl.mine[&GEN].read_until.0,
        sent + 5_000 - margin(&h),
        "the window is not anchored at the answered request's send"
    );
    let outcomes = peer_lock(&mut h, 921, dir);
    assert!(
        outcomes.iter().any(is_granted),
        "not granted after the late renewal: {outcomes:?}"
    );
}

/// S8: the reads' test knob `holder_reads_unbounded` must not weaken lock
/// exclusivity: with it set, a cut-off holder still grants no lock past its
/// window.
#[test]
fn the_unbounded_reads_knob_does_not_weaken_the_locks() {
    let (mut h, dir, end) = holder_with_window(5_000);
    h.core.cfg.holder_reads_unbounded = true;
    let late = end + 2 * h.core.lock_ttl_ms();
    advance_to(&mut h, late);
    let outcomes = peer_lock(&mut h, 970, dir);
    assert!(outcomes.iter().all(is_no_authority), "{outcomes:?}");
    assert!(!own_lock_granted(&mut h, 971, dir), "own client granted");
}

/// S4: every other way a lock is minted or extended takes the route and its
/// cap: a late re-admission, a rotation, a reclaim of an id the table does
/// not know, all past the window, are refused as having no authority
/// (`NotOwner { 0 }`, before the table is looked at), though the stream's
/// `until` is unbounded. In the window the same requests are served (the
/// refusal is the window's, not the request's).
#[test]
fn a_late_a_rotating_and_a_reclaiming_renewal_past_the_window_are_refused() {
    let unknown = constellation_meta::locks::GrantId {
        node: 1,
        seq: 987_654,
    };
    for (name, late, rotate, known) in [
        ("late", true, false, true),
        ("rotate", false, true, true),
        ("reclaim", false, false, false),
        ("late reclaim", true, false, false),
    ] {
        let (mut h, dir, end) = holder_with_window(5_000);
        let at = end - 3 * margin(&h);
        advance_to(&mut h, at);
        let id = granted_id(&peer_lock(&mut h, 980, dir));
        let id = if known { id } else { unknown };
        if rotate {
            // The positive control: inside the window a rotation is served.
            let r = lock_renew(&mut h, 981, dir, id, false, true);
            assert!(
                matches!(r, crate::event::LockRenewResult::Ok { .. }),
                "{name}: a rotation inside the window: {r:?}"
            );
        }
        advance_to(&mut h, end + 1);
        let id = if rotate {
            h.meta
                .locks()
                .own_grant(dir, 2, h.clk().wait)
                .map_or(id, |g| g.id)
        } else {
            id
        };
        let r = lock_renew(&mut h, 982, dir, id, late, rotate);
        assert!(
            is_renew_no_authority(&r),
            "{name}: renewed past the window's end: {r:?}"
        );
        let r = lock_renew(&mut h, 983, dir, id, late, rotate);
        assert!(
            is_renew_no_authority(&r),
            "{name}: renewed again past the window's end: {r:?}"
        );
    }
}

/// S4: a whole stream handed back to its root (a recall: the subtrees'
/// grants went to the root) grants no lock inside what is left of its
/// window: the root serves them, so the holder answers where to ask
/// (`NotOwner { root }`), for a request and a renewal alike, and its own
/// client waits.
#[test]
fn a_holder_that_handed_its_stream_back_grants_no_lock_inside_the_window() {
    let (mut h, dir, end) = holder_with_window(5_000);
    let at = end - 3 * margin(&h);
    advance_to(&mut h, at);
    let id = granted_id(&peer_lock(&mut h, 990, dir));
    let wait = h.clk().wait;
    h.core.dl.handed_back.insert(GEN, (1, wait, true));
    h.core.dl.mine.get_mut(&GEN).expect("the stream").stopped = true;
    let outcomes = peer_lock(&mut h, 991, dir);
    assert!(
        !outcomes.iter().any(is_granted)
            && outcomes
                .iter()
                .all(|o| matches!(o, crate::event::LockOutcome::NotOwner { owner: 1, gen: 0 })),
        "answered after the hand-back: {outcomes:?}"
    );
    let r = lock_renew(&mut h, 992, dir, id, false, false);
    assert!(
        matches!(
            r,
            crate::event::LockRenewResult::NotOwner { owner: 1, gen: 0 }
        ),
        "renewed after the hand-back: {r:?}"
    );
    assert!(!own_lock_granted(&mut h, 993, dir), "own client granted");
}

/// S4a: a write tagged with a grant the holder capped is refused at the
/// store once the window is over: the grant's record ends with the window,
/// so `check_tag_at_write` finds it dead though the token (as an uncapped
/// grant's would be) names a far window. Inside the window it passes.
#[test]
fn a_tagged_write_under_a_capped_grant_is_refused_after_the_window() {
    use constellation_meta::locks::{LockTag, LockToken};
    let far = 1_i64 << 50;
    let (mut h, dir, end) = holder_with_window(5_000);
    let at = end - 3 * margin(&h);
    advance_to(&mut h, at);
    let id = granted_id(&peer_lock(&mut h, 995, dir));
    let tag = LockTag(vec![LockToken::window(id, far)]);
    advance_to(&mut h, end - 1);
    assert_eq!(
        h.meta.locks().check_tag_at_write(&tag, h.clk()),
        Ok(()),
        "refused inside the window: the test would not bind"
    );
    h.meta.locks().unpin(&tag);
    advance_to(&mut h, end + 1);
    assert!(
        h.meta.locks().check_tag_at_write(&tag, h.clk()).is_err(),
        "a tagged write passed past the window's end under a capped grant"
    );
}

/// S9: each margin covers its own hop. The window's margin keeps the
/// holder's `read_until` inside what the root outwaits over the delegation's
/// ttl (holder to root); the lock cap's margin keeps a grant's end inside
/// the window over the lock ttl (grantee to holder). Both are
/// `expiry_margin_ms`, so the margin covers `2 * rho` of each hop alone and
/// of both together, `rho` the clock rate budget (DESIGN: 0.1 % by
/// default), for the defaults and for the harness's configuration.
#[test]
fn each_margin_covers_the_clock_drift_of_its_own_hop() {
    let (h, _dir, _end) = holder_with_window(5_000);
    for (name, cfg) in [
        ("harness", h.core.cfg.clone()),
        ("defaults", Config::defaults(3, 1)),
    ] {
        let rho = u128::from(cfg.clock_rate_budget_ppm);
        assert!(rho > 0, "{name}: no rate budget");
        let drift = |ttl: u64| 2 * rho * u128::from(ttl) / 1_000_000;
        let (ttl, lock_ttl) = (cfg.delegation_ttl_ms, cfg.lock_ttl_ms);
        let m = u128::from(cfg.expiry_margin_ms);
        assert!(
            m >= drift(ttl),
            "{name}: margin {m} ms < drift over ttl {ttl}"
        );
        assert!(
            m >= drift(lock_ttl),
            "{name}: margin {m} ms < drift over lock ttl {lock_ttl}"
        );
        assert!(
            m >= drift(ttl) + drift(lock_ttl),
            "{name}: margin {m} ms < drift over both hops"
        );
    }
}

// ---- Q-ABREAD-PEER-WAIT-EIO: a peer's strict read at another node's
// non-stealable stream waits for the holder's renewal (or the stream's end),
// and ends `EIO`, not degraded, when the wait's bound passes.

/// Node 2, a reader whose table names node 3 holder of `kind` stream `GEN`
/// over a directory; node 1 is the root. The directory.
fn peer_reader(kind: SubtreeKind) -> (Harness, Ino) {
    let mut r = Harness::new(2);
    r.core.cfg.delegation = true;
    r.core.cfg.p2p = true;
    r.core.lease.cached_holder = Some(1);
    let dir = r.meta.allocate_ino(ROOT_INO).unwrap();
    Replica::apply_segment(
        &r.meta,
        1,
        1,
        0,
        &[],
        &[],
        &[
            LogRecord::Mkdir {
                parent: ROOT_INO,
                name: "a".into(),
                ino: dir,
                mode: 0o755,
                uid: 0,
                gid: 0,
                time_ns: 1,
            },
            LogRecord::delegate_one(3, GEN, dir, kind),
        ],
    )
    .unwrap();
    (r, dir)
}

/// The ReadIndex request `out` sent, and to whom.
fn sent_read_index(out: &[Action]) -> (NodeId, OpId) {
    let sent: Vec<_> = sends(out)
        .into_iter()
        .filter_map(|(to, m)| match m {
            PeerMsg::ReadIndex { req, .. } => Some((to, *req)),
            _ => None,
        })
        .collect();
    assert_eq!(sent.len(), 1, "expected one ReadIndex: {out:?}");
    sent[0]
}

fn reply_to(h: &mut Harness, from: NodeId, req: OpId, outcome: ReadIndexOutcome) -> Vec<Action> {
    h.step(Event::Peer {
        from,
        msg: PeerMsg::ReadIndexReply { req, outcome },
    })
}

/// The peer's read of `dir` at a holder that is not renewed: the holder
/// sends it to the root, the root names the holder again. The read's
/// deadline timer and retry timer after that.
fn peer_read_parked(r: &mut Harness, op: u64, dir: Ino) -> (TimerId, TimerId) {
    let out = read(r, op, dir);
    let (to, req) = sent_read_index(&out);
    assert_eq!(to, 3, "{out:?}");
    let deadline = timers(&out, TimerKind::ReadIndexDeadline)[0];
    let out = reply_to(r, 3, req, ReadIndexOutcome::NotHolder { holder: 1, gen: 0 });
    let (to, req) = sent_read_index(&out);
    assert_eq!(to, 1, "not sent to the root: {out:?}");
    let out = reply_to(
        r,
        1,
        req,
        ReadIndexOutcome::NotHolder {
            holder: 3,
            gen: GEN,
        },
    );
    let retry = timers(&out, TimerKind::ReadIndexRetry);
    assert_eq!(retry.len(), 1, "{out:?}");
    (deadline, retry[0])
}

/// Fires the read's deadline timer `deadline` after the read budget; the
/// actions, and the deadline timer the read set again (none: it ended).
fn budget_passes(h: &mut Harness, deadline: TimerId) -> (Vec<Action>, Option<TimerId>) {
    let out = deadline_fires(h, deadline);
    let again = timers(&out, TimerKind::ReadIndexDeadline).first().copied();
    // A deadline armed again is armed for what is left of the bound, at most
    // a budget: exactly.
    for a in &out {
        if let Action::SetTimer {
            kind: TimerKind::ReadIndexDeadline,
            after_ms,
            ..
        } = a
        {
            assert_eq!(
                *after_ms,
                h.core.cfg.read_index_deadline_ms.min(bound_left(h)),
                "armed off the bound"
            );
        }
    }
    (out, again)
}

/// The first deadline (the read index budget) of a peer's read at a stream
/// that is not renewed passes: the read still waits for the holder, and is
/// not read from the replica. Fails on the parent: answered `Degraded`.
#[test]
fn a_peers_read_at_an_unrenewed_stream_outwaits_the_read_budget() {
    let (mut r, dir) = peer_reader(SubtreeKind::Sticky);
    let (deadline, _) = peer_read_parked(&mut r, 90, dir);
    let (out, again) = budget_passes(&mut r, deadline);
    assert!(
        answered(&out, 90).is_none(),
        "answered at the read budget: {out:?}"
    );
    assert_eq!(r.core.stats.read_index_degraded, 0, "read degraded");
    assert!(
        again.is_some(),
        "the read's wait is not armed again: {out:?}"
    );
    let after: Vec<u64> = out
        .iter()
        .filter_map(|a| match a {
            Action::SetTimer {
                kind: TimerKind::ReadIndexDeadline,
                after_ms,
                ..
            } => Some(*after_ms),
            _ => None,
        })
        .collect();
    assert_eq!(
        after,
        vec![r.core.cfg.read_index_deadline_ms],
        "looked at again at each budget, not once at the bound"
    );
}

/// The holder's renewal comes after the read budget: the read is answered
/// by the holder's position (fresh), not from the replica.
#[test]
fn a_peers_read_is_answered_by_the_holder_once_it_renews() {
    let (mut r, dir) = peer_reader(SubtreeKind::Sticky);
    let (deadline, retry) = peer_read_parked(&mut r, 91, dir);
    let (out, _) = budget_passes(&mut r, deadline);
    assert!(answered(&out, 91).is_none(), "{out:?}");
    let out = r.step(Event::Timer { id: retry });
    let (to, req) = sent_read_index(&out);
    assert_eq!(to, 3, "{out:?}");
    let out = reply_to(
        &mut r,
        3,
        req,
        ReadIndexOutcome::Ok {
            position: Position {
                seq: 3,
                pending: None,
                streams: Default::default(),
            },
            grant: None,
            ahead: None,
        },
    );
    assert!(is(&out, 91, "Position"), "{out:?}");
    assert_eq!(r.core.stats.read_index_degraded, 0);
}

/// No answer comes: the read ends `EIO` (`Unserved`), never degraded, at
/// exactly `began + read_span` of the wait clock (the quarantine bound), and
/// not one millisecond before.
#[test]
fn a_peers_read_at_an_unrenewed_stream_ends_unserved_after_the_quarantine_bound() {
    let (mut r, dir) = peer_reader(SubtreeKind::Sticky);
    let bound = r.core.dl_t().read_span;
    let budget = r.core.cfg.read_index_deadline_ms;
    assert!(bound > 2 * budget, "the bound must span several budgets");
    let began = r.clk().wait;
    let (mut deadline, _) = peer_read_parked(&mut r, 92, dir);
    let out = loop {
        let after = r.clk().wait.since(began);
        let after = u64::try_from(after).expect("the clock went back");
        assert!(after < bound, "past the bound: {after}");
        r.advance(budget.min(bound - after));
        let out = r.step(Event::Timer { id: deadline });
        if answered(&out, 92).is_some() {
            break out;
        }
        deadline = timers(&out, TimerKind::ReadIndexDeadline)
            .first()
            .copied()
            .expect("neither answered nor armed again");
        // The wait is armed for what is left of the bound, at most a budget.
        let spent = u64::try_from(r.clk().wait.since(began)).expect("the clock went back");
        let armed: Vec<u64> = out
            .iter()
            .filter_map(|a| match a {
                Action::SetTimer {
                    kind: TimerKind::ReadIndexDeadline,
                    after_ms,
                    ..
                } => Some(*after_ms),
                _ => None,
            })
            .collect();
        assert_eq!(armed, vec![budget.min(bound - spent)], "after {spent} ms");
    };
    assert_eq!(
        r.clk().wait.since(began),
        i64::try_from(bound).expect("the bound fits"),
        "ended off the bound"
    );
    assert_eq!(answered(&out, 92).as_deref(), Some("Unserved"), "{out:?}");
    assert_eq!(r.core.stats.read_index_degraded, 0, "answered degraded");
    assert_eq!(r.core.stats.read_index_unserved, 1);
}

/// Fires the read's deadline timers, each when it is due, until `op` is
/// answered: the actions that answered it.
fn until_answered(h: &mut Harness, op: u64, mut deadline: TimerId) -> Vec<Action> {
    for _ in 0..64 {
        let (out, again) = budget_passes(h, deadline);
        if answered(&out, op).is_some() {
            assert_eq!(bound_left(h), 0, "ended off the bound");
            return out;
        }
        deadline = again.expect("neither answered nor armed again");
    }
    panic!("the read was never answered");
}

/// MUST-1: a read that began under the stream and whose table was emptied
/// (the log's end applied) before its first deadline is latched from its
/// start: it waits for the root's answer and ends `EIO` at the bound, never
/// degraded from the replica. Fails on the parent of the start latch.
#[test]
fn a_read_that_began_covered_ends_unserved_when_the_table_empties_before_the_first_budget() {
    let (mut r, dir) = peer_reader(SubtreeKind::Sticky);
    let (deadline, _) = peer_read_parked(&mut r, 93, dir);
    log_ended_the_stream_by_a_segment(&r, dir);
    let out = until_answered(&mut r, 93, deadline);
    assert_eq!(answered(&out, 93).as_deref(), Some("Unserved"), "{out:?}");
    assert_eq!(r.core.stats.read_index_degraded, 0, "answered degraded");
}

/// Control: keys under a stealable (placed) delegation are not covered: the
/// read ends at its budget (Q-STRICT-READ-EIO: refused, as every strict read).
#[test]
fn a_peers_read_at_a_placed_delegation_is_refused_at_the_budget() {
    let (mut r, dir) = peer_reader(SubtreeKind::Placed);
    let out = read(&mut r, 94, dir);
    let (to, req) = sent_read_index(&out);
    assert_eq!(to, 3, "{out:?}");
    let deadline = timers(&out, TimerKind::ReadIndexDeadline)[0];
    reply_to(&mut r, 3, req, ReadIndexOutcome::Busy);
    let (out, _) = budget_passes(&mut r, deadline);
    assert_eq!(answered(&out, 94).as_deref(), Some("Unserved"), "{out:?}");
}

/// M1: a read that waited past the budget is never answered degraded: the
/// readers' void note (sent before the log's end is applied here) arriving
/// after the wait began does not end it early (the root may still answer
/// fresh, SHOULD-1) and does not turn it into a read from a replica that may
/// trail what the holder acknowledged: it ends `EIO` at the bound. Fails on
/// the parent of the latch: `Degraded`.
#[test]
fn a_waiting_peers_read_ends_unserved_when_the_void_arrives_after_a_re_arm() {
    let (mut r, dir) = peer_reader(SubtreeKind::Sticky);
    let (deadline, _) = peer_read_parked(&mut r, 95, dir);
    let (out, again) = budget_passes(&mut r, deadline);
    assert!(answered(&out, 95).is_none(), "{out:?}");
    r.step(Event::Peer {
        from: 1,
        msg: PeerMsg::DelegReadVoid {
            req: OpId(500),
            gen: GEN,
            scope: crate::event::VoidScope::Ended,
        },
    });
    let (out, again) = budget_passes(&mut r, again.expect("armed again"));
    assert!(
        answered(&out, 95).is_none(),
        "ended early, with the root still to answer: {out:?}"
    );
    let out = until_answered(&mut r, 95, again.expect("armed again"));
    assert_eq!(answered(&out, 95).as_deref(), Some("Unserved"), "{out:?}");
    assert_eq!(r.core.stats.read_index_degraded, 0, "answered degraded");
}

/// S1: the root's or holder's position answer to a read that waited carries
/// `eio_on_timeout`; the engine's position wait maps a refused wait with it
/// to `EIO` (`position_wait_refused`), so it never ends degraded.
#[test]
fn a_waiting_peers_position_answer_carries_eio_on_timeout() {
    let (mut r, dir) = peer_reader(SubtreeKind::Sticky);
    let (deadline, retry) = peer_read_parked(&mut r, 96, dir);
    let (out, _) = budget_passes(&mut r, deadline);
    assert!(answered(&out, 96).is_none(), "{out:?}");
    let out = r.step(Event::Timer { id: retry });
    let (to, req) = sent_read_index(&out);
    let out = reply_to(
        &mut r,
        to,
        req,
        ReadIndexOutcome::Ok {
            position: Position {
                seq: 3,
                pending: None,
                streams: Default::default(),
            },
            grant: None,
            ahead: None,
        },
    );
    let a = answered(&out, 96).expect("answered");
    assert!(
        a.starts_with("Position") && a.contains("eio_on_timeout: true"),
        "{a}"
    );
}

/// S6: the holder sends the read to the root, which answers fresh after the
/// gate (the stream ended): the read is answered by the root's position, not
/// degraded.
#[test]
fn a_waiting_peers_read_is_answered_fresh_by_the_root_after_the_gate() {
    let (mut r, dir) = peer_reader(SubtreeKind::Sticky);
    let (deadline, retry) = peer_read_parked(&mut r, 97, dir);
    let (out, _) = budget_passes(&mut r, deadline);
    assert!(answered(&out, 97).is_none(), "{out:?}");
    // The stream ended: the reader applies the void and asks the root.
    r.step(Event::Peer {
        from: 1,
        msg: PeerMsg::DelegReadVoid {
            req: OpId(500),
            gen: GEN,
            scope: crate::event::VoidScope::Ended,
        },
    });
    r.core.lease.cached_holder = Some(1);
    let out = r.step(Event::Timer { id: retry });
    let (to, req) = sent_read_index(&out);
    assert_eq!(to, 1, "not asked of the root: {out:?}");
    let out = reply_to(
        &mut r,
        1,
        req,
        ReadIndexOutcome::Ok {
            position: Position {
                seq: 3,
                pending: None,
                streams: Default::default(),
            },
            grant: None,
            ahead: None,
        },
    );
    let a = answered(&out, 97).expect("answered");
    assert!(a.starts_with("Position"), "{a}");
    assert_eq!(r.core.stats.read_index_degraded, 0);
}

/// S6: an answer after a re-arm cancels the deadline timer that is armed
/// now (the re-armed one), and leaves no read, request or timer behind.
#[test]
fn an_answer_after_a_re_arm_cancels_the_armed_deadline() {
    let (mut r, dir) = peer_reader(SubtreeKind::Sticky);
    let (deadline, retry) = peer_read_parked(&mut r, 98, dir);
    let (_, again) = budget_passes(&mut r, deadline);
    let again = again.expect("armed again");
    let out = r.step(Event::Timer { id: retry });
    let (to, req) = sent_read_index(&out);
    let out = reply_to(
        &mut r,
        to,
        req,
        ReadIndexOutcome::Ok {
            position: Position {
                seq: 3,
                pending: None,
                streams: Default::default(),
            },
            grant: None,
            ahead: None,
        },
    );
    assert!(
        out.iter()
            .any(|a| matches!(a, Action::CancelTimer { id } if *id == again)),
        "the re-armed deadline was not cancelled: {out:?}"
    );
    let sizes = r.core.rd.container_sizes();
    assert!(
        sizes
            .iter()
            .filter(|(n, _)| matches!(*n, "rd_reads" | "rd_by_req" | "rd_tail_refuse"))
            .all(|(_, v)| *v == 0),
        "{sizes:?}"
    );
}

/// S6: a designated stream, the other non-stealable kind, is waited for too.
#[test]
fn a_peers_read_at_an_unrenewed_designated_stream_outwaits_the_read_budget() {
    let (mut r, dir) = peer_reader(SubtreeKind::Designated);
    let (deadline, _) = peer_read_parked(&mut r, 99, dir);
    let (out, again) = budget_passes(&mut r, deadline);
    assert!(answered(&out, 99).is_none(), "{out:?}");
    assert!(again.is_some(), "{out:?}");
    assert_eq!(r.core.stats.read_index_degraded, 0);
}

/// S2: a waiting read whose answer is a failed tail to head ends `EIO`, not
/// the engine's degraded read for a failed control: the stream ended
/// (void), no sequencer is known, S3 says nobody holds the lease, and the
/// tail is cut short.
#[test]
fn a_waiting_peers_read_whose_tail_to_head_fails_ends_unserved() {
    use crate::event::{S3Failure, SegmentRunFailure};
    let (mut r, dir) = peer_reader(SubtreeKind::Sticky);
    let (deadline, retry) = peer_read_parked(&mut r, 100, dir);
    let (out, _) = budget_passes(&mut r, deadline);
    assert!(answered(&out, 100).is_none(), "{out:?}");
    log_ended_the_stream_by_a_segment(&r, dir);
    r.core.lease.cached_holder = None;
    let out = r.step(Event::Timer { id: retry });
    let (get, op) = only_s3(&out);
    assert!(matches!(op, S3Op::LeaseGet), "{op:?}");
    let out = r.step(Event::S3 {
        op: get,
        result: S3Result::LeaseGet(Ok(None)),
    });
    let (tail, op) = only_s3(&out);
    assert!(matches!(op, S3Op::SegmentRun { .. }), "{op:?}");
    let out = r.step(Event::S3 {
        op: tail,
        result: S3Result::SegmentRun(Err(SegmentRunFailure {
            prefix: vec![],
            error: S3Failure("cut".into()),
        })),
    });
    assert_eq!(answered(&out, 100).as_deref(), Some("Unserved"), "{out:?}");
}

/// NIT 1: with a read budget above `read_span`, the first deadline of a read
/// of keys under another node's non-stealable stream is `read_span`.
#[test]
fn a_peers_first_deadline_is_at_most_the_quarantine_bound() {
    let (mut r, dir) = peer_reader(SubtreeKind::Sticky);
    let bound = r.core.dl_t().read_span;
    r.core.cfg.read_index_deadline_ms = bound * 3;
    let out = read(&mut r, 101, dir);
    let after: Vec<u64> = out
        .iter()
        .filter_map(|a| match a {
            Action::SetTimer {
                kind: TimerKind::ReadIndexDeadline,
                after_ms,
                ..
            } => Some(*after_ms),
            _ => None,
        })
        .collect();
    assert_eq!(after, vec![bound], "{out:?}");
}

/// N8: a read latched at a peer's stream, whose stream then ended (a void
/// note), is routed again by its retry timer on the lease holder that
/// received the read. When the holder's liveness is stale (a reconfiguration
/// in doubt, no fresh S3 proof) it may not answer from its replica: it tails
/// the log, and a tail that fails ends the read `EIO` (`Unserved`), never the
/// degraded read the engine makes of a failed control.
#[test]
fn a_latched_read_retried_at_a_stale_lease_holder_ends_unserved_when_its_tail_fails() {
    use crate::event::{S3Failure, SegmentRunFailure};
    let mut r = Harness::new(1);
    r.hold(1, None);
    r.core.cfg.delegation = true;
    r.core.cfg.p2p = true;
    let dir = r.meta.allocate_ino(ROOT_INO).unwrap();
    Replica::apply_segment(
        &r.meta,
        1,
        1,
        0,
        &[],
        &[],
        &[
            LogRecord::Mkdir {
                parent: ROOT_INO,
                name: "a".into(),
                ino: dir,
                mode: 0o755,
                uid: 0,
                gid: 0,
                time_ns: 1,
            },
            LogRecord::delegate_one(3, GEN, dir, SubtreeKind::Sticky),
        ],
    )
    .unwrap();
    let out = read(&mut r, 102, dir);
    let (to, req) = sent_read_index(&out);
    assert_eq!(to, 3, "{out:?}");
    let deadline = timers(&out, TimerKind::ReadIndexDeadline)[0];
    let out = reply_to(&mut r, 3, req, ReadIndexOutcome::Busy);
    let retry = timers(&out, TimerKind::ReadIndexRetry);
    assert_eq!(retry.len(), 1, "{out:?}");
    // The budget passes: the read is latched and waits on.
    let (out, _) = budget_passes(&mut r, deadline);
    assert!(answered(&out, 102).is_none(), "{out:?}");
    // The lease holder's tenure is a fast one (a backup is listed) and its
    // liveness proof is old: it may not answer a strict read from its replica.
    if let Some((lease, _)) = r.core.lease.held.as_mut() {
        lease.backups = vec![2];
        lease.ack_policy = replicix_objcas::AckPolicy::Backup;
    }
    assert!(r.core.fast_tenure());
    r.advance(r.core.cfg.backup_takeover_ms + 100);
    // The stream ended: the table gives the keys to the root.
    log_ended_the_stream_by_a_segment(&r, dir);
    assert!(r.core.lease.usable(r.clk(), &r.core.cfg), "lease unusable");
    let out = r.step(Event::Timer { id: retry[0] });
    let (tail, op) = only_s3(&out);
    assert!(matches!(op, S3Op::SegmentRun { .. }), "{op:?} {out:?}");
    let out = r.step(Event::S3 {
        op: tail,
        result: S3Result::SegmentRun(Err(SegmentRunFailure {
            prefix: vec![],
            error: S3Failure("cut".into()),
        })),
    });
    assert_eq!(answered(&out, 102).as_deref(), Some("Unserved"), "{out:?}");
}

/// A latched read `op` (A) of a peer's stream whose end is applied here and
/// whose route finds no sequencer: its lease read is out. The harness, the
/// directory, and the lease read's op.
fn latched_read_at_its_lease_get(op: u64) -> (Harness, Ino, OpId) {
    let (r, dir, get, _) = latched_read_at_its_lease_get_from(op);
    (r, dir, get)
}

/// [`latched_read_at_its_lease_get`] and when the read began.
fn latched_read_at_its_lease_get_from(op: u64) -> (Harness, Ino, OpId, WaitMs) {
    let (mut r, dir) = peer_reader(SubtreeKind::Sticky);
    let began = r.clk().wait;
    let (deadline, retry) = peer_read_parked(&mut r, op, dir);
    let (out, _) = budget_passes(&mut r, deadline);
    assert!(answered(&out, op).is_none(), "{out:?}");
    log_ended_the_stream_by_a_segment(&r, dir);
    r.core.lease.cached_holder = None;
    let out = r.step(Event::Timer { id: retry });
    let (get, req) = only_s3(&out);
    assert!(matches!(req, S3Op::LeaseGet), "{req:?}");
    (r, dir, get, began)
}

fn control_result(out: &[Action], op: u64) -> Option<Result<ControlOk, String>> {
    out.iter().find_map(|a| match a {
        Action::ControlDone { op: o, result } if *o == OpId(op) => Some(result.clone()),
        _ => None,
    })
}

/// The tail to head ends at the head: the latched read is answered `Tailed`
/// and leaves nothing of the refusal behind (the leader's entry is removed on
/// success too).
#[test]
fn a_latched_reads_tail_that_succeeds_answers_tailed_and_leaves_no_refusal() {
    let (mut r, _dir, get) = latched_read_at_its_lease_get(103);
    let out = r.step(Event::S3 {
        op: get,
        result: S3Result::LeaseGet(Ok(None)),
    });
    assert!(
        r.core.rd.container_sizes().contains(&("rd_tail_refuse", 1)),
        "the read's refusal is not recorded"
    );
    let mut done = None;
    let mut next = only_s3(&out);
    for _ in 0..8 {
        let (op, req) = next;
        let result = match req {
            S3Op::SegmentRun { .. } => S3Result::SegmentRun(Ok(Vec::new())),
            S3Op::SegmentGap { .. } => S3Result::SegmentGap(Ok(None)),
            other => panic!("unexpected {other:?}"),
        };
        let out = r.step(Event::S3 { op, result });
        if let Some(res) = control_result(&out, 103) {
            let times = out
                .iter()
                .filter(|a| matches!(a, Action::ControlDone { op, .. } if *op == OpId(103)))
                .count();
            assert_eq!(times, 1, "the leader was answered {times} times: {out:?}");
            done = Some(res);
            break;
        }
        next = only_s3(&out);
    }
    assert!(
        matches!(done, Some(Ok(ControlOk::Done))),
        "the tail did not end at the head: {done:?}"
    );
    let sizes = r.core.rd.container_sizes();
    assert!(
        sizes
            .iter()
            .filter(|(n, _)| matches!(*n, "rd_reads" | "rd_by_req" | "rd_tail_refuse"))
            .all(|(_, v)| *v == 0),
        "{sizes:?}"
    );
}

fn failing_tail(r: &mut Harness, tail: OpId) -> Vec<Action> {
    use crate::event::{S3Failure, SegmentRunFailure};
    r.step(Event::S3 {
        op: tail,
        result: S3Result::SegmentRun(Err(SegmentRunFailure {
            prefix: vec![],
            error: S3Failure("cut".into()),
        })),
    })
}

/// A latched read A (lease read out) and a tail already running for another
/// read, so that the next reads' tails queue and the second joins the first.
/// The harness, the directory, A's lease read, and the running tail's op.
fn latched_read_beside_a_running_tail(op: u64) -> (Harness, Ino, OpId, OpId) {
    let (mut r, dir, get_a, began) = latched_read_at_its_lease_get_from(op);
    BEGAN_OF_A.with(|b| b.set(Some(began)));
    let out = read(&mut r, 108, dir);
    let (get_0, req) = only_s3(&out);
    assert!(matches!(req, S3Op::LeaseGet), "{req:?}");
    let out = r.step(Event::S3 {
        op: get_0,
        result: S3Result::LeaseGet(Ok(None)),
    });
    let (tail_0, req) = only_s3(&out);
    assert!(matches!(req, S3Op::SegmentRun { .. }), "{req:?}");
    (r, dir, get_a, tail_0)
}

/// SHOULD-3: a latched read that joined the queued tail of an unlatched
/// leader ends `Unserved` when the tail fails; the leader (not latched) is
/// told the failure as before.
#[test]
fn a_latched_follower_of_an_unlatched_tail_ends_unserved_when_it_fails() {
    let (mut r, dir, get_a, tail_0) = latched_read_beside_a_running_tail(104);
    // B began after the stream's end: not latched. It leads the queued tail.
    let out = read(&mut r, 105, dir);
    let (get_b, _) = only_s3(&out);
    let out = r.step(Event::S3 {
        op: get_b,
        result: S3Result::LeaseGet(Ok(None)),
    });
    assert!(sends_none_s3(&out), "B did not queue its tail: {out:?}");
    let out = r.step(Event::S3 {
        op: get_a,
        result: S3Result::LeaseGet(Ok(None)),
    });
    assert!(
        sends_none_s3(&out),
        "A did not join the queued tail: {out:?}"
    );
    // The running tail fails (its reader, 108, is told), then the queued one.
    let out = failing_tail(&mut r, tail_0);
    assert!(answered(&out, 104).is_none(), "{out:?}");
    let (tail, _) = only_s3(&out);
    let out = failing_tail(&mut r, tail);
    assert_eq!(answered(&out, 104).as_deref(), Some("Unserved"), "{out:?}");
    assert!(
        matches!(control_result(&out, 105), Some(Err(_))),
        "the unlatched leader is not turned into an answer: {out:?}"
    );
    assert!(r.core.rd.container_sizes().contains(&("rd_tail_refuse", 0)));
}

/// SHOULD-3, the reverse: a latched leader of a queued tail an unlatched read
/// joined: the leader ends `Unserved`, the follower is told the failure.
#[test]
fn an_unlatched_follower_of_a_latched_tail_is_told_the_failure_as_before() {
    let (mut r, dir, get_a, tail_0) = latched_read_beside_a_running_tail(106);
    let out = r.step(Event::S3 {
        op: get_a,
        result: S3Result::LeaseGet(Ok(None)),
    });
    assert!(sends_none_s3(&out), "A did not queue its tail: {out:?}");
    let out = read(&mut r, 107, dir);
    let (get_b, _) = only_s3(&out);
    let out = r.step(Event::S3 {
        op: get_b,
        result: S3Result::LeaseGet(Ok(None)),
    });
    assert!(
        sends_none_s3(&out),
        "B did not join the queued tail: {out:?}"
    );
    let out = failing_tail(&mut r, tail_0);
    let (tail, _) = only_s3(&out);
    let out = failing_tail(&mut r, tail);
    assert_eq!(answered(&out, 106).as_deref(), Some("Unserved"), "{out:?}");
    assert!(matches!(control_result(&out, 107), Some(Err(_))), "{out:?}");
    assert!(r.core.rd.container_sizes().contains(&("rd_tail_refuse", 0)));
}

fn sends_none_s3(out: &[Action]) -> bool {
    !out.iter().any(|a| matches!(a, Action::S3 { .. }))
}

/// The ReadIndexDeadline timers `out` set: (id, after_ms).
fn deadline_timers(out: &[Action]) -> Vec<(TimerId, u64)> {
    out.iter()
        .filter_map(|a| match a {
            Action::SetTimer {
                id,
                after_ms,
                kind: TimerKind::ReadIndexDeadline,
            } => Some((*id, *after_ms)),
            _ => None,
        })
        .collect()
}

fn container(r: &Harness, name: &str) -> usize {
    r.core
        .rd
        .container_sizes()
        .iter()
        .find(|(n, _)| *n == name)
        .map(|(_, v)| *v)
        .unwrap_or_else(|| panic!("no container {name}"))
}

/// A latched read A and a tail already running for another read, so A's own
/// tail queues behind it (as it does behind an acquisition). When A's lease
/// read answers, the read keeps a deadline for what is left of the bound.
/// S2: fails on the parent: the read is bounded by the tail job alone.
#[test]
fn a_latched_read_in_a_queued_tail_ends_unserved_at_the_bound() {
    let (mut r, _dir, get_a, tail_0) = latched_read_beside_a_running_tail(110);
    let began = BEGAN_OF_A.with(|b| b.get()).expect("A began");
    let out = r.step(Event::S3 {
        op: get_a,
        result: S3Result::LeaseGet(Ok(None)),
    });
    assert!(sends_none_s3(&out), "A did not queue its tail: {out:?}");
    let armed = deadline_timers(&out);
    assert_eq!(
        armed.len(),
        1,
        "no deadline kept for the read in the tail: {out:?}"
    );
    let spent = u64::try_from(r.clk().wait.since(began)).expect("the clock went back");
    let bound = r.core.dl_t().read_span;
    assert_eq!(armed[0].1, bound - spent, "armed off the bound");
    r.advance(armed[0].1);
    let out = r.step(Event::Timer { id: armed[0].0 });
    assert_eq!(answered(&out, 110).as_deref(), Some("Unserved"), "{out:?}");
    assert_eq!(r.core.stats.read_index_degraded, 0);
    // The tails end later: the read is not answered a second time.
    let out = failing_tail(&mut r, tail_0);
    assert!(
        control_result(&out, 110).is_none(),
        "answered twice: {out:?}"
    );
    let (tail, _) = only_s3(&out);
    let out = failing_tail(&mut r, tail);
    assert!(
        control_result(&out, 110).is_none(),
        "answered twice: {out:?}"
    );
    assert_eq!(container(&r, "rd_tail_refuse"), 0);
    assert_eq!(container(&r, "rd_tail_expired"), 0);
    assert!(
        r.core.rd.read_tails.is_empty(),
        "{:?}",
        r.core.rd.read_tails
    );
}

/// S2, a follower: A joined the queued tail of another read and its deadline
/// ends it at the bound; the leader is still told the failure, A once.
#[test]
fn a_latched_follower_in_a_queued_tail_ends_unserved_at_the_bound() {
    let (mut r, dir, get_a, tail_0) = latched_read_beside_a_running_tail(111);
    let out = read(&mut r, 112, dir);
    let (get_b, _) = only_s3(&out);
    let out = r.step(Event::S3 {
        op: get_b,
        result: S3Result::LeaseGet(Ok(None)),
    });
    assert!(sends_none_s3(&out), "B did not queue its tail: {out:?}");
    let out = r.step(Event::S3 {
        op: get_a,
        result: S3Result::LeaseGet(Ok(None)),
    });
    let armed = deadline_timers(&out);
    assert_eq!(armed.len(), 1, "no deadline kept for the follower: {out:?}");
    r.advance(armed[0].1);
    let out = r.step(Event::Timer { id: armed[0].0 });
    assert_eq!(answered(&out, 111).as_deref(), Some("Unserved"), "{out:?}");
    let out = failing_tail(&mut r, tail_0);
    let (tail, _) = only_s3(&out);
    let out = failing_tail(&mut r, tail);
    assert!(
        control_result(&out, 111).is_none(),
        "answered twice: {out:?}"
    );
    assert!(matches!(control_result(&out, 112), Some(Err(_))), "{out:?}");
    assert_eq!(container(&r, "rd_tail_refuse"), 0);
    assert_eq!(container(&r, "rd_tail_expired"), 0);
    assert!(
        r.core.rd.read_tails.is_empty(),
        "{:?}",
        r.core.rd.read_tails
    );
}

/// S2: a tail that ends first cancels the read's deadline (no second answer
/// when it would have fired).
#[test]
fn a_latched_reads_tail_that_ends_cancels_its_deadline() {
    let (mut r, _dir, get) = latched_read_at_its_lease_get(113);
    let out = r.step(Event::S3 {
        op: get,
        result: S3Result::LeaseGet(Ok(None)),
    });
    let armed = deadline_timers(&out);
    assert_eq!(
        armed.len(),
        1,
        "no deadline kept for the read in the tail: {out:?}"
    );
    let (tail, _) = only_s3(&out);
    let out = failing_tail(&mut r, tail);
    assert_eq!(answered(&out, 113).as_deref(), Some("Unserved"), "{out:?}");
    assert!(
        out.iter()
            .any(|a| matches!(a, Action::CancelTimer { id } if *id == armed[0].0)),
        "the read's deadline was left armed: {out:?}"
    );
    let out = r.step(Event::Timer { id: armed[0].0 });
    assert!(answered(&out, 113).is_none(), "answered twice: {out:?}");
}

/// S2: a read that reaches its tail with the bound spent is answered
/// `Unserved` at once; no tail is queued for it.
#[test]
fn a_latched_read_at_the_bound_is_not_given_a_tail() {
    let (mut r, _dir, get) = latched_read_at_its_lease_get(114);
    let bound = r.core.dl_t().read_span;
    r.advance(bound);
    let out = r.step(Event::S3 {
        op: get,
        result: S3Result::LeaseGet(Ok(None)),
    });
    assert_eq!(answered(&out, 114).as_deref(), Some("Unserved"), "{out:?}");
    assert!(sends_none_s3(&out), "a tail was queued: {out:?}");
    assert_eq!(container(&r, "rd_tail_refuse"), 0);
}

/// S3: without P2P the log in S3 is the index: a read of keys under a peer's
/// stream tails at once, and a failed tail ends it `Unserved`, not degraded
/// as a failed control.
#[test]
fn a_covered_read_without_p2p_ends_unserved_when_its_tail_fails() {
    let (mut r, dir) = peer_reader(SubtreeKind::Sticky);
    r.core.cfg.p2p = false;
    let out = read(&mut r, 115, dir);
    let (tail, req) = only_s3(&out);
    assert!(matches!(req, S3Op::SegmentRun { .. }), "{req:?}");
    let out = failing_tail(&mut r, tail);
    assert_eq!(answered(&out, 115).as_deref(), Some("Unserved"), "{out:?}");
    assert_eq!(container(&r, "rd_tail_refuse"), 0);
}

/// N2: a read that began covered and whose table emptied before its first
/// deadline takes the root's fresh answer when it comes.
#[test]
fn a_read_that_began_covered_is_answered_by_the_root_after_the_table_empties() {
    let (mut r, dir) = peer_reader(SubtreeKind::Sticky);
    let (deadline, retry) = peer_read_parked(&mut r, 116, dir);
    log_ended_the_stream_by_a_segment(&r, dir);
    r.core.lease.cached_holder = Some(1);
    let out = r.step(Event::Timer { id: retry });
    let (to, req) = sent_read_index(&out);
    assert_eq!(to, 1, "{out:?}");
    let out = reply_to(
        &mut r,
        1,
        req,
        ReadIndexOutcome::Ok {
            position: Position {
                seq: 3,
                pending: None,
                streams: Default::default(),
            },
            grant: None,
            ahead: None,
        },
    );
    let a = answered(&out, 116).expect("answered");
    assert!(
        a.starts_with("Position") && a.contains("eio_on_timeout: true"),
        "{a}"
    );
    assert!(
        out.iter().any(|a| matches!(a, Action::CancelTimer { .. })),
        "{out:?}"
    );
    let out = r.step(Event::Timer { id: deadline });
    assert!(answered(&out, 116).is_none(), "answered twice: {out:?}");
}

/// Runs the S3 requests of the tails until none is out, answering each as
/// "at the head": every action of every step.
fn tails_succeed(r: &mut Harness, mut next: Option<(OpId, S3Op)>) -> Vec<Action> {
    let mut all = Vec::new();
    for _ in 0..32 {
        let Some((op, req)) = next.take() else {
            return all;
        };
        let result = match req {
            S3Op::SegmentRun { .. } => S3Result::SegmentRun(Ok(Vec::new())),
            S3Op::SegmentGap { .. } => S3Result::SegmentGap(Ok(None)),
            other => panic!("unexpected {other:?}"),
        };
        let out = r.step(Event::S3 { op, result });
        next = out.iter().find_map(|a| match a {
            Action::S3 { op, req } => Some((*op, req.clone())),
            _ => None,
        });
        all.extend(out);
    }
    panic!("the tails never ended");
}

/// S1 (round 4): a leader that expired at its bound while its tail was
/// queued is not answered again when that tail, and the one it queued behind,
/// succeed; nothing of it is left behind.
#[test]
fn an_expired_leaders_tail_that_succeeds_does_not_answer_it_again() {
    let (mut r, _dir, get_a, tail_0) = latched_read_beside_a_running_tail(117);
    let out = r.step(Event::S3 {
        op: get_a,
        result: S3Result::LeaseGet(Ok(None)),
    });
    let armed = deadline_timers(&out);
    assert_eq!(armed.len(), 1, "{out:?}");
    r.advance(armed[0].1);
    let out = r.step(Event::Timer { id: armed[0].0 });
    assert_eq!(answered(&out, 117).as_deref(), Some("Unserved"), "{out:?}");
    assert_eq!(container(&r, "rd_tail_expired"), 1);
    let first = (tail_0, S3Op::SegmentRun { from: 1, width: 16 });
    let all = tails_succeed(&mut r, Some(first));
    assert!(
        control_result(&all, 117).is_none(),
        "answered twice: {all:?}"
    );
    assert_eq!(container(&r, "rd_tail_expired"), 0);
    assert_eq!(container(&r, "rd_tail_refuse"), 0);
    assert!(
        r.core.rd.read_tails.is_empty(),
        "{:?}",
        r.core.rd.read_tails
    );
}

/// SHOULD-2 (round 4): a read of keys under this node's own stream that tails
/// without P2P (no ReadIndex route) ends `Unserved` when the tail fails, as
/// the same read ends in the ReadIndex route, not as a failed control.
/// Fails on the parent: the tail's failure is the engine's degraded read.
#[test]
fn an_own_stream_read_without_p2p_ends_unserved_when_its_tail_fails() {
    let (mut h, dir, _renew) = holder(SubtreeKind::Sticky);
    h.core.cfg.p2p = false;
    let out = read(&mut h, 118, dir);
    let (tail, req) = only_s3(&out);
    assert!(matches!(req, S3Op::SegmentRun { .. }), "{req:?}");
    let out = failing_tail(&mut h, tail);
    assert_eq!(answered(&out, 118).as_deref(), Some("Unserved"), "{out:?}");
    assert_eq!(container(&h, "rd_tail_refuse"), 0);
}

/// `/d` and the file `/f`, also linked as `/g`, with a manifest.
fn named_store() -> (constellation_meta::Meta, u64, u64) {
    use constellation_meta::LogRecord;
    let meta = constellation_meta::Meta::open_in_memory().unwrap();
    let dir = meta.allocate_ino(ROOT_INO).unwrap();
    let f = meta.allocate_ino(ROOT_INO).unwrap();
    meta.apply_records(&[
        LogRecord::Mkdir {
            parent: ROOT_INO,
            name: "d".into(),
            ino: dir,
            mode: 0o755,
            uid: 0,
            gid: 0,
            time_ns: 1,
        },
        LogRecord::Create {
            parent: ROOT_INO,
            name: "f".into(),
            ino: f,
            mode: 0o644,
            uid: 0,
            gid: 0,
            time_ns: 1,
        },
        LogRecord::Link {
            parent: ROOT_INO,
            name: "g".into(),
            ino: f,
            time_ns: 1,
        },
    ])
    .unwrap();
    (meta, dir, f)
}

/// What the core reads of a name or a manifest to decide on is read again
/// when it fails, never answered as absent.
#[test]
fn an_unreadable_name_is_not_an_absent_one() {
    let (meta, dir, f) = named_store();
    let failed = |check: &dyn Fn()| {
        let before = meta.read_fault_stats().errors;
        meta.fail_ownership_reads_for_tests(0, 2);
        check();
        assert_eq!(meta.read_fault_stats().errors, before + 2);
    };
    failed(&|| assert_eq!(Replica::lookup_ino(&meta, ROOT_INO, "d"), Some(dir)));
    let unlink = MutateOp::Unlink {
        parent: ROOT_INO,
        name: "g".into(),
    };
    failed(&|| assert_eq!(Replica::linked_victims(&meta, &unlink), vec![f]));
    let empty = constellation_fs_core::Manifest {
        layout: replicix_chunkfmt::ChunkLayout::new(4096),
        file_len: 0,
        chunks: constellation_fs_core::ChunkInfo::Inline(Default::default()),
    }
    .encode();
    meta.set_manifest_dirty(f, None, &empty, 0, None, None, &[])
        .unwrap();
    let manifest = Replica::manifest(&meta, f);
    assert!(manifest.is_some());
    failed(&|| assert_eq!(Replica::manifest(&meta, f), manifest));
    failed(&|| assert!(Replica::is_under(&meta, f, ROOT_INO)));
}

/// A core step decides on the clock it began with, so its waits for a failed
/// ownership read end at half the expiry margin, by the step's own end: the
/// process stops there (a panic in tests) and none of its actions leaves.
#[test]
fn a_step_that_waits_too_long_never_finishes() {
    let (mut h, dir, _renew) = holder(SubtreeKind::Sticky);
    h.core.cfg.expiry_margin_ms = 60;
    h.meta.panic_on_store_fault_for_tests();
    h.meta.fail_ownership_reads_for_tests(0, u32::MAX);
    let step = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        read(&mut h, 119, dir);
    }));
    let panic = step.expect_err("the step answered without the table");
    let why = panic.downcast_ref::<String>().expect("a message");
    assert!(why.contains("bound here: 30ms"), "{why}");
    assert!(h.meta.store_fenced());
}

/// The step's clock is as old as its first read took, failed or not: a read
/// that hangs past the bound and fails ends the step, though the next one
/// answers at once.
#[test]
fn a_step_whose_first_read_hangs_never_finishes() {
    let (mut h, dir, _renew) = holder(SubtreeKind::Sticky);
    h.core.cfg.expiry_margin_ms = 60;
    h.meta.panic_on_store_fault_for_tests();
    h.meta
        .slow_ownership_faults_for_tests(0, 1, std::time::Duration::from_millis(50));
    let step = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        read(&mut h, 121, dir);
    }));
    assert!(step.is_err(), "the step answered on an old clock");
    assert!(h.meta.store_fenced());
}

/// The age counts from the `now` the step was given, not from its begin: a
/// step handed an old reading has no time left to wait.
#[test]
fn a_step_on_an_old_reading_never_waits() {
    let (mut h, dir, _renew) = holder(SubtreeKind::Sticky);
    let margin = i64::try_from(h.core.cfg.expiry_margin_ms).unwrap();
    assert!(margin > 1);
    let late = h.clk().wait.0 + margin;
    h.meta
        .locks()
        .set_clock(std::sync::Arc::new(move || Now::same(late)));
    h.meta.panic_on_store_fault_for_tests();
    h.meta.fail_ownership_reads_for_tests(0, 1);
    let step = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        read(&mut h, 122, dir);
    }));
    assert!(step.is_err(), "the step answered on an old clock");
    assert_eq!(h.meta.read_fault_stats().errors, 1, "it read again");
}

/// Whichever read of a grant's step hangs past the bound and fails, the step
/// does not finish: also the grant's last check, which refuses the grant
/// without a wait, is on a clock too old for the rest of the step.
#[test]
fn a_grant_whose_reads_hang_never_finishes() {
    use constellation_fs_core::{ChunkInfo, Manifest};
    use replicix_chunkfmt::{ChunkHash, ChunkLayout};
    let hash = ChunkHash::of(b"still uploading");
    let mut reads = 0;
    loop {
        let (mut h, dir) = root_with_dir();
        // A row the ship plan holds back elsewhere, for the check to look at.
        let other = h.meta.mkdir(ROOT_INO, "other", 0o755, 0, 0).unwrap().ino;
        let f = h.meta.create(other, "f", 0o644, 0, 0).unwrap().ino;
        let manifest = Manifest {
            layout: ChunkLayout::new(4096),
            file_len: 15,
            chunks: ChunkInfo::Inline([(0u64, hash)].into_iter().collect()),
        }
        .encode();
        h.meta
            .set_manifest_dirty(f, None, &manifest, 15, None, None, &[hash])
            .unwrap();
        h.core.cfg.expiry_margin_ms = 60;
        h.meta.panic_on_store_fault_for_tests();
        h.meta
            .slow_ownership_faults_for_tests(reads, 1, std::time::Duration::from_millis(40));
        let step = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            h.step(Event::Control {
                op: OpId(123),
                req: Control::Delegate {
                    dir,
                    node: 3,
                    sticky: false,
                },
            });
        }));
        if h.meta.read_fault_stats().errors == 0 {
            assert!(step.is_ok());
            assert!(
                h.meta.delegation_table_folded().get(dir).is_some(),
                "granted"
            );
            break;
        }
        assert!(step.is_err(), "finished after read {reads} hung");
        assert!(h.meta.store_fenced());
        reads += 1;
    }
    assert!(reads >= 2, "{reads} reads");
}

/// The core sets the bound of the waits outside its steps from the configured
/// margin.
#[test]
fn the_start_sets_the_bound_of_other_waits() {
    let (mut h, _dir, _renew) = holder(SubtreeKind::Sticky);
    h.core.cfg.expiry_margin_ms = 300;
    let now = h.clk();
    h.core.start(now, &h.meta, &mut Vec::new());
    assert_eq!(
        h.meta.ownership_wait(),
        std::time::Duration::from_millis(150)
    );
}

/// An op on a name whose inode has no row here still has that inode as a
/// victim: the reply's base names it.
#[test]
fn a_victim_without_a_row_is_a_victim() {
    let (meta, _, f) = named_store();
    meta.drop_inode_row_for_tests(f).unwrap();
    let unlink = |name: &str| MutateOp::Unlink {
        parent: ROOT_INO,
        name: name.into(),
    };
    assert_eq!(Replica::linked_victims(&meta, &unlink("g")), vec![f]);
    assert!(Replica::linked_victims(&meta, &unlink("d")).is_empty());
    assert!(Replica::linked_victims(&meta, &unlink("none")).is_empty());
}

/// The step's bound does not outlive it, and a shorter fault is waited out:
/// the step answers as it would have.
#[test]
fn a_step_waits_a_short_fault_out() {
    let (mut h, dir, _renew) = holder(SubtreeKind::Sticky);
    let (mut sound, sound_dir, _renew) = holder(SubtreeKind::Sticky);
    h.meta.fail_ownership_reads_for_tests(0, 2);
    let out = read(&mut h, 120, dir);
    assert_eq!(h.meta.read_fault_stats().errors, 2);
    let want = read(&mut sound, 120, sound_dir);
    assert_eq!(format!("{out:?}"), format!("{want:?}"));
}

/// The grant's last check (`Core::root_rows_unshipped_under`) runs under the
/// delegation gate: a read that fails there is "not decided" at once, which
/// refuses the grant; it never waits, nor takes the row as elsewhere.
#[test]
fn the_grants_last_check_never_waits() {
    let (h, dir, _renew) = holder(SubtreeKind::Sticky);
    // An own-root row to look at: a queued op whose keys take a lookup.
    let rid = Rid {
        node: 3,
        incarnation: 1,
        seq: 9_001,
    };
    let op = MutateOp::Unlink {
        parent: ROOT_INO,
        name: "a".into(),
    };
    h.meta.queue_replay(rid, &op, &Default::default()).unwrap();
    assert!(!h.core.root_rows_unshipped_under(dir, &h.meta));
    h.meta.fail_ownership_reads_for_tests(0, u32::MAX);
    assert!(h.core.root_rows_unshipped_under(dir, &h.meta));
    assert_eq!(h.meta.read_fault_stats().errors, 1, "it read again");
    assert!(!h.meta.store_fenced());
}

/// The journal half of the same check: whichever read fails while it looks at
/// a row the ship plan holds back, the answer is "unshipped", at once.
#[test]
fn no_failed_read_hides_a_held_back_row() {
    use constellation_fs_core::{ChunkInfo, Manifest};
    use replicix_chunkfmt::{ChunkHash, ChunkLayout};
    let (h, dir, _renew) = holder(SubtreeKind::Sticky);
    // Two levels down, so that the walk reads too.
    let before = h.meta.before_the_core_for_tests();
    let sub = h.meta.mkdir(dir, "deep", 0o755, 0, 0).unwrap().ino;
    let f = h.meta.create(sub, "f", 0o644, 0, 0).unwrap().ino;
    let hash = ChunkHash::of(b"still uploading");
    let manifest = Manifest {
        layout: ChunkLayout::new(4096),
        file_len: 15,
        chunks: ChunkInfo::Inline([(0u64, hash)].into_iter().collect()),
    }
    .encode();
    h.meta
        .set_manifest_dirty(f, None, &manifest, 15, None, None, &[hash])
        .unwrap();
    drop(before);
    assert!(!h.meta.journal_held_back().unwrap().is_empty());
    assert!(h.core.root_rows_unshipped_under(dir, &h.meta));
    let mut reads = 0;
    loop {
        let before = h.meta.read_fault_stats().errors;
        h.meta.fail_ownership_reads_for_tests(reads, 1);
        assert!(
            h.core.root_rows_unshipped_under(dir, &h.meta),
            "read {reads} failed"
        );
        let failed = h.meta.read_fault_stats().errors - before;
        h.meta.fail_ownership_reads_for_tests(0, 0);
        if failed == 0 {
            break;
        }
        reads += 1;
    }
    assert!(reads >= 2, "{reads} reads");
    assert!(!h.meta.store_fenced());
}

/// The grant's last check runs under the delegation gate: a read that fails
/// there refuses the grant at once instead of waiting.
#[test]
fn a_grant_is_refused_on_a_failed_read_under_the_gate() {
    let (meta, dir, _) = named_store();
    let refused = std::cell::Cell::new(None);
    let grant = constellation_meta::LogRecord::delegate_one(
        3,
        7,
        dir,
        constellation_meta::SubtreeKind::Placed,
    );
    meta.fail_ownership_reads_for_tests(0, u32::MAX);
    let journaled = Replica::apply_grant_journaled(&meta, &[grant], &mut || {
        let read = Replica::ownership_read(&meta, &mut |rows| {
            let _ = rows.child_ino(ROOT_INO, "d");
        });
        refused.set(Some(read.is_err()));
        read.is_err()
    })
    .unwrap();
    assert_eq!((journaled, refused.get()), (false, Some(true)));
    assert_eq!(meta.read_fault_stats().errors, 1);
    meta.fail_ownership_reads_for_tests(0, 0);
    assert!(meta.delegation_table().is_empty());
}
