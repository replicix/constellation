//! avail2: ADR-82 (Q-ARCHIVE-HELD-WINDOW: a root's decided answer parked
//! only for its commit holds a settle's deadline) and ADR-83
//! (Q-RELEASING-BUSY: a releasing root holds a settle's deadline and is
//! otherwise the `Busy` it replaces), with ADR-83's claim rule (an outwait
//! never spends plan 43 C7b's one-shot claim extension; the moved deadline
//! owes it, judged at its firing). A child of `tests`: it uses its
//! `Harness`, the settling requester of `qsla`, the settle requests of
//! `c2g_settle` and the lost-chunk holder of `await_retry`.

use super::await_retry::{chmod, holder_with_a_seed, reply_to};
use super::c2g_settle::{reply_to_3, request};
use super::gbusy::answer_until_told;
use super::qsla::{
    answer, fire_due, onto_the_lease_path, phase, settle_asks, settling, told_in_doubt, Settling,
};
use super::*;
use crate::core::client::Phase;
use crate::core::lease::PendingGate;
use constellation_meta::HoldKind;

fn retry_of(h: &Harness) -> u64 {
    h.core.cfg.recall_hold_ms.max(50)
}

fn deadline_at(h: &Harness, rid: Rid) -> i64 {
    let id = h.core.clients[&rid].deadline;
    match h.core.timer_at(id) {
        Some(TimerAt::Wait(at)) => at.0,
        other => panic!("no deadline timer: {other:?}"),
    }
}

fn window(h: &Harness) -> i64 {
    i64::try_from(Deadlines::new(&h.core.config().clone()).settle_window).expect("ms")
}

fn cap(h: &Harness, rid: Rid) -> i64 {
    h.core.clients[&rid].settle_cap.0
}

fn ms(v: i64) -> u64 {
    u64::try_from(v).expect("non-negative ms")
}

/// The commit-wait `Held` of ADR-82, as the root sends it.
fn commit_held(retry: u64) -> MutateOutcome {
    MutateOutcome::Held {
        retry_ms: retry,
        outwait_ms: Some(0),
        lost_chunk: false,
        releasing: false,
        yours: false,
        kind: HoldKind::Plain,
    }
}

// ---- ADR-82, the root ----

/// A lone root (node 1) holding the lease: a settle from node 3 that it has
/// no outcome for is refused for good, and the answer is parked until the
/// log holds the refusal (the archive). Returns the held-reply timer.
fn parked_settle_refusal(h: &mut Harness, req: u64, seq: u64) -> TimerId {
    let op = h.create(&format!("s{seq}"));
    let out = h.step(request(req, seq, op, true));
    assert_eq!(
        reply_to_3(&out, req),
        None,
        "answered before the archive: {out:?}"
    );
    assert_eq!(h.core.stats.settles_refused, seq, "{out:?}");
    timers(&out, TimerKind::HeldReply)[0]
}

fn held_reply_after(h: &mut Harness, timer: TimerId, req: u64) -> MutateOutcome {
    h.advance(h.core.cfg.recall_hold_ms);
    let out = h.step(Event::Timer { id: timer });
    reply_to_3(&out, req).unwrap_or_else(|| panic!("no held reply: {out:?}"))
}

/// A test's preparation of a harness.
type Prep = fn(&mut Harness);
/// A guard case: its name, its preparation and whether the hold applies.
type GuardCase = (&'static str, Prep, bool);

fn open_root() -> Harness {
    let mut h = Harness::new(1);
    h.hold(1, None);
    h
}

/// A1 (`sticky-s4-idle+unsettled+s3ack` seed 691 at lr): a root's settle
/// refusal parked for its commit answers `Held` with an outwait of 0 (plain
/// kind), counted per reply; nothing more is journaled. Fails on the parent:
/// `outwait_ms: None`.
#[test]
fn avail2_a1_a_commit_wait_held_carries_an_outwait() {
    let mut h = open_root();
    let journaled = h.core.stats.refusals_journaled;
    let t = parked_settle_refusal(&mut h, 7, 1);
    let got = held_reply_after(&mut h, t, 7);
    assert_eq!(got, commit_held(h.core.cfg.recall_hold_ms), "{got:?}");
    assert_eq!(h.core.stats.settles_held_for_commit, 1);
    assert_eq!(h.core.stats.refusals_journaled, journaled + 1);
    // The requester asks again (re-attached) and the archive lands: the
    // decided answer leaves.
    let op = h.create("s1");
    h.step(request(8, 1, op, true));
    let out = h.archive_lands();
    assert_eq!(
        reply_to_3(&out, 8),
        Some(MutateOutcome::Abandoned),
        "{out:?}"
    );
}

/// A1b (review S1): inside a pending (not fence-only) takeover gate the
/// commit-wait hold still applies: 691's refusal was parked by a gate.
#[test]
fn avail2_a1b_a_pending_gate_keeps_the_commit_hold() {
    let mut h = open_root();
    let t = parked_settle_refusal(&mut h, 7, 1);
    h.core.lease.gate = Some(PendingGate {
        epoch: 1,
        takeover: true,
        marker_shipped: true,
        drained: false,
        fast_prev: false,
        backup_tail_epoch: None,
        shippable: true,
        fence_only: false,
    });
    let got = held_reply_after(&mut h, t, 7);
    assert!(
        matches!(
            got,
            MutateOutcome::Held {
                outwait_ms: Some(0),
                kind: HoldKind::Plain,
                ..
            }
        ),
        "{got:?}"
    );
}

/// A2 (guards, review S1/S3): no outwait once the lease's term has run out
/// (a deposed root that does not know it stops rolling the settle within
/// one term), for a lost lease, for a releasing root (ADR-83's hold answers
/// its new asks and sends the requester on to the lease path; a commit wait
/// would keep it asking here) and for a fence-only gate (it never ships:
/// the park could only end with the term). Inside the expiry margin it still
/// holds (A2c). Each guard fails if dropped.
#[test]
fn avail2_a2_the_commit_hold_has_the_lease_guards() {
    let cases: [GuardCase; 5] = [
        ("expired", |h| h.advance(11_000), false),
        ("lost", |h| h.core.lease.lost = true, false),
        ("releasing", |h| h.core.lease.releasing = true, false),
        (
            "fence-only gate",
            |h| {
                h.core.lease.gate = Some(PendingGate {
                    epoch: 1,
                    takeover: true,
                    marker_shipped: true,
                    drained: false,
                    fast_prev: false,
                    backup_tail_epoch: None,
                    shippable: false,
                    fence_only: true,
                })
            },
            false,
        ),
        (
            "inside the expiry margin",
            |h| {
                let margin = h.core.cfg.expiry_margin_ms;
                // (The harness's tenure is 10 s; the held timer adds one
                // hold interval.)
                h.advance(10_000 - margin / 2 - h.core.cfg.recall_hold_ms);
            },
            true,
        ),
    ];
    for (name, prep, holds) in cases {
        let mut h = open_root();
        let t = parked_settle_refusal(&mut h, 7, 1);
        prep(&mut h);
        let got = held_reply_after(&mut h, t, 7);
        let MutateOutcome::Held {
            outwait_ms, kind, ..
        } = got
        else {
            panic!("{name}: not a Held: {got:?}");
        };
        assert_eq!(kind, HoldKind::Plain, "{name}");
        assert_eq!(outwait_ms, holds.then_some(0), "{name}");
        assert_eq!(
            h.core.stats.settles_held_for_commit,
            u64::from(holds),
            "{name}"
        );
    }
}

/// A3 (guard): a row the ship plan holds behind a lost chunk keeps ADR-58
/// C3/C5's labelled end: its `Held` carries no outwait; a row that ships
/// (the control) does.
#[test]
fn avail2_a3_a_row_behind_a_lost_chunk_gets_no_outwait() {
    let (mut h, broken) = holder_with_a_seed();
    let send = |h: &mut Harness, req: u64, seq: u64, op: MutateOp| {
        let out = h.step(Event::Peer {
            from: 3,
            msg: PeerMsg::MutateRequest {
                req: OpId(req),
                rid: super::await_retry::rid_of(3, seq),
                op,
                acked_through: 0,
                deps: constellation_meta::Position::ZERO,
                applied: 0,
                tag: Default::default(),
                settle: false,
                routed_gen: 0,
                touched_gen: 0,
                inbox_ever: false,
                echo: None,
                df: Default::default(),
            },
        });
        let _ = h.meta.take_journal_grouped(usize::MAX).unwrap();
        let timer = timers(&out, TimerKind::HeldReply)[0];
        h.advance(h.core.cfg.recall_hold_ms);
        let out = h.step(Event::Timer { id: timer });
        reply_to(&out, req).unwrap_or_else(|| panic!("no reply: {out:?}"))
    };
    let got = send(&mut h, 11, 1, chmod(broken, 0o600));
    assert!(
        matches!(
            got,
            MutateOutcome::Held {
                lost_chunk: true,
                outwait_ms: None,
                ..
            }
        ),
        "{got:?}"
    );
    let ok = h.create("fine");
    let got = send(&mut h, 12, 2, ok);
    assert!(
        matches!(
            got,
            MutateOutcome::Held {
                lost_chunk: false,
                outwait_ms: Some(0),
                ..
            }
        ),
        "{got:?}"
    );
}

/// ADR-109: node 4's stream in a directory has ended here, and its end waits for
/// a chunk that nobody uploads (`lost`: that is known). Node 3 settles an op on a
/// file there. The refusal waits for the end, and the root says so.
fn refused_behind_an_end(gone: bool, lost: bool) -> MutateOutcome {
    use constellation_meta::{Position, SubtreeKind};
    let mut h = open_root();
    let dir = h.meta.mkdir(ROOT_INO, "d", 0o755, 0, 0).unwrap().ino;
    let [damaged, file] =
        ["damaged", "file"].map(|name| h.meta.create(dir, name, 0o644, 0, 0).unwrap().ino);
    let gen = (1 << 32) | 1;
    h.meta
        .apply_records_journaled(&[LogRecord::delegate_one(4, gen, dir, SubtreeKind::Placed)])
        .unwrap();
    let hash = replicix_chunkfmt::ChunkHash::of(b"never uploaded");
    let manifest = constellation_fs_core::Manifest {
        layout: replicix_chunkfmt::ChunkLayout::new(4096),
        file_len: 7,
        chunks: constellation_fs_core::ChunkInfo::Inline([(0u64, hash)].into()),
    };
    let row = LogRecord::WriteManifest {
        ino: damaged,
        base_manifest: None,
        manifest: manifest.encode(),
        size: 7,
        time_ns: 5,
        mtime_ns: 5,
    };
    assert!(h
        .meta
        .apply_delegate_tx(&[row], None, gen, 1, Position::ZERO)
        .unwrap());
    h.meta.add_pending_upload(&hash, damaged).unwrap();
    if lost {
        h.meta
            .note_unrecoverable_chunks(&[(hash, damaged)], true)
            .unwrap();
    }
    h.meta
        .apply_records_journaled(&[LogRecord::DelegateNodeEnded {
            node: 4,
            gen,
            through: 1,
        }])
        .unwrap();
    if gone {
        h.meta.unlink(dir, "file").unwrap();
    }
    let out = h.step(request(7, 1, chmod(file, 0o600), true));
    assert_eq!(reply_to_3(&out, 7), None, "{out:?}");
    assert_eq!(h.core.stats.settles_refused, 1, "{out:?}");
    // The log takes what it can.
    let groups = h.meta.take_journal_grouped(usize::MAX).unwrap();
    let rows = groups.into_iter().flat_map(|(_, rows)| rows);
    let seqs: Vec<u64> = rows.map(|(seq, _)| seq).collect();
    h.meta.ack_journal_rows_at(&seqs, 1).unwrap();
    assert!(h.meta.held_summary().ends.contains_key(&gen));
    let through = h.meta.journal_held_back().unwrap().first().unwrap() - 1;
    h.core.note_shipped(&seqs, through);
    let mut answers = Vec::new();
    h.core.complete_ready(h.clk(), &h.meta, &mut answers);
    assert_eq!(reply_to_3(&answers, 7), None, "answered ahead of the end");
    let timer = timers(&out, TimerKind::HeldReply)[0];
    held_reply_after(&mut h, timer, 7)
}

/// An end that never comes: a program whose op was refused about a file that the
/// root does not have any more hears the same, at the same time, as for a file that
/// is still in the directory: `EIO`, at the settle's deadline or its cap.
#[test]
fn a_refusal_behind_an_end_that_never_comes_ends_at_the_cap() {
    for lost in [false, true] {
        let held = refused_behind_an_end(false, lost);
        assert_eq!(refused_behind_an_end(true, lost), held, "lost: {lost}");
        let mut s = settling(Policy::Client, Some(1));
        // (A chunk that is nowhere moves no deadline: ADR-58.)
        let end = if lost {
            deadline_at(&s.r, s.rid)
        } else {
            cap(&s.r, s.rid)
        };
        let start = std::mem::take(&mut s.start);
        let told = answer_until_told(&mut s, start, 120_000, &held).expect("never told");
        assert_eq!(told, end, "lost: {lost}");
    }
}

// ---- ADR-82, the requester ----

/// A6: a settle hearing a commit-wait `Held` stays in `Backoff` on that node
/// (no attempt spent, the holder named as before) and moves its second
/// deadline to `now + w`; a long one stops at the cap. A non-settle op
/// ignores the outwait. Fails on the parent: the deadline does not move.
#[test]
fn avail2_a6_a_settle_holds_its_deadline_on_a_commit_wait() {
    let mut s = settling(Policy::Client, Some(1));
    let rid = s.rid;
    let asks = settle_asks(&s.start);
    let [(1, req)] = asks.as_slice() else {
        panic!("expected one ask of node 1: {:?}", s.start);
    };
    s.r.advance(100);
    let w = window(&s.r);
    let retry = retry_of(&s.r);
    answer(&mut s.r, 1, *req, commit_held(retry));
    let now = s.r.clk().wait.0;
    assert_eq!(deadline_at(&s.r, rid), now + w);
    assert_eq!(phase(&s.r, rid), Phase::Backoff);
    assert_eq!(s.r.core.clients[&rid].attempts, 0);
    assert_eq!(s.r.core.clients[&rid].held_by, Some((1, 0)));
    assert!(s.r.core.clients[&rid].outwaited);
    // A non-settle op (its first phase): the outwait is not its.
    let (_holder, mut r) = pair();
    let rid2 = r.rid(1);
    let op = r.create("y");
    let out = r.step(Event::Submit {
        policy: Policy::Client,
        rid: rid2,
        op,
        tag: Default::default(),
    });
    let before = deadline_at(&r, rid2);
    let fwd = sends(&out)
        .into_iter()
        .find_map(|(to, m)| match m {
            PeerMsg::MutateRequest { req, .. } if to == 1 => Some(*req),
            _ => None,
        })
        .expect("a forward");
    r.advance(100);
    answer(&mut r, 1, fwd, commit_held(retry));
    assert_eq!(deadline_at(&r, rid2), before);
    assert!(!r.core.clients[&rid2].outwaited);
}

/// The next settle probe of the tick (at most 3 s on).
fn next_probe(s: &mut Settling) -> (NodeId, OpId) {
    for _ in 0..300 {
        s.r.advance(10);
        let out = fire_due(&mut s.r);
        if let Some(p) = settle_asks(&out).first().copied() {
            return p;
        }
    }
    panic!("no tick probe");
}

/// A7 (review S6): an ADR-78 tick probe that hears a sequencer's own `Held`
/// with an outwait (a commit wait) moves the deadline (capped) and only owes
/// the claim; the phase stays and the hint is pinned as before. Fails on the
/// parent: the deadline does not move.
#[test]
fn avail2_a7_a_tick_probe_hears_a_commit_wait() {
    let mut s = settling(Policy::Client, Some(1));
    let rid = s.rid;
    onto_the_lease_path(&mut s);
    let (w, cap) = (window(&s.r), cap(&s.r, rid));
    let retry = retry_of(&s.r);
    let (to, req) = next_probe(&mut s);
    answer(&mut s.r, to, req, commit_held(retry));
    let now = s.r.clk().wait.0;
    assert!(now + w < cap);
    assert_eq!(deadline_at(&s.r, rid), now + w);
    assert_eq!(phase(&s.r, rid), Phase::WaitingLease);
    assert_eq!(s.r.core.clients[&rid].ask_hint, Some(to));
    assert!(s.r.core.clients[&rid].claim_owed);
    assert!(!s.r.core.clients[&rid].deadline_extended);
    // Capped.
    let (to, req) = next_probe(&mut s);
    let long = MutateOutcome::Held {
        retry_ms: retry,
        outwait_ms: Some(1_000_000),
        lost_chunk: false,
        releasing: false,
        yours: false,
        kind: HoldKind::Plain,
    };
    answer(&mut s.r, to, req, long);
    assert_eq!(deadline_at(&s.r, rid), cap);
}

// ---- ADR-83, the root ----

/// B1 (`sticky-s4-idle+unsettled` seed 917 at lr): a root releasing its
/// lease answers a peer's settle with the releasing `Held` (outwait 0),
/// counted, and journals nothing; a non-settle forward is still `Busy`
/// (B2). Fails on the parent: `Busy`.
#[test]
fn avail2_b1_a_releasing_root_holds_a_settle() {
    let mut h = open_root();
    h.core.lease.releasing = true;
    let journaled = h.core.stats.refusals_journaled;
    let op = h.create("s");
    let out = h.step_archived(request(7, 1, op.clone(), true));
    assert_eq!(
        reply_to_3(&out, 7),
        Some(MutateOutcome::releasing_held(retry_of(&h))),
        "{out:?}"
    );
    assert_eq!(h.core.stats.settles_held_releasing, 1);
    assert_eq!(h.core.stats.gate_settles_busy, 0);
    assert_eq!(h.core.stats.refusals_journaled, journaled);
    // B2: the op itself (not a settle) is `Busy`.
    let out = h.step_archived(request(8, 1, op, false));
    assert_eq!(reply_to_3(&out, 8), Some(MutateOutcome::Busy), "{out:?}");
    assert_eq!(h.core.stats.settles_held_releasing, 1);
}

/// B4 (guards, review S5): a releasing root whose term ran out, whose lease
/// is lost, or a settle with no request to answer, is `Busy` (or nothing)
/// as before. Each guard fails if dropped.
#[test]
fn avail2_b4_the_releasing_hold_has_its_guards() {
    let cases: [(&str, Prep); 2] = [
        ("expired", |h| h.advance(11_000)),
        ("lost", |h| h.core.lease.lost = true),
    ];
    for (name, prep) in cases {
        let mut h = open_root();
        h.core.lease.releasing = true;
        prep(&mut h);
        let op = h.create("s");
        let out = h.step_archived(request(7, 1, op, true));
        assert_eq!(
            reply_to_3(&out, 7),
            Some(MutateOutcome::Busy),
            "{name}: {out:?}"
        );
        assert_eq!(h.core.stats.settles_held_releasing, 0, "{name}");
    }
    let mut h = open_root();
    h.core.lease.releasing = true;
    let op = h.create("s");
    h.step_archived(request(0, 1, op, true));
    assert_eq!(h.core.stats.settles_held_releasing, 0, "req 0");
}

// ---- ADR-83, the requester ----

/// B1b/B1c (review M3): a settle hearing a releasing root's `Held` moves its
/// deadline one window (capped) and is otherwise the `Busy` it replaces: an
/// attempt spent each time, then the lease path; no holder named, no
/// `held_by`, no lost-chunk label, no durability grace after a final ask.
/// Fails if the kind takes the generic `Held` arm (no attempt, `held_by`
/// set, the deadline grace spent).
#[test]
fn avail2_b1b_a_releasing_held_is_a_busy_with_a_deadline() {
    let mut s = settling(Policy::Client, Some(1));
    let rid = s.rid;
    let retry = retry_of(&s.r);
    let w = window(&s.r);
    {
        let c = s.r.core.clients.get_mut(&rid).expect("op");
        c.final_ask = true;
        c.lost_chunk_held = true;
    }
    let mut out = std::mem::take(&mut s.start);
    // (Its answer names no holder: checked with none cached on the first
    // answer; the retries need the cached node 1 to go back to.)
    let mut first = true;
    let retries = s.r.core.cfg.forward_retries;
    for i in 0..=retries {
        let asks = settle_asks(&out);
        let [(1, req)] = asks.as_slice() else {
            panic!("expected one ask of node 1 ({i}): {out:?}");
        };
        s.r.advance(10);
        if first {
            s.r.core.lease.cached_holder = None;
        }
        answer(&mut s.r, 1, *req, MutateOutcome::releasing_held(retry));
        if first {
            assert_eq!(s.r.core.lease.cached_holder, None, "named the holder");
            s.r.core.lease.cached_holder = Some(1);
            first = false;
        }
        let now = s.r.clk().wait.0;
        let c = &s.r.core.clients[&rid];
        assert_eq!(deadline_at(&s.r, rid), (now + w).min(cap(&s.r, rid)), "{i}");
        assert_eq!(c.held_by, None, "{i}");
        assert!(!c.durable_grace, "{i}: the durability grace was spent");
        assert!(!c.lost_chunk_held, "{i}: the label stays");
        if i < retries {
            assert_eq!(c.attempts, i + 1, "{i}");
            assert_eq!(phase(&s.r, rid), Phase::Backoff, "{i}");
            out = Vec::new();
            for _ in 0..1_000 {
                s.r.advance(10);
                out = fire_due(&mut s.r);
                if !settle_asks(&out).is_empty() {
                    break;
                }
            }
        } else {
            assert!(
                matches!(
                    phase(&s.r, rid),
                    Phase::WaitingLease | Phase::AcquireRetry | Phase::LearnHolder
                ),
                "{:?}",
                phase(&s.r, rid)
            );
        }
    }
    assert_eq!(s.r.core.stats.client_unsettled_eio, 0);
}

/// B1c (review M3): ADR-77's `note_undecided` hears a releasing `Held` from
/// the touched generation's holder exactly as a `Busy` (it says nothing of
/// the root), unlike a plain `Held` (its parked answer).
#[test]
fn avail2_b1c_note_undecided_hears_a_releasing_held_as_busy() {
    let run = |outcome: MutateOutcome| -> bool {
        let mut s = settling(Policy::Client, Some(1));
        let rid = s.rid;
        s.r.core.cfg.ack_s3 = true;
        let dir = s.r.meta.allocate_ino(ROOT_INO).unwrap();
        let seq = s.r.meta.applied_seq().unwrap_or(0) + 1;
        Replica::apply_segment(
            &s.r.meta,
            seq,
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
                LogRecord::delegate_one(1, 7, dir, constellation_meta::SubtreeKind::Sticky),
            ],
        )
        .unwrap();
        assert!(Replica::delegation_table(&s.r.meta)
            .iter()
            .any(|e| e.gen == 7 && e.node == 1));
        s.r.core.clients.get_mut(&rid).expect("op").touched_gen = 7;
        let asks = settle_asks(&s.start);
        let [(1, req)] = asks.as_slice() else {
            panic!("expected one ask of node 1: {:?}", s.start);
        };
        answer(&mut s.r, 1, *req, outcome);
        s.r.core
            .clients
            .get(&rid)
            .is_some_and(|c| c.undecided_at.is_some())
    };
    assert!(!run(MutateOutcome::Busy), "control: Busy");
    assert!(run(MutateOutcome::held(100)), "control: a plain Held");
    assert!(!run(MutateOutcome::releasing_held(100)), "a releasing Held");
}

/// Review S5: where ADR-77's hold applies the releasing `Held` spends no
/// attempt either (`retry_or_lease`'s held arm), as `Busy` does.
#[test]
fn avail2_b5_adr77s_hold_spends_no_attempt_on_a_releasing_held() {
    let mut s = settling(Policy::Client, Some(1));
    let rid = s.rid;
    s.r.core.cfg.ack_s3 = true;
    let wait = s.r.clk().wait;
    {
        let c = s.r.core.clients.get_mut(&rid).expect("op");
        c.ns_open_sends = 1;
        c.undecided_at = Some(wait);
    }
    assert!(
        s.r.core.hold_applies(rid, &s.r.meta),
        "the case needs the hold"
    );
    let asks = settle_asks(&s.start);
    let [(1, req)] = asks.as_slice() else {
        panic!("expected one ask of node 1: {:?}", s.start);
    };
    let retry = retry_of(&s.r);
    answer(&mut s.r, 1, *req, MutateOutcome::releasing_held(retry));
    assert_eq!(s.r.core.clients[&rid].attempts, 0);
    assert_eq!(phase(&s.r, rid), Phase::Backoff);
}

// ---- ADR-83, the claim rule (review M1) ----

/// Node 1's lease body, first seen now, with `ttl_ms` of TTL.
fn see_lease(s: &mut Settling, ttl_ms: u64, epoch: u64, released: bool) {
    let body = Lease {
        ttl_ms,
        released,
        ..lease_of(1, epoch, s.r.now.0 + i64::try_from(ttl_ms).expect("ms"))
    };
    let now = s.r.clk();
    s.r.core.lease.observe(now, Some(&(body, tag())));
}

/// A settle in `Forwarded` hears a gate's `Held` (outwait 0) 100 ms after its
/// start; returns the moved deadline.
fn held_in_forwarded(s: &mut Settling) -> i64 {
    let asks = settle_asks(&s.start);
    let [(1, req)] = asks.as_slice() else {
        panic!("expected one ask of node 1: {:?}", s.start);
    };
    s.r.advance(100);
    let retry = retry_of(&s.r);
    answer(&mut s.r, 1, *req, MutateOutcome::gate_held(retry, 0));
    deadline_at(&s.r, s.rid)
}

fn fire_deadline(s: &mut Settling) -> Vec<Action> {
    let at = deadline_at(&s.r, s.rid);
    s.r.advance(ms(at - s.r.clk().wait.0));
    let id = s.r.core.clients[&s.rid].deadline;
    s.r.step(Event::Timer { id })
}

fn claim_of(s: &Settling) -> i64 {
    let due = s.r.core.lease.claim_due(&s.r.core.cfg).expect("claimable");
    due.plus(s.r.core.cfg.acquire_retry_max_ms).0
}

/// C1: an outwait heard in `Forwarded` moves the deadline to `now + w`
/// with no claim seen, or at once to a later claim seen now (capped), and
/// in both cases owes the claim without spending it. Fails on ADR-79's rule
/// (nothing owed outside the lease wait) and on spending it at the move.
#[test]
fn avail2_c1_an_outwait_owes_the_claim_in_any_phase() {
    let mut s = settling(Policy::Client, Some(1));
    let rid = s.rid;
    let w = window(&s.r);
    let moved = held_in_forwarded(&mut s);
    assert_eq!(moved, s.r.clk().wait.0 + w);
    assert!(s.r.core.clients[&rid].claim_owed);
    let mut s = settling(Policy::Client, Some(1));
    let rid = s.rid;
    see_lease(&mut s, ms(2 * w), 1, false);
    let claim = claim_of(&s).min(cap(&s.r, rid));
    let moved = held_in_forwarded(&mut s);
    assert!(claim > s.r.clk().wait.0 + w, "the case needs a later claim");
    assert_eq!(moved, claim, "the move goes to the claim at once");
    let c = &s.r.core.clients[&rid];
    assert!(!c.deadline_extended);
    assert!(c.claim_owed);
    assert!(c.outwaited);
    assert_eq!(s.r.core.stats.client_deadlines_extended, 0);
}

/// C2: the moved deadline fired in `Backoff` with the claim ahead takes it
/// (capped), spends the one-shot and counts once. Fails on the parent's
/// rule (nothing owed outside the lease wait: the settle ends).
#[test]
fn avail2_c2_the_owed_claim_is_taken_at_the_firing() {
    let mut s = settling(Policy::Client, Some(1));
    let rid = s.rid;
    let w = window(&s.r);
    held_in_forwarded(&mut s);
    see_lease(&mut s, ms(2 * w), 1, false);
    assert_eq!(phase(&s.r, rid), Phase::Backoff);
    let claim = claim_of(&s).min(cap(&s.r, rid));
    let out = fire_deadline(&mut s);
    assert!(!told_in_doubt(&out, rid), "{out:?}");
    assert_eq!(deadline_at(&s.r, rid), claim);
    let c = &s.r.core.clients[&rid];
    assert!(c.deadline_extended);
    assert!(!c.claim_owed);
    assert_eq!(c.settle_until.0, claim);
    assert_eq!(s.r.core.stats.gate_outwait_claims_kept, 1);
    assert_eq!(s.r.core.stats.client_deadlines_extended, 1);
}

/// Observe node 1's lease (a new body, epoch `epoch`) so that this node's
/// claim falls due at `due` on the wait clock (`claim_due` is when the body
/// was first seen plus its TTL; no grace for a `Local` body).
fn claim_due_at(s: &mut Settling, due: i64, epoch: u64) {
    let ttl = ms(due - s.r.clk().wait.0);
    assert!(ttl > 0, "the case needs a claim ahead of now");
    see_lease(s, ttl, epoch, false);
    assert_eq!(
        s.r.core.lease.claim_due(&s.r.core.cfg).map(|d| d.0),
        Some(due),
        "claim_due is not first-seen + TTL"
    );
}

/// C3: the owed claim is judged by `claim + retry`, not the claim itself: a
/// claim just past at the firing, its retry still ahead, is taken. C3b: both
/// past: forfeited, the settle goes on as without it. Fails if the owed test
/// is `due > now`.
#[test]
fn avail2_c3_an_owed_claim_counts_its_retry() {
    let retry = i64::try_from(
        settling(Policy::Client, Some(1))
            .r
            .core
            .cfg
            .acquire_retry_max_ms,
    )
    .expect("ms");
    assert!(retry > 20, "the case needs a retry interval");
    for (name, before, taken) in [("retry ahead", 10, true), ("both past", retry + 10, false)] {
        let mut s = settling(Policy::Client, Some(1));
        let rid = s.rid;
        let moved = held_in_forwarded(&mut s);
        claim_due_at(&mut s, moved - before, 1);
        let out = fire_deadline(&mut s);
        let c = s.r.core.clients.get(&rid);
        assert_eq!(
            c.is_some_and(|c| c.deadline_extended),
            taken,
            "{name}: {out:?}"
        );
        assert!(
            !c.is_some_and(|c| c.claim_owed),
            "{name}: owed after the firing"
        );
        if taken {
            assert_eq!(
                deadline_at(&s.r, rid),
                (moved - before + retry).min(cap(&s.r, rid)),
                "{name}"
            );
        }
    }
}

/// C4 (review M1, synthetic): a lease renewed between the outwait and the
/// firing: the firing's claim is used, later than the one the move went to.
/// Fails if the move spends the one-shot.
#[test]
fn avail2_c4_the_claim_is_judged_at_the_firing() {
    let mut s = settling(Policy::Client, Some(1));
    let rid = s.rid;
    let w = window(&s.r);
    let start = s.r.clk().wait.0;
    claim_due_at(&mut s, start + w + 500, 1);
    let early = claim_of(&s);
    let moved = held_in_forwarded(&mut s);
    assert_eq!(
        moved,
        early.min(cap(&s.r, rid)),
        "moved at once to the claim seen"
    );
    s.r.advance(ms(moved - s.r.clk().wait.0 - 1));
    claim_due_at(&mut s, moved - 1 + w, 2);
    let late = claim_of(&s);
    let cap = cap(&s.r, rid);
    assert!(
        late.min(cap) > early.min(cap),
        "the case needs a later claim"
    );
    let out = fire_deadline(&mut s);
    assert!(!told_in_doubt(&out, rid), "{out:?}");
    assert_eq!(deadline_at(&s.r, rid), late.min(cap));
    assert!(s.r.core.clients[&rid].deadline_extended);
}

/// C5: no claim at the firing (the lease seen released): the owed claim is
/// forfeited and the settle goes on as it would have.
#[test]
fn avail2_c5_no_claim_at_the_firing_forfeits_it() {
    let mut s = settling(Policy::Client, Some(1));
    let rid = s.rid;
    let w = window(&s.r);
    held_in_forwarded(&mut s);
    see_lease(&mut s, ms(2 * w), 1, true);
    assert_eq!(s.r.core.lease.claim_due(&s.r.core.cfg), None);
    let out = fire_deadline(&mut s);
    let c = s.r.core.clients.get(&rid);
    assert!(!c.is_some_and(|c| c.deadline_extended), "{out:?}");
    assert!(!c.is_some_and(|c| c.claim_owed));
    assert_eq!(s.r.core.stats.gate_outwait_claims_kept, 0);
}

/// C6 (review M1 (e)): an owed claim forfeited at the cap (the final ask
/// keeps the settle one forward timeout) is not taken uncapped at the next
/// firing while the op still waits on the lease: the settle ends by the cap
/// plus one forward timeout. Fails if the cap is the owed claim's only
/// (`claim_owed.then_some`), not every claim's after an outwait.
#[test]
fn avail2_c6_no_claim_past_the_cap_after_an_outwait() {
    let mut s = settling(Policy::Client, Some(1));
    let rid = s.rid;
    onto_the_lease_path(&mut s);
    let (w, cap) = (window(&s.r), cap(&s.r, rid));
    let f = i64::try_from(s.r.core.cfg.forward_timeout_ms).expect("ms");
    let retry = retry_of(&s.r);
    let (to, req) = next_probe(&mut s);
    answer(
        &mut s.r,
        to,
        req,
        MutateOutcome::gate_held(retry, 1_000_000),
    );
    assert_eq!(deadline_at(&s.r, rid), cap);
    assert!(s.r.core.clients[&rid].claim_owed);
    let far = ms(cap - s.r.clk().wait.0 + 10 * w);
    see_lease(&mut s, far, 1, false);
    let mut told = None;
    for _ in 0..4 {
        if !s.r.core.clients.contains_key(&rid) {
            break;
        }
        assert!(matches!(
            phase(&s.r, rid),
            Phase::WaitingLease | Phase::AcquireRetry
        ));
        let out = fire_deadline(&mut s);
        if told_in_doubt(&out, rid) {
            told = Some(s.r.clk().wait.0);
            break;
        }
        assert!(
            !s.r.core
                .clients
                .get(&rid)
                .is_some_and(|c| c.deadline_extended),
            "a claim was taken past the cap"
        );
    }
    let told = told.expect("never told");
    assert!(told <= cap + f, "told at {told}, the cap {cap}, f {f}");
    assert_eq!(s.r.core.stats.gate_outwait_claims_kept, 0);
}

/// C7 (control): a settle that met no outwait keeps plan 43 C7b exactly:
/// waiting on the lease with the claim ahead at its deadline, the deadline
/// moves to the claim and one retry, uncapped.
#[test]
fn avail2_c7_no_outwait_keeps_c7b_uncapped() {
    let mut s = settling(Policy::Client, Some(1));
    let rid = s.rid;
    onto_the_lease_path(&mut s);
    let (w, cap) = (window(&s.r), cap(&s.r, rid));
    let far = ms(cap - s.r.clk().wait.0 + 10 * w);
    see_lease(&mut s, far, 1, false);
    let claim = claim_of(&s);
    assert!(claim > cap);
    // (No probe answered: no outwait.)
    let id = s.r.core.clients[&rid].deadline;
    let at = deadline_at(&s.r, rid);
    s.r.advance(ms(at - s.r.clk().wait.0));
    s.r.step(Event::Timer { id });
    assert!(!s.r.core.clients[&rid].outwaited);
    assert_eq!(deadline_at(&s.r, rid), claim);
    assert!(s.r.core.clients[&rid].deadline_extended);
    assert_eq!(s.r.core.stats.gate_outwait_claims_kept, 0);
}

/// D1 (`sticky-s4-idle+unsettled` seed 1606 at lr): an outwait never moves a
/// settle's armed deadline earlier. A settle sent down the lease path from the
/// inbox is armed with the ordinary deadline (`lease_path`'s `from_inbox`),
/// later than its recorded `settle_until`; a releasing root's `Held` then
/// moved it to `now + w`, and the settle ended there in doubt. Fails if the
/// move compares with `settle_until` alone.
#[test]
fn avail2_d1_an_outwait_never_shortens_the_armed_deadline() {
    let mut s = settling(Policy::Client, Some(1));
    let rid = s.rid;
    let w = window(&s.r);
    let retry = retry_of(&s.r);
    let asks = settle_asks(&s.start);
    let [(1, req)] = asks.as_slice() else {
        panic!("expected one ask of node 1: {:?}", s.start);
    };
    // Re-armed later than `settle_until`, as the inbox's lease path does.
    let later = WaitMs(s.r.core.clients[&rid].settle_until.0 + 4 * w);
    let old = s.r.core.clients[&rid].deadline;
    let mut out = Vec::new();
    s.r.core.cancel_timer(old, &mut out);
    let id =
        s.r.core
            .set_timer_wait(later, Timer::ClientDeadline(rid), &mut out);
    s.r.core.clients.get_mut(&rid).expect("op").deadline = id;
    s.r.advance(100);
    assert!(
        s.r.clk().wait.0 + w < later.0,
        "the case needs a later armed deadline"
    );
    answer(&mut s.r, 1, *req, MutateOutcome::releasing_held(retry));
    assert_eq!(
        deadline_at(&s.r, rid),
        later.0,
        "the outwait shortened the deadline"
    );
    assert!(!told_in_doubt(&fire_due(&mut s.r), rid));
}

/// A5 (guard, review N5): a parked answer under a delegation's generation
/// (`gen != 0`, a delegate's own answer waiting for its stream) gets no
/// outwait: it says nothing of the root's commit. Its generation-0 twin (the
/// control) does. Fails if the generation guard is dropped.
#[test]
fn avail2_a5_a_delegates_parked_answer_gets_no_outwait() {
    for (gen, want) in [(7u64, None), (0, Some(0))] {
        let mut h = open_root();
        let rid = super::await_retry::rid_of(3, 1);
        let mut out = Vec::new();
        h.core.park_reply(
            h.clk(),
            Default::default(),
            Some(u64::MAX / 2),
            3,
            OpId(9),
            rid,
            MutateOutcome::Abandoned,
            None,
            Default::default(),
            gen,
            constellation_meta::RowCommit::LONE,
            &mut out,
        );
        let t = timers(&out, TimerKind::HeldReply)[0];
        h.advance(h.core.cfg.recall_hold_ms);
        let out = h.step(Event::Timer { id: t });
        let got = reply_to(&out, 9).unwrap_or_else(|| panic!("gen {gen}: no reply: {out:?}"));
        let MutateOutcome::Held { outwait_ms, .. } = got else {
            panic!("gen {gen}: not a Held: {got:?}");
        };
        assert_eq!(outwait_ms, want, "gen {gen}");
    }
}

/// B6 (review M3): an ADR-78 tick probe hears a releasing `Held` as a gate's:
/// the deadline moves, the phase stays, and no hint pins the releasing node
/// (its release may land; the rotation moves on). Fails if the probe arm
/// treats it as a sequencer's own `Held` (the hint is pinned).
#[test]
fn avail2_b6_a_tick_probe_hears_a_releasing_held_as_busy() {
    let mut s = settling(Policy::Client, Some(1));
    let rid = s.rid;
    onto_the_lease_path(&mut s);
    let w = window(&s.r);
    let retry = retry_of(&s.r);
    let (to, req) = next_probe(&mut s);
    answer(&mut s.r, to, req, MutateOutcome::releasing_held(retry));
    assert_eq!(deadline_at(&s.r, rid), s.r.clk().wait.0 + w);
    assert_eq!(phase(&s.r, rid), Phase::WaitingLease);
    assert_eq!(
        s.r.core.clients[&rid].ask_hint, None,
        "pinned the releasing node"
    );
}

/// B3' (Opus review S1, ADR-85): a settle that reaches a root whose release
/// is in doubt (`release_unresolved`) gets that wait's plain `Held`, now with
/// an outwait of 0, not the releasing kind: the release-in-doubt arm comes
/// before the releasing hold. Fails if the releasing arm is moved before
/// it (the releasing kind), and on the parent (no outwait).
#[test]
fn avail2_b3_a_release_in_doubt_holds_a_settle_before_the_releasing_hold() {
    let mut h = open_root();
    let _ = super::unresolved_release(&mut h);
    assert!(h.core.lease.releasing, "the case needs a release under way");
    assert!(
        h.core.lease.held.is_some() && h.core.lease.holds_unexpired(h.clk(), &h.core.cfg),
        "the releasing hold's guards would pass"
    );
    let op = h.create("s");
    let out = h.step(request(7, 1, op, true));
    let got = reply_to_3(&out, 7).unwrap_or_else(|| panic!("no answer: {out:?}"));
    assert_eq!(got, MutateOutcome::held_outwait(retry_of(&h), 0), "{got:?}");
    assert_eq!(h.core.stats.release_unresolved_held, 1);
    assert_eq!(h.core.stats.release_unresolved_settles_held, 1);
    assert_eq!(h.core.stats.settles_held_releasing, 0);
}

/// E1 (Opus review S2): a settle sent down the lease path from the inbox is
/// re-armed with the ordinary deadline clamped to its settle cap (and
/// recorded), so the never-shorten rule cannot keep it past the cap; an op
/// that is not settling keeps the ordinary deadline (the control). Fails
/// without the clamp: armed at `now + client_deadline`, past the cap.
#[test]
fn avail2_e1_the_inbox_lease_path_rearm_is_capped_for_a_settle() {
    for settle in [true, false] {
        let mut s = settling(Policy::Client, Some(1));
        let rid = s.rid;
        let now = s.r.clk();
        let ordinary = now
            .wait
            .plus(Deadlines::new(&s.r.core.config().clone()).client_deadline);
        let cap = WaitMs(now.wait.0 + 1_000);
        {
            let c = s.r.core.clients.get_mut(&rid).expect("op");
            c.phase = Phase::InboxWaiting { epoch: 1 };
            c.settle = settle;
            c.settle_cap = cap;
            c.settle_until = now.wait;
        }
        assert!(
            ordinary > cap,
            "the case needs an ordinary deadline past the cap"
        );
        let mut out = Vec::new();
        s.r.core.lease_path(now, rid, &s.r.meta, &mut out);
        let want = if settle { cap.0 } else { ordinary.0 };
        assert_eq!(deadline_at(&s.r, rid), want, "settle {settle}");
        if settle {
            assert_eq!(s.r.core.clients[&rid].settle_until, cap);
        }
    }
}

/// A1c (Fable review S2): a decided answer resting on a row the log does not
/// hold yet (a group's or a delegate's commit, generation 0) holds the settle
/// as the archive case does; and a requester whose ADR-77 hold already moved
/// its deadline further does not have it shortened by that `Held`.
#[test]
fn avail2_a1c_a_group_commit_wait_holds_and_never_shortens_adr77s_deadline() {
    use constellation_meta::{GroupOn, RowCommit};
    let mut h = open_root();
    let rid = super::await_retry::rid_of(3, 1);
    let mut out = Vec::new();
    h.core.park_reply(
        h.clk(),
        Default::default(),
        Some(u64::MAX / 2),
        3,
        OpId(9),
        rid,
        MutateOutcome::Abandoned,
        None,
        Default::default(),
        0,
        RowCommit::group(3, GroupOn::Delegate),
        &mut out,
    );
    let t = timers(&out, TimerKind::HeldReply)[0];
    h.advance(h.core.cfg.recall_hold_ms);
    let out = h.step(Event::Timer { id: t });
    let got = reply_to(&out, 9).unwrap_or_else(|| panic!("no reply: {out:?}"));
    assert!(
        matches!(
            got,
            MutateOutcome::Held {
                outwait_ms: Some(0),
                ..
            }
        ),
        "{got:?}"
    );
    // The requester: ADR-77's hold has its deadline further out.
    let mut s = settling(Policy::Client, Some(1));
    let rid = s.rid;
    let w = window(&s.r);
    s.r.core.cfg.ack_s3 = true;
    let wait = s.r.clk().wait;
    {
        let c = s.r.core.clients.get_mut(&rid).expect("op");
        c.ns_open_sends = 1;
        c.undecided_at = Some(wait);
    }
    assert!(s.r.core.hold_applies(rid, &s.r.meta));
    let later = WaitMs(s.r.core.clients[&rid].settle_until.0 + 4 * w);
    let old = s.r.core.clients[&rid].deadline;
    let mut out = Vec::new();
    s.r.core.cancel_timer(old, &mut out);
    let id =
        s.r.core
            .set_timer_wait(later, Timer::ClientDeadline(rid), &mut out);
    {
        let c = s.r.core.clients.get_mut(&rid).expect("op");
        c.deadline = id;
        c.settle_until = later;
    }
    let asks = settle_asks(&s.start);
    let [(1, req)] = asks.as_slice() else {
        panic!("expected one ask of node 1: {:?}", s.start);
    };
    let retry = retry_of(&s.r);
    answer(&mut s.r, 1, *req, commit_held(retry));
    assert_eq!(
        deadline_at(&s.r, rid),
        later.0,
        "ADR-77's deadline was shortened"
    );
}
