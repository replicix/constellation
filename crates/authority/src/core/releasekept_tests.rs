//! A placed holder gave its subtree back by a row, and no root has taken the row
//! yet. Its stream stays until a root ends it: only its state sends the rows. It
//! was dropped at the next segment of the log, and the rows stayed on this disk
//! until the next start. A child of `tests`.

use super::*;
use constellation_fs_core::Ino;

fn create(h: &Harness, dir: Ino, name: &str) -> MutateOp {
    MutateOp::Create {
        parent: dir,
        name: name.into(),
        ino: h.meta.allocate_ino(dir).unwrap(),
        mode: 0o644,
        uid: 0,
        gid: 0,
    }
}

fn submit(h: &mut Harness, seq: u64, op: MutateOp) -> Vec<Action> {
    let rid = h.rid(seq);
    h.step(Event::Submit {
        policy: Policy::Client,
        rid,
        op,
        tag: Default::default(),
    })
}

/// `delegate_renewed_once` with a link to the root (node 1).
fn delegate_linked_to_the_root() -> (Harness, Ino) {
    let (mut h, dir, _, _) = delegate_renewed_once();
    h.step(Event::Peers {
        registry_complete: true,
        links: vec![crate::event::PeerLink {
            node: 1,
            connected: true,
            last_seen: None,
            rtt_ms: None,
            since: None,
        }],
        lapses: 0,
    });
    (h, dir)
}

/// Goes on from `out` until the batch with the stream's last row is sent to the
/// root (node 1): `(req, round, first, last)`.
fn last_batch(h: &mut Harness, mut out: Vec<Action>) -> Option<(OpId, u64, u64, u64)> {
    let last = h.meta.delegate_idx(7).unwrap();
    for _ in 0..100 {
        let synced = out.iter().find_map(|a| match a {
            Action::SyncDelegStream { gen: 7, through } => Some(*through),
            _ => None,
        });
        if let Some(through) = synced {
            out.extend(h.step(Event::DelegStreamSynced {
                gen: 7,
                through,
                ok: true,
            }));
        }
        if let Some(batch) = stream_batch(&out, 1).filter(|b| b.3 == last) {
            return Some(batch);
        }
        h.advance(h.core.cfg.delegation_stream_tick_ms.max(1));
        out = poke(h);
    }
    None
}

fn refuse(h: &mut Harness, (req, round, first, _): (OpId, u64, u64, u64)) -> Vec<Action> {
    let mut refusal = stream_ack(1, req, round, first - 1);
    if let Event::Peer {
        msg: PeerMsg::DelegateStreamAck { refused, .. },
        ..
    } = &mut refusal
    {
        *refused = true;
    }
    h.step(refusal)
}

/// A segment of the log that has nothing to do with the stream.
fn another_segment(h: &mut Harness, seq: u64) -> Vec<Action> {
    crate::replica::Replica::apply_segment(&h.meta, seq, 1, 0, &[], &[], &[]).unwrap();
    let mut out = Vec::new();
    h.core.delegation_sync(h.clk(), &h.meta, &mut out);
    out
}

/// Node 3 wrote two files in its subtree, the first answered, and released it at
/// the root's request. The root refused the batch with the second write's row and
/// the release, and a segment of the log came. The subtree and the batch's rows.
fn released_and_refused() -> (Harness, Ino, (u64, u64)) {
    let (mut h, dir) = delegate_linked_to_the_root();
    let op = create(&h, dir, "e");
    let out = submit(&mut h, 1, op);
    let batch = last_batch(&mut h, out).expect("premise: the first row is sent");
    let out = h.step(stream_ack(1, batch.0, batch.1, batch.3));
    assert_eq!(replies(&out).len(), 1, "premise: answered");
    let op = create(&h, dir, "f");
    let mut out = submit(&mut h, 2, op);
    out.extend(h.step(Event::Peer {
        from: 1,
        msg: PeerMsg::ReleaseRequest {
            why: ReleaseWhy::Recall,
            req: OpId(5),
            gen: 7,
            dirs: vec![dir],
        },
    }));
    let batch = last_batch(&mut h, out).expect("premise: the rows are sent");
    assert!(batch.3 > batch.2, "premise: the write and the release");
    refuse(&mut h, batch);
    another_segment(&mut h, 2);
    (h, dir, (batch.2, batch.3))
}

/// The rows go again, to the end of the stream in the log; then the state goes.
#[test]
fn a_released_placed_stream_is_sent_until_the_log_ends_it() {
    let (mut h, _, rows) = released_and_refused();
    for seq in 3..6 {
        let out = poke(&mut h);
        let again = last_batch(&mut h, out).expect("the rows are not sent again");
        assert_eq!((again.2, again.3), rows);
        refuse(&mut h, again);
        another_segment(&mut h, seq);
    }
    let ended = LogRecord::DelegateNodeEnded {
        node: 3,
        gen: 7,
        through: rows.1,
    };
    let through = [(7, rows.1)];
    crate::replica::Replica::apply_segment(&h.meta, 6, 1, 0, &[], &through, &[ended]).unwrap();
    h.core.delegation_sync(h.clk(), &h.meta, &mut Vec::new());
    assert!(!h.core.dl.mine.contains_key(&7));
}

/// A stream kept so answers nothing more, its grant run out or not: an
/// operation in the subtree goes to the root, and no row joins the stream.
#[test]
fn a_released_placed_stream_serves_nothing_more() {
    for runs_out in [false, true] {
        let (mut h, dir, rows) = released_and_refused();
        if runs_out {
            let ttl = h.core.cfg.delegation_ttl_ms + h.core.cfg.expiry_margin_ms;
            h.advance(2 * ttl);
            for id in timers_due(&h) {
                h.step(Event::Timer { id });
            }
            another_segment(&mut h, 3);
        }
        let op = create(&h, dir, "g");
        let out = submit(&mut h, 3, op);
        assert!(replies(&out).is_empty(), "runs out {runs_out}: {out:?}");
        let rid = h.rid(3);
        let to_root = |(to, m): &(NodeId, &PeerMsg)| {
            *to == 1 && matches!(m, PeerMsg::MutateRequest { rid: r, .. } if *r == rid)
        };
        assert!(
            sends(&out).iter().any(to_root),
            "runs out {runs_out}: {out:?}"
        );
        assert_eq!(h.meta.delegate_idx(7).unwrap(), rows.1);
        let batch = last_batch(&mut h, out).expect("the rows are not sent again");
        assert_eq!((batch.2, batch.3), rows, "runs out {runs_out}");
    }
}

/// The timers of `h` that are due.
fn timers_due(h: &Harness) -> Vec<TimerId> {
    let due = |at: &TimerAt| match at {
        TimerAt::Wait(w) => *w <= h.clk().wait,
        TimerAt::Honour(w) => *w <= h.clk().honour,
    };
    let timers = h.core.timers.iter();
    timers
        .filter(|(_, (_, at))| due(at))
        .map(|(id, _)| *id)
        .collect()
}

/// The records of `rid`'s outcome in the journal of `h`.
fn outcomes(h: &Harness, rid: Rid) -> usize {
    let txs = crate::replica::Replica::journal_txs_from(&h.meta, 0, usize::MAX);
    txs.iter()
        .flat_map(|tx| &tx.records)
        .filter(|r| matches!(r, LogRecord::Completed { rid: x } if *x == rid))
        .count()
}

/// An operation waited in the stream when it was released. It goes to the root
/// under its own rid, and the stream has no row of it: nothing waits in a stream
/// that is kept for its rows. The root runs a rid once, whether its copy from the
/// inbox or the forward comes first.
#[test]
fn an_operation_that_waited_in_a_released_stream_runs_once() {
    let (mut h, dir) = delegate_linked_to_the_root();
    let op = create(&h, dir, "f");
    let out = submit(&mut h, 1, op);
    let batch = last_batch(&mut h, out).expect("premise: the row is sent");
    h.step(Event::Control {
        op: OpId(50),
        req: Control::StickyRelease {
            dirs: Vec::new(),
            wait: true,
            why: crate::event::StickyReleaseWhy::Unmount,
        },
    });
    let op = create(&h, dir, "g");
    submit(&mut h, 2, op.clone());
    let rid = h.rid(2);
    assert_eq!(h.core.dl.mine[&7].parked.len(), 1, "premise: it waits");
    let out = h.step(stream_ack(1, batch.0, batch.1, batch.3));
    let forward = sends(&out)
        .into_iter()
        .find_map(|(to, m)| {
            (to == 1 && matches!(m, PeerMsg::MutateRequest { rid: r, .. } if *r == rid))
                .then(|| m.clone())
        })
        .unwrap_or_else(|| panic!("not sent to the root: {out:?}"));
    assert!(h.core.dl.mine[&7].parked.is_empty());
    another_segment(&mut h, 2);
    assert!(h.core.dl.mine[&7].parked.is_empty());
    let own = crate::replica::Replica::delegate_txs_from(&h.meta, 7, 1, usize::MAX);
    assert!(own.iter().all(|tx| tx.rid != Some(rid)), "{own:?}");

    let rows = h.meta.delegate_idx(7).unwrap();
    for inbox_first in [true, false] {
        let mut root = Harness::new(1);
        let made = LogRecord::Mkdir {
            parent: ROOT_INO,
            name: "d".into(),
            ino: dir,
            mode: 0o755,
            uid: 0,
            gid: 0,
            time_ns: 1,
        };
        crate::replica::Replica::apply_segment(&root.meta, 1, 1, 0, &[], &[], &[made]).unwrap();
        root.hold(1, None);
        // The root has the stream's rows (the forward waits for them).
        crate::replica::Replica::note_stream(&root.meta, 7, rows);
        let forwarded = Event::Peer {
            from: 3,
            msg: forward.clone(),
        };
        if inbox_first {
            drain_inbox_of_3(&mut root, &op);
            assert_eq!(outcomes(&root, rid), 1, "premise: the inbox ran it");
            root.step(forwarded);
        } else {
            let out = root.step(forwarded);
            assert_eq!(
                outcomes(&root, rid),
                1,
                "premise: the forward ran it: {out:?}"
            );
            drain_inbox_of_3(&mut root, &op);
        }
        assert_eq!(outcomes(&root, rid), 1, "inbox first {inbox_first}: twice");
        assert!(root.meta.child_ino(dir, "g").unwrap().is_some());
    }
}

/// The root reads node 3's inbox, which has `op` as its second operation.
fn drain_inbox_of_3(root: &mut Harness, op: &MutateOp) {
    root.core.note_demand(root.clk(), 3, true);
    root.step(Event::Peers {
        registry_complete: true,
        links: vec![crate::event::PeerLink {
            node: 3,
            connected: false,
            last_seen: None,
            rtt_ms: None,
            since: None,
        }],
        lapses: 0,
    });
    let mut out = Vec::new();
    root.core
        .inbox_holder_tick(root.clk(), &root.meta, &mut out);
    let poll = s3_ops(&out)
        .into_iter()
        .find_map(|(id, r)| matches!(r, S3Op::InboxRun { node: 3, .. }).then_some(id))
        .unwrap_or_else(|| panic!("no look into the inbox: {out:?}"));
    root.step(Event::S3 {
        op: poll,
        result: S3Result::InboxRun(Ok(vec![inbox_batch(3, 0, 2, op)])),
    });
}
