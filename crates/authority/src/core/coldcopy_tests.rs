//! A cold copy of a node's state directory (taken while no process ran on it)
//! against the node's own non-stealable generation: the real mount admission
//! (`crate::mount::adopt_in_registry`) and the real cores of the holder, its
//! copy and the root. A child of `tests`.

use super::ackfix::log_carries;
use super::*;
use constellation_fs_core::Ino;
use constellation_meta::SubtreeKind;
use constellation_store_s3::mount::{Backend, MountGrant};
use constellation_store_s3::StoreError;
use object_store::ObjectStore;
use std::sync::Arc;

type Bucket = Arc<dyn ObjectStore>;

fn mount(bucket: &Bucket, meta: &Meta) -> Result<MountGrant, StoreError> {
    futures::executor::block_on(crate::mount::adopt_in_registry(
        bucket.clone(),
        meta,
        3,
        Backend::Conditional,
    ))
}

/// The process that starts over `meta` at incarnation `inc`, as the driver
/// starts it: `Core::start`, with node 1 known as the lease holder.
fn start(meta: Meta, inc: u32, now: Ms) -> Harness {
    let mut h = Harness::new(3);
    let mut cfg = h.core.cfg.clone();
    cfg.delegation = true;
    cfg.p2p = true;
    cfg.incarnation = inc;
    h.core = Core::new(cfg);
    h.core.lease.cached_holder = Some(1);
    h.meta = meta;
    h.now = now;
    let mut out = Vec::new();
    h.core.start(h.clk(), &h.meta, &mut out);
    h.step(Event::Peers {
        registry_complete: true,
        links: vec![crate::event::PeerLink {
            node: 1,
            connected: true,
            last_seen: Some(w(h.now)),
            rtt_ms: Some(1),
            since: Some(w(h.now)),
        }],
        lapses: 0,
    });
    h
}

/// The log's first segment: `/d` and its grant to node 3 (generation 7).
fn log_grant(h: &mut Harness, dir: Ino, kind: SubtreeKind) {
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
            LogRecord::delegate_one(3, 7, dir, kind),
        ],
    )
    .unwrap();
    let mut out = Vec::new();
    h.core.delegation_sync(h.clk(), &h.meta, &mut out);
}

/// A local client's create of `name`: whether it was answered `Accepted` in
/// this step, the inode, and the step's actions.
fn local_create(h: &mut Harness, dir: Ino, name: &str) -> (bool, Ino, Vec<Action>) {
    let ino = h.meta.allocate_ino(dir).unwrap();
    let rid = Rid {
        node: 3,
        incarnation: h.core.cfg.incarnation,
        seq: 1,
    };
    let out = h.step(Event::Submit {
        policy: Policy::Client,
        rid,
        op: MutateOp::Create {
            parent: dir,
            name: name.into(),
            ino,
            mode: 0o644,
            uid: 0,
            gid: 0,
        },
        tag: Default::default(),
    });
    let ok = replies(&out).iter().any(|(r, a)| {
        *r == rid && matches!(a, ClientReply::Outcome(MutateOutcome::Accepted { .. }))
    });
    (ok, ino, out)
}

/// Carries the holder's stream to the root and the acknowledgements back
/// until both are quiet: the driver's syncs done, no message lost.
fn stream(h: &mut Harness, root: &mut Harness, mut out: Vec<Action>) {
    out.extend(poke(h));
    for _ in 0..20 {
        let mut next = Vec::new();
        for a in out {
            match a {
                Action::SyncDelegStream { gen, through } => {
                    h.meta.sync().unwrap();
                    next.extend(h.step(Event::DelegStreamSynced {
                        gen,
                        through,
                        ok: true,
                    }));
                }
                Action::Send { to: 1, msg } => {
                    for (to, msg) in sends(&root.step(Event::Peer { from: 3, msg })) {
                        if to == 3 {
                            next.extend(h.step(Event::Peer {
                                from: 1,
                                msg: msg.clone(),
                            }));
                        }
                    }
                }
                _ => {}
            }
        }
        if next.is_empty() {
            return;
        }
        out = next;
    }
    panic!("the stream never went quiet");
}

fn has(h: &Harness, dir: Ino, name: &str) -> bool {
    constellation_meta::MetaStore::lookup(&h.meta, dir, name)
        .unwrap()
        .is_some()
}

struct Rig {
    bucket: Bucket,
    root: Harness,
    /// The original, mounted again after the copy was taken.
    orig: Harness,
    /// Its directory as it was while it was down: everything shipped.
    copy: Meta,
    dir: Ino,
}

fn rig(kind: SubtreeKind) -> Rig {
    let bucket: Bucket = Arc::new(object_store::memory::InMemory::new());
    let mut root = Harness::new(1);
    root.core.cfg.delegation = true;
    root.core.cfg.p2p = true;
    let dir = root.meta.allocate_ino(ROOT_INO).unwrap();

    let first = Meta::open_in_memory().unwrap();
    first.set_node_prefix(3).unwrap();
    let g = mount(&bucket, &first).unwrap();
    // As the engine does for a node id claimed by its first mount: it has
    // granted no read delegation, so a restart waits for none.
    first
        .settle_deleg_grant_horizon(Now::same(root.now.0))
        .unwrap();
    let mut first = start(first, g.incarnation, root.now);
    log_grant(&mut first, dir, kind);
    log_grant(&mut root, dir, kind);
    // Row (7, 1), answered by the first process and carried by segment 2.
    let (ok, n1, _) = local_create(&mut first, dir, "n1");
    assert!(ok, "premise: the first process answers in its generation");
    log_carries(&mut first, 2, (dir, "n1", n1), 1);
    log_carries(&mut root, 2, (dir, "n1", n1), 1);
    root.hold(1, None);
    let mut out = Vec::new();
    root.core.delegation_sync(root.clk(), &root.meta, &mut out);
    assert_eq!(root.core.dl.gens[&7].cursor, 1, "premise: row 1 is logged");

    // The process stops; nothing runs on the directory while it is copied.
    let now = first.now.plus(60_000);
    let meta = first.meta;
    assert_eq!(meta.unshipped_work().unwrap(), None, "premise: all shipped");
    let copy = meta.fork_for_tests().unwrap();
    // The original starts again and goes on.
    let g = mount(&bucket, &meta).unwrap();
    root.now = now;
    root.hold(1, None);
    let orig = start(meta, g.incarnation, now);
    Rig {
        bucket,
        root,
        orig,
        copy,
        dir,
    }
}

/// The copy's mount is refused, and the original's acknowledged `a` is not
/// harmed: it still runs, its row (7, 2) reaches the root, and it is the
/// directory that mounts next.
fn the_copy_is_refused(r: Rig, out_a: Vec<Action>) {
    let Rig {
        bucket,
        mut root,
        mut orig,
        copy,
        dir,
    } = r;
    let refusal = mount(&bucket, &copy);
    assert!(
        matches!(refusal, Err(StoreError::StateDirBehind { node: 3, .. })),
        "the copy mounts and answers in generation 7, at positions the original used: {refusal:?}"
    );
    stream(&mut orig, &mut root, out_a);
    assert!(has(&root, dir, "a"), "the root has the acknowledged row");
    assert_eq!(root.core.dl.gens[&7].cursor, 2);
    let g = mount(&bucket, &orig.meta).expect("the original mounts again");
    let again = start(orig.meta, g.incarnation, orig.now.plus(1_000));
    assert!(has(&again, dir, "a"));
    assert!(
        again.core.dl.mine.contains_key(&7),
        "and goes on in its generation"
    );
}

/// The original answered `a` after the copy was taken and no other node has
/// it: the copy is refused, for either non-stealable kind.
#[test]
fn a_cold_copy_is_refused_and_the_originals_rows_live() {
    for kind in [SubtreeKind::Sticky, SubtreeKind::Designated] {
        let mut r = rig(kind);
        let (ok, _, out_a) = local_create(&mut r.orig, r.dir, "a");
        assert!(ok, "premise: `a` is acknowledged on the original's disk");
        the_copy_is_refused(r, out_a);
    }
}

/// The negative control: what the refusal prevents. The same copy, admitted
/// (it is handed the record's nonce), answers `b` at the position the original
/// used for its acknowledged `a`; the root takes `b` there and passes over
/// `a` when the original streams it, without an error. This holds for a copy
/// at the head of the log too: applying a row of its own stream does not move
/// the counter it assigns positions from, so tailing first would not help.
#[test]
fn an_admitted_cold_copy_answers_at_a_used_position_and_a_row_is_lost() {
    let mut r = rig(SubtreeKind::Sticky);
    let (ok, a, out_a) = local_create(&mut r.orig, r.dir, "a");
    assert!(ok, "premise: `a` is acknowledged");
    assert_eq!(Replica::delegate_idx(&r.orig.meta, 7), 2);
    let record = futures::executor::block_on(replicix_objcas::control::get_json::<
        constellation_store_s3::mount::MountRecord,
    >(
        r.bucket.as_ref(),
        &object_store::path::Path::from("mounts/0000000000000003.json"),
    ))
    .unwrap()
    .unwrap()
    .0;
    r.copy.note_mount_write(&record.nonce).unwrap();
    let copy = std::mem::replace(&mut r.copy, Meta::open_in_memory().unwrap());
    let g = mount(&r.bucket, &copy).expect("admitted: it owns the record");
    let mut c = start(copy, g.incarnation, r.orig.now);
    let (ok, _, out_b) = local_create(&mut c, r.dir, "b");
    assert!(ok, "the copy answers in generation 7");
    assert_eq!(Replica::delegate_idx(&c.meta, 7), 2, "at (7, 2) again");
    stream(&mut c, &mut r.root, out_b);
    stream(&mut r.orig, &mut r.root, out_a);
    assert_eq!(r.root.core.dl.gens[&7].cursor, 2);
    assert!(has(&r.root, r.dir, "b"));
    assert!(!has(&r.root, r.dir, "a"), "the acknowledged row is lost");
    assert_eq!(
        r.orig.core.dl.mine[&7].streamed_through, 2,
        "and the original was told it arrived"
    );
    let mut tailed = Harness::new(3);
    tailed.meta = rig(SubtreeKind::Sticky).copy;
    log_carries(&mut tailed, 3, (r.dir, "a", a), 2);
    assert!(has(&tailed, r.dir, "a"), "premise: it applied the log");
    assert_eq!(
        (
            Replica::log_stream_idx(&tailed.meta, 7),
            Replica::delegate_idx(&tailed.meta, 7)
        ),
        (2, 1),
        "its next position would be (7, 2) again"
    );
}
