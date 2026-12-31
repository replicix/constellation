//! Plan 30 §M3a: the speculation log (`store::spec`).
//!
//! The unit tests pin down one rule each (retirement by rid, stranding,
//! rollback + redo with overlapping keys, hints, the takeover gate). The
//! property test drives a replica through random interleavings of
//! shadows, hints, foreign segments, retirements, strandings and
//! takeovers — and, plan 30 §M3b, of tenures as holder: local
//! transactions, own ships, a late segment inserted before local work,
//! and deposition — and checks that its namespace always equals a
//! reference rebuilt from scratch (the durable log plus the speculation
//! that survived, in the order this replica applied them), and that its
//! publish view is always the log prefix when only local speculation is
//! outstanding.

use constellation_fs_core::types::ROOT_INO;
use constellation_meta::{
    execute_mutate, HintInstall, JournalPos, LogRecord, Meta, MetaStore, MutateOp, Position,
    PublishBasis, Rid, RowCommit, ShadowInstall, TouchSet,
};
use constellation_types::clock::Now;
use constellation_types::Code;

const HOLDER: u64 = 7;

/// How far above `now_ns()` a test's record stamps sit, so that they are
/// above the root inode's creation time on *every* replica a test opens,
/// whenever it happens to open it. Parent times merge by `max` (plan 30
/// §M12) and the root's creation stamp is part of the `ns` bytes two
/// replicas get compared on, so a margin has to beat the wall-clock gap
/// between the first and the last `Meta::open_in_memory()` in the test —
/// on a loaded host too. At the previous 1 s,
/// `a_hint_whose_refusal_was_streamed_first_is_not_installed` opened its
/// second replica 1.199 s after its first, that replica's root kept its
/// own (now later) creation stamp instead of the rename's, and the
/// comparison reported a convergence failure although both routes had
/// applied exactly the same records (1 run in 40 at host load ~50).
const STAMP_MARGIN_NS: i64 = 3_600_000_000_000;

fn rid(seq: u64) -> Rid {
    Rid {
        node: 2,
        incarnation: 1,
        seq,
    }
}

fn ino(n: u64) -> u64 {
    (HOLDER << 40) | n
}

fn create(name: &str, ino: u64, t: i64) -> LogRecord {
    LogRecord::Create {
        parent: ROOT_INO,
        name: name.into(),
        ino,
        mode: 0o644,
        uid: 0,
        gid: 0,
        time_ns: t,
    }
}

fn create_op(name: &str, ino: u64) -> MutateOp {
    MutateOp::Create {
        parent: ROOT_INO,
        name: name.into(),
        ino,
        mode: 0o644,
        uid: 0,
        gid: 0,
    }
}

fn unlink(name: &str, t: i64) -> LogRecord {
    LogRecord::Unlink {
        parent: ROOT_INO,
        name: name.into(),
        time_ns: t,
    }
}

fn chmod(ino: u64, mode: u32, t: i64) -> LogRecord {
    LogRecord::Setattr {
        ino,
        mode: Some(mode),
        uid: None,
        gid: None,
        size: None,
        atime_ns: None,
        mtime_ns: None,
        time_ns: t,
    }
}

/// A refusal's position with nothing unshipped: the log through `seq`.
fn shipped(seq: u64) -> Position {
    Position {
        seq,
        ..Position::ZERO
    }
}

fn completed(r: Rid) -> LogRecord {
    LogRecord::Completed { rid: r }
}

/// Every `ns` key and value, byte for byte (timestamps included).
fn raw_ns(meta: &Meta) -> Vec<(Vec<u8>, Vec<u8>)> {
    meta.read_consistent(|snap| meta.ns_dump_at(snap)).unwrap()
}

fn apply(meta: &Meta, seq: u64, epoch: u64, records: &[LogRecord]) {
    // A drop needs the numbers of its segment's rows, and comes after what it names.
    let has_drop = |r: &LogRecord| matches!(r, LogRecord::DropHeld { .. });
    let rows: Vec<u64> = match records.iter().any(has_drop) {
        true => (1_000..).take(records.len()).collect(),
        false => Vec::new(),
    };
    meta.apply_segment_rows(seq, epoch, 0, &rows, &[], records, &TouchSet::default())
        .unwrap();
}

#[test]
fn a_shadow_retires_by_rid_and_its_row_is_compacted() {
    let meta = Meta::open_in_memory().unwrap();
    let recs = vec![create("a", ino(1), 10), completed(rid(1))];
    assert!(meta
        .install_shadow(rid(1), 1, &create_op("a", ino(1)), &recs)
        .unwrap()
        .installed());
    assert!(meta.has_outstanding_speculation());
    assert_eq!(
        meta.completed_position(rid(1)).unwrap(),
        None,
        "a shadow must not claim its rid completed: only the log may"
    );
    assert!(
        meta.lookup(ROOT_INO, "a").unwrap().is_some(),
        "read-your-write"
    );

    // A segment from the same holder that does not carry the rid leaves
    // it outstanding; the one that does retires it.
    let applied = meta
        .apply_segment(1, 1, &[create("b", ino(2), 11)], &TouchSet::default())
        .unwrap();
    assert_eq!(applied.retired, 0);
    assert!(meta.has_outstanding_speculation());
    let applied = meta
        .apply_segment(2, 1, &recs, &TouchSet::default())
        .unwrap();
    assert_eq!(applied.retired, 1);
    assert!(!applied.stranded.any());
    assert!(!meta.has_outstanding_speculation());
    let counts = meta.speculation_counts().unwrap();
    assert_eq!((counts.outstanding, counts.pending_replay), (0, 0));
    assert!(meta.completed_position(rid(1)).unwrap().is_some());
    assert_eq!(meta.applied_seq().unwrap(), 2);
    assert!(meta.lookup(ROOT_INO, "a").unwrap().is_some());
}

#[test]
fn a_shadow_for_an_already_completed_rid_is_not_installed() {
    let meta = Meta::open_in_memory().unwrap();
    let recs = vec![create("a", ino(1), 10), completed(rid(1))];
    apply(&meta, 1, 1, &recs);
    // The reply arrives after this replica already tailed the segment.
    assert_eq!(
        meta.install_shadow(rid(1), 1, &create_op("a", ino(1)), &recs)
            .unwrap(),
        ShadowInstall::InLog
    );
    assert!(!meta.has_outstanding_speculation());
}

/// The overlapping-keys case plan 30 §M3a calls out: a stranded shadow
/// create and a foreign segment applied after it both touch the parent
/// directory's attributes. Rollback must restore the parent to its
/// pre-shadow bytes and the redo must then re-apply the foreign
/// segment's own change, so the result is byte-for-byte the log-only
/// state.
#[test]
fn stranding_rolls_back_a_shadow_under_a_foreign_segment_touching_the_same_parent() {
    let meta = Meta::open_in_memory().unwrap();
    let reference = Meta::open_in_memory().unwrap();
    // Plan 30 §M12: a parent's times merge by `max`, so the stamps must
    // be above the root directory's own (its creation, the wall clock)
    // for the two stores to end byte-identical.
    let t0 = constellation_fs_core::types::now_ns() + STAMP_MARGIN_NS;
    let seg1 = vec![create("other", ino(2), t0 + 20)];
    let seg2 = vec![chmod(ino(2), 0o600, t0 + 30)];

    let phantom = vec![create("phantom", ino(1), t0 + 10), completed(rid(1))];
    assert!(meta
        .install_shadow(rid(1), 1, &create_op("phantom", ino(1)), &phantom)
        .unwrap()
        .installed());
    // Tailed while the shadow is outstanding: captured for redo.
    let applied = meta
        .apply_segment(1, 1, &seg1, &TouchSet::default())
        .unwrap();
    assert!(!applied.stranded.any());
    assert!(meta.lookup(ROOT_INO, "phantom").unwrap().is_some());

    // The next holder's first segment strands the shadow.
    let applied = meta
        .apply_segment(2, 2, &seg2, &TouchSet::default())
        .unwrap();
    assert_eq!(applied.stranded.shadows, 1);
    assert!(meta.lookup(ROOT_INO, "phantom").unwrap().is_none());
    assert!(!meta.has_outstanding_speculation());

    reference.apply_records(&seg1).unwrap();
    reference.apply_records(&seg2).unwrap();
    assert_eq!(raw_ns(&meta), raw_ns(&reference));
    assert_eq!(meta.usage_bytes_files(), reference.usage_bytes_files());

    let queued = meta.pending_replays().unwrap();
    assert_eq!(queued.len(), 1);
    assert_eq!(queued[0].rid, rid(1));
    assert_eq!(queued[0].op, create_op("phantom", ino(1)));
    assert_eq!(meta.completed_position(rid(1)).unwrap(), None);
    meta.forget_replay(queued[0].queue_seq).unwrap();
    assert!(meta.pending_replays().unwrap().is_empty());
}

/// A shadow that retired *after* an older, still-outstanding one is not
/// redone itself when the older one strands: its effect comes back
/// through the captured segment that retired it.
#[test]
fn a_retired_shadow_behind_a_stranded_one_survives_through_its_segment() {
    let meta = Meta::open_in_memory().unwrap();
    let reference = Meta::open_in_memory().unwrap();
    let s1 = vec![create("s1", ino(1), 10), completed(rid(1))];
    let s2 = vec![create("s2", ino(2), 11), completed(rid(2))];
    assert!(meta
        .install_shadow(rid(1), 2, &create_op("s1", ino(1)), &s1)
        .unwrap()
        .installed());
    assert!(meta
        .install_shadow(rid(2), 2, &create_op("s2", ino(2)), &s2)
        .unwrap()
        .installed());
    // Epoch 2's holder ships only s2 (s1 stays in its journal).
    let applied = meta.apply_segment(1, 2, &s2, &TouchSet::default()).unwrap();
    assert_eq!(applied.retired, 1);
    assert_eq!(meta.speculation_counts().unwrap().outstanding, 1);
    // Epoch 3 takes over: s1 strands.
    let seg2 = vec![create("later", ino(3), 30)];
    let applied = meta
        .apply_segment(2, 3, &seg2, &TouchSet::default())
        .unwrap();
    assert_eq!(applied.stranded.shadows, 1);

    reference.apply_records(&s2).unwrap();
    reference.apply_records(&seg2).unwrap();
    assert_eq!(
        meta.dump_replicated().unwrap(),
        reference.dump_replicated().unwrap()
    );
    assert!(meta.lookup(ROOT_INO, "s2").unwrap().is_some());
    assert!(meta.lookup(ROOT_INO, "s1").unwrap().is_none());
    assert_eq!(meta.pending_replays().unwrap().len(), 1);
}

/// A shadow the stranding segment itself completes (the new holder
/// replayed or deduped it) retires instead of being queued again.
#[test]
fn a_segment_that_completes_a_lower_epoch_shadow_retires_it() {
    let meta = Meta::open_in_memory().unwrap();
    let recs = vec![create("a", ino(1), 10), completed(rid(1))];
    assert!(meta
        .install_shadow(rid(1), 1, &create_op("a", ino(1)), &recs)
        .unwrap()
        .installed());
    let applied = meta
        .apply_segment(1, 2, &recs, &TouchSet::default())
        .unwrap();
    assert!(!applied.stranded.any());
    assert_eq!(applied.retired, 1);
    assert!(meta.pending_replays().unwrap().is_empty());
    assert!(meta.lookup(ROOT_INO, "a").unwrap().is_some());
}

#[test]
fn a_hint_retires_at_its_floor_and_strands_on_a_later_epoch() {
    let meta = Meta::open_in_memory().unwrap();
    // Retired: the floor segment carries the entry.
    assert!(meta
        .install_hint(&[create("h", ino(1), 10)], shipped(1), 1)
        .unwrap()
        .installed());
    assert!(meta.has_outstanding_speculation());
    let applied = meta
        .apply_segment(1, 1, &[create("h", ino(1), 10)], &TouchSet::default())
        .unwrap();
    assert_eq!(applied.retired, 1);
    assert!(!meta.has_outstanding_speculation());
    assert!(meta.lookup(ROOT_INO, "h").unwrap().is_some());

    // Stranded: the answering holder's unshipped entry never lands, and a
    // later epoch's segment arrives before the floor.
    assert!(meta
        .install_hint(&[create("ghost", ino(2), 20)], shipped(3), 1)
        .unwrap()
        .installed());
    assert!(meta.lookup(ROOT_INO, "ghost").unwrap().is_some());
    let applied = meta
        .apply_segment(2, 2, &[create("real", ino(3), 30)], &TouchSet::default())
        .unwrap();
    assert_eq!(applied.stranded.hints, 1);
    assert!(meta.lookup(ROOT_INO, "ghost").unwrap().is_none());
    assert!(meta.lookup(ROOT_INO, "real").unwrap().is_some());
    assert!(
        meta.pending_replays().unwrap().is_empty(),
        "a hint has nothing to replay"
    );
}

/// Plan 30 §M6/§M9 (backup sim seed 600396): an `Exists` reply whose
/// refusal the holder's pre-S3 stream carried here first. The holder
/// refused `create f3` (journal row 2: `Refused`) and read `f3 -> B` for
/// the hint; it then renamed `f2 -> f3` (rows 3–4) and streamed all
/// three before the (acknowledgement-held) reply arrived. The hint is
/// older than the streamed state: installed on top, it put `f3 -> B`
/// back over the rename, and the segment — skipping the streamed rows,
/// retiring the hint — left the replica on `f3 -> B` while every other
/// replica had `f3 -> A`. The mirror of `install_shadow`'s streamed rule:
/// a hint whose refusal is already streamed is not installed.
#[test]
fn a_hint_whose_refusal_was_streamed_first_is_not_installed() {
    let (a, b) = (ino(1), ino(2));
    let requester = rid(9);
    let other = Rid {
        node: 3,
        incarnation: 1,
        seq: 1,
    };
    // (Stamps above the root's own creation time: parent times merge by
    // `max`, plan 30 §M12.)
    let t0 = constellation_fs_core::types::now_ns() + STAMP_MARGIN_NS;
    let seg1 = [create("f2", a, t0 + 10), create("f3", b, t0 + 11)];
    let refused = LogRecord::Refused {
        rid: requester,
        code: Code::Exists,
    };
    let rename = LogRecord::Rename {
        parent: ROOT_INO,
        name: "f2".into(),
        new_parent: ROOT_INO,
        new_name: "f3".into(),
        time_ns: t0 + 12,
    };
    let seg2 = [refused.clone(), rename.clone(), completed(other)];

    let reference = Meta::open_in_memory().unwrap();
    apply(&reference, 1, 1, &seg1);
    apply(&reference, 2, 1, &seg2);

    let meta = Meta::open_in_memory().unwrap();
    apply(&meta, 1, 1, &seg1);
    meta.install_streamed(1, HOLDER, 2, 2, std::slice::from_ref(&refused))
        .unwrap();
    meta.install_streamed(1, HOLDER, 3, 4, &[rename, completed(other)])
        .unwrap();
    let f3 = |m: &Meta| m.lookup(ROOT_INO, "f3").unwrap().map(|e| e.ino);
    assert_eq!(f3(&meta), Some(a));
    let installed = meta
        .install_hint_from(
            Some(requester),
            &[create("f3", b, t0 + 11)],
            shipped(2),
            1,
            0,
        )
        .unwrap();
    assert_eq!(
        installed,
        HintInstall::Redundant,
        "the hint was read before state this replica streamed already"
    );
    assert_eq!(
        f3(&meta),
        Some(a),
        "the stale hint moved f3 back over the streamed rename"
    );
    meta.apply_segment_rows(2, 1, 4, &[2, 3, 4], &[], &seg2, &TouchSet::default())
        .unwrap();
    assert!(!meta.has_outstanding_speculation());
    assert_eq!(f3(&reference), Some(a));
    assert_eq!(raw_ns(&meta), raw_ns(&reference));
}

/// The takeover gate's rollback: every shadow below the new epoch is
/// rolled back and queued, in acceptance order.
#[test]
fn strand_below_epoch_queues_stranded_shadows_in_order() {
    let meta = Meta::open_in_memory().unwrap();
    let base = raw_ns(&meta);
    for (i, name) in ["x", "y", "z"].iter().enumerate() {
        let n = i as u64 + 1;
        assert!(meta
            .install_shadow(
                rid(n),
                1,
                &create_op(name, ino(n)),
                &[create(name, ino(n), 10 + n as i64), completed(rid(n))],
            )
            .unwrap()
            .installed());
    }
    assert_eq!(meta.usage_bytes_files().1, 3);
    let stranded = meta.strand_below_epoch(2).unwrap();
    assert_eq!(stranded.shadows, 3);
    assert_eq!(raw_ns(&meta), base, "every shadow rolled back");
    assert_eq!(meta.usage_bytes_files().1, 0);
    let queued: Vec<u64> = meta
        .pending_replays()
        .unwrap()
        .iter()
        .map(|op| op.rid.seq)
        .collect();
    assert_eq!(queued, vec![1, 2, 3]);
    // Nothing below epoch 1 is outstanding any more: a second pass is a
    // no-op.
    assert!(!meta.strand_below_epoch(2).unwrap().any());
}

/// A shadow unlink of a durable file is rolled back: the file (and its
/// dentry, reverse dentry and parent attributes) come back byte for byte.
#[test]
fn a_stranded_unlink_restores_the_file() {
    let meta = Meta::open_in_memory().unwrap();
    apply(&meta, 1, 1, &[create("f", ino(1), 10)]);
    let before = raw_ns(&meta);
    let op = MutateOp::Unlink {
        parent: ROOT_INO,
        name: "f".into(),
    };
    assert!(meta
        .install_shadow(rid(1), 1, &op, &[unlink("f", 20), completed(rid(1))])
        .unwrap()
        .installed());
    assert!(meta.lookup(ROOT_INO, "f").unwrap().is_none());
    assert!(!meta.orphans().unwrap().is_empty() || meta.getattr(ino(1)).unwrap().is_none());
    meta.strand_below_epoch(2).unwrap();
    assert_eq!(raw_ns(&meta), before);
    assert!(
        meta.orphans().unwrap().is_empty(),
        "the restored inode is linked again, not an orphan"
    );
}

/// Plan 45: a name of a hard-linked inode holds no attribute copy, and the
/// 1 -> 2 and 2 -> 1 transitions rewrite the other name's dentry. A stranded
/// run of links and unlinks across both transitions restores every dentry,
/// the remote and the full form alike, byte for byte; while it is
/// outstanding each name answers what `getattr` does.
#[test]
fn a_stranded_run_of_links_and_unlinks_restores_each_dentrys_form() {
    use constellation_mtree::record::DentryRecord;
    let meta = Meta::open_in_memory().unwrap();
    let (f, g) = (ino(1), ino(2));
    let link = |ino: u64, name: &str, t: i64| LogRecord::Link {
        ino,
        parent: ROOT_INO,
        name: name.into(),
        time_ns: t,
    };
    apply(
        &meta,
        1,
        1,
        &[create("f", f, 10), create("g", g, 11), link(f, "f2", 12)],
    );
    let held = |meta: &Meta, name: &str| {
        let key = constellation_mtree::keys::dentry(ROOT_INO, name.as_bytes());
        let value = raw_ns(meta)
            .into_iter()
            .find(|(k, _)| *k == key)
            .unwrap_or_else(|| panic!("{name} has no dentry"))
            .1;
        DentryRecord::decode(&value).unwrap().attrs
    };
    assert_eq!((held(&meta, "f"), held(&meta, "f2")), (None, None));
    assert!(held(&meta, "g").is_some());
    let before = raw_ns(&meta);

    let shadows: Vec<(MutateOp, LogRecord)> = vec![
        (
            MutateOp::Link {
                ino: f,
                parent: ROOT_INO,
                name: "f3".into(),
            },
            link(f, "f3", 20),
        ),
        (
            MutateOp::Unlink {
                parent: ROOT_INO,
                name: "f2".into(),
            },
            unlink("f2", 21),
        ),
        (
            MutateOp::Unlink {
                parent: ROOT_INO,
                name: "f".into(),
            },
            unlink("f", 22),
        ),
        (
            MutateOp::Link {
                ino: g,
                parent: ROOT_INO,
                name: "g2".into(),
            },
            link(g, "g2", 23),
        ),
    ];
    for (i, (op, record)) in shadows.iter().enumerate() {
        let r = rid(i as u64 + 1);
        assert!(meta
            .install_shadow(r, 1, op, &[record.clone(), completed(r)])
            .unwrap()
            .installed());
    }
    // f is down to f3 (2 -> 3 -> 2 -> 1: its copy is back), g is at two.
    assert_eq!(meta.getattr(f).unwrap().unwrap().nlink, 1);
    assert_eq!(
        held(&meta, "f3"),
        Some(meta_attrs(&meta, f)),
        "the survivor holds the copy again"
    );
    assert_eq!((held(&meta, "g"), held(&meta, "g2")), (None, None));
    assert_eq!(
        meta.lookup(ROOT_INO, "g2").unwrap().unwrap(),
        meta.getattr(g).unwrap().unwrap()
    );
    assert_ne!(raw_ns(&meta), before);

    meta.strand_below_epoch(2).unwrap();
    assert_eq!(raw_ns(&meta), before);
    assert_eq!((held(&meta, "f"), held(&meta, "f2")), (None, None));
    assert!(held(&meta, "g").is_some());
}

/// The inode record's attributes, from the dump (what a copy must equal).
fn meta_attrs(meta: &Meta, ino: u64) -> constellation_mtree::record::Attrs {
    let key = constellation_mtree::keys::inode(ino);
    let value = raw_ns(meta)
        .into_iter()
        .find(|(k, _)| *k == key)
        .expect("the inode record")
        .1;
    constellation_mtree::record::InodeRecord::decode(&value)
        .unwrap()
        .attrs
}

/// The orphan a stranded unlink made, xattrs included, goes when the
/// rollback names the inode again: its xattrs are the restored record's
/// (what was changed on the orphan meanwhile was never journaled), and
/// no orphan xattr key is left behind for a later unlink to inherit.
#[test]
fn a_stranded_unlink_leaves_no_orphan_xattrs() {
    let meta = Meta::open_in_memory().unwrap();
    apply(
        &meta,
        1,
        1,
        &[
            create("f", ino(1), 10),
            LogRecord::SetXattr {
                ino: ino(1),
                name: "user.a".into(),
                value: b"1".to_vec(),
                time_ns: 11,
            },
        ],
    );
    let op = MutateOp::Unlink {
        parent: ROOT_INO,
        name: "f".into(),
    };
    assert!(meta
        .install_shadow(rid(1), 1, &op, &[unlink("f", 20), completed(rid(1))])
        .unwrap()
        .installed());
    assert_eq!(
        meta.list_xattrs(ino(1)).unwrap(),
        ["user.a"],
        "the orphan's"
    );
    assert!(meta
        .orphan_set_xattr(
            ino(1),
            "user.o",
            b"2",
            constellation_meta::SetXattrMode::Set
        )
        .unwrap());
    meta.strand_below_epoch(2).unwrap();
    assert_eq!(meta.list_xattrs(ino(1)).unwrap(), ["user.a"], "restored");
    // Unlinked for good now: the orphan's xattrs are the file's, with
    // nothing of the stranded orphan's.
    apply(&meta, 2, 2, &[unlink("f", 30)]);
    assert_eq!(meta.orphans().unwrap(), vec![ino(1)]);
    assert_eq!(meta.list_xattrs(ino(1)).unwrap(), ["user.a"]);
}

/// A pending unlink's orphan keeps exactly its xattrs through many
/// rollbacks and redos. Every segment the replica applies while the
/// shadow is outstanding rewinds the unlink (`clear_orphan_xattrs` on
/// the restored inode) and redoes it (the orphan and its xattrs are
/// written again), and the orphan xattr scan must neither miss a key nor
/// reach into the neighbouring inodes' (`ino - 1`, `ino + 1`) records and
/// xattrs. The scan's span stays off the record key itself (the unit
/// test `orphan_xattr_span_*` in `store::ns`), so a rewind's cost does
/// not grow with the number of versions the key has.
#[test]
fn a_pending_unlink_keeps_exactly_its_orphan_xattrs_through_many_rewinds() {
    let meta = Meta::open_in_memory().unwrap();
    let setx = |i: u64, name: &str, value: &[u8], t: i64| LogRecord::SetXattr {
        ino: ino(i),
        name: name.into(),
        value: value.to_vec(),
        time_ns: t,
    };
    // Inodes 1 (below), 2 (the pending unlink) and 3 (above) hold xattrs;
    // 1 and 3 are unlinked for good, so they are orphans with xattrs.
    apply(
        &meta,
        1,
        1,
        &[
            create("lo", ino(1), 10),
            create("f", ino(2), 10),
            create("hi", ino(3), 10),
            setx(1, "user.lo", b"l", 11),
            setx(2, "user.a", b"1", 11),
            setx(2, "user.b", b"22", 11),
            setx(2, "user.c", b"333", 11),
            setx(3, "user.hi", b"h", 11),
            unlink("lo", 12),
            unlink("hi", 12),
        ],
    );
    let op = MutateOp::Unlink {
        parent: ROOT_INO,
        name: "f".into(),
    };
    assert!(meta
        .install_shadow(rid(1), 1, &op, &[unlink("f", 20), completed(rid(1))])
        .unwrap()
        .installed());
    let sorted = |ino: u64| {
        let mut names = meta.list_xattrs(ino).unwrap();
        names.sort();
        names
    };
    let values = |ino: u64, names: &[&str]| -> Vec<Option<Vec<u8>>> {
        names
            .iter()
            .map(|n| meta.get_xattr(ino, n).unwrap())
            .collect()
    };
    assert_eq!(sorted(ino(2)), ["user.a", "user.b", "user.c"]);
    for round in 0..30u64 {
        // A segment that does not carry the unlink: it rewinds and redoes it.
        apply(
            &meta,
            2 + round,
            1,
            &[create(&format!("n{round}"), ino(100 + round), 30)],
        );
        assert!(meta.has_outstanding_speculation(), "round {round}");
        assert_eq!(meta.orphans().unwrap(), vec![ino(1), ino(2), ino(3)]);
        assert_eq!(sorted(ino(2)), ["user.a", "user.b", "user.c"], "{round}");
        assert_eq!(
            values(ino(2), &["user.a", "user.b", "user.c"]),
            [
                Some(b"1".to_vec()),
                Some(b"22".to_vec()),
                Some(b"333".to_vec())
            ],
            "{round}"
        );
        assert_eq!(sorted(ino(1)), ["user.lo"], "{round}");
        assert_eq!(sorted(ino(3)), ["user.hi"], "{round}");
    }
    // The log carries the unlink at last: the same set, now the log's.
    apply(&meta, 40, 1, &[unlink("f", 20), completed(rid(1))]);
    assert!(!meta.has_outstanding_speculation());
    assert_eq!(sorted(ino(2)), ["user.a", "user.b", "user.c"]);
    assert_eq!(sorted(ino(1)), ["user.lo"]);
    assert_eq!(sorted(ino(3)), ["user.hi"]);
    // Reaping it drops its xattrs and only its.
    meta.reap_orphan(ino(2)).unwrap();
    assert!(meta.list_xattrs(ino(2)).is_err());
    assert_eq!(sorted(ino(1)), ["user.lo"]);
    assert_eq!(sorted(ino(3)), ["user.hi"]);
}

// ------------------------------------------------------ property test

/// SplitMix64: a dependency-free, seedable generator.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    fn chance(&mut self, pct: u64) -> bool {
        self.below(100) < pct
    }
}

const NAMES: [&str; 5] = ["n0", "n1", "n2", "n3", "n4"];

/// A holder's view of the namespace, name -> ino: what it validates new
/// ops against. `durable` is the log-derived one; the holder's is that
/// plus its unshipped journal.
#[derive(Clone, Default)]
struct View {
    entries: std::collections::BTreeMap<&'static str, u64>,
}

impl View {
    fn apply(&mut self, rec: &LogRecord) {
        match rec {
            // Replay semantics: a create of a name another inode already
            // holds evicts it and wins — the log has no other rule for two
            // creates of the same name (`same_name_conflict_converges_
            // last_wins`), and it applies here too: a late segment ordered
            // before local work validated without it does not make the
            // local create's name claim void, it just means the local
            // create is (in real log position) the later of the two.
            LogRecord::Create { name, ino, .. } => {
                let name: &'static str =
                    NAMES.iter().copied().find(|n| *n == name.as_str()).unwrap();
                self.entries.insert(name, *ino);
            }
            LogRecord::Unlink { name, .. } => {
                self.entries.retain(|n, _| *n != name.as_str());
            }
            _ => {}
        }
    }
}

/// A whole-file write of `ino` (a close's manifest commit): one chunk
/// named after `byte`, `len` bytes long.
fn write_manifest(ino: u64, byte: u8, len: u64, t: i64) -> (LogRecord, MutateOp) {
    let chunks = [(0, replicix_chunkfmt::ChunkHash([byte; 32]))]
        .into_iter()
        .collect();
    let (manifest, _) =
        constellation_fs_core::Manifest::from_sparse_chunks(1 << 20, len, chunks, 8, |_| {
            unreachable!("one chunk is inline")
        });
    let manifest = manifest.encode();
    (
        LogRecord::WriteManifest {
            ino,
            base_manifest: None,
            manifest: manifest.clone(),
            size: len,
            time_ns: t,
            mtime_ns: t,
        },
        MutateOp::SetManifest {
            ino,
            base_manifest: None,
            manifest,
            size: len,
            mtime_ns: None,
            ctime_ns: None,
        },
    )
}

/// A valid op against `view` (and applied to it): create a free name,
/// unlink a present one, or chmod or write (a close) a present one.
fn gen_op(
    rng: &mut Rng,
    view: &mut View,
    next_ino: &mut u64,
    t: &mut i64,
) -> (LogRecord, MutateOp) {
    *t += 1;
    let name = NAMES[rng.below(NAMES.len() as u64) as usize];
    let (rec, op) = match view.entries.get(name).copied() {
        None => {
            let i = ino(*next_ino);
            *next_ino += 1;
            (create(name, i, *t), create_op(name, i))
        }
        Some(_) if rng.chance(50) => (
            unlink(name, *t),
            MutateOp::Unlink {
                parent: ROOT_INO,
                name: name.into(),
            },
        ),
        Some(i) if rng.chance(50) => {
            let byte = 1 + rng.below(250) as u8;
            write_manifest(i, byte, 1 + rng.below(64), *t)
        }
        Some(i) => {
            let mode = 0o600 | (rng.below(8) as u32);
            (
                chmod(i, mode, *t),
                MutateOp::Setattr {
                    ino: i,
                    mode: Some(mode),
                    uid: None,
                    gid: None,
                    size: None,
                    atime_ns: None,
                    mtime_ns: None,
                },
            )
        }
    };
    view.apply(&rec);
    (rec, op)
}

/// One application this replica made, in order, for the reference.
enum Event {
    Segment(Vec<LogRecord>),
    Speculation(usize, Vec<LogRecord>),
    /// Plan 30 §M3b: a transaction this replica executed as holder.
    Local(usize, Vec<LogRecord>),
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Fate {
    Outstanding,
    Retired,
    Stranded,
}

struct Spec {
    epoch: u64,
    /// `Some` for a shadow or a local transaction, `None` for a hint.
    rid: Option<Rid>,
    /// Hints only: the position the refusal was evaluated at, and the
    /// entry (name, inode) it installs.
    at: Position,
    entry: Option<(&'static str, u64)>,
    /// Local transactions only: how many journal rows it wrote.
    local_rows: Option<usize>,
    fate: Fate,
}

impl Spec {
    fn is_local(&self) -> bool {
        self.local_rows.is_some()
    }
}

/// One random run. Returns a description of the failure, if any.
///
/// The simulated cluster: one holder at a time (epoch `epoch`) with an
/// unshipped journal, other requesters whose ops land in that journal,
/// and the replica under test, which forwards ops (shadows), receives
/// `Exists` answers (hints), tails every shipped segment immediately, and
/// sometimes takes the lease itself (the takeover gate). A takeover by
/// anyone strands the old holder's unshipped journal.
///
/// Plan 30 §M3b: while the replica under test holds the lease, its own
/// ops and every other requester's execute *on it* (`Local` speculation,
/// captured through `execute_mutate`), it ships prefixes of its own
/// journal (retiring them), and before its first ship of the tenure the
/// previous holder's leftover journal may still land as a late, unfenced
/// segment (applied *before* the local work — the insert-before rule).
/// Another node taking over deposes it: the new holder's first segment
/// (an empty epoch marker, as `shipper::acquire_lease_for` ships) strands
/// every unshipped local transaction.
///
/// Segments may carry any prefix of the journal — a split can separate
/// an op's records from its `Completed`, and an `Exists` answer's entry
/// from the segment right after the position it was read at (the
/// holder's in-flight ship, cut before the entry was journaled: harness
/// `concurrent-create-no-excl`). A hint retires only once the log carries
/// that whole position. Ops include whole-file writes (a close's
/// manifest commit), so this node's own writes are completed by the very
/// segments that split around a hint.
///
/// After every step the replica's names must be the reference's — the
/// durable log plus the speculation still outstanding — each resolving
/// to its inode, not only at the end: an entry that vanishes and comes
/// back (a file open on this node gone from its replica for a segment)
/// is the bug, even when the run converges. The end state is compared
/// byte for byte.
fn run_case(seed: u64, steps: usize) -> Result<(), String> {
    let mut rng = Rng(seed);
    let meta = Meta::open_in_memory().unwrap();
    let mut events: Vec<Event> = Vec::new();
    let mut specs: Vec<Spec> = Vec::new();

    let mut durable = View::default();
    let mut holder = View::default();
    let mut journal: Vec<LogRecord> = Vec::new();
    // The holder's journal seq of `journal[0]` (its tenure's first row
    // is 1); a segment ships through `journal_jseq + take - 1`.
    let mut journal_jseq = 1u64;
    let mut epoch = 1u64;
    let mut next_seq = 1u64;
    let mut next_ino = 1u64;
    let mut next_rid = 1u64;
    let mut t = 1i64;
    let mut trace: Vec<String> = Vec::new();
    // Plan 30 §M3b: whether the replica under test holds the lease, and
    // whether it has shipped anything this tenure (after that, fencing
    // forbids a late segment of the previous epoch).
    let mut holding = false;
    let mut shipped_this_tenure = false;
    let mut leftover: Vec<LogRecord> = Vec::new();
    let mut leftover_epoch = 0u64;

    for _ in 0..steps {
        let roll = rng.below(100);
        if holding {
            match roll {
                // An op executes on this replica as holder: its own, or a
                // peer's forwarded one (only the rid's node differs).
                0..=44 => {
                    let (_, op) = gen_op(&mut rng, &mut holder, &mut next_ino, &mut t);
                    let r = rid(next_rid);
                    next_rid += 1;
                    match execute_mutate(&meta, &op, Some(r)) {
                        Ok(recs) => {
                            events.push(Event::Local(specs.len(), recs.clone()));
                            specs.push(Spec {
                                epoch,
                                rid: Some(r),
                                at: Position::ZERO,
                                entry: None,
                                local_rows: Some(recs.len()),
                                fate: Fate::Outstanding,
                            });
                            trace.push(format!("local {r:?} epoch {epoch}: {op:?}"));
                        }
                        // A late segment redone under our work can make
                        // the generator's view stale; a refused op simply
                        // did not happen.
                        Err(error) => {
                            holder = durable.clone();
                            trace.push(format!("local op refused ({error}): {op:?}"));
                        }
                    }
                }
                // This replica ships a prefix (whole transactions) of its
                // own journal.
                45..=74 => {
                    let want = 1 + rng.below(4) as usize;
                    let Some((_, batch)) = meta.take_journal_grouped(want).unwrap().pop() else {
                        continue;
                    };
                    let seqs: Vec<u64> = batch.iter().map(|(s, _)| *s).collect();
                    let mut rows = batch.len();
                    meta.ack_journal_rows_at(&seqs, next_seq).unwrap();
                    for s in specs
                        .iter_mut()
                        .filter(|s| s.is_local() && s.fate == Fate::Outstanding)
                    {
                        let n = s.local_rows.unwrap();
                        if n > rows {
                            break;
                        }
                        rows -= n;
                        s.fate = Fate::Retired;
                    }
                    for (_, rec) in &batch {
                        durable.apply(rec);
                    }
                    trace.push(format!(
                        "own segment {next_seq} epoch {epoch}: {} records",
                        batch.len()
                    ));
                    next_seq += 1;
                    shipped_this_tenure = true;
                }
                // The previous holder's leftover journal lands late,
                // before this tenure's first segment.
                75..=84 => {
                    if shipped_this_tenure || leftover.is_empty() {
                        continue;
                    }
                    let take = 1 + rng.below(leftover.len() as u64) as usize;
                    let recs: Vec<LogRecord> = leftover.drain(..take).collect();
                    let applied = meta
                        .apply_segment(next_seq, leftover_epoch, &recs, &TouchSet::default())
                        .unwrap();
                    if applied.stranded.any() {
                        return Err(format!(
                            "seed {seed}: a late lower-epoch segment stranded something\n{}",
                            trace.join("\n")
                        ));
                    }
                    for s in specs.iter_mut().filter(|s| s.fate == Fate::Outstanding) {
                        if s.rid.is_some_and(|r| {
                            recs.iter()
                                .any(|rec| matches!(rec, LogRecord::Completed { rid } if *rid == r))
                        }) && !s.is_local()
                        {
                            s.fate = Fate::Retired;
                        }
                    }
                    // Log order: the late segment precedes every local
                    // transaction still unshipped.
                    let at = events
                        .iter()
                        .position(|e| {
                            matches!(e, Event::Local(i, _) if specs[*i].fate == Fate::Outstanding)
                        })
                        .unwrap_or(events.len());
                    for rec in &recs {
                        durable.apply(rec);
                    }
                    trace.push(format!(
                        "late segment {next_seq} epoch {leftover_epoch}: {} records (inserted \
                         before local work: {})",
                        recs.len(),
                        applied.inserted_before_local
                    ));
                    events.insert(at, Event::Segment(recs));
                    next_seq += 1;
                    holder = durable.clone();
                }
                // Another node takes over: this replica is deposed. The new
                // holder's first segment is its (empty) epoch marker.
                85..=94 => {
                    epoch += 1;
                    holding = false;
                    meta.set_holder_epoch(0);
                    leftover.clear();
                    journal.clear();
                    journal_jseq = 1;
                    for s in specs.iter_mut().filter(|s| s.fate == Fate::Outstanding) {
                        if s.epoch < epoch {
                            s.fate = Fate::Stranded;
                        }
                    }
                    let applied = meta
                        .apply_segment(next_seq, epoch, &[], &TouchSet::default())
                        .unwrap();
                    trace.push(format!(
                        "deposed: marker segment {next_seq} epoch {epoch} stranded {} local",
                        applied.stranded.locals
                    ));
                    events.push(Event::Segment(Vec::new()));
                    next_seq += 1;
                    holder = durable.clone();
                }
                _ => {}
            }
        } else {
            match roll {
                // This replica forwards an op; the holder accepts it.
                0..=29 => {
                    let (rec, op) = gen_op(&mut rng, &mut holder, &mut next_ino, &mut t);
                    let r = rid(next_rid);
                    next_rid += 1;
                    let recs = vec![rec, completed(r)];
                    journal.extend(recs.iter().cloned());
                    let installed = meta.install_shadow(r, epoch, &op, &recs).unwrap();
                    assert!(
                        installed.installed(),
                        "a fresh rid is never already completed"
                    );
                    events.push(Event::Speculation(specs.len(), recs));
                    specs.push(Spec {
                        epoch,
                        rid: Some(r),
                        at: Position::ZERO,
                        entry: None,
                        local_rows: None,
                        fate: Fate::Outstanding,
                    });
                    trace.push(format!("shadow {r:?} epoch {epoch}"));
                }
                // Another requester's op lands in the holder's journal.
                30..=44 => {
                    let (rec, _) = gen_op(&mut rng, &mut holder, &mut next_ino, &mut t);
                    journal.push(rec);
                    trace.push("foreign op".into());
                }
                // An `Exists` answer: an entry the holder has, installed early
                // (always below the floor: this replica has applied every
                // shipped segment).
                45..=54 => {
                    let pick = rng.below(NAMES.len() as u64) as usize;
                    let Some((&name, &i)) = holder.entries.iter().nth(pick) else {
                        continue;
                    };
                    let recs = vec![create(name, i, 0)];
                    // What the holder answers with: the log through the
                    // last segment, plus its unshipped journal.
                    let at = Position {
                        seq: next_seq - 1,
                        pending: (!journal.is_empty()).then(|| JournalPos {
                            epoch,
                            jseq: journal_jseq + journal.len() as u64 - 1,
                        }),
                        ..Position::ZERO
                    };
                    if !meta.install_hint(&recs, at, epoch).unwrap().installed() {
                        // Live speculation touches the name: not installed.
                        trace.push(format!("hint {name} refused"));
                        continue;
                    }
                    events.push(Event::Speculation(specs.len(), recs));
                    specs.push(Spec {
                        epoch,
                        rid: None,
                        at,
                        entry: Some((name, i)),
                        local_rows: None,
                        fate: Fate::Outstanding,
                    });
                    trace.push(format!("hint {name} at {at:?} epoch {epoch}"));
                }
                // The holder ships (a prefix of) its journal; this replica
                // tails it.
                55..=79 => {
                    if journal.is_empty() {
                        continue;
                    }
                    let take = 1 + rng.below(journal.len() as u64) as usize;
                    let recs: Vec<LogRecord> = journal.drain(..take).collect();
                    let rows: Vec<u64> = (journal_jseq..journal_jseq + take as u64).collect();
                    journal_jseq += take as u64;
                    let through = journal_jseq - 1;
                    let seq = next_seq;
                    next_seq += 1;
                    let completes: Vec<Rid> = recs
                        .iter()
                        .filter_map(|r| match r {
                            LogRecord::Completed { rid } => Some(*rid),
                            _ => None,
                        })
                        .collect();
                    // The rules the replica must follow, mirrored: strand
                    // first, then retire.
                    for s in specs.iter_mut().filter(|s| s.fate == Fate::Outstanding) {
                        let completed_here = s.rid.is_some_and(|r| completes.contains(&r));
                        if s.epoch < epoch && !completed_here {
                            s.fate = Fate::Stranded;
                        }
                    }
                    for s in specs.iter_mut().filter(|s| s.fate == Fate::Outstanding) {
                        let done = match s.rid {
                            Some(r) => completes.contains(&r),
                            // A hint ends once the log holds its position,
                            // or changes its entry after it.
                            None => {
                                let (name, i) = s.entry.unwrap();
                                let superseded = recs.iter().zip(&rows).any(|(rec, j)| {
                                    let later = s.at.pending.is_none_or(|p| *j > p.jseq);
                                    later
                                        && match rec {
                                            LogRecord::Create { name: n, .. }
                                            | LogRecord::Unlink { name: n, .. } => n == name,
                                            LogRecord::Setattr { ino, .. }
                                            | LogRecord::WriteManifest { ino, .. } => *ino == i,
                                            _ => false,
                                        }
                                });
                                superseded
                                    || (seq >= s.at.seq
                                        && s.at
                                            .pending
                                            .is_none_or(|p| (epoch, through) >= (p.epoch, p.jseq)))
                            }
                        };
                        if done {
                            s.fate = Fate::Retired;
                        }
                    }
                    meta.apply_segment_rows(
                        seq,
                        epoch,
                        through,
                        &rows,
                        &[],
                        &recs,
                        &TouchSet::default(),
                    )
                    .unwrap();
                    for rec in &recs {
                        durable.apply(rec);
                    }
                    trace.push(format!(
                        "segment {seq} epoch {epoch} through {through}: {} of {} journal records",
                        recs.len(),
                        recs.len() + journal.len()
                    ));
                    // Log order (EC2 campaign 4 B-2): the segment precedes
                    // every op of this replica still outstanding — none of
                    // them is in the log yet. (Non-overlapping ones commute;
                    // the replica rewinds under the overlapping ones.)
                    let at = events
                        .iter()
                        .position(|e| match e {
                            Event::Speculation(i, _) | Event::Local(i, _) => {
                                specs[*i].fate == Fate::Outstanding
                            }
                            Event::Segment(_) => false,
                        })
                        .unwrap_or(events.len());
                    events.insert(at, Event::Segment(recs));
                }
                // Another node takes over: the holder's unshipped journal is
                // stranded with it.
                80..=91 => {
                    epoch += 1;
                    journal.clear();
                    journal_jseq = 1;
                    holder = durable.clone();
                    trace.push(format!("another node takes over, epoch {epoch}"));
                }
                // This replica takes over (the takeover gate), and holds.
                _ => {
                    leftover_epoch = epoch;
                    leftover = std::mem::take(&mut journal);
                    journal_jseq = 1;
                    epoch += 1;
                    holder = durable.clone();
                    for s in specs.iter_mut().filter(|s| s.fate == Fate::Outstanding) {
                        if s.epoch < epoch {
                            s.fate = Fate::Stranded;
                        }
                    }
                    meta.set_holder_epoch(epoch);
                    meta.strand_below_epoch(epoch).unwrap();
                    holding = true;
                    shipped_this_tenure = false;
                    trace.push(format!("this node takes over, epoch {epoch}"));
                }
            }
        }

        let outstanding = specs
            .iter()
            .filter(|s| !s.is_local() && s.fate == Fate::Outstanding)
            .count() as u64;
        let local = specs
            .iter()
            .filter(|s| s.is_local() && s.fate == Fate::Outstanding)
            .count() as u64;
        let queued = specs
            .iter()
            .filter(|s| s.fate == Fate::Stranded && s.rid.is_some())
            .count() as u64;
        let counts = meta.speculation_counts().unwrap();
        if counts.outstanding != outstanding
            || counts.pending_replay != queued
            || counts.local != local
        {
            return Err(format!(
                "seed {seed}: counts {counts:?}, expected outstanding {outstanding}, \
                 local {local}, queued {queued}\n{}",
                trace.join("\n")
            ));
        }
        if meta.has_outstanding_speculation() != (outstanding > 0) {
            return Err(format!(
                "seed {seed}: has_outstanding_speculation disagrees\n{}",
                trace.join("\n")
            ));
        }
        check_names(&meta, &events, &specs).map_err(|e| {
            format!(
                "seed {seed}, after step {}: {e}\ntrace:\n{}",
                trace.len(),
                trace.join("\n")
            )
        })?;
        // Plan 30 §M3b: whenever only local speculation is outstanding,
        // the publish view is exactly the log prefix — the durable events
        // alone.
        if outstanding == 0 {
            let basis = meta
                .read_consistent(|snap| meta.publish_basis_at(snap))
                .unwrap();
            let published = match &basis {
                PublishBasis::Defer => {
                    return Err(format!(
                        "seed {seed}: a publish deferred with only local speculation\n{}",
                        trace.join("\n")
                    ))
                }
                other => published_names(&meta, other),
            };
            let expected: std::collections::BTreeMap<String, u64> = durable
                .entries
                .iter()
                .map(|(n, i)| (n.to_string(), *i))
                .collect();
            if published != expected {
                return Err(format!(
                    "seed {seed}: publish view {published:?} is not the log prefix \
                     {expected:?}\n{}",
                    trace.join("\n")
                ));
            }
        }
    }

    check_reference(&meta, &events, &specs)
        .map_err(|e| format!("seed {seed}: {e}\ntrace:\n{}", trace.join("\n")))
}

/// [`check_reference`]'s names alone, every step: the reference's
/// entries replayed into a [`View`] (cheap), against this replica's
/// lookups and the inodes they name.
fn check_names(meta: &Meta, events: &[Event], specs: &[Spec]) -> Result<(), String> {
    let mut want = View::default();
    for event in events {
        let recs = match event {
            Event::Segment(recs) => recs,
            Event::Speculation(i, recs) if specs[*i].fate == Fate::Outstanding => recs,
            Event::Local(i, recs) if specs[*i].fate != Fate::Stranded => recs,
            _ => continue,
        };
        for rec in recs {
            want.apply(rec);
        }
    }
    for name in NAMES {
        let got = meta.lookup(ROOT_INO, name).unwrap().map(|e| e.ino);
        if got != want.entries.get(name).copied() {
            return Err(format!(
                "{name} is {got:?} on the replica, {:?} in the log + surviving speculation",
                want.entries.get(name)
            ));
        }
        if let Some(ino) = got {
            if meta.getattr(ino).unwrap().is_none() {
                return Err(format!("{name} names inode {ino}, which the replica lacks"));
            }
        }
    }
    Ok(())
}

/// The reference: the durable log plus the speculation that survived,
/// in log order — a segment before whatever of this replica was still
/// outstanding when it arrived (a late segment before the local work it
/// was inserted under, a tailed one before the shadows and hints).
/// Retired requester speculation is left out — the log carries the same
/// records — and so is stranded speculation. A local transaction stays
/// unless stranded: shipping it made it durable in place.
fn check_reference(meta: &Meta, events: &[Event], specs: &[Spec]) -> Result<(), String> {
    let reference = Meta::open_in_memory().unwrap();
    for event in events {
        match event {
            Event::Segment(recs) => reference.apply_records(recs).unwrap(),
            Event::Speculation(i, recs) => {
                if specs[*i].fate == Fate::Outstanding {
                    reference.apply_records(recs).unwrap();
                }
            }
            Event::Local(i, recs) => {
                if specs[*i].fate != Fate::Stranded {
                    reference.apply_records(recs).unwrap();
                }
            }
        }
    }
    let got = meta.dump_replicated().unwrap();
    let want = reference.dump_replicated().unwrap();
    if got != want {
        return Err(format!(
            "replica diverged from log + surviving speculation\n\
             got:  {got:#?}\nwant: {want:#?}"
        ));
    }
    Ok(())
}

/// The root directory's entries as a publish through `basis` would show
/// them, name -> ino.
fn published_names(meta: &Meta, basis: &PublishBasis) -> std::collections::BTreeMap<String, u64> {
    let mut out = std::collections::BTreeMap::new();
    for name in NAMES {
        let key = constellation_mtree::keys::dentry(ROOT_INO, name.as_bytes());
        let value = match basis {
            PublishBasis::Substituted(view) => meta
                .read_consistent(|snap| meta.ns_get_via_at(snap, view, &key))
                .unwrap(),
            _ => meta
                .read_consistent(|snap| meta.ns_get_at(snap, &key))
                .unwrap(),
        };
        if let Some(bytes) = value {
            let (ino, _) = constellation_mtree::record::DentryRecord::ino_and_kind(&bytes).unwrap();
            out.insert(name.to_string(), ino);
        }
    }
    out
}

#[test]
fn speculation_matches_log_plus_surviving_speculation() {
    for seed in 0..64 {
        if let Err(e) = run_case(seed, 60) {
            panic!("{e}");
        }
    }
    // Long-run seeds that found a bug, pinned. 89: an `Exists` hint
    // retired at the segment after its position, which did not carry the
    // entry; a rewind under it then dropped it (`n0` gone from the
    // replica at step 78 — harness `concurrent-create-no-excl`).
    for seed in [89] {
        if let Err(e) = run_case(seed, 200) {
            panic!("{e}");
        }
    }
}

/// The same property over many more seeds and longer runs.
#[test]
#[ignore]
fn speculation_matches_log_plus_surviving_speculation_long() {
    for seed in 0..2_000 {
        if let Err(e) = run_case(seed, 200) {
            panic!("{e}");
        }
    }
}

/// Plan 30 §M9 (backup seed 607661): a sealed backup re-applies its
/// predecessor's tail with `apply_adopted_records`. The tail's outcome
/// rows — a journaled refusal, an inbox acknowledgement — touch no key,
/// and were applied but never journaled, so the log never carried them:
/// a later execution of the refused rid was no longer deduplicated
/// anywhere but here. They ride this tenure's journal now.
#[test]
fn an_adopted_tails_refusal_and_inbox_ack_are_journaled() {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(2);
    let refused = rid(40);
    let before = meta.journal_len().unwrap();
    meta.apply_adopted_records(
        &[LogRecord::Refused {
            rid: refused,
            code: Code::Exists,
        }],
        None,
    )
    .unwrap();
    let ack = LogRecord::InboxAck {
        epoch: 1,
        node: 3,
        n: 0,
        i: 0,
    };
    meta.apply_adopted_records(
        &[create("x", ino(41), 10), completed(rid(41)), ack.clone()],
        Some(rid(41)),
    )
    .unwrap();
    let txs = meta.journal_txs_from(0, 1000).unwrap();
    let rows: Vec<LogRecord> = txs.iter().flat_map(|t| t.records.clone()).collect();
    assert_eq!(
        meta.journal_len().unwrap() - before,
        4,
        "refusal, create, completion, inbox ack: {rows:?}"
    );
    assert!(rows.contains(&LogRecord::Refused {
        rid: refused,
        code: Code::Exists
    }));
    assert!(rows.contains(&ack));
    assert!(matches!(
        meta.completed_outcome(refused).unwrap(),
        Some(constellation_meta::CompletedOutcome::Refused { code: Code::Exists })
    ));
}

/// backup-crash-slow seed 601075: replies overtake each other. The
/// `Exists` reply to `create f0` (read before `rename f0 f1` on the
/// holder) arrived after that rename's shadow was installed here; the
/// hint put `f0` back on the renamed inode — `f0` and `f1` on one inode,
/// which no segment ever undid. A hint whose keys live speculation
/// touches is not installed (the refusal waits for the log instead).
#[test]
fn a_hint_is_not_installed_over_live_speculation_on_its_keys() {
    let meta = Meta::open_in_memory().unwrap();
    let a = ino(50);
    apply(&meta, 1, 1, &[create("f0", a, 10)]);
    let rename = LogRecord::Rename {
        parent: ROOT_INO,
        name: "f0".into(),
        new_parent: ROOT_INO,
        new_name: "f1".into(),
        time_ns: 11,
    };
    let op = MutateOp::Rename {
        parent: ROOT_INO,
        name: "f0".into(),
        new_parent: ROOT_INO,
        new_name: "f1".into(),
        noreplace: false,
    };
    assert!(meta
        .install_shadow(rid(51), 1, &op, &[rename, completed(rid(51))])
        .unwrap()
        .installed());
    let installed = meta
        .install_hint_from(Some(rid(52)), &[create("f0", a, 10)], shipped(3), 1, 0)
        .unwrap();
    assert_eq!(
        installed,
        HintInstall::Redundant,
        "the stale hint went in over the shadow"
    );
    assert!(meta.lookup(ROOT_INO, "f0").unwrap().is_none());
    assert_eq!(meta.lookup(ROOT_INO, "f1").unwrap().map(|e| e.ino), Some(a));
}

/// `chaos-soak-4` seed 42, `write_full_duel:wf293`: a requester's own
/// op whose accepted reply overtook the holder's pre-S3 stream. The
/// holder journaled another node's write to the inode (row 2–3) and
/// then this node's (rows 4–5); both became backup-durable together,
/// and the reply to this node was installed as a shadow before the
/// stream delivered row 2. The streamed transaction was then applied on
/// top of the shadow, and the stream's copy of this node's own
/// transaction was adopted in place, without re-applying it: the replica
/// kept the other node's write while the log (and every other replica)
/// ends on this node's. The segment skips streamed rows, so nothing ever
/// corrected it. A streamed transaction belongs *before* every shadow
/// the stream has not reached yet, and an adopted shadow at its stream
/// position.
#[test]
fn a_streamed_transaction_goes_under_a_shadow_whose_reply_overtook_it() {
    let a = ino(60);
    let mine = rid(61);
    let other = Rid {
        node: 3,
        incarnation: 1,
        seq: 1,
    };
    let t0 = constellation_fs_core::types::now_ns() + STAMP_MARGIN_NS;
    let seg1 = [create("wf", a, t0)];
    let theirs = [chmod(a, 0o600, t0 + 1), completed(other)];
    let ours = [chmod(a, 0o640, t0 + 2), completed(mine)];
    let seg2: Vec<LogRecord> = theirs.iter().chain(ours.iter()).cloned().collect();
    let op = MutateOp::Setattr {
        ino: a,
        mode: Some(0o640),
        uid: None,
        gid: None,
        size: None,
        atime_ns: None,
        mtime_ns: None,
    };

    let reference = Meta::open_in_memory().unwrap();
    apply(&reference, 1, 1, &seg1);
    apply(&reference, 2, 1, &seg2);
    let mode = |m: &Meta| m.getattr(a).unwrap().unwrap().mode & 0o7777;
    assert_eq!(mode(&reference), 0o640);

    let meta = Meta::open_in_memory().unwrap();
    apply(&meta, 1, 1, &seg1);
    assert!(meta
        .install_shadow(mine, 1, &op, &ours)
        .unwrap()
        .installed());
    assert_eq!(mode(&meta), 0o640, "read-your-writes");
    meta.install_streamed(1, HOLDER, 2, 3, &theirs).unwrap();
    assert_eq!(
        mode(&meta),
        0o640,
        "the streamed earlier write went over this node's later one"
    );
    meta.install_streamed(1, HOLDER, 4, 5, &ours).unwrap();
    assert_eq!(mode(&meta), 0o640, "the adopted shadow is not on top");
    meta.apply_segment_rows(2, 1, 5, &[2, 3, 4, 5], &[], &seg2, &TouchSet::default())
        .unwrap();
    assert!(!meta.has_outstanding_speculation());
    assert_eq!(mode(&meta), 0o640);
    assert_eq!(raw_ns(&meta), raw_ns(&reference));
}

/// EC2 campaign 4 B-2: git's loose object on a requester — `create tmp`,
/// `link tmp obj`, `unlink tmp`, each installed as a shadow before the
/// segment carrying the `create` arrives (the holder's ship is slower than
/// git's three syscalls on real S3). Applied on top of the shadows, the
/// segment re-created the inode with one link (the tmp name was gone),
/// its `link` found `obj` in place and added none, and its `unlink tmp`
/// dropped the inode: `obj` dangled on this replica, and on every fresh
/// node once this one published. The segment now goes in under the
/// shadows it overlaps (rolled back, then redone on top). Both as one
/// segment and as one per op.
#[test]
fn a_segment_under_a_git_objects_shadows_keeps_the_object() {
    for split in [false, true] {
        let meta = Meta::open_in_memory().unwrap();
        let x = ino(1);
        let c = vec![create("tmp", x, 10), completed(rid(1))];
        let l = vec![
            LogRecord::Link {
                ino: x,
                parent: ROOT_INO,
                name: "obj".into(),
                time_ns: 11,
            },
            completed(rid(2)),
        ];
        let u = vec![unlink("tmp", 12), completed(rid(3))];
        assert!(meta
            .install_shadow(rid(1), 1, &create_op("tmp", x), &c)
            .unwrap()
            .installed());
        assert!(meta
            .install_shadow(
                rid(2),
                1,
                &MutateOp::Link {
                    ino: x,
                    parent: ROOT_INO,
                    name: "obj".into()
                },
                &l
            )
            .unwrap()
            .installed());
        assert!(meta
            .install_shadow(
                rid(3),
                1,
                &MutateOp::Unlink {
                    parent: ROOT_INO,
                    name: "tmp".into()
                },
                &u
            )
            .unwrap()
            .installed());
        let a = meta.getattr(x).unwrap().expect("inode after shadows");
        assert_eq!(a.nlink, 1);
        if split {
            apply(&meta, 1, 1, &c);
            apply(&meta, 2, 1, &l);
            apply(&meta, 3, 1, &u);
        } else {
            let all: Vec<LogRecord> = c.iter().chain(&l).chain(&u).cloned().collect();
            apply(&meta, 1, 1, &all);
        }
        assert!(
            meta.lookup(ROOT_INO, "obj").unwrap().is_some(),
            "split {split}"
        );
        let a = meta
            .getattr(x)
            .unwrap()
            .unwrap_or_else(|| panic!("split {split}: inode gone"));
        assert_eq!(a.nlink, 1, "split {split}");
    }
}

/// EC2 campaign 4 B-2, on the root: its own git client's ops in a
/// delegated subtree are shadows here (the delegate executed them), and
/// the delegate's stream then brings the same transactions for the root
/// to append. Appending the `create` over the shadows of the `link` and
/// the `unlink` that followed it dropped the object's inode the same way.
#[test]
fn a_root_appending_a_delegates_git_object_keeps_the_object() {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    let gen = 5;
    let x = ino(1);
    let ops: Vec<(Rid, MutateOp, Vec<LogRecord>)> = vec![
        (
            rid(1),
            create_op("tmp", x),
            vec![create("tmp", x, 10), completed(rid(1))],
        ),
        (
            rid(2),
            MutateOp::Link {
                ino: x,
                parent: ROOT_INO,
                name: "obj".into(),
            },
            vec![
                LogRecord::Link {
                    ino: x,
                    parent: ROOT_INO,
                    name: "obj".into(),
                    time_ns: 11,
                },
                completed(rid(2)),
            ],
        ),
        (
            rid(3),
            MutateOp::Unlink {
                parent: ROOT_INO,
                name: "tmp".into(),
            },
            vec![unlink("tmp", 12), completed(rid(3))],
        ),
    ];
    for (r, op, recs) in &ops {
        assert!(meta
            .install_shadow_from(*r, 1, gen, op, &Default::default(), recs)
            .unwrap()
            .installed());
    }
    for (idx, (r, _, recs)) in ops.iter().enumerate() {
        // The delegate's row carries its own `Completed`.
        assert!(meta
            .apply_delegate_tx(
                recs,
                Some(*r),
                gen,
                idx as u64 + 1,
                constellation_meta::Position::ZERO
            )
            .unwrap());
        assert!(meta.lookup(ROOT_INO, "obj").unwrap().is_some() || idx == 0);
    }
    assert!(meta.lookup(ROOT_INO, "tmp").unwrap().is_none());
    assert!(meta.lookup(ROOT_INO, "obj").unwrap().is_some());
    let a = meta.getattr(x).unwrap().expect("the object's inode");
    assert_eq!(a.nlink, 1);
}

/// Plan 30 §M10 × §M9 (members follow a continuation epoch's stream): a
/// member installs the hold owner's streamed transactions ahead of the
/// log, including a manifest whose chunk is on another member only (in
/// an epoch nothing reaches S3 before the close). That manifest must stay
/// speculation until the segment carrying it lands — and it lands only
/// once its chunk is in S3 (the holder's ship plan defers it and stops
/// `through` below it; `store::held`). Meanwhile:
/// - the member publishes nothing (its outstanding speculation defers
///   every commit);
/// - a later transaction the holder shipped past it retires alone: the
///   out-of-order segment's `through` stops below the deferred one;
/// - if the chunk's owner never returns and a later epoch's segment comes
///   first (a takeover), the manifest is stranded and rolled back: the
///   member's namespace is the log's again.
#[test]
fn a_streamed_manifest_held_back_by_its_chunk_stays_speculation_until_it_ships() {
    let (f, g) = (ino(70), ino(71));
    let t0 = constellation_fs_core::types::now_ns() + STAMP_MARGIN_NS;
    let seg1 = [create("f", f, t0), create("g", g, t0 + 1)];
    let r_manifest = Rid {
        node: 3,
        incarnation: 1,
        seq: 1,
    };
    let r_chmod = Rid {
        node: 2,
        incarnation: 1,
        seq: 1,
    };
    let manifest_tx = [
        LogRecord::WriteManifest {
            ino: f,
            base_manifest: None,
            manifest: vec![0xAB; 24],
            size: 4096,
            time_ns: t0 + 2,
            mtime_ns: t0 + 2,
        },
        completed(r_manifest),
    ];
    let chmod_tx = [chmod(g, 0o600, t0 + 3), completed(r_chmod)];
    let basis = |m: &Meta| m.read_consistent(|snap| m.publish_basis_at(snap)).unwrap();

    // The log as it will read once the chunk is up: seq 2 is the chmod
    // the holder shipped past the deferred manifest, seq 3 the manifest.
    let shipped = Meta::open_in_memory().unwrap();
    apply(&shipped, 1, 1, &seg1);
    let only_chmod = Meta::open_in_memory().unwrap();
    apply(&only_chmod, 1, 1, &seg1);
    apply(&only_chmod, 2, 1, &chmod_tx);
    shipped
        .apply_segment_rows(2, 1, 0, &[4, 5], &[], &chmod_tx, &TouchSet::default())
        .unwrap();
    shipped
        .apply_segment_rows(3, 1, 5, &[2, 3], &[], &manifest_tx, &TouchSet::default())
        .unwrap();

    let member = |then_ship: bool| {
        let meta = Meta::open_in_memory().unwrap();
        apply(&meta, 1, 1, &seg1);
        // The holder's epoch journal: jseq 2–3 the manifest, 4–5 the chmod.
        meta.install_streamed(1, HOLDER, 2, 3, &manifest_tx)
            .unwrap();
        meta.install_streamed(1, HOLDER, 4, 5, &chmod_tx).unwrap();
        assert!(meta.has_outstanding_speculation());
        assert_eq!(basis(&meta), PublishBasis::Defer, "nothing published");
        // The holder ships the chmod ahead of the deferred manifest: its
        // `through` stops below jseq 2 (`journal_through_after`).
        meta.apply_segment_rows(2, 1, 1, &[4, 5], &[], &chmod_tx, &TouchSet::default())
            .unwrap();
        assert!(
            meta.has_outstanding_speculation(),
            "the deferred manifest was retired by a segment that did not carry it"
        );
        assert_eq!(basis(&meta), PublishBasis::Defer, "nothing published");
        assert!(meta.completed_position(r_manifest).unwrap().is_none());
        if then_ship {
            meta.apply_segment_rows(3, 1, 5, &[2, 3], &[], &manifest_tx, &TouchSet::default())
                .unwrap();
        } else {
            // Its chunk's owner never came back; another node took the
            // lease over (epoch 2) and its marker strands the epoch-1
            // speculation.
            meta.strand_below_epoch(2).unwrap();
        }
        meta
    };

    let meta = member(true);
    assert!(!meta.has_outstanding_speculation());
    assert_eq!(raw_ns(&meta), raw_ns(&shipped));

    let meta = member(false);
    assert!(!meta.has_outstanding_speculation());
    assert_eq!(
        raw_ns(&meta),
        raw_ns(&only_chmod),
        "the stranded manifest was not rolled back"
    );
}

/// Fix "capture under an epoch hold", `repair drop-held --remote`: the
/// chunk's owner never came back and the operator dropped the deferred
/// manifest on the holder (a conflict copy there; the rows leave its
/// journal). The holder's next segment, same epoch, ships *past* the
/// dropped rows — `through` beyond them, its rows not named — and the
/// member must roll its streamed copy back, not keep it as confirmed
/// (M9's first rule retired it by `through` alone, and the dropped write
/// stayed in the member's namespace for good). A later streamed
/// transaction on the same inode (its chmod) is rolled back with it and
/// comes back only through the log.
#[test]
fn a_streamed_transaction_the_tenure_ships_past_is_rolled_back() {
    let (f, g) = (ino(72), ino(73));
    let t0 = constellation_fs_core::types::now_ns() + STAMP_MARGIN_NS;
    let seg1 = [create("f", f, t0), create("g", g, t0 + 1)];
    let rid = |node: u64| Rid {
        node,
        incarnation: 1,
        seq: 1,
    };
    let manifest_tx = [
        LogRecord::WriteManifest {
            ino: f,
            base_manifest: None,
            manifest: vec![0xAB; 24],
            size: 4096,
            time_ns: t0 + 2,
            mtime_ns: t0 + 2,
        },
        completed(rid(3)),
    ];
    // Depends on the manifest (the same inode); requeued by rid on the
    // holder when the manifest is dropped, and re-journaled after.
    let chmod_f_tx = [chmod(f, 0o600, t0 + 3), completed(rid(2))];
    let chmod_g_tx = [chmod(g, 0o640, t0 + 4), completed(rid(4))];
    // What the holder ships after the drop: the unrelated chmod (its
    // rows 6–7, through 7: past the dropped 2–3 and the requeued 4–5).
    let replayed_chmod_f = [chmod(f, 0o600, t0 + 5), completed(rid(2))];

    let member = Meta::open_in_memory().unwrap();
    apply(&member, 1, 1, &seg1);
    member
        .install_streamed(1, HOLDER, 2, 3, &manifest_tx)
        .unwrap();
    member
        .install_streamed(1, HOLDER, 4, 5, &chmod_f_tx)
        .unwrap();
    member
        .install_streamed(1, HOLDER, 6, 7, &chmod_g_tx)
        .unwrap();
    assert_eq!(member.speculation_counts().unwrap().outstanding, 3);
    assert!(member.manifest(f).unwrap().is_some());

    member
        .apply_segment_rows(2, 1, 7, &[6, 7], &[], &chmod_g_tx, &TouchSet::default())
        .unwrap();
    assert!(
        member.manifest(f).unwrap().is_none(),
        "the dropped manifest stayed in the member's namespace"
    );
    assert_eq!(
        member.getattr(f).unwrap().unwrap().mode & 0o7777,
        0o644,
        "the chmod streamed after the dropped manifest was kept"
    );
    assert_eq!(member.getattr(g).unwrap().unwrap().mode & 0o7777, 0o640);
    assert!(
        !member.has_outstanding_speculation(),
        "{:?}",
        member.speculation_counts()
    );

    // The requeued chmod comes back through the log.
    member
        .apply_segment_rows(
            3,
            1,
            9,
            &[8, 9],
            &[],
            &replayed_chmod_f,
            &TouchSet::default(),
        )
        .unwrap();
    let expected = Meta::open_in_memory().unwrap();
    apply(&expected, 1, 1, &seg1);
    apply(&expected, 2, 1, &chmod_g_tx);
    apply(&expected, 3, 1, &replayed_chmod_f);
    assert_eq!(raw_ns(&member), raw_ns(&expected));
}

/// Fix "capture under an epoch hold": installing a streamed transaction
/// this replica already holds (the holder streams from its start again;
/// a restarted subscriber lost the cursor that skipped it) changes
/// nothing — flex-backup seed 1230's member re-applied `rename f2 f3`
/// after a later create had reused `f2`.
#[test]
fn a_streamed_transaction_installed_twice_is_installed_once() {
    let (f2, f3) = (ino(80), ino(81));
    let t0 = constellation_fs_core::types::now_ns() + STAMP_MARGIN_NS;
    let meta = Meta::open_in_memory().unwrap();
    apply(&meta, 1, 1, &[create("f2", f2, t0)]);
    let rename = [
        LogRecord::Rename {
            parent: ROOT_INO,
            name: "f2".into(),
            new_parent: ROOT_INO,
            new_name: "f3".into(),
            time_ns: t0 + 1,
        },
        completed(rid(1)),
    ];
    let recreate = [create("f2", f3, t0 + 2), completed(rid(2))];
    meta.install_streamed(1, HOLDER, 2, 3, &rename).unwrap();
    meta.install_streamed(1, HOLDER, 4, 5, &recreate).unwrap();
    assert_eq!(meta.streamed_tip(1).unwrap(), Some(5));
    let before = raw_ns(&meta);
    meta.install_streamed(1, HOLDER, 2, 3, &rename).unwrap();
    meta.install_streamed(1, HOLDER, 4, 5, &recreate).unwrap();
    assert_eq!(raw_ns(&meta), before, "installed twice");
    assert_eq!(meta.speculation_counts().unwrap().outstanding, 2);
    assert_eq!(
        MetaStore::lookup(&meta, ROOT_INO, "f3")
            .unwrap()
            .map(|e| e.ino),
        Some(f2),
        "the rename kept the inode it moved"
    );
    assert_eq!(meta.streamed_tip(2).unwrap(), None);
}

/// Fix "capture under an epoch hold": the log refuses a rid this node
/// holds a shadow of (the holder dropped the op: `repair drop-held`).
/// The shadow is rolled back and nothing is queued for replay — the
/// outcome is final and the holder's conflict copy is the artifact.
#[test]
fn a_refused_rid_in_the_log_rolls_its_shadow_back_without_a_replay() {
    let meta = Meta::open_in_memory().unwrap();
    let t0 = constellation_fs_core::types::now_ns() + STAMP_MARGIN_NS;
    apply(&meta, 1, 1, &[create("a", ino(90), t0)]);
    let r = rid(31);
    let records = [create("b", ino(91), t0 + 1), completed(r)];
    assert!(meta
        .install_shadow(r, 1, &create_op("b", ino(91)), &records)
        .unwrap()
        .installed());
    assert!(MetaStore::lookup(&meta, ROOT_INO, "b").unwrap().is_some());
    apply(
        &meta,
        2,
        1,
        &[LogRecord::Refused {
            rid: r,
            code: Code::Io,
        }],
    );
    assert!(
        MetaStore::lookup(&meta, ROOT_INO, "b").unwrap().is_none(),
        "the shadow's effect was kept although the log refused its rid"
    );
    let counts = meta.speculation_counts().unwrap();
    assert_eq!(
        (counts.outstanding, counts.pending_replay),
        (0, 0),
        "{counts:?}"
    );
    assert!(meta.pending_replays().unwrap().is_empty());
}

/// This node's write of `a`, answered by the holder and not in the log yet, with a
/// chunk that is not in S3 yet.
fn unshipped_write(meta: &Meta) -> (MutateOp, constellation_fs_core::types::Ino) {
    let (write, records) = write_of_a(meta);
    assert!(meta
        .install_shadow(rid(31), 1, &write, &records)
        .unwrap()
        .installed());
    (write, ino(90))
}

/// `a` in the log, and what this node writes to it, for the caller to run: the op,
/// and its records.
fn write_of_a(meta: &Meta) -> (MutateOp, [LogRecord; 2]) {
    meta.set_node_prefix(rid(31).node).unwrap();
    let t0 = constellation_fs_core::types::now_ns() + STAMP_MARGIN_NS;
    apply(meta, 1, 1, &[create("a", ino(90), t0)]);
    let chunk = replicix_chunkfmt::ChunkHash::of(b"mine");
    meta.add_pending_upload(&chunk, ino(90)).unwrap();
    let write = MutateOp::SetManifest {
        ino: ino(90),
        base_manifest: None,
        manifest: b"written".to_vec(),
        size: 4,
        mtime_ns: None,
        ctime_ns: None,
    };
    let records = [
        LogRecord::WriteManifest {
            ino: ino(90),
            base_manifest: None,
            manifest: b"written".to_vec(),
            size: 4,
            time_ns: t0 + 1,
            mtime_ns: t0 + 1,
        },
        completed(rid(31)),
    ];
    (write, records)
}

/// The op stays queued, for the drain to make its conflict copy of. Once it is
/// marked refused, the chunk that never reached S3 is to be looked for.
fn kept_for_its_copy(meta: &Meta, write: &MutateOp) {
    let queue = meta.pending_replays().unwrap();
    assert_eq!(queue.len(), 1, "the writer's content is forgotten");
    assert_eq!((queue[0].rid, &queue[0].op), (rid(31), write));
    let refusal = constellation_meta::Refusal {
        reason: "refused".into(),
        ts_unix: 7,
    };
    meta.mark_replay_refused(queue[0].queue_seq, refusal, true)
        .unwrap();
    let given_up = meta.replay_given_up(queue[0].queue_seq).unwrap().unwrap();
    assert_eq!(given_up.manifest, b"written");
    assert_eq!(
        given_up.lost,
        vec![replicix_chunkfmt::ChunkHash::of(b"mine")]
    );
}

/// An operator dropped this node's write on another node (`repair
/// drop-held`), and the log says so. This node wrote the content and may still
/// have it. Fails before: the write left the queue, and the content with it.
#[test]
fn a_dropped_write_stays_queued_at_its_writer() {
    let meta = Meta::open_in_memory().unwrap();
    let (write, file) = unshipped_write(&meta);

    let dropped = LogRecord::Refused {
        rid: rid(31),
        code: constellation_meta::DROPPED_CODE,
    };
    apply(&meta, 2, 1, &[dropped]);

    assert_eq!(meta.manifest(file).unwrap(), None, "the file is as it was");
    kept_for_its_copy(&meta, &write);
}

/// The same, when a takeover queued the write before the log said that it was
/// dropped. Fails before: nothing was looked for, and the copy could name a
/// chunk that is nowhere.
#[test]
fn a_write_queued_before_its_drop_is_known_is_looked_for_too() {
    let meta = Meta::open_in_memory().unwrap();
    let (write, _) = unshipped_write(&meta);
    assert_eq!(meta.strand_below_epoch(2).unwrap().shadows, 1);

    let dropped = LogRecord::Refused {
        rid: rid(31),
        code: constellation_meta::DROPPED_CODE,
    };
    apply(&meta, 2, 2, &[dropped]);

    kept_for_its_copy(&meta, &write);
}

/// The same, when the writer is the root and appends a delegate's refusal.
#[test]
fn a_dropped_write_stays_queued_at_a_root_that_wrote_it() {
    let meta = Meta::open_in_memory().unwrap();
    let (write, _) = unshipped_write(&meta);
    meta.set_holder_epoch(1);

    let dropped = LogRecord::Refused {
        rid: rid(31),
        code: constellation_meta::DROPPED_CODE,
    };
    assert!(meta
        .apply_delegate_tx(&[dropped], Some(rid(31)), 5, 1, Position::ZERO)
        .unwrap());

    kept_for_its_copy(&meta, &write);
}

/// The record of a drop, on another node, of the transaction `ident`, which is
/// [`write_of_a`]'s.
fn drop_of(ident: (u64, u64), fills: Vec<(u64, u64)>) -> LogRecord {
    LogRecord::DropHeld {
        ino: ino(90),
        chunks: vec![replicix_chunkfmt::ChunkHash::of(b"mine")],
        rolled_back: vec![(ident, Some(rid(31)))],
        fills,
        queued: Vec::new(),
    }
}

/// What the dropper ships once it made its own copy.
fn refusal_of_the_drop() -> LogRecord {
    LogRecord::Refused {
        rid: rid(31),
        code: constellation_meta::DROPPED_CODE,
    }
}

/// [`write_of_a`] run by this node as the holder of epoch 1, and confirmed by its
/// group. The first row of its transaction.
fn write_as_a_holder(meta: &Meta) -> (MutateOp, u64) {
    let (write, _) = write_of_a(meta);
    meta.set_holder_epoch(1);
    let _class = constellation_meta::PendingClass::set(RowCommit::ROOT_GROUP);
    constellation_meta::execute_mutate(meta, &write, Some(rid(31))).unwrap();
    let first = meta.journal_txs_from(1, usize::MAX).unwrap()[0].first;
    (write, first)
}

/// The writer was the holder, and its backup took over and dropped the write. The
/// writer keeps such a row for its successor, outside the queue. Fails before (mount
/// scenario `dropped-writer-returns`): the record of the drop took the row away, and
/// nothing named the content any more.
#[test]
fn a_dropped_write_of_a_former_holder_is_queued() {
    let meta = Meta::open_in_memory().unwrap();
    let (write, first) = write_as_a_holder(&meta);
    apply(&meta, 2, 2, &[LogRecord::TailFollows { prev_epoch: 1 }]);
    assert!(meta.pending_replays().unwrap().is_empty(), "premise");
    assert_eq!(meta.member_copy_rows_total().unwrap(), 1, "premise");

    apply(&meta, 3, 2, &[drop_of((1, first), Vec::new())]);
    kept_until_refused(&meta, &write, 4);
}

/// The same, when the former holder learns of the takeover, the drop and the refusal
/// at once. Fails before: the row was not kept, for the log had settled it.
#[test]
fn a_dropped_write_is_queued_when_all_of_it_comes_in_one_segment() {
    let meta = Meta::open_in_memory().unwrap();
    let (write, first) = write_as_a_holder(&meta);
    let dropped = drop_of((1, first), Vec::new());
    let takeover = LogRecord::TailFollows { prev_epoch: 1 };
    apply(&meta, 2, 2, &[takeover, dropped, refusal_of_the_drop()]);
    kept_for_its_copy(&meta, &write);
}

/// The writer's change came back to it in the holder's stream, and the holder
/// dropped it (mount scenario `epoch-member-dies-with-chunk`), whether the stream said so
/// before the log or not. Fails before: the change was taken back and forgotten.
#[test]
fn a_dropped_write_that_was_streamed_back_is_queued() {
    for by_stream in [false, true] {
        let meta = Meta::open_in_memory().unwrap();
        let (write, records) = write_of_a(&meta);
        let shadow = meta.install_shadow(rid(31), 1, &write, &records).unwrap();
        assert!(shadow.installed());
        let own = (0, 0);
        meta.install_streamed_committed(1, HOLDER, 2, 3, &records, true, own)
            .unwrap();
        let dropped = drop_of((1, 2), Vec::new());
        if by_stream {
            meta.install_streamed_committed(
                1,
                HOLDER,
                4,
                4,
                std::slice::from_ref(&dropped),
                true,
                own,
            )
            .unwrap();
            assert!(meta.pending_replays().unwrap().is_empty(), "too early");
        }
        apply(&meta, 2, 1, &[dropped]);
        kept_until_refused(&meta, &write, 3);
    }
}

/// The writer runs its changes itself, in a stream of its own, and the root dropped
/// one. Fails before: the row left the stream, and the content with it.
#[test]
fn a_dropped_write_of_a_streams_holder_is_queued() {
    const STREAM: u64 = 5;
    let meta = Meta::open_in_memory().unwrap();
    let (write, _) = write_of_a(&meta);
    let now = Now::same(0);
    let tag = Default::default();
    meta.delegate_execute(&write, Some(rid(31)), STREAM, Position::ZERO, &tag, now)
        .unwrap();
    apply(&meta, 2, 1, &[drop_of((1, 2), vec![(STREAM, 1)])]);
    kept_until_refused(&meta, &write, 3);
}

/// The root's drop of another file takes along a confirmed change of this node's stream. The root
/// is gone for good before it runs it again: the holder of the stream, and its backup, which
/// both had the change, name it once a later root's log has no outcome of it, and not if it has.
/// Fails before: both let it go without a word.
#[test]
fn a_change_of_a_stream_that_the_roots_drop_took_along_is_named() {
    a_change_that_the_roots_drop_took_is_named(false);
}

/// The same at the backup of the stream.
#[test]
fn a_change_of_a_stream_that_the_roots_drop_took_along_is_named_by_its_backup() {
    a_change_that_the_roots_drop_took_is_named(true);
}

fn a_change_that_the_roots_drop_took_is_named(backup: bool) {
    const STREAM: u64 = 5;
    let drop = LogRecord::DropHeld {
        ino: ino(91),
        chunks: vec![replicix_chunkfmt::ChunkHash::of(b"other")],
        rolled_back: vec![((1, 2), Some(rid(31)))],
        fills: vec![(STREAM, 1)],
        queued: Vec::new(),
    };
    for run_again in [false, true] {
        let meta = Meta::open_in_memory().unwrap();
        let (write, records) = write_of_a(&meta);
        if backup {
            let row = constellation_meta::DelegateTx {
                idx: 1,
                rid: Some(rid(31)),
                records: records[..1].to_vec(),
                deps: Position::ZERO,
            };
            meta.deleg_backup_append(STREAM, 0, &[row]).unwrap();
        } else {
            let (tag, now) = (Default::default(), Now::same(0));
            meta.delegate_execute(&write, Some(rid(31)), STREAM, Position::ZERO, &tag, now)
                .unwrap();
        }
        apply(&meta, 2, 1, std::slice::from_ref(&drop));
        assert_eq!(meta.kept_aside_count().unwrap(), 0, "too early");
        let done = if run_again { rid(31) } else { rid(32) };
        apply(&meta, 3, 3, &[records[0].clone(), completed(done)]);
        if backup {
            meta.deleg_backup_clear(STREAM).unwrap();
        }
        let named = u64::from(!run_again);
        let what = format!("backup {backup}, run again {run_again}");
        assert_eq!(meta.kept_aside_count().unwrap(), named, "{what}");
        // (With its content, not the request alone.)
        let kept = meta.aside_rids_for_tests().unwrap();
        assert_eq!(kept.contains(&rid(31)), !run_again, "{what}");
    }
}

/// This node has no copy of a change that a drop took out. A later root (or the same one) runs it
/// again and confirms it here, and is gone too. Its row gives this node the change: one entry is
/// left, with the content, whether the log has refused the request by then or does it later.
/// Fails before: the copy was taken for one from before the drop, and the request alone kept the
/// content out besides.
#[test]
fn a_copy_that_comes_later_takes_the_place_of_the_request_alone() {
    let refusal = || {
        let code = constellation_types::Code::Exists;
        [LogRecord::Refused { rid: rid(31), code }]
    };
    for (later_root, refused_first) in [(true, false), (true, true), (false, false)] {
        let what = format!("later root {later_root}, refused first {refused_first}");
        let meta = Meta::open_in_memory().unwrap();
        let drop = LogRecord::DropHeld {
            ino: ino(91),
            chunks: vec![replicix_chunkfmt::ChunkHash::of(b"other")],
            rolled_back: vec![((1, 2), Some(rid(31)))],
            fills: Vec::new(),
            queued: Vec::new(),
        };
        apply(&meta, 1, 1, &[drop]);
        if later_root {
            apply(&meta, 2, 2, &[create("b", ino(92), 10), completed(rid(32))]);
        }
        let listed = meta.kept_aside_count().unwrap();
        assert_eq!(listed, u64::from(later_root), "{what}: the request");
        assert_eq!(meta.kept_changes_count().unwrap(), 0, "{what}");

        let again = [create("a", ino(90), 10), completed(rid(31))];
        meta.install_streamed_committed(2, HOLDER, 5, 6, &again, true, (0, 0))
            .unwrap();
        meta.strand_for_takeover(3, &[], None).unwrap();
        let queued = meta.pending_replays().unwrap();
        assert_eq!((queued.len(), queued[0].rid), (1, rid(31)), "{what}: setup");
        if refused_first {
            apply(&meta, 3, 3, &refusal());
        }
        meta.forget_replay(queued[0].queue_seq).unwrap();
        if !later_root {
            assert_eq!(meta.held_for_others().unwrap().total(), 1, "{what}");
            apply(&meta, 2, 3, &[create("b", ino(92), 10), completed(rid(32))]);
        }
        let kept = meta.kept_aside().unwrap();
        assert_eq!(kept.len(), 1, "{what}: {kept:?}");
        let records = meta.kept_aside_records(&kept[0].id).unwrap().unwrap();
        assert_eq!(records, again, "{what}");

        if !refused_first {
            apply(&meta, 3, 3, &refusal());
        }
        let kept = meta.kept_aside().unwrap();
        assert!(
            matches!(&kept[..], [one] if one.refused),
            "{what}: {kept:?}"
        );
    }
}

/// The writer holds the change as the holder of a tenure that ended, and in its
/// queue, and its log is rebuilt in the middle: it is queued once. Fails before: with
/// the log rebuilt, the write was gone.
#[test]
fn a_dropped_write_is_queued_when_the_log_is_rebuilt() {
    for refused_too in [false, true] {
        for taken_over_before in [false, true] {
            let meta = Meta::open_in_memory().unwrap();
            let (write, first) = write_as_a_holder(&meta);
            let takeover = LogRecord::TailFollows { prev_epoch: 1 };
            if taken_over_before {
                apply(&meta, 2, 2, std::slice::from_ref(&takeover));
                assert_eq!(meta.member_copy_rows_total().unwrap(), 1, "premise");
            }
            let log = Meta::open_in_memory().unwrap();
            write_of_a(&log);
            apply(&log, 2, 2, &[takeover]);
            apply(&log, 3, 2, &[drop_of((1, first), Vec::new())]);
            if refused_too {
                apply(&log, 4, 2, &[refusal_of_the_drop()]);
            }
            meta.replace_ns_from_rebuilt(&log, &Default::default())
                .unwrap();
            refused_for_its_copy(&meta, &write);
        }
    }
}

/// A holder answered the write, and its drop is in the log, but not the refusal that
/// follows it. The dropper is gone, and the next holder knows nothing of the write.
/// Whether it waits in the queue by then or is queued by the takeover: it must not
/// run again. Fails before: it was queued to run.
#[test]
fn a_write_whose_drop_is_in_the_log_does_not_run_at_the_next_holder() {
    for queued_before in [false, true] {
        let meta = Meta::open_in_memory().unwrap();
        let (write, _) = unshipped_write(&meta);
        if queued_before {
            assert_eq!(meta.strand_below_epoch(2).unwrap().shadows, 1);
        }
        apply(&meta, 2, 2, &[drop_of((1, 2), Vec::new())]);
        if !queued_before {
            meta.strand_below_epoch(3).unwrap();
        }
        refused_for_its_copy(&meta, &write);
    }
}

/// One copy, whatever this node finds the write in, and however late: the member copy
/// and the queue at once, or the queue once more after the copy was made and the node
/// started again.
#[test]
fn a_dropped_write_is_queued_once() {
    let dir = tempfile::tempdir().unwrap();
    let meta = Meta::open(dir.path()).unwrap();
    let (write, first) = write_as_a_holder(&meta);
    apply(&meta, 2, 2, &[LogRecord::TailFollows { prev_epoch: 1 }]);
    let tag = Default::default();
    meta.queue_replay(rid(31), &write, &tag).unwrap();
    assert_eq!(meta.member_copy_rows_total().unwrap(), 1, "premise");
    let dropped = drop_of((1, first), Vec::new());
    apply(&meta, 3, 2, std::slice::from_ref(&dropped));
    refused_for_its_copy(&meta, &write);
    drop(meta);

    let meta = Meta::open(dir.path()).unwrap();
    refused_for_its_copy(&meta, &write);
    apply(&meta, 4, 2, std::slice::from_ref(&dropped));
    let queued = meta.pending_replays().unwrap();
    assert_eq!(queued.len(), 1);
    meta.forget_replay(queued[0].queue_seq).unwrap();
    drop(meta);

    let meta = Meta::open(dir.path()).unwrap();
    apply(&meta, 5, 2, &[dropped]);
    meta.queue_replay(rid(31), &write, &tag).unwrap();
    assert!(meta.pending_replays().unwrap().is_empty(), "a second copy");
}

/// The drop also rolls back changes that do not name the lost content. The dropper
/// runs them again: the writer makes no copy of them.
#[test]
fn a_write_that_a_drop_only_rolls_back_is_left_to_the_dropper() {
    let meta = Meta::open_in_memory().unwrap();
    let (_, first) = write_as_a_holder(&meta);
    apply(&meta, 2, 2, &[LogRecord::TailFollows { prev_epoch: 1 }]);
    let LogRecord::DropHeld {
        chunks,
        rolled_back,
        fills,
        queued,
        ..
    } = drop_of((1, first), Vec::new())
    else {
        unreachable!()
    };
    let of_another_file = LogRecord::DropHeld {
        ino: ino(91),
        chunks,
        rolled_back,
        fills,
        queued,
    };
    apply(&meta, 3, 2, &[of_another_file]);
    assert!(meta.pending_replays().unwrap().is_empty());
}

/// The dropper ran the change again after all: nothing is queued for it later.
#[test]
fn a_write_that_the_log_has_is_not_queued_for_its_drop() {
    let meta = Meta::open_in_memory().unwrap();
    let (_, first) = write_as_a_holder(&meta);
    apply(&meta, 2, 2, &[LogRecord::TailFollows { prev_epoch: 1 }]);
    let again = [drop_of((1, first), Vec::new()), completed(rid(31))];
    apply(&meta, 3, 2, &again[1..]);
    apply(&meta, 4, 2, &again[..1]);
    assert!(meta.pending_replays().unwrap().is_empty());
}

/// The write is queued once, as refused from the start: it cannot run any more.
fn refused_for_its_copy(meta: &Meta, write: &MutateOp) {
    let queue = meta.pending_replays().unwrap();
    assert_eq!(queue.len(), 1, "one entry: {queue:?}");
    assert!(queue[0].refused.is_some() && queue[0].dropped, "it can run");
    kept_for_its_copy(meta, write);
}

/// And it stays so when segment `seq` says what became of it.
fn kept_until_refused(meta: &Meta, write: &MutateOp, seq: u64) {
    refused_for_its_copy(meta, write);
    apply(meta, seq, 2, &[refusal_of_the_drop()]);
    refused_for_its_copy(meta, write);
}

/// Any other refusal of a write is final, as before.
#[test]
fn a_write_refused_for_another_reason_leaves_the_queue() {
    let meta = Meta::open_in_memory().unwrap();
    unshipped_write(&meta);
    let refused = LogRecord::Refused {
        rid: rid(31),
        code: constellation_meta::ABANDONED_CODE,
    };
    apply(&meta, 2, 1, &[refused]);
    assert!(meta.pending_replays().unwrap().is_empty());
}

/// Harness `concurrent-create-no-excl` (lost byte; `ENOENT` on the
/// loser's `fstat`): an `Exists` hint retires only once the log carries
/// what the holder had when it refused, not at the next segment. The
/// holder answered `create p19` with the last segment it had confirmed
/// shipped (1) plus its unshipped journal through row 5; segment 2 was
/// already on its way to S3, cut at row 3 — before the winner's `Create`
/// (row 4) was journaled. That segment also completes this node's own
/// write of `p18` from the round before, so applying it rewinds from that
/// shadow, rolling the hint back with it. Retired "at its floor" (2), the
/// hint was then dropped as carried by the segment, which it was not:
/// `p19`, open on this node, was gone from the replica until segment 3,
/// and a close meanwhile took it for unlinked and never published its
/// write.
#[test]
fn a_hint_outlives_a_segment_that_does_not_carry_its_entry() {
    let meta = Meta::open_in_memory().unwrap();
    let t0 = constellation_fs_core::types::now_ns() + STAMP_MARGIN_NS;
    let (p18, p19) = (ino(18), ino(19));
    apply(&meta, 1, 1, &[create("p18", p18, t0)]);
    let write = MutateOp::Setattr {
        ino: p18,
        mode: Some(0o600),
        uid: None,
        gid: None,
        size: None,
        atime_ns: None,
        mtime_ns: None,
    };
    let written = vec![chmod(p18, 0o600, t0 + 1), completed(rid(1))];
    assert!(meta
        .install_shadow(rid(1), 1, &write, &written)
        .unwrap()
        .installed());
    let refused_at = Position {
        seq: 1,
        pending: Some(JournalPos { epoch: 1, jseq: 5 }),
        ..Position::ZERO
    };
    let entry = create("p19", p19, t0 + 2);
    assert!(meta
        .install_hint_from(Some(rid(2)), std::slice::from_ref(&entry), refused_at, 1, 0)
        .unwrap()
        .installed());
    let present = |m: &Meta| {
        m.lookup(ROOT_INO, "p19").unwrap().map(|e| e.ino) == Some(p19)
            && m.getattr(p19).unwrap().is_some()
    };
    assert!(present(&meta));
    // Segment 2: journal rows 2..=3, this node's write of `p18`.
    let applied = meta
        .apply_segment_rows(2, 1, 3, &[2, 3], &[], &written, &TouchSet::default())
        .unwrap();
    assert_eq!(applied.retired, 1, "the shadow retires, the hint does not");
    assert!(
        present(&meta),
        "the hinted entry vanished under a segment that does not carry it"
    );
    assert!(meta.has_outstanding_speculation());
    // Segment 3: rows 4..=5, the winner's create (and its completion).
    let applied = meta
        .apply_segment_rows(
            3,
            1,
            5,
            &[4, 5],
            &[],
            &[entry, completed(rid(3))],
            &TouchSet::default(),
        )
        .unwrap();
    assert_eq!(applied.retired, 1);
    assert!(!meta.has_outstanding_speculation());
    assert!(present(&meta));
}

/// The supersession rule, locally (the authority sim's `flex-zero` seed
/// 1000 found it): a segment that changes a hinted entry *after* the
/// refusal's position — here, rows held back for their chunks keep its
/// journal position below the refusal's, so the hint has not been
/// reached — ends the hint all the same. Kept, the rewind of this node's
/// own write (completed by that segment) would redo the hint over the
/// later change and put the old name back.
fn a_later_change_of_a_hinted_name_ends_the_hint(later: LogRecord, renamed_to: Option<&str>) {
    let meta = Meta::open_in_memory().unwrap();
    let t0 = constellation_fs_core::types::now_ns() + STAMP_MARGIN_NS;
    let (p18, p19) = (ino(18), ino(19));
    apply(&meta, 1, 1, &[create("p18", p18, t0)]);
    let write = MutateOp::Setattr {
        ino: p18,
        mode: Some(0o600),
        uid: None,
        gid: None,
        size: None,
        atime_ns: None,
        mtime_ns: None,
    };
    let written = vec![chmod(p18, 0o600, t0 + 1), completed(rid(1))];
    assert!(meta
        .install_shadow(rid(1), 1, &write, &written)
        .unwrap()
        .installed());
    // Refused with the winner's create at journal row 5 of 6.
    let refused_at = Position {
        seq: 1,
        pending: Some(JournalPos { epoch: 1, jseq: 6 }),
        ..Position::ZERO
    };
    let entry = create("p19", p19, t0 + 2);
    assert!(meta
        .install_hint_from(Some(rid(2)), std::slice::from_ref(&entry), refused_at, 1, 0)
        .unwrap()
        .installed());
    assert_eq!(
        meta.lookup(ROOT_INO, "p19").unwrap().map(|e| e.ino),
        Some(p19)
    );
    // Segment 2: rows 2, 3 (this node's write), 5 (the create) and 7
    // (the later change); rows 4 and 6 are held back for their chunks,
    // so the tenure has shipped its journal only through row 3.
    let mut records = written.clone();
    records.push(entry);
    records.push(later);
    let applied = meta
        .apply_segment_rows(2, 1, 3, &[2, 3, 5, 7], &[], &records, &TouchSet::default())
        .unwrap();
    assert_eq!(applied.retired, 2, "the shadow and the superseded hint");
    assert!(!meta.has_outstanding_speculation());
    assert_eq!(
        meta.lookup(ROOT_INO, "p19").unwrap(),
        None,
        "the hint was redone over the later change of its name"
    );
    if let Some(to) = renamed_to {
        assert_eq!(meta.lookup(ROOT_INO, to).unwrap().map(|e| e.ino), Some(p19));
    }
    assert_eq!(
        meta.getattr(p18).unwrap().map(|a| a.mode & 0o777),
        Some(0o600)
    );
}

#[test]
fn a_later_unlink_of_a_hinted_name_ends_the_hint() {
    let t = constellation_fs_core::types::now_ns() + STAMP_MARGIN_NS + 10;
    a_later_change_of_a_hinted_name_ends_the_hint(unlink("p19", t), None);
}

#[test]
fn a_later_rename_of_a_hinted_name_ends_the_hint() {
    let t = constellation_fs_core::types::now_ns() + STAMP_MARGIN_NS + 10;
    a_later_change_of_a_hinted_name_ends_the_hint(
        LogRecord::Rename {
            parent: ROOT_INO,
            name: "p19".into(),
            new_parent: ROOT_INO,
            new_name: "q19".into(),
            time_ns: t,
        },
        Some("q19"),
    );
}

/// Plan 45 review: an `Exists` hint whose entry names an inode this
/// replica already holds under another name. The holder linked (or
/// renamed) `a` to `b`; before that segment arrived here, this node's
/// `create b` (`O_EXCL`) was refused with the entry, `Create { b, X }`.
/// Installed, the hint's create put a fresh inode record over `X` —
/// size 0, no manifest, `nlink` 1 — and covered its keys, so a `stat` or
/// `read` of either name answered from the reset inode at once (no
/// session wait) until the segment arrived. Such a hint is not installed:
/// the refusal is uncovered, and reads wait for the log.
fn a_hint_naming_a_held_inode_keeps_it(segment: LogRecord, names: &[&str], nlink: u32) {
    let t0 = constellation_fs_core::types::now_ns() + STAMP_MARGIN_NS;
    let x = ino(60);
    let (write, _) = write_manifest(x, 7, 100, t0 + 1);
    let first = [create("a", x, t0), write];
    let meta = Meta::open_in_memory().unwrap();
    apply(&meta, 1, 1, &first);
    let held = meta.getattr(x).unwrap().unwrap();
    assert_eq!((held.size, held.nlink), (100, 1));
    let installed = meta
        .install_hint_from(Some(rid(61)), &[create("b", x, t0)], shipped(2), 1, 0)
        .unwrap();
    let now = meta.getattr(x).unwrap().unwrap();
    assert_eq!(
        (now.size, now.nlink),
        (100, 1),
        "the hint reset the inode this replica holds (installed: {installed:?})"
    );
    assert!(meta.manifest(x).unwrap().is_some(), "the manifest is gone");
    assert_eq!(
        installed,
        HintInstall::Redundant,
        "a hint that cannot apply cleanly covers its keys"
    );
    assert!(meta.lookup(ROOT_INO, "b").unwrap().is_none());
    assert!(!meta.has_outstanding_speculation());

    apply(&meta, 2, 1, std::slice::from_ref(&segment));
    let after = meta.getattr(x).unwrap().unwrap();
    assert_eq!((after.size, after.nlink), (100, nlink));
    for name in names {
        assert_eq!(meta.lookup(ROOT_INO, name).unwrap().map(|e| e.ino), Some(x));
    }
    let reference = Meta::open_in_memory().unwrap();
    apply(&reference, 1, 1, &first);
    apply(&reference, 2, 1, &[segment]);
    assert_eq!(raw_ns(&meta), raw_ns(&reference), "the replica diverged");
}

#[test]
fn a_hint_for_a_second_hard_link_keeps_the_held_inode() {
    let t = constellation_fs_core::types::now_ns() + STAMP_MARGIN_NS + 10;
    a_hint_naming_a_held_inode_keeps_it(
        LogRecord::Link {
            ino: ino(60),
            parent: ROOT_INO,
            name: "b".into(),
            time_ns: t,
        },
        &["a", "b"],
        2,
    );
}

#[test]
fn a_hint_for_a_renamed_name_keeps_the_held_inode() {
    let t = constellation_fs_core::types::now_ns() + STAMP_MARGIN_NS + 10;
    a_hint_naming_a_held_inode_keeps_it(
        LogRecord::Rename {
            parent: ROOT_INO,
            name: "a".into(),
            new_parent: ROOT_INO,
            new_name: "b".into(),
            time_ns: t,
        },
        &["b"],
        1,
    );
}

/// Plan 45 follow-up (the authority sim's `backup-hot+links` seed 18): a
/// streamed `link` of an inode under a new name, and this node's shadow of
/// an `unlink` of the inode's other name the holder ran after it. Here the
/// shadow removed the inode (its only name on this replica); the streamed
/// link, judged disjoint from the unlink (an `Unlink` record names a name,
/// not the inode), went on top and was skipped ("link endpoint missing"),
/// and the replica lost the file the log keeps under `f1`. The shadow's
/// captured inode makes the two overlap: the link goes in under it.
#[test]
fn a_streamed_link_goes_under_a_shadowed_unlink_of_the_inodes_other_name() {
    let x = ino(70);
    let mine = rid(71);
    let other = Rid {
        node: 3,
        incarnation: 1,
        seq: 1,
    };
    let t0 = constellation_fs_core::types::now_ns() + STAMP_MARGIN_NS;
    let seg1 = [create("f0", x, t0)];
    let theirs = [
        LogRecord::Link {
            ino: x,
            parent: ROOT_INO,
            name: "f1".into(),
            time_ns: t0 + 1,
        },
        completed(other),
    ];
    let ours = [unlink("f0", t0 + 2), completed(mine)];
    let seg2: Vec<LogRecord> = theirs.iter().chain(ours.iter()).cloned().collect();
    let op = MutateOp::Unlink {
        parent: ROOT_INO,
        name: "f0".into(),
    };

    let reference = Meta::open_in_memory().unwrap();
    apply(&reference, 1, 1, &seg1);
    apply(&reference, 2, 1, &seg2);
    let names = |m: &Meta| {
        (
            m.lookup(ROOT_INO, "f0").unwrap().map(|e| e.ino),
            m.lookup(ROOT_INO, "f1").unwrap().map(|e| (e.ino, e.nlink)),
        )
    };
    assert_eq!(names(&reference), (None, Some((x, 1))));

    let meta = Meta::open_in_memory().unwrap();
    apply(&meta, 1, 1, &seg1);
    assert!(meta
        .install_shadow(mine, 1, &op, &ours)
        .unwrap()
        .installed());
    assert_eq!(names(&meta), (None, None), "read-your-writes");
    meta.install_streamed(1, HOLDER, 2, 3, &theirs).unwrap();
    assert_eq!(
        names(&meta),
        (None, Some((x, 1))),
        "the streamed link was lost under the shadowed unlink"
    );
    meta.install_streamed(1, HOLDER, 4, 5, &ours).unwrap();
    assert_eq!(names(&meta), (None, Some((x, 1))));
    meta.apply_segment_rows(2, 1, 5, &[2, 3, 4, 5], &[], &seg2, &TouchSet::default())
        .unwrap();
    assert!(!meta.has_outstanding_speculation());
    assert_eq!(raw_ns(&meta), raw_ns(&reference));
}

/// Plan 45 follow-up (the authority sim's `shared-dir-split+links` seed
/// 498): the root forwards an exchange to the delegate that owns the
/// names, installs the reply as a shadow, and later appends the
/// delegate's transaction for that same op from the stream. Every other
/// record re-applied over its own effect changes nothing, but an exchange
/// is its own inverse: the root swapped the names back and published
/// that. The record names the inodes it swapped, and a replica that finds
/// them swapped already has it.
#[test]
fn a_root_appending_a_delegates_exchange_over_its_shadow_swaps_once() {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    let gen = 5;
    let (a, b) = (ino(1), ino(2));
    apply(&meta, 1, 1, &[create("a", a, 10), create("b", b, 11)]);
    let op = MutateOp::Exchange {
        parent: ROOT_INO,
        name: "a".into(),
        new_parent: ROOT_INO,
        new_name: "b".into(),
    };
    let exchange = LogRecord::Exchange {
        parent: ROOT_INO,
        name: "a".into(),
        new_parent: ROOT_INO,
        new_name: "b".into(),
        time_ns: 12,
        ino: a,
        new_ino: b,
    };
    let names = |m: &Meta| {
        (
            m.lookup(ROOT_INO, "a").unwrap().map(|e| e.ino),
            m.lookup(ROOT_INO, "b").unwrap().map(|e| e.ino),
        )
    };
    assert!(meta
        .install_shadow_from(
            rid(1),
            1,
            gen,
            &op,
            &Default::default(),
            &[exchange.clone(), completed(rid(1))]
        )
        .unwrap()
        .installed());
    assert_eq!(names(&meta), (Some(b), Some(a)), "read-your-writes");
    assert!(meta
        .apply_delegate_tx(
            &[exchange.clone(), completed(rid(1))],
            Some(rid(1)),
            gen,
            1,
            constellation_meta::Position::ZERO
        )
        .unwrap());
    assert_eq!(
        names(&meta),
        (Some(b), Some(a)),
        "the appended exchange swapped the names back"
    );
}

/// Plan 45, review of the follow-ups: the hint's held-inode rule must see
/// an inode this replica's own speculation took the last local name of.
/// The holder linked `a` to `b` and had not shipped it; this node's
/// `unlink a` was accepted against a base without the link and installed
/// as a shadow, which orphaned `X` here. Its `create b` (`O_EXCL`) was
/// then refused with `Create { b, X }`: installed, the hint wrote a fresh
/// `X` (size 0, no manifest) and covered `b`, so a read of `b` answered
/// an empty file the holder never had.
#[test]
fn a_hint_for_the_other_name_of_an_inode_a_shadow_unlinked_is_not_installed() {
    let t0 = constellation_fs_core::types::now_ns() + STAMP_MARGIN_NS;
    let x = ino(60);
    let (write, _) = write_manifest(x, 7, 100, t0 + 1);
    let meta = Meta::open_in_memory().unwrap();
    apply(&meta, 1, 1, &[create("a", x, t0), write]);
    let op = MutateOp::Unlink {
        parent: ROOT_INO,
        name: "a".into(),
    };
    assert!(meta
        .install_shadow_from(
            rid(1),
            1,
            0,
            &op,
            &Default::default(),
            &[unlink("a", t0 + 3), completed(rid(1))]
        )
        .unwrap()
        .installed());
    let installed = meta
        .install_hint_from(Some(rid(61)), &[create("b", x, t0)], shipped(3), 1, 0)
        .unwrap();
    let size = meta
        .lookup(ROOT_INO, "b")
        .unwrap()
        .and_then(|e| meta.getattr(e.ino).unwrap())
        .map(|a| a.size);
    assert_eq!(
        installed,
        HintInstall::Redundant,
        "the hint went in over the shadowed unlink: `b` reads size {size:?}"
    );
    assert_eq!(size, None);

    // The log: the link, then the unlink. Every name and byte converges.
    let link = LogRecord::Link {
        ino: x,
        parent: ROOT_INO,
        name: "b".into(),
        time_ns: t0 + 2,
    };
    apply(&meta, 2, 1, &[link, unlink("a", t0 + 3), completed(rid(1))]);
    assert!(!meta.has_outstanding_speculation());
    assert_eq!(meta.lookup(ROOT_INO, "b").unwrap().map(|e| e.ino), Some(x));
    let after = meta.getattr(x).unwrap().unwrap();
    assert_eq!((after.size, after.nlink), (100, 1));
}

/// Plan 45 §12, integrity item O1 (review of the follow-ups): a root
/// appended a delegate's transaction by rid (`Meta::apply_delegate_tx`)
/// on top of everything it held, also when a live shadow of that same
/// rid sat under later shadows. `install_streamed` adopts such a shadow
/// in place; this path re-applied the records over the later ops. The
/// exchange's "swapped already" skip (`LogRecord::Exchange`) only
/// caught the immediate repeat: a second exchange of the pair shadowed
/// in between made the first apply again.
#[test]
fn o1_a_root_appending_an_exchange_under_a_later_shadow_keeps_their_order() {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    let (x, y) = (ino(1), ino(2));
    apply(&meta, 1, 1, &[create("a", x, 10), create("b", y, 11)]);
    let exchange = |i: u64, j: u64, t: i64| LogRecord::Exchange {
        parent: ROOT_INO,
        name: "a".into(),
        new_parent: ROOT_INO,
        new_name: "b".into(),
        time_ns: t,
        ino: i,
        new_ino: j,
    };
    let op = MutateOp::Exchange {
        parent: ROOT_INO,
        name: "a".into(),
        new_parent: ROOT_INO,
        new_name: "b".into(),
    };
    let (e1, e2) = (exchange(x, y, 12), exchange(y, x, 13));
    for (r, e) in [(1, &e1), (2, &e2)] {
        assert!(meta
            .install_shadow_from(
                rid(r),
                1,
                5,
                &op,
                &Default::default(),
                &[e.clone(), completed(rid(r))]
            )
            .unwrap()
            .installed());
    }
    meta.apply_delegate_tx(
        &[e1.clone(), completed(rid(1))],
        Some(rid(1)),
        5,
        1,
        constellation_meta::Position::ZERO,
    )
    .unwrap();
    let names = (
        meta.lookup(ROOT_INO, "a").unwrap().map(|e| e.ino),
        meta.lookup(ROOT_INO, "b").unwrap().map(|e| e.ino),
    );
    assert_eq!(names, (Some(x), Some(y)), "both exchanges are in effect");
}

/// O1 for a rename: the root's shadow of `rename a b` (rid 1), then of
/// `create a` (rid 2, a new inode); the delegate's transaction of rid 1
/// appended on top moved the new `a` over `b` and lost the renamed file.
#[test]
fn o1_a_root_appending_a_rename_under_a_later_shadow_keeps_their_order() {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    let (x, y) = (ino(1), ino(2));
    apply(&meta, 1, 1, &[create("a", x, 10)]);
    let rename = LogRecord::Rename {
        parent: ROOT_INO,
        name: "a".into(),
        new_parent: ROOT_INO,
        new_name: "b".into(),
        time_ns: 12,
    };
    let rename_op = MutateOp::Rename {
        parent: ROOT_INO,
        name: "a".into(),
        new_parent: ROOT_INO,
        new_name: "b".into(),
        noreplace: false,
    };
    assert!(meta
        .install_shadow_from(
            rid(1),
            1,
            5,
            &rename_op,
            &Default::default(),
            &[rename.clone(), completed(rid(1))]
        )
        .unwrap()
        .installed());
    assert!(meta
        .install_shadow_from(
            rid(2),
            1,
            5,
            &create_op("a", y),
            &Default::default(),
            &[create("a", y, 13), completed(rid(2))]
        )
        .unwrap()
        .installed());
    meta.apply_delegate_tx(
        &[rename.clone(), completed(rid(1))],
        Some(rid(1)),
        5,
        1,
        constellation_meta::Position::ZERO,
    )
    .unwrap();
    let names = (
        meta.lookup(ROOT_INO, "a").unwrap().map(|e| e.ino),
        meta.lookup(ROOT_INO, "b").unwrap().map(|e| e.ino),
    );
    assert_eq!(names, (Some(y), Some(x)));
}

/// O1, the shape without a rewind: nothing the root installed after its
/// shadow touches the shadow's keys, so the append takes the shadow's
/// place by rid and goes at the end. Before: the shadow stayed live
/// under the appended row (two copies of one op's effect, the shadow
/// stranded and queued for replay at the next takeover).
#[test]
fn o1_a_root_appending_over_its_own_shadow_takes_the_shadows_place() {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    let (x, y) = (ino(1), ino(2));
    for (r, name, i, t) in [(1, "a", x, 10), (2, "c", y, 11)] {
        assert!(meta
            .install_shadow_from(
                rid(r),
                1,
                5,
                &create_op(name, i),
                &Default::default(),
                &[create(name, i, t), completed(rid(r))]
            )
            .unwrap()
            .installed());
    }
    assert!(meta
        .apply_delegate_tx(
            &[create("a", x, 10), completed(rid(1))],
            Some(rid(1)),
            5,
            1,
            constellation_meta::Position::ZERO,
        )
        .unwrap());
    let counts = meta.speculation_counts().unwrap();
    assert_eq!(
        (counts.outstanding, counts.local),
        (1, 1),
        "the shadow of rid 1 became the appended row"
    );
    assert_eq!(meta.lookup(ROOT_INO, "a").unwrap().map(|e| e.ino), Some(x));
    assert_eq!(meta.lookup(ROOT_INO, "c").unwrap().map(|e| e.ino), Some(y));
    // A takeover strands the shadow of rid 2 only: rid 1 is the
    // generation's appended row now, not this node's speculation.
    meta.strand_below_epoch(2).unwrap();
    let queued: Vec<Rid> = meta
        .pending_replays()
        .unwrap()
        .iter()
        .map(|s| s.rid)
        .collect();
    assert_eq!(queued, vec![rid(2)]);
    assert_eq!(meta.lookup(ROOT_INO, "a").unwrap().map(|e| e.ino), Some(x));
    assert!(meta.lookup(ROOT_INO, "c").unwrap().is_none());
}

/// O1 with the root's own row between the shadows: `rename a b` shadowed
/// (rid 1), the root's own `create z` journaled, `create a` shadowed
/// (rid 2), then rid 1's append. The rewind redoes `create z` first, the
/// append after it (its journal rows are the newest: captured rows'
/// `spec_seq`s must rise with journal order) and the later shadow on
/// top. Shipping `z` alone and then a takeover's strand must leave the
/// log's state plus the appended row: `b` is the renamed file, `z`
/// stays, the new `a` is gone with its shadow.
#[test]
fn o1_a_root_appending_under_its_own_rows_keeps_the_journal_order() {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    let (x, y, z) = (ino(1), ino(2), ino(3));
    apply(&meta, 1, 1, &[create("a", x, 10)]);
    let rename = LogRecord::Rename {
        parent: ROOT_INO,
        name: "a".into(),
        new_parent: ROOT_INO,
        new_name: "b".into(),
        time_ns: 12,
    };
    let rename_op = MutateOp::Rename {
        parent: ROOT_INO,
        name: "a".into(),
        new_parent: ROOT_INO,
        new_name: "b".into(),
        noreplace: false,
    };
    assert!(meta
        .install_shadow_from(
            rid(1),
            1,
            5,
            &rename_op,
            &Default::default(),
            &[rename.clone(), completed(rid(1))]
        )
        .unwrap()
        .installed());
    execute_mutate(&meta, &create_op("z", z), Some(rid(10))).unwrap();
    assert!(meta
        .install_shadow_from(
            rid(2),
            1,
            5,
            &create_op("a", y),
            &Default::default(),
            &[create("a", y, 13), completed(rid(2))]
        )
        .unwrap()
        .installed());
    assert!(meta
        .apply_delegate_tx(
            &[rename.clone(), completed(rid(1))],
            Some(rid(1)),
            5,
            1,
            constellation_meta::Position::ZERO,
        )
        .unwrap());
    let names = |m: &Meta| ["a", "b", "z"].map(|n| m.lookup(ROOT_INO, n).unwrap().map(|e| e.ino));
    assert_eq!(names(&meta), [Some(y), Some(x), Some(z)]);
    let counts = meta.speculation_counts().unwrap();
    assert_eq!((counts.outstanding, counts.local), (1, 2));
    // Ship the root's own `create z` (the journal's first transaction).
    let (_, batch) = meta.take_journal_grouped(1).unwrap().pop().unwrap();
    assert!(batch
        .iter()
        .any(|(_, rec)| matches!(rec, LogRecord::Create { name, .. } if name == "z")));
    let seqs: Vec<u64> = batch.iter().map(|(s, _)| *s).collect();
    meta.ack_journal_rows_at(&seqs, 2).unwrap();
    meta.strand_below_epoch(2).unwrap();
    assert_eq!(names(&meta), [None, Some(x), Some(z)]);
    let queued: Vec<Rid> = meta
        .pending_replays()
        .unwrap()
        .iter()
        .map(|s| s.rid)
        .collect();
    assert_eq!(queued, vec![rid(2)]);
}

/// Plan 45 §12 M2: the root forwarded `create a` (rid 1) to the delegate of
/// generation 5 and installed its acceptance as a shadow, then shadowed
/// `create c` (rid 2) in the same directory. `repair drop-held` on the
/// delegate let rid 1's transaction go and journaled `Refused { rid 1 }`,
/// which the root appends. The refused op's effect never reaches the log:
/// the shadow is stranded by rid (rolled back, the later shadow redone on
/// top, no replay queued), as the segment path strands a refused rid's
/// shadow. Before, the shadow stayed live under the journaled refusal and
/// the refusal's ship retired it in place: `a` stayed in the root's
/// replica for good.
#[test]
fn m2_a_root_appending_a_refusal_strands_its_own_shadow_of_the_rid() {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    let (x, y) = (ino(1), ino(2));
    for (r, name, i, t) in [(1, "a", x, 10), (2, "c", y, 11)] {
        assert!(meta
            .install_shadow_from(
                rid(r),
                1,
                5,
                &create_op(name, i),
                &Default::default(),
                &[create(name, i, t), completed(rid(r))]
            )
            .unwrap()
            .installed());
    }
    assert!(meta
        .apply_delegate_tx(
            &[LogRecord::Refused {
                rid: rid(1),
                code: Code::Io,
            }],
            Some(rid(1)),
            5,
            1,
            constellation_meta::Position::ZERO,
        )
        .unwrap());
    let names = |m: &Meta| ["a", "c"].map(|n| m.lookup(ROOT_INO, n).unwrap().map(|e| e.ino));
    assert_eq!(
        names(&meta),
        [None, Some(y)],
        "the refused op's effect is gone, the later shadow stays"
    );
    assert!(matches!(
        meta.completed_outcome(rid(1)).unwrap(),
        Some(constellation_meta::CompletedOutcome::Refused { code: Code::Io })
    ));
    assert!(
        meta.pending_replays().unwrap().is_empty(),
        "the refusal is final: nothing is queued for replay"
    );
    let counts = meta.speculation_counts().unwrap();
    assert_eq!(
        (counts.outstanding, counts.local),
        (1, 1),
        "rid 2's shadow and the refusal's row"
    );
    // Ship the refusal: rid 2's shadow stays (its op is still the
    // delegate's), and nothing brings `a` back.
    let (_, batch) = meta.take_journal_grouped(1).unwrap().pop().unwrap();
    let seqs: Vec<u64> = batch.iter().map(|(s, _)| *s).collect();
    meta.ack_journal_rows_at(&seqs, 1).unwrap();
    assert_eq!(names(&meta), [None, Some(y)]);
    assert_eq!(meta.speculation_counts().unwrap().outstanding, 1);
}

/// Plan 45 §12 O1, the stream's side (`delegated-backup+links+stalebase`
/// seed 138): a replay of a stranded op answered by the holder's dedup
/// (`Accepted` with no records: the rid was done there, at a position this
/// replica lacks) installs a shadow that carries no effect. The holder's
/// stream then brings the transaction, and `install_streamed` adopted the
/// shadow by rid as the transaction's effect, which was never applied here;
/// the segment skipped the confirmed rows, and the replica lacked the file
/// for good. The shadow is adopted as this node's own op, but the
/// transaction's records are applied.
#[test]
fn a_streamed_transaction_does_not_adopt_a_shadow_that_lacks_its_effect() {
    let meta = Meta::open_in_memory().unwrap();
    let x = ino(1);
    let t0 = constellation_fs_core::types::now_ns() + STAMP_MARGIN_NS;
    let tx = [create("a", x, t0), completed(rid(1))];
    // The dedup reply: accepted, nothing to apply.
    assert!(meta
        .install_shadow(rid(1), 1, &create_op("a", x), &[])
        .unwrap()
        .installed());
    assert!(meta.lookup(ROOT_INO, "a").unwrap().is_none());
    meta.install_streamed(1, HOLDER, 1, 2, &tx).unwrap();
    assert_eq!(
        meta.lookup(ROOT_INO, "a").unwrap().map(|e| e.ino),
        Some(x),
        "the streamed transaction's create is applied"
    );
    assert_eq!(meta.speculation_counts().unwrap().outstanding, 1);
    // The segment confirms the rows: the entry stays, nothing is left
    // outstanding, and a takeover afterwards strands nothing.
    meta.apply_segment_rows(1, 1, 2, &[1, 2], &[], &tx, &TouchSet::default())
        .unwrap();
    assert_eq!(meta.lookup(ROOT_INO, "a").unwrap().map(|e| e.ino), Some(x));
    assert!(!meta.has_outstanding_speculation());
    let reference = Meta::open_in_memory().unwrap();
    apply(&reference, 1, 1, &tx);
    assert_eq!(raw_ns(&meta), raw_ns(&reference));
}

/// A shadow whose records skip on this replica (a stale-base reply: the
/// sequencer evaluated the exchange where `f3` existed, this replica lacks
/// it) is not installed. Installed, the entry would stand for an effect the
/// replica does not show, and the client would cover the keys with it (a
/// read of `f3` right after its own acknowledged exchange saw it absent:
/// `delegated-backup+links-local+stalebase` seeds 464 and 1911). Nothing
/// stays behind: no entry, no namespace change.
#[test]
fn a_shadow_whose_records_do_not_apply_is_not_installed() {
    let meta = Meta::open_in_memory().unwrap();
    let (f1, f3) = (ino(1), ino(3));
    apply(&meta, 1, 1, &[create("f1", f1, 10)]);
    let before = raw_ns(&meta);
    let op = MutateOp::Exchange {
        parent: ROOT_INO,
        name: "f1".into(),
        new_parent: ROOT_INO,
        new_name: "f3".into(),
    };
    let exchange = LogRecord::Exchange {
        parent: ROOT_INO,
        name: "f1".into(),
        new_parent: ROOT_INO,
        new_name: "f3".into(),
        time_ns: 12,
        ino: f1,
        new_ino: f3,
    };
    let outcome = meta
        .install_shadow(rid(1), 1, &op, &[exchange, completed(rid(1))])
        .unwrap();
    assert_eq!(outcome, ShadowInstall::Unapplied);
    assert_eq!(meta.speculation_counts().unwrap().outstanding, 0);
    assert!(!meta.has_outstanding_speculation());
    assert_eq!(raw_ns(&meta), before, "the namespace is unchanged");
    assert_eq!(
        meta.lookup(ROOT_INO, "f1").unwrap().map(|e| e.ino),
        Some(f1)
    );
    assert!(meta.lookup(ROOT_INO, "f3").unwrap().is_none());
    assert!(meta.completed_position(rid(1)).unwrap().is_none());
}

/// The hint of an `Exists` refusal whose records skip on this replica is
/// not installed either, and says so: [`HintInstall::Unapplied`], not the
/// `Redundant` of a refusal the replica has already. Nothing stays behind.
#[test]
fn a_hint_whose_records_do_not_apply_is_not_installed() {
    let meta = Meta::open_in_memory().unwrap();
    let (f1, f3) = (ino(1), ino(3));
    apply(&meta, 1, 1, &[create("f1", f1, 10)]);
    let before = raw_ns(&meta);
    let exchange = LogRecord::Exchange {
        parent: ROOT_INO,
        name: "f1".into(),
        new_parent: ROOT_INO,
        new_name: "f3".into(),
        time_ns: 12,
        ino: f1,
        new_ino: f3,
    };
    let outcome = meta
        .install_hint_from(Some(rid(1)), &[exchange], shipped(3), 1, 0)
        .unwrap();
    assert_eq!(outcome, HintInstall::Unapplied);
    assert_eq!(meta.speculation_counts().unwrap().outstanding, 0);
    assert!(!meta.has_outstanding_speculation());
    assert_eq!(raw_ns(&meta), before, "the namespace is unchanged");
    assert!(meta.lookup(ROOT_INO, "f3").unwrap().is_none());
}

/// ADR-59 part B (drop contiguity), review MUST-1: a deposed root's strand of
/// an appended stream row takes the generation's log index back only below the
/// first position the log does not carry. Here the log carries row 1 (shipped)
/// and a `DropHeld` that fills index 2 (the record of a drop that rolled the
/// appended row back, shipped before the deposition); the strand of row 2 must
/// leave the index, and the session's stream, at 2: lowered to 1, this node,
/// re-elected, would inherit the stream with its cursor at 1 and wait for a
/// row 2 that never comes. Fails on the parent: both go back to 1.
#[test]
fn a_strand_keeps_a_stream_index_the_log_fills() {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    let append = |i: u64| {
        let name = ["a", "b"][i as usize - 1];
        meta.apply_delegate_tx(
            &[create(name, ino(i), 10 + i as i64), completed(rid(i))],
            Some(rid(i)),
            5,
            i,
            Position::ZERO,
        )
        .unwrap();
        meta.session().note_stream(5, i);
    };
    append(1);
    let rows: Vec<u64> = meta
        .take_journal_grouped(10_000)
        .unwrap()
        .into_iter()
        .flat_map(|(_, b)| b)
        .map(|(seq, _)| seq)
        .collect();
    meta.ack_journal_rows_at(&rows, 1).unwrap();
    append(2);
    assert_eq!(meta.log_stream_idx(5).unwrap(), 2);
    let row2 = meta
        .journal_txs_from(1, 1000)
        .unwrap()
        .into_iter()
        .find(|t| t.origin == (5, 2))
        .expect("row 2 is in the journal")
        .first;
    assert!(meta
        .own_drop_segment(
            1,
            &[LogRecord::DropHeld {
                ino: 9,
                chunks: Vec::new(),
                rolled_back: vec![((1, row2), Some(rid(2)))],
                fills: vec![(5, 2)],
                queued: Vec::new(),
            }],
            &[row2 + 1],
        )
        .unwrap());
    assert!(
        meta.number_dropped_for_tests(1, row2),
        "row 2 ({row2}) is not retired"
    );
    meta.strand_deposed(2).unwrap();
    assert_eq!(meta.journal_len().unwrap(), 0);
    assert_eq!(
        meta.log_stream_idx(5).unwrap(),
        2,
        "the strand took back an index the log fills"
    );
    assert_eq!(meta.session().stream_applied(5), 2);
}

/// Plan 46 M1.2 step 7 (c3-spec §6.1, D12): a deposed root keeps the delegate
/// rows it appended as a member copy of their generation
/// (`backup_tail[DELEG_BACKUP_BASE + gen]`, verbatim), in the strand's own
/// transaction: rolled back from the namespace, out of the journal, the
/// generation's log index retracted, nothing queued for replay (a queued
/// copy is a second executable copy of the rid, and `MutateOp::Records`
/// carries no check).
#[test]
fn a_deposed_root_keeps_appended_delegate_rows_as_a_member_copy() {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    for i in 1..=2u64 {
        let name = ["a", "b"][i as usize - 1];
        meta.apply_delegate_tx(
            &[create(name, ino(i), 10 + i as i64), completed(rid(i))],
            Some(rid(i)),
            5,
            i,
            Position::ZERO,
        )
        .unwrap();
    }
    assert_eq!(meta.log_stream_idx(5).unwrap(), 2);
    let stranded = meta.strand_deposed(2).unwrap();
    assert_eq!(stranded.deleg_member_copied, 2);
    assert_eq!(stranded.locals, 0, "nothing is queued");
    assert_eq!(meta.journal_len().unwrap(), 0);
    assert_eq!(meta.uncaptured_tx_count().unwrap(), 0);
    assert_eq!(meta.log_stream_idx(5).unwrap(), 0, "the log index retracts");
    assert!(meta.lookup(ROOT_INO, "a").unwrap().is_none());
    assert!(meta.lookup(ROOT_INO, "b").unwrap().is_none());
    assert!(meta.pending_replays().unwrap().is_empty());
    assert_eq!(meta.completed_position(rid(1)).unwrap(), None);
    let tail = meta.deleg_backup_tail(5).unwrap();
    assert_eq!(tail.iter().map(|t| t.idx).collect::<Vec<_>>(), vec![1, 2]);
    assert_eq!(tail[0].rid, Some(rid(1)));
    assert_eq!(
        tail[0].records,
        vec![create("a", ino(1), 11), completed(rid(1))]
    );
    assert_eq!(
        tail[1].records,
        vec![create("b", ino(2), 12), completed(rid(2))]
    );
    assert!(meta.deleg_backup_holds_any(5).unwrap());
    // The rows left the namespace while the log lacks them: a read of their
    // keys waits for the re-ship (the sim's `sticky-root-designee-inbox`
    // seed 745: a client read its own acknowledged rename's name absent right
    // after the deposition), until the generation's copy is cleared.
    let a = [constellation_meta::ReadKey::Dentry(ROOT_INO, "a".into())];
    let other = [constellation_meta::ReadKey::Dentry(ROOT_INO, "z".into())];
    assert!(
        meta.member_copy_touches(&a),
        "the rolled-back row holds reads"
    );
    assert!(!meta.member_copy_touches(&other));
    meta.deleg_backup_clear(5).unwrap();
    assert!(!meta.member_copy_touches(&a), "the clear releases the hold");
}

/// ADR-57 (H5): a deposed root's hold on a delegate row ends with the row, not
/// with the generation: the segment that re-ships `(gen, idx)` raises the
/// generation's log index, and the holds at or below it go in that
/// transaction. The generation is still running (its copy stays).
#[test]
fn a_reship_of_a_delegate_row_releases_its_hold_before_the_generation_ends() {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    for i in 1..=2u64 {
        let name = ["a", "b"][i as usize - 1];
        meta.apply_delegate_tx(
            &[create(name, ino(i), 10 + i as i64), completed(rid(i))],
            Some(rid(i)),
            5,
            i,
            Position::ZERO,
        )
        .unwrap();
    }
    meta.strand_deposed(2).unwrap();
    let a = [constellation_meta::ReadKey::Dentry(ROOT_INO, "a".into())];
    let b = [constellation_meta::ReadKey::Dentry(ROOT_INO, "b".into())];
    assert!(meta.member_copy_touches(&a) && meta.member_copy_touches(&b));
    // The successor's segment carries row 1 of generation 5.
    meta.apply_segment_rows(
        1,
        2,
        2,
        &[1, 2],
        &[(5, 1)],
        &[create("a", ino(1), 11), completed(rid(1))],
        &TouchSet::default(),
    )
    .unwrap();
    assert!(meta.lookup(ROOT_INO, "a").unwrap().is_some());
    assert!(!meta.member_copy_touches(&a), "row 1 is back");
    assert!(meta.member_copy_touches(&b), "row 2 is not");
    assert!(meta.deleg_backup_holds_any(5).unwrap());
    meta.apply_segment_rows(
        2,
        2,
        4,
        &[3, 4],
        &[(5, 2)],
        &[create("b", ino(2), 12), completed(rid(2))],
        &TouchSet::default(),
    )
    .unwrap();
    assert!(!meta.member_copy_touches(&b), "row 2 is back");
}

/// The delegate's own execution of generation 5 under a lease epoch (it
/// acquired the lease before the gate's strand: `begin_local` stamps the
/// holder epoch) is not an appended row: its live stream, never a copy.
#[test]
fn a_deposed_root_leaves_its_own_delegates_rows_where_they_are() {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    meta.delegate_execute(
        &create_op("a", ino(1)),
        Some(rid(1)),
        5,
        Position::ZERO,
        &Default::default(),
        constellation_types::clock::Now::same(0),
    )
    .unwrap();
    let rows = meta.journal_len().unwrap();
    let stranded = meta.strand_deposed(2).unwrap();
    assert_eq!(stranded.deleg_member_copied, 0);
    assert_eq!(meta.journal_len().unwrap(), rows);
    assert!(meta.lookup(ROOT_INO, "a").unwrap().is_some());
    assert!(!meta.deleg_backup_holds_any(5).unwrap());
}

/// Plan 46 M1.2 step 14 ("cannot arise"): a root's append of a delegate's row
/// (`JournalTx::appended`) is never queued for replay by a stranding pass,
/// whatever the lease epoch it carries and whatever its class. It is kept as
/// a member copy of its generation (a deposition, a rebuild) or dropped (the
/// generation's end by a segment, a later tenure's segment carrying the
/// outcome under another identity). The pass counters say which.
fn root_append(meta: &Meta, epoch: u64) {
    meta.set_holder_epoch(epoch);
    meta.apply_delegate_tx(
        &[create("a", ino(1), 11), completed(rid(1))],
        Some(rid(1)),
        5,
        1,
        Position::ZERO,
    )
    .unwrap();
    meta.set_holder_epoch(0);
    assert_eq!(meta.log_stream_idx(5).unwrap(), 1);
}

#[test]
fn a_root_append_is_kept_as_a_member_copy_by_a_deposition_and_a_rebuild() {
    // Deposition.
    let meta = Meta::open_in_memory().unwrap();
    root_append(&meta, 1);
    let s = meta.strand_deposed(2).unwrap();
    assert_eq!(
        (s.deleg_member_copied, s.locals, s.deleg_append_queued),
        (1, 0, 0)
    );
    assert!(meta.pending_replays().unwrap().is_empty());
    assert_eq!(meta.deleg_backup_tail(5).unwrap().len(), 1);
    // Rebuild (a deposed node's recovery, a retention rebuild).
    let meta = Meta::open_in_memory().unwrap();
    root_append(&meta, 1);
    let side = Meta::open_in_memory().unwrap();
    meta.replace_ns_from_rebuilt(&side, &Default::default())
        .unwrap();
    assert!(meta.pending_replays().unwrap().is_empty());
    assert_eq!(meta.deleg_backup_tail(5).unwrap().len(), 1);
    assert!(meta.lookup(ROOT_INO, "a").unwrap().is_none());
}

#[test]
fn a_root_append_is_dropped_by_a_generations_end_and_by_a_superseding_segment() {
    // The generation's end (a recall) with the append past the cut.
    let meta = Meta::open_in_memory().unwrap();
    root_append(&meta, 1);
    let ended = [LogRecord::DelegateNodeEnded {
        node: 2,
        gen: 5,
        through: 0,
    }];
    let applied = meta
        .apply_segment_rows(1, 1, 1, &[], &[], &ended, &TouchSet::default())
        .unwrap();
    assert_eq!(applied.stranded.deleg_dropped, 1);
    assert_eq!(applied.stranded.deleg_append_queued, 0);
    assert!(meta.pending_replays().unwrap().is_empty());
    assert!(!meta.deleg_backup_holds_any(5).unwrap());
    // A later tenure's segment carries the rid's outcome under another
    // identity.
    let meta = Meta::open_in_memory().unwrap();
    root_append(&meta, 1);
    let carried = [create("a", ino(1), 11), completed(rid(1))];
    let applied = meta
        .apply_segment_rows(1, 2, 2, &[], &[], &carried, &TouchSet::default())
        .unwrap();
    assert_eq!(applied.stranded.deleg_append_queued, 0);
    assert_eq!(applied.stranded.locals, 0);
    assert_eq!(applied.stranded.deleg_dropped, 1, "superseded: dropped");
    assert!(meta.pending_replays().unwrap().is_empty());
}

/// Non-vacuity: the negative control (`Meta::set_deleg_append_replay`) puts
/// the append in the replay queue again, and the pass counts it.
#[test]
fn the_negative_control_queues_a_root_append_and_is_counted() {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_deleg_append_replay(true);
    root_append(&meta, 1);
    let s = meta.strand_deposed(2).unwrap();
    assert_eq!((s.deleg_member_copied, s.deleg_append_queued), (0, 1));
    assert_eq!(meta.pending_replays().unwrap().len(), 1);
}

/// Plan 46 M1.2 step 14 (review S1): a delegate's own execution between
/// acquiring the lease and the takeover gate's strand carries the lease epoch
/// but is not a root's append (`JournalTx::appended` is false). A later
/// tenure's segment that carries its rid's outcome under another identity
/// does not pick it as a superseded append: it stays in the journal, as
/// before the epoch test was replaced.
#[test]
fn a_delegates_own_row_under_a_lease_epoch_is_not_a_superseded_append() {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    meta.delegate_execute(
        &create_op("a", ino(1)),
        Some(rid(1)),
        5,
        Position::ZERO,
        &Default::default(),
        constellation_types::clock::Now::same(0),
    )
    .unwrap();
    meta.set_holder_epoch(0);
    let rows = meta.journal_len().unwrap();
    // (The outcome alone: a record that touched the row's keys would roll it
    // back as a conflict, which is not the pass under test.)
    let carried = [completed(rid(1))];
    let applied = meta
        .apply_segment_rows(1, 2, 2, &[], &[], &carried, &TouchSet::default())
        .unwrap();
    assert_eq!(applied.stranded.deleg_dropped, 0);
    assert_eq!(applied.stranded.locals, 0, "not stranded, not queued");
    assert!(meta.pending_replays().unwrap().is_empty());
    assert_eq!(meta.journal_len().unwrap(), rows, "the own row stays");
}
