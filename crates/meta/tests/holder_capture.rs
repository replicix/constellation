//! Plan 30 §M3b: holder-side capture (`store::local`, `SpecKind::Local`).
//!
//! The first test is the capture twin of `dirty.rs`: every journaled write
//! API, run as a holder, must be undone byte for byte by a stranding
//! rollback, with its op queued for replay — the invariant that every
//! `ns` write a holder makes is captured, checked generically rather than
//! per key. The rest pin down one rule each: retirement on ship,
//! deposition, a tailed segment inserted before local work, publish
//! substitution, a forward reply older than the held epoch, transaction
//! boundaries, and the deposition rebuild.

use constellation_fs_core::types::ROOT_INO;
use constellation_fs_core::InodeKind;
use constellation_meta::{
    execute_mutate, CloneSpec, LogRecord, Meta, MetaStore, MutateOp, PublishBasis, Rid,
    SetXattrMode, ShadowInstall, SnapshotRow, SubtreeKind, TouchSet,
};
use constellation_types::clock::Now;
use std::collections::BTreeMap;

fn rid(seq: u64) -> Rid {
    Rid {
        node: 3,
        incarnation: 1,
        seq,
    }
}

/// Ship everything journaled so far: the state it leaves is log prefix.
fn ship_all(meta: &Meta, segment: u64) {
    let rows = meta.take_journal(usize::MAX).unwrap();
    let seqs: Vec<u64> = rows.iter().map(|(s, _)| *s).collect();
    meta.ack_journal_rows_at(&seqs, segment).unwrap();
}

fn raw_ns(meta: &Meta) -> Vec<(Vec<u8>, Vec<u8>)> {
    meta.ns_dump().unwrap()
}

/// `ns` as the publisher would see it through `basis`.
fn published_view(meta: &Meta, basis: &PublishBasis) -> BTreeMap<Vec<u8>, Vec<u8>> {
    let mut map: BTreeMap<Vec<u8>, Vec<u8>> = raw_ns(meta).into_iter().collect();
    if let PublishBasis::Substituted(view) = basis {
        for (k, v) in view.iter() {
            match v {
                Some(v) => {
                    map.insert(k.to_vec(), v.to_vec());
                }
                None => {
                    map.remove(k);
                }
            }
        }
    }
    map
}

fn basis(meta: &Meta) -> PublishBasis {
    meta.read_consistent(|snap| meta.publish_basis_at(snap))
        .unwrap()
}

/// Run `body` as the holder at epoch 1, then strand it as a deposition
/// would, and check the replica is back to exactly where it started with
/// one op queued for replay.
fn assert_captured<T>(meta: &Meta, what: &str, body: impl FnOnce(&Meta) -> T) -> T {
    ship_all(meta, meta.applied_seq().unwrap() + 1);
    let before = raw_ns(meta);
    let usage = meta.usage_bytes_files();
    meta.set_holder_epoch(1);
    let out = body(meta);
    meta.set_holder_epoch(0);
    let counts = meta.speculation_counts().unwrap();
    assert!(counts.local >= 1, "{what}: nothing was captured");
    let stranded = meta.strand_below_epoch(2).unwrap();
    assert_eq!(stranded.locals as u64, counts.local, "{what}");
    assert_eq!(raw_ns(meta), before, "{what}: rollback left ns changed");
    assert_eq!(
        meta.usage_bytes_files(),
        usage,
        "{what}: usage not restored"
    );
    assert_eq!(
        meta.journal_len().unwrap(),
        0,
        "{what}: journal rows survived"
    );
    let queued = meta.pending_replays().unwrap();
    assert_eq!(
        queued.len() as u64,
        counts.local,
        "{what}: every stranded transaction is queued: {queued:?}"
    );
    for op in queued {
        meta.forget_replay(op.queue_seq).unwrap();
    }
    out
}

#[test]
fn every_journaled_api_is_captured_and_rolls_back_byte_for_byte() {
    let meta = Meta::open_in_memory().unwrap();
    let dir = meta.mkdir(ROOT_INO, "d", 0o755, 0, 0).unwrap().ino;
    let f1 = meta.create(dir, "f1", 0o644, 1, 1).unwrap().ino;
    meta.set_manifest(f1, &[1, 2, 3], 3).unwrap();
    let other = meta.mkdir(ROOT_INO, "other", 0o755, 0, 0).unwrap().ino;
    meta.create(other, "victim", 0o644, 0, 0).unwrap();
    meta.mkdir(ROOT_INO, "empty", 0o755, 0, 0).unwrap();
    meta.link(f1, other, "hardlink").unwrap();
    for i in 0..40 {
        meta.set_xattr(f1, &format!("user.k{i}"), b"vvvvvvvv", SetXattrMode::Set)
            .unwrap();
    }
    let snap0 = constellation_meta::snapshot_id("/", "s0");
    meta.record_snapshot(&SnapshotRow::new(&snap0, "/", "s0", "abc", 0))
        .unwrap();

    assert_captured(&meta, "mkdir", |m| {
        m.mkdir(dir, "sub", 0o755, 0, 0).unwrap()
    });
    assert_captured(&meta, "create", |m| {
        m.create(dir, "f2", 0o644, 0, 0).unwrap()
    });
    assert_captured(&meta, "symlink", |m| {
        m.symlink(dir, "s", "t", 0, 0).unwrap()
    });
    assert_captured(&meta, "mknod", |m| {
        m.mknod(dir, "n", InodeKind::Fifo, 0o600, 0, 0, Default::default())
            .unwrap()
    });
    assert_captured(&meta, "link", |m| m.link(f1, dir, "l2").unwrap());
    assert_captured(&meta, "unlink (last link)", |m| {
        m.unlink(other, "victim").unwrap()
    });
    assert_captured(&meta, "unlink (one of two links)", |m| {
        m.unlink(other, "hardlink").unwrap()
    });
    assert_captured(&meta, "rmdir", |m| m.rmdir(ROOT_INO, "empty").unwrap());
    assert_captured(&meta, "rename", |m| {
        m.rename(dir, "f1", other, "moved").unwrap()
    });
    assert_captured(&meta, "rename over a file", |m| {
        m.rename(dir, "f1", other, "victim").unwrap()
    });
    assert_captured(&meta, "setattr size", |m| {
        m.setattr(f1, Some(0o600), None, None, Some(10), None, None)
            .unwrap()
    });
    assert_captured(&meta, "set_manifest", |m| {
        m.set_manifest(f1, &[4, 5], 2).unwrap()
    });
    assert_captured(&meta, "set_manifest_dirty", |m| {
        m.set_manifest_dirty(f1, None, &[6, 7], 2, None, None, &[])
            .unwrap()
    });
    assert_captured(&meta, "set_manifest_with_base", |m| {
        let base = m.manifest(f1).unwrap().unwrap();
        m.set_manifest_with_base(f1, Some(&base), &[8], 1, None, None)
            .unwrap()
    });
    assert_captured(&meta, "set_xattr (spilled set)", |m| {
        m.set_xattr(f1, "user.new", b"x", SetXattrMode::Set)
            .unwrap()
    });
    assert_captured(&meta, "remove_xattr (spilled set)", |m| {
        m.remove_xattr(f1, "user.k3").unwrap()
    });
    assert_captured(&meta, "record_snapshot", |m| {
        m.record_snapshot(&SnapshotRow::new("snap1", "/", "s1", "def", 1))
            .unwrap()
    });
    // Plan 32 §0.4: a hold is a journaled `ns` write like any other, so a
    // stranded one must roll back to exactly the unheld row.
    assert_captured(&meta, "set_snapshot_hold", |m| {
        m.set_snapshot_hold(&snap0, true, Some("csi:content-uid"), false)
            .unwrap()
            .expect("the row seeded above")
    });
    assert_captured(&meta, "delete_snapshot", |m| {
        assert!(m.delete_snapshot("/", "s0").unwrap())
    });
    assert_captured(&meta, "write_quota", |m| {
        m.write_quota(Some(1 << 30)).unwrap()
    });
    let source = constellation_meta::snapshot_id("/d", "snap0");
    meta.record_snapshot(&SnapshotRow::new(&source, "/d", "snap0", "abc", 0))
        .unwrap();
    assert_captured(&meta, "eager_clone", |m| {
        m.eager_clone(
            "/d",
            "snap0",
            "abc",
            "cloned",
            &[CloneSpec {
                parent_index: None,
                name: "cloned".into(),
                kind: InodeKind::Dir,
                mode: 0o755,
                uid: 0,
                gid: 0,
                size: 0,
                mtime_ns: 1,
                target: None,
                manifest: None,
                xattrs: vec![],
            }],
        )
        .unwrap()
    });
    assert_captured(&meta, "publish_file", |m| {
        let ino = m.allocate_ino(ROOT_INO).unwrap();
        m.publish_file(ROOT_INO, "pub", ino, 0o644, 0, 0, 1, &[9], 1, &[], false)
            .unwrap()
    });
    assert_captured(&meta, "execute_mutate with a rid", |m| {
        execute_mutate(
            m,
            &MutateOp::Create {
                parent: dir,
                name: "by-rid".into(),
                ino: (3 << 40) | 77,
                mode: 0o644,
                uid: 0,
                gid: 0,
            },
            Some(rid(1)),
        )
        .unwrap()
    });
    assert_eq!(
        meta.completed_position(rid(1)).unwrap(),
        None,
        "a stranded rid must not look completed"
    );
}

#[test]
fn a_shipped_transaction_retires_its_local_speculation() {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    for name in ["a", "b", "c"] {
        meta.create(ROOT_INO, name, 0o644, 0, 0).unwrap();
    }
    assert_eq!(meta.speculation_counts().unwrap().local, 3);
    assert!(
        !meta.has_outstanding_speculation(),
        "a holder's own work is not requester speculation"
    );
    // (The first create and its outcome.)
    let rows = meta.take_journal(2).unwrap();
    meta.ack_journal_rows_at(&[rows[0].0, rows[1].0], 1)
        .unwrap();
    assert_eq!(meta.speculation_counts().unwrap().local, 2);
    ship_all(&meta, 2);
    let counts = meta.speculation_counts().unwrap();
    assert_eq!((counts.local, counts.outstanding), (0, 0));
    assert_eq!(meta.applied_seq().unwrap(), 2);
    assert_eq!(basis(&meta), PublishBasis::AsIs);
}

/// A holder deposed with an unshipped create: the next epoch's segment
/// strands it, the create is rolled back, its rid no longer looks
/// completed, and its op is queued for replay by that rid.
#[test]
fn a_segment_from_a_later_epoch_strands_a_deposed_holders_journal() {
    let meta = Meta::open_in_memory().unwrap();
    let reference = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    let op = MutateOp::Create {
        parent: ROOT_INO,
        name: "mine".into(),
        ino: (3 << 40) | 1,
        mode: 0o644,
        uid: 0,
        gid: 0,
    };
    execute_mutate(&meta, &op, Some(rid(1))).unwrap();
    assert!(meta.completed_position(rid(1)).unwrap().is_some());
    meta.set_holder_epoch(0);

    let winner = vec![LogRecord::Create {
        parent: ROOT_INO,
        name: "theirs".into(),
        ino: (4 << 40) | 1,
        mode: 0o644,
        uid: 0,
        gid: 0,
        time_ns: 5,
    }];
    let applied = meta
        .apply_segment(1, 2, &winner, &TouchSet::default())
        .unwrap();
    assert_eq!(applied.stranded.locals, 1);
    assert!(meta.lookup(ROOT_INO, "mine").unwrap().is_none());
    assert!(meta.lookup(ROOT_INO, "theirs").unwrap().is_some());
    assert_eq!(meta.completed_position(rid(1)).unwrap(), None);
    assert_eq!(meta.journal_len().unwrap(), 0);
    let queued = meta.pending_replays().unwrap();
    assert_eq!(queued.len(), 1);
    assert_eq!((queued[0].rid, &queued[0].op), (rid(1), &op));

    reference.apply_records(&winner).unwrap();
    assert_eq!(
        meta.dump_replicated().unwrap(),
        reference.dump_replicated().unwrap()
    );
    assert_eq!(meta.usage_bytes_files(), reference.usage_bytes_files());
}

/// Plan 30 §M11 (long-delegated-late-answers seed 2945): a deposed root
/// strands its own unshipped transaction but not the delegate's row it
/// appended ahead of it (that row belongs to its generation; the
/// delegate re-streams it to the successor). The queued replay names
/// that row as its `deps`, so the successor does not execute it first;
/// a row appended after the transaction is not named.
#[test]
fn a_deposed_roots_replay_names_the_delegate_rows_it_was_ordered_after() {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    let (gen, idx) = (4, 7);
    let data = LogRecord::Create {
        parent: ROOT_INO,
        name: "data".into(),
        ino: (2 << 40) | 1,
        mode: 0o644,
        uid: 0,
        gid: 0,
        time_ns: 5,
    };
    let data_rid = Rid {
        node: 2,
        incarnation: 1,
        seq: 1,
    };
    assert!(meta
        .apply_delegate_tx(
            &[data, LogRecord::Completed { rid: data_rid }],
            Some(data_rid),
            gen,
            idx,
            constellation_meta::Position::ZERO
        )
        .unwrap());
    let marker = MutateOp::Create {
        parent: ROOT_INO,
        name: "marker".into(),
        ino: (3 << 40) | 1,
        mode: 0o644,
        uid: 0,
        gid: 0,
    };
    execute_mutate(&meta, &marker, Some(rid(1))).unwrap();
    // A row appended after it is not a cause.
    let later = LogRecord::Create {
        parent: ROOT_INO,
        name: "later".into(),
        ino: (2 << 40) | 2,
        mode: 0o644,
        uid: 0,
        gid: 0,
        time_ns: 6,
    };
    let later_rid = Rid {
        node: 2,
        incarnation: 1,
        seq: 2,
    };
    assert!(meta
        .apply_delegate_tx(
            &[later, LogRecord::Completed { rid: later_rid }],
            Some(later_rid),
            gen,
            idx + 1,
            constellation_meta::Position::ZERO
        )
        .unwrap());
    meta.set_holder_epoch(0);

    let stranded = meta.strand_below_epoch(2).unwrap();
    assert_eq!(stranded.locals, 1);
    assert!(meta.lookup(ROOT_INO, "marker").unwrap().is_none());
    // The delegate's row stays in the journal (its generation's).
    assert!(meta.journal_len().unwrap() > 0);
    let queued = meta.pending_replays().unwrap();
    assert_eq!(queued.len(), 1);
    assert_eq!((queued[0].rid, &queued[0].op), (rid(1), &marker));
    assert_eq!(queued[0].deps.iter().collect::<Vec<_>>(), vec![(gen, idx)]);
}

/// A grant the stranded tenure journaled and never shipped is not a cause
/// the replay waits for. The log never had it, and the successor
/// allocates above the log's highest generation, so the number it issues
/// next is this grant's own: a dependency recorded under it would be
/// judged against the successor's unrelated stream of that number and the
/// replay would wait for that stream to reach the index (long-delegated-
/// backup seed 3585's review). The rows of a grant that shipped (the
/// test above: its `DelegateNode` is not in the journal) stay named.
#[test]
fn a_replay_does_not_name_rows_of_a_grant_the_strand_undoes() {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    let (gen, idx) = (4, 7);
    let dir = (2 << 40) | 9;
    meta.apply_records_journaled(&[LogRecord::delegate_one(2, gen, dir, SubtreeKind::Placed)])
        .unwrap();
    let data = LogRecord::Create {
        parent: ROOT_INO,
        name: "data".into(),
        ino: (2 << 40) | 1,
        mode: 0o644,
        uid: 0,
        gid: 0,
        time_ns: 5,
    };
    let data_rid = Rid {
        node: 2,
        incarnation: 1,
        seq: 1,
    };
    assert!(meta
        .apply_delegate_tx(
            &[data, LogRecord::Completed { rid: data_rid }],
            Some(data_rid),
            gen,
            idx,
            constellation_meta::Position::ZERO
        )
        .unwrap());
    let marker = MutateOp::Create {
        parent: ROOT_INO,
        name: "marker".into(),
        ino: (3 << 40) | 1,
        mode: 0o644,
        uid: 0,
        gid: 0,
    };
    execute_mutate(&meta, &marker, Some(rid(1))).unwrap();
    meta.set_holder_epoch(0);

    meta.strand_below_epoch(2).unwrap();
    let queued = meta.pending_replays().unwrap();
    let replay = queued
        .iter()
        .find(|q| q.rid == rid(1))
        .expect("the marker is queued for replay");
    assert_eq!(
        replay.deps.iter().collect::<Vec<_>>(),
        Vec::<(u64, u64)>::new(),
        "the undone grant's row is no dependency"
    );
}

/// A late, unfenced segment tailed while this node holds unshipped work
/// belongs *before* that work in the log: the replica must equal the
/// segment followed by the local records, and the publish view must equal
/// the segment alone.
#[test]
fn a_segment_tailed_under_local_speculation_is_inserted_before_it() {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(2);
    meta.create(ROOT_INO, "local", 0o644, 0, 0).unwrap();
    meta.setattr(ROOT_INO, Some(0o700), None, None, None, None, None)
        .unwrap();
    let local_records: Vec<LogRecord> = meta
        .take_journal(usize::MAX)
        .unwrap()
        .into_iter()
        .map(|(_, r)| r)
        .collect();
    let late = vec![
        LogRecord::Create {
            parent: ROOT_INO,
            name: "late".into(),
            ino: (4 << 40) | 1,
            mode: 0o644,
            uid: 0,
            gid: 0,
            time_ns: 5,
        },
        LogRecord::Setattr {
            ino: ROOT_INO,
            mode: Some(0o711),
            uid: None,
            gid: None,
            size: None,
            atime_ns: None,
            mtime_ns: None,
            time_ns: 6,
        },
    ];
    // Epoch 1 < 2: a late write of the previous holder, not a deposition.
    let applied = meta
        .apply_segment(1, 1, &late, &TouchSet::default())
        .unwrap();
    assert!(applied.inserted_before_local);
    assert!(!applied.stranded.any());
    assert_eq!(meta.speculation_counts().unwrap().local, 2);

    let log_order = Meta::open_in_memory().unwrap();
    log_order.apply_records(&late).unwrap();
    let prefix = log_order.ns_dump().unwrap();
    log_order.apply_records(&local_records).unwrap();
    assert_eq!(
        meta.dump_replicated().unwrap(),
        log_order.dump_replicated().unwrap(),
        "the local transactions are redone on top of the segment"
    );
    let published = published_view(&meta, &basis(&meta));
    let prefix: BTreeMap<Vec<u8>, Vec<u8>> = prefix.into_iter().collect();
    assert_eq!(
        published.keys().collect::<Vec<_>>(),
        prefix.keys().collect::<Vec<_>>()
    );
    // The genesis root differs in timestamps between the two replicas;
    // the root's mode is what the segment set and the local op changed.
    let root_key = constellation_mtree::keys::inode(ROOT_INO);
    let mode_of = |bytes: &[u8]| {
        constellation_mtree::record::InodeRecord::decode(bytes)
            .unwrap()
            .attrs
            .mode
    };
    assert_eq!(mode_of(&published[&root_key]), 0o711);

    // Deposed now: rolling back the local work leaves the segment.
    let stranded = meta.strand_below_epoch(3).unwrap();
    assert_eq!(stranded.locals, 2);
    assert!(meta.lookup(ROOT_INO, "late").unwrap().is_some());
    assert!(meta.lookup(ROOT_INO, "local").unwrap().is_none());
    let root_now = meta
        .ns_dump()
        .unwrap()
        .into_iter()
        .find(|(k, _)| *k == root_key)
        .unwrap()
        .1;
    assert_eq!(mode_of(&root_now), 0o711);
}

/// delegate-stream-acks (`stress-ng-fs-nodes`): a delegate's unappended
/// stream transactions go *after* every segment it tails, but a segment
/// is rewound under them only from the oldest one it conflicts with — one
/// that touches none of them commutes with them and applies on top. The
/// replica equals the log order either way, and a `DelegateNodeEnded` still strands
/// the delegate's rows from under the segments applied on top of them.
#[test]
fn a_segment_goes_under_a_delegates_stream_only_where_it_conflicts() {
    let meta = Meta::open_in_memory().unwrap();
    let log_order = Meta::open_in_memory().unwrap();
    let (d, a, b, x) = ((2 << 40) | 1, (2 << 40) | 2, (2 << 40) | 3, (4 << 40) | 1);
    let mkdir = vec![LogRecord::Mkdir {
        parent: ROOT_INO,
        name: "d".into(),
        ino: d,
        mode: 0o755,
        uid: 0,
        gid: 0,
        time_ns: 1,
    }];
    let applied = meta
        .apply_segment(1, 1, &mkdir, &TouchSet::default())
        .unwrap();
    assert!(!applied.inserted_before_local);
    log_order.apply_records(&mkdir).unwrap();
    // The delegate of `d` (generation 7) executes two creates in it.
    let gen = 7;
    let mut delegate_records = Vec::new();
    for (seq, name, ino) in [(1, "a", a), (2, "b", b)] {
        let op = MutateOp::Create {
            parent: d,
            name: name.into(),
            ino,
            mode: 0o644,
            uid: 0,
            gid: 0,
        };
        let (records, _) = meta
            .delegate_execute(
                &op,
                Some(rid(seq)),
                gen,
                Default::default(),
                &Default::default(),
                Now::same(0),
            )
            .unwrap();
        delegate_records.extend(records);
    }
    assert_eq!(meta.speculation_counts().unwrap().local, 2);

    // Elsewhere in the tree: on top, no rewind.
    let elsewhere = vec![LogRecord::Create {
        parent: ROOT_INO,
        name: "x".into(),
        ino: x,
        mode: 0o644,
        uid: 0,
        gid: 0,
        time_ns: 5,
    }];
    let applied = meta
        .apply_segment(2, 1, &elsewhere, &TouchSet::default())
        .unwrap();
    assert!(
        !applied.inserted_before_local,
        "no conflict: applied on top"
    );
    assert!(!applied.stranded.any());
    // On the subtree's directory itself: under the delegate's rows.
    let on_d = vec![LogRecord::Setattr {
        ino: d,
        mode: Some(0o700),
        uid: None,
        gid: None,
        size: None,
        atime_ns: None,
        mtime_ns: None,
        time_ns: 6,
    }];
    let applied = meta
        .apply_segment(3, 1, &on_d, &TouchSet::default())
        .unwrap();
    assert!(applied.inserted_before_local, "a conflict rewinds");
    assert_eq!(meta.speculation_counts().unwrap().local, 2);
    log_order.apply_records(&elsewhere).unwrap();
    log_order.apply_records(&on_d).unwrap();
    let segments_only = log_order.dump_replicated().unwrap();
    log_order.apply_records(&delegate_records).unwrap();
    assert_eq!(
        meta.dump_replicated().unwrap(),
        log_order.dump_replicated().unwrap(),
        "the delegate's rows after both segments, as the log will have them"
    );

    // The log recalls the generation without its rows: they are stranded
    // and rolled back from under both segments.
    let recall = vec![LogRecord::DelegateNodeEnded {
        node: 2,
        gen,
        through: 0,
    }];
    let applied = meta
        .apply_segment(4, 1, &recall, &TouchSet::default())
        .unwrap();
    assert_eq!(applied.stranded.locals, 2);
    assert_eq!(meta.speculation_counts().unwrap().local, 0);
    assert_eq!(meta.dump_replicated().unwrap(), segments_only);
    assert!(meta.lookup(ROOT_INO, "x").unwrap().is_some());
    assert!(meta.lookup(d, "a").unwrap().is_none());
}

fn mkdirs(names: &[(&str, u64)]) -> Vec<LogRecord> {
    names
        .iter()
        .map(|(name, ino)| LogRecord::Mkdir {
            parent: ROOT_INO,
            name: (*name).into(),
            ino: *ino,
            mode: 0o755,
            uid: 0,
            gid: 0,
            time_ns: 1,
        })
        .collect()
}

fn create_in(parent: u64, name: &str, ino: u64) -> LogRecord {
    LogRecord::Create {
        parent,
        name: name.into(),
        ino,
        mode: 0o644,
        uid: 0,
        gid: 0,
        time_ns: 5,
    }
}

/// The delegate of `d` (generation `gen`) executes a create of `name`.
fn delegate_create(
    meta: &Meta,
    gen: u64,
    seq: u64,
    d: u64,
    name: &str,
    ino: u64,
) -> (Vec<LogRecord>, u64) {
    let op = MutateOp::Create {
        parent: d,
        name: name.into(),
        ino,
        mode: 0o644,
        uid: 0,
        gid: 0,
    };
    meta.delegate_execute(
        &op,
        Some(rid(seq)),
        gen,
        Default::default(),
        &Default::default(),
        Now::same(0),
    )
    .unwrap()
}

/// xcheckfs two-node runs: a delegate with 142,000 stream rows not yet
/// back through the log spent 0.5 to 0.65 s on every segment it tailed —
/// it read every one of its rows (their heads twice, their touched keys
/// once) for each — and fell tens of thousands of segments behind. A
/// segment elsewhere in the tree reads none of them (once, the summary of
/// what they touch is built), and one that brings some of them back reads
/// those, not the rest. Fails on the parent: 3 reads per row and segment.
#[test]
fn a_tailed_segment_reads_none_of_a_delegates_rows_it_does_not_touch() {
    let meta = Meta::open_in_memory().unwrap();
    let (d, e) = ((2 << 40) | 1, (4 << 40) | 1);
    meta.apply_segment(1, 1, &mkdirs(&[("d", d), ("e", e)]), &TouchSet::default())
        .unwrap();
    let gen = 7;
    let n = 2000u64;
    let own: Vec<(Vec<LogRecord>, u64)> = (1..=n)
        .map(|i| delegate_create(&meta, gen, i, d, &format!("f{i}"), (2 << 40) | (10 + i)))
        .collect();
    assert_eq!(meta.speculation_counts().unwrap().local, n);
    let segments = 20u64;
    let before = meta.local_rows_read();
    for s in 0..segments {
        let records: Vec<LogRecord> = (0..10)
            .map(|i| {
                let ino = (4 << 40) | (100 + s * 10 + i);
                create_in(e, &format!("x{ino}"), ino)
            })
            .collect();
        let applied = meta
            .apply_segment(2 + s, 1, &records, &TouchSet::default())
            .unwrap();
        assert!(!applied.inserted_before_local);
    }
    let elsewhere = meta.local_rows_read() - before;
    assert!(
        elsewhere <= 4 * n,
        "{segments} segments elsewhere read {elsewhere} rows of a {n}-row stream"
    );
    // Segments that bring the oldest rows back, five a segment.
    let before = meta.local_rows_read();
    let mut jseq = 0;
    let mut own = own.into_iter();
    for seq in 2 + segments..2 + 2 * segments {
        let (mut records, mut rows, mut origins) = (Vec::new(), Vec::new(), Vec::new());
        for _ in 0..5 {
            let (recs, idx) = own.next().unwrap();
            for r in recs {
                if !matches!(r, LogRecord::Atime { .. }) {
                    jseq += 1;
                    rows.push(jseq);
                    origins.push((gen, idx));
                }
                records.push(r);
            }
        }
        meta.apply_segment_rows(
            seq,
            1,
            jseq,
            &rows,
            &origins,
            &records,
            &TouchSet::default(),
        )
        .unwrap();
    }
    let returning = meta.local_rows_read() - before;
    assert_eq!(meta.speculation_counts().unwrap().local, n - 5 * segments);
    assert!(
        returning <= 50 * segments,
        "{segments} segments of 5 returning rows read {returning} rows of a {n}-row stream"
    );
}

/// The summary [`a_tailed_segment_reads_none_of_a_delegates_rows_it_does_not_touch`]
/// relies on is a superset of what the rows touch, rows journaled after
/// it was built included: a segment on such a row's keys still goes under
/// the delegate's rows, and the replica is the log order.
#[test]
fn a_delegates_row_journaled_after_the_summary_is_still_seen() {
    let meta = Meta::open_in_memory().unwrap();
    let log_order = Meta::open_in_memory().unwrap();
    let (d, e, g) = ((2 << 40) | 1, (4 << 40) | 1, (2 << 40) | 9);
    let mut first = mkdirs(&[("d", d), ("e", e)]);
    first.push(create_in(d, "g", g));
    meta.apply_segment(1, 1, &first, &TouchSet::default())
        .unwrap();
    log_order.apply_records(&first).unwrap();
    let gen = 7;
    let (mut delegate_records, _) = delegate_create(&meta, gen, 1, d, "a", (2 << 40) | 2);
    // Elsewhere: on top, and the summary is built.
    let elsewhere = vec![create_in(e, "x", (4 << 40) | 2)];
    let applied = meta
        .apply_segment(2, 1, &elsewhere, &TouchSet::default())
        .unwrap();
    assert!(!applied.inserted_before_local);
    log_order.apply_records(&elsewhere).unwrap();
    // A row journaled now, on `g`, and a segment on `g` alone.
    let chmod = |mode| MutateOp::Setattr {
        ino: g,
        mode: Some(mode),
        uid: None,
        gid: None,
        size: None,
        atime_ns: None,
        mtime_ns: None,
    };
    let (records, _) = meta
        .delegate_execute(
            &chmod(0o600),
            Some(rid(2)),
            gen,
            Default::default(),
            &Default::default(),
            Now::same(0),
        )
        .unwrap();
    delegate_records.extend(records);
    let on_g = vec![LogRecord::Setattr {
        ino: g,
        mode: Some(0o640),
        uid: None,
        gid: None,
        size: None,
        atime_ns: None,
        mtime_ns: None,
        time_ns: 6,
    }];
    let applied = meta
        .apply_segment(3, 1, &on_g, &TouchSet::default())
        .unwrap();
    assert!(
        applied.inserted_before_local,
        "a conflict with the new row rewinds"
    );
    log_order.apply_records(&on_g).unwrap();
    log_order.apply_records(&delegate_records).unwrap();
    assert_eq!(
        meta.dump_replicated().unwrap(),
        log_order.dump_replicated().unwrap(),
        "the delegate's rows after the segments, as the log will have them"
    );
    assert_eq!(meta.getattr(g).unwrap().unwrap().mode & 0o7777, 0o600);
}

/// The rows' segments that retire every one of them (`batch` a segment,
/// from segment `seq` and journal row `jseq` on). Returns the next
/// segment's seq and the last journal row carried.
fn bring_back(
    meta: &Meta,
    gen: u64,
    own: Vec<(Vec<LogRecord>, u64)>,
    batch: usize,
    mut seq: u64,
    mut jseq: u64,
) -> (u64, u64) {
    for chunk in own.chunks(batch) {
        let (mut records, mut rows, mut origins) = (Vec::new(), Vec::new(), Vec::new());
        for (recs, idx) in chunk {
            for r in recs {
                if !matches!(r, LogRecord::Atime { .. }) {
                    jseq += 1;
                    rows.push(jseq);
                    origins.push((gen, *idx));
                }
                records.push(r.clone());
            }
        }
        meta.apply_segment_rows(
            seq,
            1,
            jseq,
            &rows,
            &origins,
            &records,
            &TouchSet::default(),
        )
        .unwrap();
        seq += 1;
    }
    (seq, jseq)
}

/// What [`a_tailed_segment_reads_none_of_a_delegates_rows_it_does_not_touch`]'s
/// summary holds is never taken out as rows retire, so it starts afresh
/// once they are all gone: a delegate that once held a long stream does
/// not keep its keys for good, and a later segment on one of them (here a
/// `chmod` of a file the old stream created) reads none of the new
/// stream. Fails without the reset: every such segment reads the whole
/// new stream twice.
#[test]
fn a_delegates_summary_starts_afresh_once_its_rows_are_gone() {
    let meta = Meta::open_in_memory().unwrap();
    let (d, e) = ((2 << 40) | 1, (4 << 40) | 1);
    meta.apply_segment(1, 1, &mkdirs(&[("d", d), ("e", e)]), &TouchSet::default())
        .unwrap();
    let gen = 7;
    let n = 500u64;
    let old: Vec<(Vec<LogRecord>, u64)> = (1..=n)
        .map(|i| delegate_create(&meta, gen, i, d, &format!("f{i}"), (2 << 40) | (10 + i)))
        .collect();
    // A segment elsewhere builds the summary of the old stream.
    let applied = meta
        .apply_segment(
            2,
            1,
            &[create_in(e, "x", (4 << 40) | 2)],
            &TouchSet::default(),
        )
        .unwrap();
    assert!(!applied.inserted_before_local);
    let (mut seq, _) = bring_back(&meta, gen, old, 50, 3, 0);
    assert_eq!(meta.speculation_counts().unwrap().local, 0);
    // A new stream, on other names.
    let m = 200u64;
    for i in 1..=m {
        delegate_create(
            &meta,
            gen,
            n + i,
            d,
            &format!("g{i}"),
            (2 << 40) | (10 + n + i),
        );
    }
    assert_eq!(meta.speculation_counts().unwrap().local, m);
    let segments = 20u64;
    let before = meta.local_rows_read();
    for s in 0..segments {
        let records = vec![LogRecord::Setattr {
            ino: (2 << 40) | (11 + s),
            mode: Some(0o600),
            uid: None,
            gid: None,
            size: None,
            atime_ns: None,
            mtime_ns: None,
            time_ns: 6,
        }];
        let applied = meta
            .apply_segment(seq, 1, &records, &TouchSet::default())
            .unwrap();
        assert!(!applied.inserted_before_local);
        seq += 1;
    }
    let read = meta.local_rows_read() - before;
    assert!(
        read <= 5 * m,
        "{segments} segments on the old stream's files read {read} rows of a {m}-row stream"
    );
}

/// A delegate that executed three rows of generation 7 (the core notes
/// each in the session, as `Replica::note_stream`): the setup of the two tests of the recall's cut below.
fn delegate_of_three_rows() -> (Meta, u64) {
    let meta = Meta::open_in_memory().unwrap();
    let d = (2 << 40) | 1;
    let mkdir = vec![LogRecord::Mkdir {
        parent: ROOT_INO,
        name: "d".into(),
        ino: d,
        mode: 0o755,
        uid: 0,
        gid: 0,
        time_ns: 1,
    }];
    meta.apply_segment(1, 1, &mkdir, &TouchSet::default())
        .unwrap();
    let gen = 7;
    for (seq, name) in [(1, "a"), (2, "b"), (3, "c")] {
        let op = MutateOp::Create {
            parent: d,
            name: name.into(),
            ino: (2 << 40) | (10 + seq),
            mode: 0o644,
            uid: 0,
            gid: 0,
        };
        meta.delegate_execute(
            &op,
            Some(rid(seq)),
            gen,
            Default::default(),
            &Default::default(),
            Now::same(0),
        )
        .unwrap();
        meta.session().note_stream(gen, seq);
    }
    (meta, d)
}

fn deps_on(gen: u64, idx: u64) -> constellation_meta::Position {
    let mut streams = constellation_meta::Streams::NONE;
    assert!(streams.raise(gen, idx));
    constellation_meta::Position {
        streams,
        ..constellation_meta::Position::ZERO
    }
}

/// Plan 43 C2: the end of a generation carries its cut (`DelegateNodeEnded`), and
/// a replica that applies it from the log voids the generation there — not
/// at what it holds of it. A delegate's replica holds its own unappended
/// rows as well: the record said the root appended one row, the delegate
/// had executed three, and a dependency on the second is lost, not met.
/// Fails on the parent, where the cut was this replica's own head.
#[test]
fn a_void_cut_is_the_records_through() {
    let (meta, _d) = delegate_of_three_rows();
    let gen = 7;
    assert_eq!(meta.void_cut(gen).unwrap(), None, "live: no cut");
    let end = vec![LogRecord::DelegateNodeEnded {
        node: 2,
        gen,
        through: 1,
    }];
    let applied = meta
        .apply_segment(2, 1, &end, &TouchSet::default())
        .unwrap();
    assert_eq!(
        applied.stranded.locals, 3,
        "the rows past the cut are stranded"
    );
    let session = meta.session();
    assert!(session.is_voided(gen));
    assert_eq!(session.void_cut(gen), Some(1), "the record's cut");
    assert_eq!(
        meta.void_cut(gen).unwrap(),
        Some(1),
        "persisted with the record, for a restart"
    );
    assert!(!session.deps_lost(&deps_on(gen, 1)));
    assert!(
        session.deps_lost(&deps_on(gen, 2)),
        "a dependency past the cut is lost"
    );
    // The cut only rises: the same record again, or a lower one, moves
    // nothing.
    let lower = vec![LogRecord::DelegateNodeEnded {
        node: 2,
        gen,
        through: 0,
    }];
    meta.apply_segment(3, 1, &lower, &TouchSet::default())
        .unwrap();
    assert_eq!(meta.void_cut(gen).unwrap(), Some(1));
    assert_eq!(session.void_cut(gen), Some(1));
}

/// Plan 43 C2: a root persists the cut when it journals the `DelegateNodeEnded`
/// record. If that journal row leaves the journal unshipped (a deposed
/// root's strand or rebuild), the record never reaches the log, so the
/// persisted cut goes with it. Otherwise a restart would seed the cut from a
/// record the log does not carry. The generation can then end in the log
/// with a lower cut, and the stale one would keep a dependency past the real
/// cut from being lost.
#[test]
fn a_stranded_recall_record_takes_its_persisted_cut_with_it() {
    let gen = 9;
    let end = [LogRecord::DelegateNodeEnded {
        node: 2,
        gen,
        through: 12,
    }];
    // A deposed root's rebuild strands every unshipped row.
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    meta.apply_records_journaled(&end).unwrap();
    assert_eq!(
        meta.void_cut(gen).unwrap(),
        Some(12),
        "journaled: persisted"
    );
    meta.set_holder_epoch(0);
    meta.replace_ns_from_rebuilt(&Meta::open_in_memory().unwrap(), &Default::default())
        .unwrap();
    assert_eq!(meta.journal_len().unwrap(), 0);
    assert_eq!(meta.void_cut(gen).unwrap(), None, "the rebuild dropped it");
    // A newer epoch's strand: the same.
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    meta.apply_records_journaled(&end).unwrap();
    assert!(meta.strand_below_epoch(2).unwrap().any());
    assert_eq!(meta.void_cut(gen).unwrap(), None, "the strand dropped it");
    // The generation's end as the log carries it (the successor's, lower).
    let lower = vec![LogRecord::DelegateNodeEnded {
        node: 2,
        gen,
        through: 8,
    }];
    meta.apply_segment(1, 1, &lower, &TouchSet::default())
        .unwrap();
    assert_eq!(meta.void_cut(gen).unwrap(), Some(8), "the log's cut");
}

/// The publish rule: a holder with unshipped work publishes the log
/// prefix at `applied_seq` — exactly the state it last shipped.
#[test]
fn a_holder_publishes_the_log_prefix_by_before_image_substitution() {
    let meta = Meta::open_in_memory().unwrap();
    let dir = meta.mkdir(ROOT_INO, "d", 0o755, 0, 0).unwrap().ino;
    let f = meta.create(dir, "f", 0o644, 0, 0).unwrap().ino;
    for i in 0..40 {
        meta.set_xattr(f, &format!("user.k{i}"), b"vvvvvvvv", SetXattrMode::Set)
            .unwrap();
    }
    ship_all(&meta, 1);
    let shipped: BTreeMap<Vec<u8>, Vec<u8>> = raw_ns(&meta).into_iter().collect();
    assert_eq!(basis(&meta), PublishBasis::AsIs);

    meta.set_holder_epoch(1);
    meta.create(dir, "g", 0o644, 0, 0).unwrap();
    meta.set_xattr(f, "user.k1", b"changed", SetXattrMode::Set)
        .unwrap();
    meta.remove_xattr(f, "user.k2").unwrap();
    meta.rename(dir, "f", ROOT_INO, "f-moved").unwrap();
    meta.set_manifest(f, &[1, 2, 3], 3).unwrap();
    let b = basis(&meta);
    assert!(matches!(b, PublishBasis::Substituted(_)), "{b:?}");
    assert_eq!(published_view(&meta, &b), shipped);

    // The inode's published form reads its spilled xattrs through the
    // overlay too.
    let PublishBasis::Substituted(view) = &b else {
        unreachable!()
    };
    let inode = meta
        .read_consistent(|snap| meta.tree_inode_via_at(snap, view, f))
        .unwrap()
        .unwrap();
    assert_eq!(inode.manifest, None);
    let k1 = inode
        .xattrs
        .iter()
        .find(|(n, _)| n == "user.k1")
        .map(|(_, v)| v.clone());
    assert_eq!(k1.as_deref(), Some(&b"vvvvvvvv"[..]));
    assert!(inode.xattrs.iter().any(|(n, _)| n == "user.k2"));

    // Requester speculation still defers the publish.
    let hint = meta
        .install_hint(
            &[LogRecord::Create {
                parent: ROOT_INO,
                name: "hinted".into(),
                ino: (5 << 40) | 1,
                mode: 0o644,
                uid: 0,
                gid: 0,
                time_ns: 1,
            }],
            constellation_meta::Position {
                seq: 10,
                ..constellation_meta::Position::ZERO
            },
            1,
        )
        .unwrap();
    assert!(hint.installed());
    assert_eq!(basis(&meta), PublishBasis::Defer);
}

/// A forward reply accepted at a lower epoch than the one this node now
/// holds is not installed: its op is queued for replay instead.
#[test]
fn a_forward_reply_older_than_the_held_epoch_is_queued_not_installed() {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(3);
    let op = MutateOp::Create {
        parent: ROOT_INO,
        name: "late-reply".into(),
        ino: (5 << 40) | 1,
        mode: 0o644,
        uid: 0,
        gid: 0,
    };
    let recs = vec![
        LogRecord::Create {
            parent: ROOT_INO,
            name: "late-reply".into(),
            ino: (5 << 40) | 1,
            mode: 0o644,
            uid: 0,
            gid: 0,
            time_ns: 1,
        },
        LogRecord::Completed { rid: rid(9) },
    ];
    assert_eq!(
        meta.install_shadow(rid(9), 2, &op, &recs).unwrap(),
        ShadowInstall::QueuedBehindTakeover
    );
    assert!(!meta.has_outstanding_speculation());
    assert!(meta.lookup(ROOT_INO, "late-reply").unwrap().is_none());
    let queued = meta.pending_replays().unwrap();
    assert_eq!(queued.len(), 1);
    assert_eq!(queued[0].rid, rid(9));
    // A reply from the held epoch itself installs normally.
    meta.set_holder_epoch(2);
    assert!(meta
        .install_shadow(rid(10), 2, &op, &recs)
        .unwrap()
        .installed());
}

/// An op's records and its `Completed { rid }` never land in different
/// segments: batches and byte cuts stop on transaction boundaries.
#[test]
fn a_cut_never_splits_a_transaction() {
    let meta = Meta::open_in_memory().unwrap();
    execute_mutate(
        &meta,
        &MutateOp::Create {
            parent: ROOT_INO,
            name: "one".into(),
            ino: (3 << 40) | 1,
            mode: 0o644,
            uid: 0,
            gid: 0,
        },
        Some(rid(1)),
    )
    .unwrap();
    execute_mutate(
        &meta,
        &MutateOp::Publish {
            ino: (3 << 40) | 2,
            parent: ROOT_INO,
            name: "two".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            mtime_ns: 1,
            manifest: b"M".to_vec(),
            size: 1,
            xattrs: vec![("user.x".into(), b"y".to_vec())],
            noreplace: false,
        },
        Some(rid(2)),
    )
    .unwrap();
    let all = meta.take_journal(usize::MAX).unwrap();
    assert_eq!(all.len(), 2 + 4);
    // Cutting inside the second transaction backs off to the first.
    assert_eq!(meta.whole_tx_prefix(&all, 3).unwrap(), 2);
    assert_eq!(meta.whole_tx_prefix(&all, 5).unwrap(), 2);
    // Cutting inside the first (and only candidate) takes it whole.
    assert_eq!(meta.whole_tx_prefix(&all[..], 1).unwrap(), 2);
    assert_eq!(meta.whole_tx_prefix(&all, 6).unwrap(), 6);
    // A count-limited read runs on to the end of the transaction.
    let grouped = meta.take_journal_grouped(3).unwrap();
    assert_eq!(grouped[0].1.len(), 6);
    let grouped = meta.take_journal_grouped(1).unwrap();
    assert_eq!(grouped[0].1.len(), 2);
}

/// A stranded transaction without an op of its own is replayed from its
/// records: a snapshot row comes back as `MutateOp::Records`, which
/// re-applies on the new holder.
#[test]
fn a_stranded_snapshot_row_replays_as_records() {
    let deposed = Meta::open_in_memory().unwrap();
    let holder = Meta::open_in_memory().unwrap();
    deposed.set_node_prefix(3).unwrap();
    deposed.set_holder_epoch(1);
    deposed
        .record_snapshot(&SnapshotRow::new("s", "/", "snap", "h", 7))
        .unwrap();
    let stranded = deposed.strand_below_epoch(2).unwrap();
    assert_eq!(stranded.locals, 1);
    let queued = deposed.pending_replays().unwrap();
    assert_eq!(queued.len(), 1);
    assert_eq!(queued[0].rid.node, 3);
    assert_eq!(
        queued[0].rid.incarnation,
        constellation_meta::LOCAL_REPLAY_FLAG
    );
    assert!(
        matches!(&queued[0].op, MutateOp::Records { records }
            if matches!(records.as_slice(), [LogRecord::SnapCreate2 { id, .. }] if id == "s")),
        "{:?}",
        queued[0].op
    );
    execute_mutate(&holder, &queued[0].op, Some(queued[0].rid)).unwrap();
    assert!(holder.completed_position(queued[0].rid).unwrap().is_some());
    assert_eq!(holder.snapshots(None).unwrap().len(), 1);
}

/// A local manifest commit (no op of its own) is replayed as an
/// optimistic `SetManifest`, so it is refused if the log moved the
/// manifest on meanwhile — with the times the commit gave the file, so a
/// replay does not restamp it with its own.
#[test]
fn a_stranded_manifest_commit_replays_as_an_optimistic_set_manifest() {
    let meta = Meta::open_in_memory().unwrap();
    let f = meta.create(ROOT_INO, "f", 0o644, 0, 0).unwrap().ino;
    meta.set_manifest(f, b"base", 4).unwrap();
    ship_all(&meta, 1);
    meta.set_holder_epoch(1);
    meta.set_manifest_dirty(f, Some(b"base"), b"mine", 4, None, None, &[])
        .unwrap();
    let committed = meta.getattr(f).unwrap().unwrap();
    meta.strand_below_epoch(2).unwrap();
    let queued = meta.pending_replays().unwrap();
    assert_eq!(
        queued[0].op,
        MutateOp::SetManifest {
            ino: f,
            base_manifest: Some(b"base".to_vec()),
            manifest: b"mine".to_vec(),
            size: 4,
            mtime_ns: Some(committed.mtime_ns),
            ctime_ns: Some(committed.ctime_ns),
        }
    );
    assert_eq!(meta.manifest(f).unwrap().as_deref(), Some(&b"base"[..]));
}

/// A manifest commit its caller can ask for by rid: that rid has the outcome
/// here, and a strand queues the replay under it. Under another one, the
/// commit could run twice: as the replay, and when its caller asks.
#[test]
fn a_stranded_manifest_commit_replays_under_its_callers_rid() {
    let meta = Meta::open_in_memory().unwrap();
    let f = meta.create(ROOT_INO, "f", 0o644, 0, 0).unwrap().ino;
    ship_all(&meta, 1);
    meta.set_holder_epoch(1);
    meta.set_manifest_dirty_as(Some(rid(7)), f, None, b"mine", 4, None, None, &[])
        .unwrap();
    assert!(meta.completed_outcome(rid(7)).unwrap().is_some());
    let rows = MetaStore::take_journal(&meta, usize::MAX).unwrap();
    let completed: Vec<Rid> = (rows.iter())
        .filter_map(|(_, record)| match record {
            LogRecord::Completed { rid } => Some(*rid),
            _ => None,
        })
        .collect();
    assert_eq!(completed, [rid(7)]);
    meta.strand_below_epoch(2).unwrap();
    let queued = meta.pending_replays().unwrap();
    assert_eq!(queued.len(), 1);
    assert_eq!(queued[0].rid, rid(7));
    assert!(meta.completed_outcome(rid(7)).unwrap().is_none());
}

/// A wholesale rebuild (a deposed root whose strand left journal rows)
/// replaces the namespace with the log's and queues this node's unshipped
/// journal for replay by rid. (Before 2026-10-31 this ran with holder
/// capture off, where it was that fallback's only deposition path.)
#[test]
fn a_rebuild_replaces_the_namespace_and_queues_the_journal() {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    execute_mutate(
        &meta,
        &MutateOp::Mkdir {
            parent: ROOT_INO,
            name: "uncaptured".into(),
            ino: (3 << 40) | 1,
            mode: 0o755,
            uid: 0,
            gid: 0,
        },
        Some(rid(1)),
    )
    .unwrap();
    assert_eq!(meta.speculation_counts().unwrap().local, 1);

    let side = Meta::open_in_memory().unwrap();
    side.mkdir(ROOT_INO, "from-the-log", 0o755, 0, 0).unwrap();
    meta.replace_ns_from_rebuilt(&side, &Default::default())
        .unwrap();
    assert!(meta.lookup(ROOT_INO, "uncaptured").unwrap().is_none());
    assert!(meta.lookup(ROOT_INO, "from-the-log").unwrap().is_some());
    assert_eq!(meta.journal_len().unwrap(), 0);
    assert_eq!(meta.completed_position(rid(1)).unwrap(), None);
    let queued = meta.pending_replays().unwrap();
    assert_eq!(queued.len(), 1);
    assert_eq!(queued[0].rid, rid(1));
}

/// A rebuild carries the log's outcomes into `completed`, as a tail
/// would. The deposed holder's unshipped transaction was re-shipped by
/// its successor (from the backup tail), so the rebuilt range of the log
/// completes its rid: the swap keeps that knowledge, and the rid's
/// replay dedups instead of executing a second time. Before, the strand
/// dropped the row (its journal position) and nothing put the log's back.
#[test]
fn a_rebuild_keeps_the_outcomes_the_rebuilt_log_carries() {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    let op = MutateOp::Mkdir {
        parent: ROOT_INO,
        name: "reshipped".into(),
        ino: (3 << 40) | 1,
        mode: 0o755,
        uid: 0,
        gid: 0,
    };
    let records = execute_mutate(&meta, &op, Some(rid(1))).unwrap();
    assert!(meta
        .completed_position(rid(1))
        .unwrap()
        .is_some_and(|p| p > 0));

    // The successor's segment carries the same transaction.
    let side = Meta::open_in_memory().unwrap();
    side.apply_records(&records).unwrap();
    assert_eq!(side.completed_position(rid(1)).unwrap(), Some(0));
    meta.replace_ns_from_rebuilt(&side, &Default::default())
        .unwrap();
    assert!(meta.lookup(ROOT_INO, "reshipped").unwrap().is_some());
    assert_eq!(meta.journal_len().unwrap(), 0);
    assert_eq!(
        meta.completed_position(rid(1)).unwrap(),
        Some(0),
        "the log completed the rid: its replay must dedup"
    );
}

/// A root's appends of a delegate's stream count in the generation's log
/// index (`log_stream_idx`, the session's stream) only while they are in
/// its journal (`locks-unlinked-delegated-dcrash-pause` seed 558: a
/// deposed root rebuilt, took the root over again and inherited the
/// generation at a cursor past rows it had dropped, so they never
/// reached the log). A rebuild that drops them takes both back below
/// them — but not below what a segment carried. A delegate's own rows were
/// never counted in the log index; stranding them takes back what the
/// session counted.
#[test]
fn a_rebuild_takes_back_the_stream_index_of_a_delegate_row_it_drops() {
    use constellation_types::Code;
    let gen = 5;
    let delegate_rid = |seq| Rid {
        node: 2,
        incarnation: 1,
        seq,
    };
    let create = LogRecord::Create {
        parent: ROOT_INO,
        name: "m".into(),
        ino: (2 << 40) | 1,
        mode: 0o644,
        uid: 0,
        gid: 0,
        time_ns: 5,
    };
    let refused = LogRecord::Refused {
        rid: delegate_rid(2),
        code: Code::NotFound,
    };
    // The appends, as the authority's wrappers note them in the session.
    let append = |meta: &Meta| {
        assert!(meta
            .apply_delegate_tx(
                &[
                    create.clone(),
                    LogRecord::Completed {
                        rid: delegate_rid(1),
                    },
                ],
                Some(delegate_rid(1)),
                gen,
                1,
                constellation_meta::Position::ZERO
            )
            .unwrap());
        meta.session().note_stream(gen, 1);
        assert!(meta
            .apply_delegate_tx(
                std::slice::from_ref(&refused),
                Some(delegate_rid(2)),
                gen,
                2,
                constellation_meta::Position::ZERO
            )
            .unwrap());
        meta.session().note_stream(gen, 2);
    };

    // Both appended, none shipped: a rebuild drops both.
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    append(&meta);
    assert_eq!(meta.log_stream_idx(gen).unwrap(), 2);
    assert_eq!(meta.session().stream_applied(gen), 2);
    meta.set_holder_epoch(0);
    meta.replace_ns_from_rebuilt(&Meta::open_in_memory().unwrap(), &Default::default())
        .unwrap();
    assert_eq!(meta.journal_len().unwrap(), 0);
    assert_eq!(meta.log_stream_idx(gen).unwrap(), 0);
    assert_eq!(meta.session().stream_applied(gen), 0);

    // A segment carried index 1 first: only index 2 is taken back.
    let meta = Meta::open_in_memory().unwrap();
    let carried = [
        create.clone(),
        LogRecord::Completed {
            rid: delegate_rid(1),
        },
    ];
    meta.apply_segment_rows(
        1,
        1,
        0,
        &[1, 2],
        &[(gen, 1), (gen, 1)],
        &carried,
        &TouchSet::default(),
    )
    .unwrap();
    meta.session().note_stream(gen, 1);
    meta.set_holder_epoch(2);
    assert!(meta
        .apply_delegate_tx(
            std::slice::from_ref(&refused),
            Some(delegate_rid(2)),
            gen,
            2,
            constellation_meta::Position::ZERO
        )
        .unwrap());
    meta.session().note_stream(gen, 2);
    assert_eq!(meta.log_stream_idx(gen).unwrap(), 2);
    meta.set_holder_epoch(0);
    meta.replace_ns_from_rebuilt(&Meta::open_in_memory().unwrap(), &Default::default())
        .unwrap();
    assert_eq!(meta.journal_len().unwrap(), 0);
    assert_eq!(meta.log_stream_idx(gen).unwrap(), 1);
    assert_eq!(meta.session().stream_applied(gen), 1);

    // A delegate's own rows were never counted in the index: stranding them
    // (a takeover's strand) leaves it as it was, and the session, which
    // counted them as they ran, goes back below them.
    let meta = Meta::open_in_memory().unwrap();
    let own = 7;
    for (seq, name, ino) in [(1, "a", (3 << 40) | 1), (2, "b", (3 << 40) | 2)] {
        let op = MutateOp::Create {
            parent: ROOT_INO,
            name: name.into(),
            ino,
            mode: 0o644,
            uid: 0,
            gid: 0,
        };
        let (_, idx) = meta
            .delegate_execute(
                &op,
                Some(rid(seq)),
                own,
                Default::default(),
                &Default::default(),
                Now::same(0),
            )
            .unwrap();
        meta.session().note_stream(own, idx);
    }
    assert_eq!(meta.log_stream_idx(own).unwrap(), 0);
    assert_eq!(meta.session().stream_applied(own), 2);
    let stranded = meta.strand_for_takeover(2, &[own], None).unwrap();
    assert_eq!(stranded.locals, 2);
    assert_eq!(meta.log_stream_idx(own).unwrap(), 0);
    assert_eq!(meta.session().stream_applied(own), 0);
}

/// A one-chunk manifest of `len` bytes whose chunk hashes `tag`.
fn one_chunk_manifest(tag: &[u8], len: u64) -> Vec<u8> {
    use constellation_fs_core::Manifest;
    use replicix_chunkfmt::ChunkHash;
    let chunks = [(0u64, ChunkHash::of(tag))].into_iter().collect();
    Manifest::from_sparse_chunks(1 << 20, len, chunks, 8, ChunkHash::of)
        .0
        .encode()
}

/// Harness `deposed-reintegration`'s `a-only`, in the store: a deposed
/// holder's `O_TRUNC` rewrite of a file — a size-only `setattr` to 0,
/// then the write session's manifest commit — strands as those two ops,
/// and the replay folds the truncate into the commit. A truncate clips
/// the stored manifest (`replay::clip_manifest`), so the commit composed
/// on the *clipped* manifest, and it keeps that base; the truncate
/// replays, by its own rid, as the base-checked commit of the cut from
/// the manifest it found (`StrandedOp::conditional_truncate`). On the
/// successor (which never ran the truncate) both land when nobody else
/// touched the file; where another node wrote it since, both are refused
/// and the newer write stays (the genuine edit-vs-edit overlap).
#[test]
fn a_stranded_truncate_then_write_replays_as_the_cut_then_the_commit() {
    let holder = Meta::open_in_memory().unwrap();
    let successor = Meta::open_in_memory().unwrap();
    let overwritten = Meta::open_in_memory().unwrap();
    let f = holder.create(ROOT_INO, "a-only", 0o644, 0, 0).unwrap().ino;
    let baseline = one_chunk_manifest(b"baseline-a", 10);
    holder.set_manifest(f, &baseline, 10).unwrap();
    // The baseline ships: every replica has it.
    let rows = holder.take_journal(usize::MAX).unwrap();
    let records: Vec<LogRecord> = rows.iter().map(|(_, r)| r.clone()).collect();
    successor.apply_records(&records).unwrap();
    overwritten.apply_records(&records).unwrap();
    let seqs: Vec<u64> = rows.iter().map(|(s, _)| *s).collect();
    holder.ack_journal_rows_at(&seqs, 1).unwrap();
    // Another node's write, on one replica only.
    let theirs = one_chunk_manifest(b"winner-from-b", 13);
    execute_mutate(
        &overwritten,
        &MutateOp::SetManifest {
            ino: f,
            base_manifest: Some(baseline.clone()),
            manifest: theirs.clone(),
            size: 13,
            mtime_ns: None,
            ctime_ns: None,
        },
        Some(rid(9)),
    )
    .unwrap();

    // The holder's O_TRUNC rewrite, unshipped when it is deposed.
    holder.set_holder_epoch(1);
    let truncate = MutateOp::Setattr {
        ino: f,
        mode: None,
        uid: None,
        gid: None,
        size: Some(0),
        atime_ns: None,
        mtime_ns: None,
    };
    execute_mutate(&holder, &truncate, Some(rid(1))).unwrap();
    let clipped = holder.manifest(f).unwrap().expect("a clipped manifest");
    assert_ne!(clipped, baseline, "the truncate clips the manifest");
    let mine = one_chunk_manifest(b"stranded-from-a", 15);
    holder
        .set_manifest_dirty(f, Some(&clipped), &mine, 15, None, None, &[])
        .unwrap();
    holder.set_holder_epoch(0);
    holder.strand_below_epoch(2).unwrap();
    assert_eq!(holder.manifest(f).unwrap(), Some(baseline.clone()));

    let queued = holder.pending_replays().unwrap();
    assert_eq!(queued.len(), 2, "{queued:?}");
    assert_eq!(queued[0].op, truncate);
    let conditional = queued[0].conditional_truncate().expect("a before-image");
    assert_eq!(
        conditional,
        MutateOp::SetManifest {
            ino: f,
            base_manifest: Some(baseline.clone()),
            manifest: clipped.clone(),
            size: 0,
            mtime_ns: None,
            ctime_ns: None,
        },
        "the truncate replays as the cut, checked against what it found"
    );
    let MutateOp::SetManifest {
        base_manifest,
        manifest,
        ..
    } = &queued[1].op
    else {
        panic!("the write replays as a manifest commit: {:?}", queued[1].op)
    };
    assert_eq!(
        base_manifest.as_deref(),
        Some(clipped.as_slice()),
        "the commit keeps the base it was composed on"
    );
    assert_eq!(manifest, &mine);

    // Where nobody else wrote the file, both land ...
    execute_mutate(&successor, &conditional, Some(queued[0].rid)).unwrap();
    execute_mutate(&successor, &queued[1].op, Some(queued[1].rid)).unwrap();
    assert_eq!(successor.manifest(f).unwrap(), Some(mine.clone()));
    assert_eq!(successor.getattr(f).unwrap().unwrap().size, 15);
    // ... and where somebody did, neither cuts nor overwrites it.
    assert!(
        execute_mutate(&overwritten, &conditional, Some(queued[0].rid)).is_err(),
        "the truncate never cuts a file written since"
    );
    assert!(
        execute_mutate(&overwritten, &queued[1].op, Some(queued[1].rid)).is_err(),
        "an edit-vs-edit overlap must still fail the base check"
    );
    assert_eq!(overwritten.manifest(f).unwrap(), Some(theirs));
}

/// A commit queued after a truncate keeps whatever base it was composed
/// on, and a truncate that cut nothing (a truncate up) has no conditional
/// form: it replays as the no-op of its rid when folded.
#[test]
fn a_stranded_commit_not_composed_on_the_cut_keeps_its_base() {
    let holder = Meta::open_in_memory().unwrap();
    let f = holder.create(ROOT_INO, "f", 0o644, 0, 0).unwrap().ino;
    let baseline = one_chunk_manifest(b"baseline", 8);
    holder.set_manifest(f, &baseline, 8).unwrap();
    ship_all(&holder, 1);
    holder.set_holder_epoch(1);
    let truncate = |size| MutateOp::Setattr {
        ino: f,
        mode: None,
        uid: None,
        gid: None,
        size: Some(size),
        atime_ns: None,
        mtime_ns: None,
    };
    // A truncate-up cuts nothing: the commit's base is the uncut manifest.
    execute_mutate(&holder, &truncate(20), Some(rid(1))).unwrap();
    let grown = one_chunk_manifest(b"grown", 20);
    holder
        .set_manifest_dirty(f, Some(&baseline), &grown, 20, None, None, &[])
        .unwrap();
    // A truncate whose following commit composed on some other base.
    execute_mutate(&holder, &truncate(0), Some(rid(2))).unwrap();
    let elsewhere = one_chunk_manifest(b"elsewhere", 9);
    let last = one_chunk_manifest(b"last", 4);
    // The holder itself would refuse a commit on that base, so it is
    // queued behind the stranded truncate directly.
    holder.set_holder_epoch(0);
    holder.strand_below_epoch(2).unwrap();
    holder
        .queue_replay(
            rid(3),
            &MutateOp::SetManifest {
                ino: f,
                base_manifest: Some(elsewhere.clone()),
                manifest: last,
                size: 4,
                mtime_ns: None,
                ctime_ns: None,
            },
            &Default::default(),
        )
        .unwrap();
    let queued = holder.pending_replays().unwrap();
    let bases: Vec<Option<Vec<u8>>> = queued
        .iter()
        .filter_map(|q| match &q.op {
            MutateOp::SetManifest { base_manifest, .. } => Some(base_manifest.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(bases, vec![Some(baseline), Some(elsewhere)], "{queued:?}");
    assert_eq!(
        queued[0].conditional_truncate(),
        None,
        "a truncate up cut nothing"
    );
    assert!(queued[2].conditional_truncate().is_some());
}

/// F1/F9 (review T3), the path the check at the write leaves to the
/// log-slot CAS: a holder's tagged write whose transaction began before its
/// lease's expiry (it passed every check) and committed after a successor
/// took over is stranded by the successor's segment, rolled back and queued
/// for replay by rid *with its fencing token*; the replay, at a sequencer
/// that holds no such grant (exact or refused), is
/// refused (`LockLapsed`): the write never lands over the next holder's,
/// and the stranded op's acknowledgement becomes a conflict copy.
#[test]
fn a_tagged_row_stranded_past_its_lease_replays_with_its_token_and_is_refused() {
    use constellation_meta::locks::{GrantId, LockTag, LockToken};
    use constellation_meta::{execute_tagged, MetaError};
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    let tag = LockTag(vec![LockToken::window(GrantId { node: 9, seq: 1 }, 5_000)]);
    let op = MutateOp::Create {
        parent: ROOT_INO,
        name: "ref".into(),
        ino: (3 << 40) | 1,
        mode: 0o644,
        uid: 0,
        gid: 0,
    };
    execute_tagged(&meta, &op, Some(rid(1)), &tag, Now::same(1_000)).unwrap();
    meta.set_holder_epoch(0);
    let successor = vec![LogRecord::Create {
        parent: ROOT_INO,
        name: "theirs".into(),
        ino: (4 << 40) | 1,
        mode: 0o644,
        uid: 0,
        gid: 0,
        time_ns: 5,
    }];
    let applied = meta
        .apply_segment(1, 2, &successor, &TouchSet::default())
        .unwrap();
    assert_eq!(applied.stranded.locals, 1);
    assert!(
        meta.lookup(ROOT_INO, "ref").unwrap().is_none(),
        "rolled back"
    );
    let queued = meta.pending_replays().unwrap();
    assert_eq!(queued.len(), 1);
    assert_eq!(queued[0].rid, rid(1));
    // (Without its receipt: a replayed token has no transit bound and is
    // judged exactly or refused, plan 43 C7b, row 31.)
    let without_receipt = LockTag(
        tag.0
            .iter()
            .map(|t| LockToken { recv: None, ..*t })
            .collect(),
    );
    assert_eq!(
        queued[0].lock_tag, without_receipt,
        "the replay carries its token"
    );
    // Replayed by rid at a sequencer that never held the grant, after the
    // window: refused, nothing written.
    let next = Meta::open_in_memory().unwrap();
    let r = execute_tagged(
        &next,
        &queued[0].op,
        Some(rid(1)),
        &queued[0].lock_tag,
        Now::same(6_000),
    );
    assert!(matches!(r, Err(MetaError::LockLapsed)), "{r:?}");
    assert!(next.lookup(ROOT_INO, "ref").unwrap().is_none());
}

/// Plan 30 §M11 (long-delegated-late-answers seed 9287): a root's
/// appended row of a delegate's transaction is its generation's, so a
/// deposition leaves it in the journal; a segment of the successor that
/// carries the same rid's outcome makes the `completed` row the log's
/// (`outcome_from_log`). (Before seed 2560's fix the journal still held the
/// record after that segment; now the segment supersedes it.)
#[test]
fn a_segment_carrying_a_journaled_rid_makes_its_outcome_the_logs() {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    let create = |name: &str, ino: u64| LogRecord::Create {
        parent: ROOT_INO,
        name: name.into(),
        ino,
        mode: 0o644,
        uid: 0,
        gid: 0,
        time_ns: 5,
    };
    let r = rid(1);
    assert!(meta
        .apply_delegate_tx(
            &[create("m", (2 << 40) | 1), LogRecord::Completed { rid: r }],
            Some(r),
            4,
            1,
            constellation_meta::Position::ZERO
        )
        .unwrap());
    assert!(meta.completed_position(r).unwrap().is_some());
    assert!(!meta.outcome_from_log(r).unwrap(), "the journal's row");
    meta.set_holder_epoch(0);
    meta.strand_below_epoch(2).unwrap();
    assert!(
        meta.journal_len().unwrap() > 0,
        "the generation's row stays"
    );
    assert!(!meta.outcome_from_log(r).unwrap());

    let seg = [create("m", (2 << 40) | 1), LogRecord::Completed { rid: r }];
    meta.apply_segment(1, 2, &seg, &TouchSet::default())
        .unwrap();
    // Seed 2560: the segment lands the rid under no origin, so the append
    // is superseded (left, it would ship with this node's next tenure and
    // complete the rid twice); the outcome is the log's either way.
    assert_eq!(meta.journal_len().unwrap(), 0);
    assert!(meta.outcome_from_log(r).unwrap());
    assert!(!meta.outcome_from_log(rid(2)).unwrap(), "no row at all");
}

/// Plan 43 C2 (§3.1): a `DelegateNodeGroup` record sets the generation's row in the
/// table — its latest version's backups, and every backup any version named —
/// and the generation's end deletes it.
#[test]
fn a_deleg_group_record_updates_the_table_row() {
    let (meta, _d) = delegate_of_three_rows();
    let gen = 7;
    assert_eq!(meta.deleg_group(gen).unwrap(), None, "no record: version 0");
    let group = |version, backups: Vec<u64>| LogRecord::DelegateNodeGroup {
        node: 2,
        gen,
        version,
        backups,
    };
    meta.apply_segment(2, 1, &[group(1, vec![4])], &TouchSet::default())
        .unwrap();
    let row = meta.deleg_group(gen).unwrap().expect("a row");
    assert_eq!((row.version, row.backups, row.named), (1, vec![4], vec![4]));
    // The backup is removed, then another named: `named` keeps both.
    meta.apply_segment(3, 1, &[group(2, vec![])], &TouchSet::default())
        .unwrap();
    let row = meta.deleg_group(gen).unwrap().expect("a row");
    assert_eq!(
        (row.version, row.backups, row.named),
        (2, vec![], vec![4]),
        "removed: no member, still named"
    );
    meta.apply_segment(4, 1, &[group(3, vec![5])], &TouchSet::default())
        .unwrap();
    let row = meta.deleg_group(gen).unwrap().expect("a row");
    assert_eq!(
        (row.version, row.backups, row.named),
        (3, vec![5], vec![4, 5])
    );
    // The generation's end takes the row with the table's.
    let end = vec![LogRecord::DelegateNodeEnded {
        node: 2,
        gen,
        through: 1,
    }];
    meta.apply_segment(5, 1, &end, &TouchSet::default())
        .unwrap();
    assert_eq!(
        meta.deleg_group(gen).unwrap(),
        None,
        "ended with the generation"
    );
}

/// A record of a version at or below the row's (a replayed segment, a
/// stale re-ship) changes nothing.
#[test]
fn a_stale_deleg_group_record_is_ignored() {
    let (meta, _d) = delegate_of_three_rows();
    let gen = 7;
    let group = |version, backups: Vec<u64>| LogRecord::DelegateNodeGroup {
        node: 2,
        gen,
        version,
        backups,
    };
    meta.apply_segment(2, 1, &[group(2, vec![5])], &TouchSet::default())
        .unwrap();
    meta.apply_segment(3, 1, &[group(1, vec![4])], &TouchSet::default())
        .unwrap();
    meta.apply_segment(4, 1, &[group(2, vec![6])], &TouchSet::default())
        .unwrap();
    let row = meta.deleg_group(gen).unwrap().expect("a row");
    assert_eq!(
        (row.version, row.backups, row.named),
        (2, vec![5], vec![5]),
        "a lower or equal version moves nothing"
    );
}

/// Plan 43 C2 (§3.8): at the end of a generation a delegate's rows past the
/// cut that waited for a group (`DelegateNodeGroup`: their clients were never
/// answered) are dropped, not queued for replay; a `Lone` row — answered on
/// the delegate's disk alone — is replayed as before. Fails on the parent,
/// which queued all of them.
#[test]
fn a_recalled_delegates_gated_rows_are_dropped_and_its_lone_rows_replayed() {
    use constellation_meta::{PendingClass, RowCommit};
    let meta = Meta::open_in_memory().unwrap();
    let d = (2 << 40) | 1;
    meta.apply_segment(
        1,
        1,
        &[LogRecord::Mkdir {
            parent: ROOT_INO,
            name: "d".into(),
            ino: d,
            mode: 0o755,
            uid: 0,
            gid: 0,
            time_ns: 1,
        }],
        &TouchSet::default(),
    )
    .unwrap();
    let gen = 7;
    for (seq, name, class) in [
        (1, "a", RowCommit::DELEG_GROUP),
        (2, "b", RowCommit::LONE),
        (3, "c", RowCommit::DELEG_GROUP),
    ] {
        let _class = PendingClass::set(class);
        let op = MutateOp::Create {
            parent: d,
            name: name.into(),
            ino: (2 << 40) | (10 + seq),
            mode: 0o644,
            uid: 0,
            gid: 0,
        };
        meta.delegate_execute(
            &op,
            Some(rid(seq)),
            gen,
            Default::default(),
            &Default::default(),
            Now::same(0),
        )
        .unwrap();
        meta.session().note_stream(gen, seq);
    }
    let end = vec![LogRecord::DelegateNodeEnded {
        node: 2,
        gen,
        through: 0,
    }];
    let applied = meta
        .apply_segment(2, 1, &end, &TouchSet::default())
        .unwrap();
    assert_eq!(
        (applied.stranded.deleg_dropped, applied.stranded.locals),
        (2, 1),
        "the group rows dropped, the lone row queued"
    );
    let queued: Vec<_> = meta
        .pending_replays()
        .unwrap()
        .into_iter()
        .map(|q| q.rid)
        .collect();
    assert_eq!(queued, vec![rid(2)], "only the lone row is replayed");
    // None of the three is here any more.
    for name in ["a", "b", "c"] {
        assert!(meta.lookup(d, name).unwrap().is_none(), "{name}");
    }
    assert_eq!(meta.speculation_counts().unwrap().local, 0);
}

/// Plan 46 M1.3 step 13 (D6): the returned holder of an abandoned sticky
/// stream. Its `Final` rows past the abandon's cut (`DelegateNodeEnded` plus
/// `GroupAbandoned`) are queued for replay by rid, never dropped: the drop is
/// for the rows that waited for a group. Passes on the parent; guards the
/// operator's "a returned holder replays its copies by rid".
#[test]
fn a_sticky_holders_final_rows_past_an_abandon_cut_are_queued_for_replay() {
    use constellation_meta::{PendingClass, RowCommit};
    let meta = Meta::open_in_memory().unwrap();
    let d = (2 << 40) | 1;
    meta.apply_segment(
        1,
        1,
        &[LogRecord::Mkdir {
            parent: ROOT_INO,
            name: "d".into(),
            ino: d,
            mode: 0o755,
            uid: 0,
            gid: 0,
            time_ns: 1,
        }],
        &TouchSet::default(),
    )
    .unwrap();
    let gen = 7;
    for seq in 1..=5u64 {
        let _class = PendingClass::set(RowCommit::FINAL);
        let op = MutateOp::Create {
            parent: d,
            name: format!("f{seq}"),
            ino: (2 << 40) | (10 + seq),
            mode: 0o644,
            uid: 0,
            gid: 0,
        };
        meta.delegate_execute(
            &op,
            Some(rid(seq)),
            gen,
            Default::default(),
            &Default::default(),
            Now::same(0),
        )
        .unwrap();
        meta.session().note_stream(gen, seq);
    }
    let end = vec![
        LogRecord::DelegateNodeEnded {
            node: 2,
            gen,
            through: 3,
        },
        LogRecord::GroupAbandoned {
            epoch: 0,
            gen,
            through_known: 3,
        },
    ];
    let applied = meta
        .apply_segment(2, 1, &end, &TouchSet::default())
        .unwrap();
    assert_eq!(
        applied.stranded.deleg_dropped, 0,
        "a Final row is never dropped"
    );
    let queued: std::collections::BTreeSet<_> = meta
        .pending_replays()
        .unwrap()
        .into_iter()
        .map(|q| q.rid)
        .collect();
    assert!(
        queued.contains(&rid(4)) && queued.contains(&rid(5)),
        "rows past the cut are replayed: {queued:?} ({:?})",
        applied.stranded
    );
}

/// xcheckfs two-node runs, the delegate's other walks of its outstanding
/// stream: each stream or backup batch (`delegate_txs_from`) read every
/// one of its transactions, ops and all; each parked acknowledgement check
/// (`delegate_tx_pending`, the set behind `complete_ready`) and each ship
/// envelope (`journal_origins`, every head per shipped row) read every
/// head. They read the batch, the one transaction, the shipped
/// transactions now. Fails on the parent: 2,000 rows a call, 160,000 in
/// all.
#[test]
fn a_delegates_stream_reads_take_the_rows_asked_for_not_the_whole_stream() {
    let meta = Meta::open_in_memory().unwrap();
    let d = (2 << 40) | 1;
    meta.apply_segment(1, 1, &mkdirs(&[("d", d)]), &TouchSet::default())
        .unwrap();
    let gen = 7;
    let n = 2000u64;
    let own: Vec<(Vec<LogRecord>, u64)> = (1..=n)
        .map(|i| delegate_create(&meta, gen, i, d, &format!("f{i}"), (2 << 40) | (10 + i)))
        .collect();
    let journal: Vec<u64> = meta
        .take_journal(usize::MAX)
        .unwrap()
        .into_iter()
        .map(|(s, _)| s)
        .collect();
    let per_tx = journal.len() / n as usize;
    let tail = &journal[journal.len() - 4 * per_tx..];
    let calls = 20u64;
    let before = meta.local_rows_read();
    for i in 0..calls {
        let from = n - 10 - i;
        let txs = meta.delegate_txs_from(gen, from, 8).unwrap();
        assert_eq!(txs.first().map(|t| t.idx), Some(from));
        assert!(txs.windows(2).all(|w| w[0].idx + 1 == w[1].idx));
        assert!(meta
            .delegate_tx_pending(gen, own[(from - 1) as usize].1)
            .unwrap());
        assert!(!meta.delegate_tx_pending(gen, n + 1).unwrap());
        let origins = meta.journal_origins(tail).unwrap();
        assert!(origins.iter().all(|(g, i)| *g == gen && *i > n - 4));
    }
    let read = meta.local_rows_read() - before;
    assert!(
        read <= 1_000,
        "{calls} rounds of stream reads read {read} rows of a {n}-row stream"
    );
}

/// placement-hot seed 6239 (lease reads 0:0:800:1000): a root grants a
/// generation and journals its end, and both rows leave the journal
/// unshipped when it is deposed (the rebuild drops them). The log never
/// named the generation, so the successor grants the same number afresh,
/// here to this node. The void the deposed root's own end left in its
/// session must not outlive that end: this node's dependency on its own row
/// of the new generation was dropped from its next write's `deps`, the root
/// executed that write at once, ahead of the row, and the log broke the
/// node's program order. Fails before the fix: the generation stays voided
/// and the `deps` carry no index of it.
#[test]
fn a_reused_generation_number_drops_the_void_a_deposed_roots_unshipped_end_left() {
    let gen = 18;
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    meta.apply_records_journaled(&[LogRecord::delegate_one(
        4,
        gen,
        ROOT_INO,
        SubtreeKind::Placed,
    )])
    .unwrap();
    meta.apply_records_journaled(&[LogRecord::DelegateNodeEnded {
        node: 2,
        gen,
        through: 0,
    }])
    .unwrap();
    // As `Core` voids it once the end is journaled (`delegate.rs`).
    meta.session().void_stream(gen, 0);
    meta.session().note_void_cut(gen, 0);
    // Deposed: the rebuild drops both unshipped rows.
    meta.set_holder_epoch(0);
    meta.replace_ns_from_rebuilt(&Meta::open_in_memory().unwrap(), &Default::default())
        .unwrap();
    assert_eq!(meta.journal_len().unwrap(), 0);
    // The successor's grant of the same number, to this node, from the log.
    meta.apply_segment(
        1,
        2,
        &[LogRecord::delegate_one(
            1,
            gen,
            ROOT_INO,
            SubtreeKind::Placed,
        )],
        &TouchSet::default(),
    )
    .unwrap();
    // This node executes its own op in it (row 1, not appended yet).
    meta.session().note_stream(gen, 1);
    let session = meta.session();
    assert!(
        !session.is_voided(gen),
        "the log's grant is a live generation"
    );
    let deps = session.deps().expect("fits");
    assert_eq!(
        deps.streams.get(gen),
        Some(1),
        "the next write depends on this node's own row of the new generation"
    );
}

/// G1 follow-up (ADR-41): `holder_appends_from(gen, from)` is the
/// generation's `holder_appends(gen)` from stream index `from` on, as a
/// root's cap reads it past the committed prefix it sent: every `from`
/// below, at and past the rows, with the origin's other generations, a
/// delegate's own rows (not a holder's appends) and the shipped rows left
/// out the way the full read leaves them.
#[test]
fn holder_appends_from_is_the_full_read_from_the_index_on() {
    let meta = Meta::open_in_memory().unwrap();
    let (gen, other) = (4, 5);
    let append = |gen: u64, idx: u64| {
        let r = Rid {
            node: 2,
            incarnation: 1,
            seq: gen * 100 + idx,
        };
        let create = LogRecord::Create {
            parent: ROOT_INO,
            name: format!("g{gen}i{idx}"),
            ino: (2 << 40) | (gen * 100 + idx),
            mode: 0o644,
            uid: 0,
            gid: 0,
            time_ns: 5,
        };
        assert!(meta
            .apply_delegate_tx(
                &[create, LogRecord::Completed { rid: r }],
                Some(r),
                gen,
                idx,
                constellation_meta::Position::ZERO
            )
            .unwrap());
    };
    let check = |meta: &Meta, gen: u64, top: u64| {
        let full = meta.holder_appends(gen).unwrap();
        for from in (0..=top + 2).chain([u64::MAX]) {
            let want: Vec<(u64, u64)> = full.iter().filter(|(i, _)| *i >= from).copied().collect();
            assert_eq!(
                meta.holder_appends_from(gen, from).unwrap(),
                want,
                "gen {gen} from {from}"
            );
        }
        full
    };
    // The holder's appends: indexes 1 to 6 of `gen`, 1 to 2 of `other`.
    meta.set_holder_epoch(1);
    for idx in 1..=6 {
        append(gen, idx);
        if idx <= 2 {
            append(other, idx);
        }
    }
    let full = check(&meta, gen, 6);
    assert_eq!(
        full.iter().map(|(i, _)| *i).collect::<Vec<_>>(),
        (1..=6).collect::<Vec<_>>()
    );
    assert_eq!(meta.holder_appends_from(gen, 4).unwrap().len(), 3);
    assert!(meta.holder_appends_from(gen, 7).unwrap().is_empty());
    assert!(meta.holder_appends_from(gen, u64::MAX).unwrap().is_empty());
    assert_eq!(check(&meta, other, 2).len(), 2);
    // A generation 0 holds none; nor does one nothing was appended in.
    assert!(meta.holder_appends_from(0, 0).unwrap().is_empty());
    assert!(meta.holder_appends_from(99, 0).unwrap().is_empty());
    // A delegate's own rows (no holder epoch) are not a holder's appends.
    meta.set_holder_epoch(0);
    let d = (2 << 40) | 1;
    meta.apply_segment(1, 1, &mkdirs(&[("d", d)]), &TouchSet::default())
        .unwrap();
    let tip = meta.journal_tip().unwrap();
    for i in 1..=3 {
        // (The root's group holds the appends: they hold no op back.)
        let _core = constellation_meta::AppendGuardScope::core(tip);
        delegate_create(
            &meta,
            8,
            50 + i,
            d,
            &format!("own{i}"),
            (2 << 40) | (700 + i),
        );
    }
    assert!(check(&meta, 8, 3).is_empty());
    // The first three of `gen` ship, in the journal's order: what is left
    // is the rest, read from any index.
    let through = full[2].1;
    let seqs: Vec<u64> = meta
        .take_journal(usize::MAX)
        .unwrap()
        .into_iter()
        .map(|(s, _)| s)
        .take_while(|s| *s <= through)
        .collect();
    meta.ack_journal_rows_at(&seqs, 2).unwrap();
    let left = check(&meta, gen, 6);
    assert_eq!(
        left.iter().map(|(i, _)| *i).collect::<Vec<_>>(),
        vec![4, 5, 6]
    );
    assert_eq!(meta.holder_appends_from(gen, 0).unwrap(), left);
    assert_eq!(
        meta.holder_appends_from(gen, 5).unwrap(),
        left[1..].to_vec()
    );
    // (`other`'s two rows came before them in the journal: shipped too.)
    assert!(check(&meta, other, 2).is_empty());
}

/// The delegate's rid for stream index `seq` (L2 tests).
fn delegate_rid(seq: u64) -> Rid {
    Rid {
        node: 2,
        incarnation: 1,
        seq,
    }
}

fn create_rec(name: &str, ino: u64) -> LogRecord {
    LogRecord::Create {
        parent: ROOT_INO,
        name: name.into(),
        ino,
        mode: 0o644,
        uid: 0,
        gid: 0,
        time_ns: 5,
    }
}

/// The root appends the delegate's row `idx` of generation `gen`, as
/// `on_delegate_stream` does: no class set, so it is journaled `Lone`.
fn root_appends(meta: &Meta, gen: u64, idx: u64, name: &str) {
    assert!(meta
        .apply_delegate_tx(
            // As the delegate journaled it: the op's records and its
            // completion (the append is verbatim).
            &[
                create_rec(name, (2 << 40) | idx),
                LogRecord::Completed {
                    rid: delegate_rid(idx),
                },
            ],
            Some(delegate_rid(idx)),
            gen,
            idx,
            constellation_meta::Position::ZERO,
        )
        .unwrap());
    meta.session().note_stream(gen, idx);
}

/// The journal seq of the newest row.
fn last_seq(meta: &Meta) -> u64 {
    meta.take_journal(usize::MAX).unwrap().last().unwrap().0
}

/// The root's own row (generation 0), journaled `Lone`: a lone root's op.
fn root_own_lone(meta: &Meta, name: &str, ino: u64, seq: u64) {
    use constellation_meta::{PendingClass, RowCommit};
    let _class = PendingClass::set(RowCommit::LONE);
    let op = MutateOp::Create {
        parent: ROOT_INO,
        name: name.into(),
        ino,
        mode: 0o644,
        uid: 0,
        gid: 0,
    };
    execute_mutate(meta, &op, Some(rid(seq))).unwrap();
}

/// L2 (`delegated-no-backup-root-near` seed 1680 under slow lease reads on
/// main; `placement-hot` seed 8557 on the tree before the settle fixes): a
/// deposed root whose journal holds its unshipped appends of a delegate's
/// rows is rebuilt from the log. A root journals such an append `Lone`; it
/// is gated only when another node re-asks the rid (the journaled answer
/// re-tags it, `reclass_journal_tx`, `Archive`) or a predecessor's tail is
/// adopted (`apply_adopted_records_from`, `RootGroup`). Both are the
/// generation's rows, which the delegate re-streams and another node (the
/// asker, the predecessor's members) holds a copy of: the rebuild rolls them
/// back and queues nothing, so the deposed root holds no executable copy of
/// a rid someone else retries (I2). Plan 46 M1.2 step 14: the class says
/// nothing of whether the append committed (a lone root's journal commits
/// nothing for a delegate), so an append still `Lone` is not queued either:
/// every append is kept as a member copy of its generation (the delegate
/// re-streams it, or the next root's seal reads it), and the root's own
/// gated row goes to the member copy of its epoch.
#[test]
fn a_rebuild_queues_no_append_of_a_delegates_row() {
    use constellation_meta::{PendingClass, RowCommit};
    let gen = 5;
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    // Idx 1: appended `Lone`, then re-tagged by a re-ask's answer.
    root_appends(&meta, gen, 1, "a");
    assert!(meta
        .reclass_journal_tx(last_seq(&meta), RowCommit::ARCHIVE)
        .unwrap());
    // Idx 2: a predecessor's adopted tail (`RootGroup`).
    meta.apply_adopted_records_from(
        &[create_rec("g", (2 << 40) | 2)],
        Some(delegate_rid(2)),
        (gen, 2),
    )
    .unwrap();
    meta.session().note_stream(gen, 2);
    // Idx 3: nobody asked: stays `Lone`.
    root_appends(&meta, gen, 3, "l");
    // And the root's own committed row (generation 0).
    {
        let _class = PendingClass::set(RowCommit::ROOT_GROUP);
        let op = MutateOp::Create {
            parent: ROOT_INO,
            name: "own".into(),
            ino: (3 << 40) | 1,
            mode: 0o644,
            uid: 0,
            gid: 0,
        };
        execute_mutate(&meta, &op, Some(rid(9))).unwrap();
    }
    // Deposed: the rebuild from the log (which carries none of them).
    meta.set_holder_epoch(0);
    meta.replace_ns_from_rebuilt(&Meta::open_in_memory().unwrap(), &Default::default())
        .unwrap();
    assert_eq!(meta.journal_len().unwrap(), 0);
    // Plan 46 M1.2 step 14: no root append is queued, whatever its class (a
    // `Lone` one too: the lone journal commits nothing for a delegate); all
    // three are the generation's, kept verbatim as its member copy.
    let queued: Vec<(Rid, RowCommit)> = meta
        .pending_replays()
        .unwrap()
        .into_iter()
        .map(|q| (q.rid, q.class))
        .collect();
    assert_eq!(queued, vec![], "no append of a delegate's row is queued");
    assert_eq!(
        meta.deleg_backup_tail(gen)
            .unwrap()
            .iter()
            .map(|t| t.idx)
            .collect::<Vec<_>>(),
        vec![1, 2, 3]
    );
    for seq in [1, 2] {
        assert_eq!(
            meta.completed_position(delegate_rid(seq)).unwrap(),
            None,
            "the dropped append's completion goes with it"
        );
    }
    // Unchanged: the generation's log index is taken back below the appends.
    assert_eq!(meta.log_stream_idx(gen).unwrap(), 0);
    assert_eq!(meta.session().stream_applied(gen), 0);
    // Unchanged: the root's own gated row is in its epoch's member copy.
    assert!(meta.member_copy_carries(rid(9)).unwrap());
}

/// Seed 2560 (long-delegated-late-answers): a deposed root's appends of a
/// delegate's rows stay in its journal (the delegate re-streams them to the
/// successor, whose segment retires them by origin). Here the successor
/// lands two of the rids by another copy instead (the delegate took the
/// root and replayed its rows by rid), with no origin and no recall of the
/// generation. The appends whose outcomes the segment carries are
/// superseded: rolled back, the segment applied in their place, and not
/// left to ship with this node's next tenure (the log would complete the
/// rids twice). The refusal the segment does not carry stays: it is its
/// outcome's only carrier. Fails before: the journal keeps all three.
#[test]
fn a_later_tenures_segment_landing_an_appended_rid_supersedes_the_append() {
    use constellation_types::Code;
    let gen = 5;
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    root_appends(&meta, gen, 1, "a");
    let refused = LogRecord::Refused {
        rid: delegate_rid(2),
        code: Code::Exists,
    };
    assert!(meta
        .apply_delegate_tx(
            std::slice::from_ref(&refused),
            Some(delegate_rid(2)),
            gen,
            2,
            constellation_meta::Position::ZERO
        )
        .unwrap());
    meta.session().note_stream(gen, 2);
    root_appends(&meta, gen, 3, "c");
    // Deposed; the successor's segment (epoch 2) lands idx 1 and 3 by rid.
    meta.set_holder_epoch(0);
    let records = [
        create_rec("a", (2 << 40) | 1),
        LogRecord::Completed {
            rid: delegate_rid(1),
        },
        create_rec("c", (2 << 40) | 3),
        LogRecord::Completed {
            rid: delegate_rid(3),
        },
    ];
    meta.apply_segment_rows(
        1,
        2,
        4,
        &[1, 2, 3, 4],
        &[(0, 0); 4],
        &records,
        &TouchSet::default(),
    )
    .unwrap();
    let left: Vec<LogRecord> = meta
        .take_journal(usize::MAX)
        .unwrap()
        .into_iter()
        .map(|(_, rec)| rec)
        .collect();
    assert_eq!(
        left,
        vec![refused],
        "only the refusal the log does not carry is left to ship"
    );
    assert!(
        meta.pending_replays().unwrap().is_empty(),
        "a superseded append is not queued"
    );
    for seq in [1, 3] {
        assert_eq!(
            meta.completed_position(delegate_rid(seq)).unwrap(),
            Some(0),
            "the rid's outcome is the log's"
        );
    }
    assert!(meta.lookup(ROOT_INO, "a").unwrap().is_some());
    assert!(meta.lookup(ROOT_INO, "c").unwrap().is_some());
    // A segment of the same tenure, or one that names the origin, is not a
    // supersession: the append ships (or retires) as its generation's row.
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    root_appends(&meta, gen, 1, "a");
    meta.set_holder_epoch(0);
    meta.apply_segment_rows(
        1,
        2,
        2,
        &[1, 2],
        &[(gen, 1), (gen, 1)],
        &records[..2],
        &TouchSet::default(),
    )
    .unwrap();
    assert_eq!(meta.journal_len().unwrap(), 0, "retired by its origin");
    assert!(meta.pending_replays().unwrap().is_empty());
}

/// The deposed root's one append of a delegate's row `idx` (generation 5,
/// created as `name`), at epoch 1, and the journal's rows of it afterwards.
fn deposed_after_one_append(name: &str) -> Meta {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    root_appends(&meta, 5, 1, name);
    meta.set_holder_epoch(0);
    meta
}

/// Seed 2560, review SHOULD-3 (a): the later tenure's segment carries the
/// rid as a `Refused` (a rescue by rid refused what the append completed).
/// The log's first outcome is the rid's: the append is superseded, the
/// refusal is what the log answers, and the append's effect is gone. Fails
/// before: the journal keeps the append and its name stays.
#[test]
fn a_refusal_landed_by_rid_supersedes_a_completed_append() {
    use constellation_types::Code;
    let meta = deposed_after_one_append("a");
    let records = [LogRecord::Refused {
        rid: delegate_rid(1),
        code: Code::Exists,
    }];
    meta.apply_segment_rows(1, 2, 1, &[1], &[(0, 0)], &records, &TouchSet::default())
        .unwrap();
    assert_eq!(meta.journal_len().unwrap(), 0, "the append is dropped");
    assert!(meta.pending_replays().unwrap().is_empty());
    assert_eq!(
        meta.refused_code(delegate_rid(1)).unwrap(),
        Some(Code::Exists),
        "the log's refusal is the rid's outcome"
    );
    assert!(
        meta.lookup(ROOT_INO, "a").unwrap().is_none(),
        "the append's effect is rolled back"
    );
}

/// Seed 2560, review SHOULD-3 (b): the segment carries the rid's outcome
/// and a `DelegateNodeEnded` of the generation below the row. The first pass drops
/// the append quietly, so the recall pass does not queue it (L2b (b)).
/// Fails before: the recall pass queues the append for a replay by rid.
#[test]
fn an_outcome_and_a_stream_end_in_one_segment_queue_nothing() {
    let meta = deposed_after_one_append("a");
    let records = [
        create_rec("a", (2 << 40) | 1),
        LogRecord::Completed {
            rid: delegate_rid(1),
        },
        LogRecord::DelegateNodeEnded {
            node: 2,
            gen: 5,
            through: 0,
        },
    ];
    meta.apply_segment_rows(
        1,
        2,
        3,
        &[1, 2, 3],
        &[(0, 0); 3],
        &records,
        &TouchSet::default(),
    )
    .unwrap();
    assert_eq!(meta.journal_len().unwrap(), 0, "the append is dropped");
    assert!(
        meta.pending_replays().unwrap().is_empty(),
        "the log holds the rid: nothing to replay"
    );
    assert_eq!(meta.completed_position(delegate_rid(1)).unwrap(), Some(0));
    assert!(meta.lookup(ROOT_INO, "a").unwrap().is_some());
}

/// Seed 2560, review SHOULD-3 (c): a segment of the append's own epoch
/// (`head.epoch == epoch`) is not a later tenure's: it names the origin and
/// retires the append, and without the origin it supersedes nothing.
#[test]
fn a_segment_of_the_appends_own_epoch_is_not_a_supersession() {
    let records = [
        create_rec("a", (2 << 40) | 1),
        LogRecord::Completed {
            rid: delegate_rid(1),
        },
    ];
    let meta = deposed_after_one_append("a");
    meta.apply_segment_rows(
        1,
        1,
        2,
        &[1, 2],
        &[(5, 1), (5, 1)],
        &records,
        &TouchSet::default(),
    )
    .unwrap();
    assert_eq!(meta.journal_len().unwrap(), 0, "retired by its origin");
    assert!(meta.pending_replays().unwrap().is_empty());
    // No origin named: the same-epoch segment leaves the append alone.
    let meta = deposed_after_one_append("a");
    meta.apply_segment_rows(
        1,
        1,
        2,
        &[1, 2],
        &[(0, 0); 2],
        &records,
        &TouchSet::default(),
    )
    .unwrap();
    assert_eq!(
        meta.journal_len().unwrap(),
        2,
        "not superseded by its own epoch's segment (its two records)"
    );
}

/// L2 (M2): the rebuild takes each journal row out before it examines the
/// next, so a row's `deps` on the delegates' rows ahead of it have to be
/// read from the intact journal. The root's own replay still waits for the
/// delegate's row it was ordered after, above all one the rebuild dropped,
/// which no queue entry orders it behind any more (a marker journaled after
/// the root appended the data row it follows). This is the deposed root's
/// retention rebuild, which runs with no epoch strand before it; on
/// `recover_deposed` the epoch strand already orders the captured own rows.
/// Fails before: the own replays carry no deps.
#[test]
fn a_rebuild_keeps_the_stream_deps_of_the_roots_own_replays() {
    use constellation_meta::RowCommit;
    let gen = 5;
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    // Idx 1: re-asked, so gated: dropped by the rebuild.
    root_appends(&meta, gen, 1, "a");
    meta.reclass_journal_tx(last_seq(&meta), RowCommit::ARCHIVE)
        .unwrap();
    root_own_lone(&meta, "m1", (3 << 40) | 1, 8);
    // Idx 2: still `Lone`: kept as a member copy too (step 14).
    root_appends(&meta, gen, 2, "b");
    root_own_lone(&meta, "m2", (3 << 40) | 2, 9);
    meta.set_holder_epoch(0);
    meta.replace_ns_from_rebuilt(&Meta::open_in_memory().unwrap(), &Default::default())
        .unwrap();
    let deps = |rid: Rid| {
        meta.pending_replays()
            .unwrap()
            .into_iter()
            .find(|q| q.rid == rid)
            .unwrap_or_else(|| panic!("{rid:?} is not queued"))
            .deps
    };
    assert!(
        meta.pending_replays()
            .unwrap()
            .iter()
            .all(|q| q.rid != delegate_rid(1)),
        "the dropped append is not queued"
    );
    assert_eq!(
        deps(rid(8)).get(gen),
        Some(1),
        "the first marker waits for the dropped row to reach the log"
    );
    assert!(
        meta.pending_replays()
            .unwrap()
            .iter()
            .all(|q| q.rid != delegate_rid(2)),
        "the lone append is a member copy, not queued"
    );
    assert_eq!(deps(rid(9)).get(gen), Some(2));
}
