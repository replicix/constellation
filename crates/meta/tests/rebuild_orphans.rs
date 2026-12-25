//! `Meta::replace_ns_from_rebuilt`'s `keep_orphans`: a namespace rebuild
//! (a deposition recovery, a retention-gap rebuild) keeps the orphan
//! records some view still has open — the manifest a handle reads
//! through — and drops the rest; a kept inode the rebuilt namespace
//! still names is not an orphan there and the namespace record wins.

use constellation_fs_core::types::ROOT_INO;
use constellation_meta::{Meta, MetaStore, SetXattrMode};
use std::collections::HashSet;

#[test]
fn a_rebuild_keeps_the_orphans_that_are_held_open_and_drops_the_rest() {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_node_prefix(1).unwrap();
    // `relinked` first: the side replica allocates it first too, so the
    // two agree on its inode.
    let relinked = meta.create(ROOT_INO, "relinked", 0o644, 0, 0).unwrap();
    let open = meta.create(ROOT_INO, "open", 0o644, 0, 0).unwrap();
    meta.set_manifest(open.ino, &[0xab; 64], 4096).unwrap();
    // Inline and over the inline budget (spilled while it had a name).
    meta.set_xattr(open.ino, "user.small", b"s", SetXattrMode::Set)
        .unwrap();
    meta.set_xattr(open.ino, "user.big", &[7; 2000], SetXattrMode::Set)
        .unwrap();
    let closed = meta.create(ROOT_INO, "closed", 0o644, 0, 0).unwrap();
    meta.set_manifest(closed.ino, &[0xcd; 64], 4096).unwrap();
    for name in ["open", "closed", "relinked"] {
        meta.unlink(ROOT_INO, name).unwrap();
    }
    assert_eq!(meta.orphans().unwrap().len(), 3);

    // The rebuilt namespace (the log's view): a fresh tree that still
    // names `relinked` (this node's unlink of it never shipped).
    let side = Meta::open_in_memory().unwrap();
    side.set_node_prefix(1).unwrap();
    let side_relinked = side.create(ROOT_INO, "relinked", 0o644, 0, 0).unwrap();
    assert_eq!(side_relinked.ino, relinked.ino, "same allocation order");
    // Burn the allocations `open` and `closed` took, so the side's own
    // directory does not land on either inode.
    for name in ["p-open", "p-closed"] {
        let p = side.create(ROOT_INO, name, 0o644, 0, 0).unwrap();
        side.unlink(ROOT_INO, name).unwrap();
        side.reap_orphan(p.ino).unwrap();
    }
    let dir = side.mkdir(ROOT_INO, "from-the-log", 0o755, 0, 0).unwrap();
    assert!(dir.ino != open.ino && dir.ino != closed.ino);

    let keep: HashSet<_> = [open.ino, relinked.ino].into_iter().collect();
    meta.replace_ns_from_rebuilt(&side, &keep).unwrap();

    // The open orphan survives with its manifest and its xattrs; the
    // closed one is gone.
    assert_eq!(meta.orphans().unwrap(), vec![open.ino]);
    assert_eq!(meta.manifest(open.ino).unwrap(), Some(vec![0xab; 64]));
    let mut names = meta.list_xattrs(open.ino).unwrap();
    names.sort();
    assert_eq!(names, ["user.big", "user.small"]);
    assert_eq!(
        meta.get_xattr(open.ino, "user.big").unwrap(),
        Some(vec![7; 2000])
    );
    let attr = meta.getattr(open.ino).unwrap().unwrap();
    assert_eq!(attr.nlink, 0);
    assert!(meta.getattr(closed.ino).unwrap().is_none());
    // The re-linked inode is the namespace's, not an orphan.
    assert!(meta.lookup(ROOT_INO, "relinked").unwrap().is_some());
    assert_eq!(meta.getattr(relinked.ino).unwrap().unwrap().nlink, 1);
    assert!(meta.lookup(ROOT_INO, "from-the-log").unwrap().is_some());
    // And it still reaps normally at the last close.
    meta.reap_orphan(open.ino).unwrap();
    assert!(meta.orphans().unwrap().is_empty());
    assert!(meta.getattr(open.ino).unwrap().is_none());
}

/// A replica rebuilt because the log was pruned past it never applied the
/// unlinks in the part it missed: a file open here that the rebuilt
/// namespace no longer names is still a named file in this replica. It is
/// kept as the orphan the unlink would have left. Fails before: only what
/// was an orphan here already was kept, and the open file was gone.
#[test]
fn a_rebuild_keeps_an_open_file_that_was_unlinked_in_the_part_it_missed() {
    let holder = Meta::open_in_memory().unwrap();
    holder.set_node_prefix(1).unwrap();
    let open = holder.create(ROOT_INO, "open", 0o644, 0, 0).unwrap();
    holder.set_manifest(open.ino, &[0xab; 64], 4096).unwrap();
    holder
        .set_xattr(open.ino, "user.big", &[7; 2000], SetXattrMode::Set)
        .unwrap();
    let closed = holder.create(ROOT_INO, "closed", 0o644, 0, 0).unwrap();
    let records: Vec<_> = holder
        .peek_journal_after(0)
        .unwrap()
        .into_iter()
        .map(|(_, r)| r)
        .collect();
    // This replica tailed the log up to here, then fell behind.
    let meta = Meta::open_in_memory().unwrap();
    meta.set_node_prefix(2).unwrap();
    meta.apply_segment(1, 1, &records, &Default::default())
        .unwrap();
    // Its own files, still open and not in the log yet: one journaled
    // without before-images, one captured with them.
    let own = meta.create(ROOT_INO, "own", 0o644, 0, 0).unwrap();
    assert_eq!(meta.speculation_counts().unwrap().local, 0);
    meta.set_holder_epoch(1);
    let captured = meta.create(ROOT_INO, "captured", 0o644, 0, 0).unwrap();
    assert_eq!(meta.speculation_counts().unwrap().local, 1);
    assert!(meta.orphans().unwrap().is_empty());
    assert_eq!(meta.getattr(open.ino).unwrap().unwrap().nlink, 1);

    // The log's view: both files unlinked meanwhile, its own never seen.
    let side = Meta::open_in_memory().unwrap();
    let keep: HashSet<_> = [open.ino, own.ino, captured.ino].into_iter().collect();
    meta.replace_ns_from_rebuilt(&side, &keep).unwrap();

    assert!(meta.lookup(ROOT_INO, "open").unwrap().is_none());
    assert_eq!(meta.orphans().unwrap(), vec![open.ino]);
    let attr = meta.getattr(open.ino).unwrap().unwrap();
    assert_eq!((attr.nlink, attr.size), (0, 4096));
    assert_eq!(meta.manifest(open.ino).unwrap(), Some(vec![0xab; 64]));
    assert_eq!(meta.list_xattrs(open.ino).unwrap(), ["user.big"]);
    assert_eq!(
        meta.get_xattr(open.ino, "user.big").unwrap(),
        Some(vec![7; 2000])
    );
    // Nobody had it open.
    assert!(meta.getattr(closed.ino).unwrap().is_none());
    // Not unlinked, only not shipped: their replay creates them again, and
    // as orphans their writes would be dropped at the close.
    assert!(meta.getattr(own.ino).unwrap().is_none());
    assert!(meta.getattr(captured.ino).unwrap().is_none());
    meta.reap_orphan(open.ino).unwrap();
    assert!(meta.getattr(open.ino).unwrap().is_none());
}

/// What the rebuild keeps of an inode removed in the part it missed is what
/// applying the removal leaves, whatever its kind — a directory that still
/// has an entry here included — and it is reaped the same way.
#[test]
fn a_kept_inode_is_the_orphan_that_applying_its_removal_leaves() {
    let holder = Meta::open_in_memory().unwrap();
    holder.set_node_prefix(1).unwrap();
    let file = holder.create(ROOT_INO, "file", 0o640, 1, 2).unwrap().ino;
    holder.set_manifest(file, &[0xab; 64], 4096).unwrap();
    let dir = holder.mkdir(ROOT_INO, "dir", 0o750, 1, 2).unwrap().ino;
    let link = holder.symlink(ROOT_INO, "link", "to", 1, 2).unwrap().ino;
    let inos = [file, dir, link];
    for ino in inos {
        holder
            .set_xattr(ino, "user.x", b"x", SetXattrMode::Set)
            .unwrap();
    }
    holder.create(dir, "child", 0o644, 0, 0).unwrap();
    let journal = |after| -> (Vec<_>, u64) {
        let rows = holder.peek_journal_after(after).unwrap();
        let last = rows.last().unwrap().0;
        (rows.into_iter().map(|(_, r)| r).collect(), last)
    };
    let (made, last) = journal(0);
    holder.unlink(dir, "child").unwrap();
    holder.rmdir(ROOT_INO, "dir").unwrap();
    for name in ["file", "link"] {
        holder.unlink(ROOT_INO, name).unwrap();
    }
    let (removed, _) = journal(last);

    let replica = || {
        let meta = Meta::open_in_memory().unwrap();
        meta.set_node_prefix(2).unwrap();
        meta.apply_segment(1, 1, &made, &Default::default())
            .unwrap();
        meta
    };
    let applied = replica();
    applied
        .apply_segment(2, 1, &removed, &Default::default())
        .unwrap();
    let rebuilt = replica();
    rebuilt
        .replace_ns_from_rebuilt(&Meta::open_in_memory().unwrap(), &inos.into())
        .unwrap();

    for ino in inos {
        let left = |meta: &Meta| {
            let a = meta.getattr(ino).unwrap().unwrap();
            assert_eq!(a.nlink, 0);
            (
                (a.kind, a.mode, a.uid, a.gid, a.size, a.nlink),
                meta.manifest(ino).unwrap(),
                meta.readlink(ino).unwrap(),
                meta.get_xattr(ino, "user.x").unwrap(),
            )
        };
        assert_eq!(left(&rebuilt), left(&applied));
        rebuilt.reap_orphan(ino).unwrap();
        assert!(rebuilt.getattr(ino).unwrap().is_none());
        assert!(rebuilt.list_xattrs(ino).unwrap_or_default().is_empty());
    }
    assert!(rebuilt.orphans().unwrap().is_empty());
}

/// ADR-88 (review confirm (ii)): a rebuild adopts the rebuilt log's applied
/// position, so a `RequesterFloor` row below it is never applied to this
/// store; the floor the rebuilt replica holds is merged into this one's
/// (monotone: what either killed stays dead), or a rid this node's prune
/// dropped by that floor would run again. Fails if the rebuild leaves the
/// store's own floors as they were.
#[test]
fn a_rebuild_carries_the_requesters_floors_of_the_rebuilt_log() {
    use constellation_meta::{FloorPins, Rid};
    let rid = |node, seq| Rid {
        node,
        incarnation: 1,
        seq,
    };
    let meta = Meta::open_in_memory().unwrap();
    meta.journal_requester_floor(
        2,
        1,
        &FloorPins {
            floor: 4,
            pins: vec![(2, 2)],
        },
    )
    .unwrap();
    // A floor this store holds above the rebuilt log's: it stays.
    meta.journal_requester_floor(
        4,
        1,
        &FloorPins {
            floor: 12,
            pins: Vec::new(),
        },
    )
    .unwrap();
    let side = Meta::open_in_memory().unwrap();
    side.journal_requester_floor(
        4,
        1,
        &FloorPins {
            floor: 10,
            pins: vec![(7, 7)],
        },
    )
    .unwrap();
    side.journal_requester_floor(
        2,
        1,
        &FloorPins {
            floor: 10,
            pins: vec![(7, 7)],
        },
    )
    .unwrap();
    side.journal_requester_floor(
        3,
        1,
        &FloorPins {
            floor: 5,
            pins: Vec::new(),
        },
    )
    .unwrap();
    meta.replace_ns_from_rebuilt(&side, &HashSet::new())
        .unwrap();
    // Merged: dead by either floor, live only where both leave it (pinned).
    for (seq, dead) in [(1, true), (2, true), (6, true), (7, false), (11, false)] {
        assert_eq!(
            meta.rid_is_dead(rid(2, seq)).unwrap(),
            dead,
            "node 2 seq {seq}"
        );
    }
    // Merged, not replaced: the higher floor of this store, the pin of neither.
    for seq in [7, 11, 12] {
        assert!(meta.rid_is_dead(rid(4, seq)).unwrap(), "node 4 seq {seq}");
    }
    assert!(!meta.rid_is_dead(rid(4, 13)).unwrap());
    // A requester only the rebuilt log knew.
    assert!(meta.rid_is_dead(rid(3, 5)).unwrap());
    assert!(!meta.rid_is_dead(rid(3, 6)).unwrap());
}

/// A replaced namespace is reported, once and after it can be read: nobody lists
/// what the part of the log changed that this replica never applied.
#[test]
fn a_rebuild_is_reported_once_it_can_be_read() {
    let meta = std::sync::Arc::new(Meta::open_in_memory().unwrap());
    let side = Meta::open_in_memory().unwrap();
    side.create(ROOT_INO, "new", 0o644, 0, 0).unwrap();
    let told = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let (hook, store) = (told.clone(), std::sync::Arc::downgrade(&meta));
    meta.set_rollback_hook(Box::new(move |rows| {
        let new = store.upgrade().unwrap().lookup(ROOT_INO, "new").unwrap();
        let mut told = hook.lock().unwrap();
        told.extend(rows.iter().map(|row| (row.clone(), new.is_some())));
    }));
    meta.replace_ns_from_rebuilt(&side, &HashSet::new())
        .unwrap();
    let everything = constellation_meta::RolledBack::Everything;
    assert_eq!(*told.lock().unwrap(), vec![(everything, true)]);
}
