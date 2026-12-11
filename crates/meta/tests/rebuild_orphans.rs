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
