use super::*;
use crate::record::LogRecord;
use crate::MetaStore;
use constellation_fs_core::types::ROOT_INO;
use std::collections::BTreeSet;

/// A new table has to be given a class before this passes.
#[test]
fn every_table_of_the_store_has_a_class() {
    let dir = tempfile::tempdir().unwrap();
    let meta = Meta::open(dir.path()).unwrap();
    let created: BTreeSet<String> = meta
        .db
        .inner()
        .list_keyspace_names()
        .iter()
        .map(|name| name.to_string())
        .collect();
    let classed: BTreeSet<String> = Table::ALL.iter().map(|t| t.name().to_string()).collect();
    assert_eq!(classed, created);
}

#[test]
fn a_key_of_local_is_known_by_itself_or_by_its_beginning() {
    assert_eq!(local_class(b"set_aside:0001"), Some(LocalClass::SetAside));
    assert_eq!(local_class(b"applied_seq"), Some(LocalClass::Read));
    assert_eq!(local_class(b"trims_upto:3"), Some(LocalClass::Nothing));
    assert_eq!(local_class(b"usage_bytes"), Some(LocalClass::Derived));
    assert_eq!(local_class(b"applied_seq2"), None);
    assert_eq!(local_class(b"brand_new_key"), None);
    // After a beginning, any bytes.
    let binary = b"adopted-spill/\x00\x00\x00\x00\x00\x00\x00\x07\xff\xfe";
    assert_eq!(local_class(binary), Some(LocalClass::Nothing));
    assert_eq!(local_class(b"dropped_rid/\xff"), Some(LocalClass::Nothing));
    assert_eq!(local_class(b"own_tenures"), Some(LocalClass::Nothing));
}

/// The journal, a queued replay that was set aside, and pins.
#[test]
fn rows_are_read_with_their_changes() {
    let dir = tempfile::tempdir().unwrap();
    let meta = Meta::open(dir.path()).unwrap();
    meta.mkdir(ROOT_INO, "j", 0o755, 0, 0).unwrap();
    meta.add_pin("/j", 5).unwrap();
    let read = meta.keep_read().unwrap();
    assert!(read.unreadable.is_empty(), "{:?}", read.unreadable);
    let journal: Vec<_> = read
        .rows
        .iter()
        .filter(|row| row.source == Source::Unshipped { gen: 0 })
        .collect();
    assert_eq!(journal.len(), 1);
    assert!(matches!(journal[0].records[0], LogRecord::Mkdir { .. }));
    assert_eq!(read.pins.len(), 1);
}

/// Opening a copy adds and drops no row, but in the tables that the open is
/// known to write.
#[test]
fn opening_a_store_leaves_the_row_counts() {
    let dir = tempfile::tempdir().unwrap();
    let meta = Meta::open(dir.path()).unwrap();
    meta.mkdir(ROOT_INO, "a", 0o755, 0, 0).unwrap();
    meta.create(ROOT_INO, "f", 0o644, 0, 0).unwrap();
    meta.add_pin("/a", 5).unwrap();
    drop(meta);
    let counts = || {
        let db = fjall::SingleWriterTxDatabase::builder(dir.path())
            .open()
            .unwrap();
        Table::ALL.map(|table| {
            let keyspace = db
                .keyspace(table.name(), KeyspaceCreateOptions::default)
                .unwrap();
            (table.name(), db.read_tx().iter(&keyspace).count())
        })
    };
    let before = counts();
    let meta = Meta::open_copy_to_read(dir.path()).unwrap();
    meta.keep_read().unwrap();
    drop(meta);
    let after = counts();
    let written = ["local", "pending_upload_by_ino"];
    for ((name, was), (_, is)) in before.into_iter().zip(after) {
        if !written.contains(&name) {
            assert_eq!(was, is, "{name}");
        }
    }
}

fn mkdir_op(name: &str) -> MutateOp {
    MutateOp::Mkdir {
        parent: ROOT_INO,
        name: name.into(),
        ino: 77,
        mode: 0o755,
        uid: 0,
        gid: 0,
    }
}

/// A change in each place that the view does not show: the replay queue, set
/// aside from it, a member's copy and a delegate's backup.
#[test]
fn a_change_in_each_place_outside_the_view_is_read() {
    let dir = tempfile::tempdir().unwrap();
    let meta = Meta::open(dir.path()).unwrap();
    let rid = |seq| Rid {
        node: 2,
        incarnation: 1,
        seq,
    };
    meta.queue_replay(rid(1), &mkdir_op("aside"), &Default::default())
        .unwrap();
    let first = meta
        .db
        .read_tx()
        .iter(&meta.pending_replay)
        .next()
        .unwrap()
        .into_inner()
        .unwrap()
        .0;
    let refusal = crate::store::spec::Refusal {
        reason: "gone".into(),
        ts_unix: 1,
    };
    meta.set_replay_aside(u64::from_be_bytes(first[..].try_into().unwrap()), refusal)
        .unwrap();
    meta.queue_replay(rid(2), &mkdir_op("queued"), &Default::default())
        .unwrap();
    let records = |name| mkdir_op(name).as_records();
    let member = MemberTx::from_backup(BackupTx {
        first: 1,
        last: 1,
        records: records("member"),
        origin: (0, 0),
    });
    let delegate = DelegateTx {
        idx: 1,
        rid: Some(rid(3)),
        records: records("delegate"),
        deps: Default::default(),
    };
    for (slot, value) in [
        (
            MEMBER_COPY_BASE + 4,
            postcard::to_allocvec(&member).unwrap(),
        ),
        (
            DELEG_BACKUP_BASE + 9,
            postcard::to_allocvec(&delegate).unwrap(),
        ),
    ] {
        let key = crate::store::backup::tail_key(slot, 1);
        meta.insert_raw_for_tests("backup_tail", &key, &value)
            .unwrap();
    }
    let read = meta.keep_read().unwrap();
    assert!(read.unreadable.is_empty(), "{:?}", read.unreadable);
    let found: Vec<(String, String, Option<String>)> = read
        .rows
        .iter()
        .map(|row| {
            let LogRecord::Mkdir { name, .. } = &row.records[0] else {
                panic!("{row:?}");
            };
            (name.clone(), row.source.to_string(), row.refusal.clone())
        })
        .collect();
    for (name, source, refusal) in [
        ("queued", "waiting to run again", None),
        (
            "aside",
            "kept aside from the replay queue, may have run or not",
            Some("gone".to_string()),
        ),
        ("member", "member copy, epoch 4", None),
        ("delegate", "backup of delegation 9", None),
    ] {
        let expected = (name.to_string(), source.to_string(), refusal);
        assert!(found.contains(&expected), "{expected:?} not in {found:?}");
    }
    assert_eq!(found.len(), 4, "{found:?}");
    assert!(read.named.contains(&rid(3)));
}

/// The `local` keys that the release 537d3305f writes. (One that ends in `:` or
/// `/` is a beginning; numbers or names follow.)
const KEYS_OF_537D3305F: &str =
    "acked_lost_total adopted-spill/ applied_pos applied_seq aside_request/ backup_mark: \
     backup_role backup_sealed bootstrapping changed_seq copy_zeros/ deleg_backed: \
     deleg_backup_sealed: deleg_claim_replayed: deleg_ended_at_gate: deleg_fill: \
     deleg_held_boot: deleg_idx: deleg_log_idx: deleg_own_cut: deleg_prev_roots: \
     deleg_read_grant_horizon_ms deleg_released_sticky: deleg_released_whole: \
     deleg_spec_count deleg_streamed: deleg_void_cut: delegate_ends_unacked \
     deposed_seal_mark drop_plan: drop_row: drop_unshipped: dropped_at/ dropped_kept/ \
     dropped_rid/ ended_dir/ epoch_promise_issued_ms epoch_promise_joining \
     file_tokens_since format fwd_diverged/ inbox_ack: inbox_acks_unshipped incarnation \
     ino_reserved_hi journal_acked leave_unsettled local_spec_count lock_grant_horizon_ms \
     log_facts member_ahead: member_ahead_row: member_copy: member_extent: member_named: \
     member_reship: member_reshipped: member_shipped: member_through: mount_nonce \
     mount_nonce_pending mount_nonce_recent moved_from/ next_deleg_gen next_dirty_seq \
     next_ino next_journal_seq next_spec_seq node_prefix own_marker: own_tenures \
     pending_replay_count pending_replay_gen pending_upload_by_ino_built poisoned/ \
     poisoned_count power_note primaries_index quota_creation_bytes quota_max_bytes \
     read_grant_horizon_ms read_hold: refused_again: remote-chunk/ remote_marks/ \
     replay_dest/ replay_given_up/ replay_origin/ req_floor: retire_after_reenroll \
     retired: sealed_tenures set_aside: spec_floor spec_live_count stream_acked \
     tail_unnoted: tails_carried takeover_floor_horizon_ms takeover_floor_pending \
     trim_mark: trims trims_upto: uncaptured_tx_count undecided_replay_count unvouched: \
     unvouched_unshipped usage_bytes usage_files";

/// A store of that release has no key that `heal keep` doesn't know.
#[test]
fn no_key_of_a_store_of_the_release_537d3305f_is_unknown() {
    let dir = tempfile::tempdir().unwrap();
    drop(Meta::open(dir.path()).unwrap());
    let meta = Meta::open_copy_to_read(dir.path()).unwrap();
    let own = meta.rows_for_tests().unwrap().remove("local").unwrap();
    for name in KEYS_OF_537D3305F.split_ascii_whitespace() {
        let mut key = name.as_bytes().to_vec();
        if name.ends_with([':', '/']) {
            key.extend_from_slice(&[0, 0, 0, 0, 0, 0, 0, 7, 0xff]);
        }
        // (A key that a new store has keeps its value.)
        if own.iter().all(|(there, _)| there != &key) {
            meta.insert_raw_for_tests("local", &key, b"").unwrap();
        }
    }
    let read = meta.keep_read().unwrap();
    let unknown: Vec<_> = read
        .unreadable
        .iter()
        .filter(|u| u.why.contains("not known"))
        .map(|u| String::from_utf8_lossy(&u.key).into_owned())
        .collect();
    assert!(unknown.is_empty(), "{unknown:?}");
}

/// Strings of the store's sources that look like keys and are none of `local`:
/// values, names in the environment or of attributes and files, keys of other
/// tables, and test data.
const NOT_OF_LOCAL: &[&str] = &[
    "0",
    "?",
    "CONSTELLATION_FAILED_WRITE_CHILD",
    "CONSTELLATION_STORE_FAULT_CHILD",
    "CONSTELLATION_WAIT_FOR_ABORT_CHILD",
    r"\xff\xff\xff\xff not a postcard row",
    r"\xffpublish",
    "closed",
    "conflict",
    "h",
    "kdeleg_log_idx:",
    "known",
    "refused",
    "scoped",
    "stopped",
    "store-fault.json",
    "unknown",
    "user.constellation.scratch",
    "version",
    "void",
    "whole",
    "taken back outcome",
];

/// A new key of `local` can't be forgotten: every constant of the store that
/// could be one is classed, or said not to be one.
#[test]
fn every_key_that_the_stores_sources_name_is_classed() {
    let mut files = vec![std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("src/store")];
    let mut names = BTreeSet::new();
    while let Some(path) = files.pop() {
        if path.is_dir() {
            files.extend(std::fs::read_dir(path).unwrap().map(|e| e.unwrap().path()));
            continue;
        }
        let file = path.file_name().unwrap().to_string_lossy().into_owned();
        if !file.ends_with(".rs") || file.ends_with("tests.rs") {
            continue;
        }
        let source = std::fs::read_to_string(&path).unwrap();
        for line in source.lines() {
            let line = line.trim_start();
            let constant = line.starts_with("const ") || line.starts_with("pub");
            if !constant || !line.contains("const ") {
                continue;
            }
            if !line.contains(": &str = \"") && !line.contains(": &[u8] = b\"") {
                continue;
            }
            names.insert(line.split('"').nth(1).unwrap().to_string());
        }
    }
    assert!(names.len() > 50, "the sources were not read: {names:?}");
    let forgotten: Vec<_> = names
        .iter()
        .filter(|n| local_class(n.as_bytes()).is_none() && !NOT_OF_LOCAL.contains(&n.as_str()))
        .collect();
    assert!(
        forgotten.is_empty(),
        "class these in keep.rs: {forgotten:?}"
    );
}

/// The inode of a `fwd_diverged/` key is in 16 hex digits.
#[test]
fn a_noticed_difference_names_its_inode() {
    let dir = tempfile::tempdir().unwrap();
    drop(Meta::open(dir.path()).unwrap());
    let meta = Meta::open_copy_to_read(dir.path()).unwrap();
    meta.insert_raw_for_tests("local", b"fwd_diverged/000002000000062c", b"")
        .unwrap();
    let read = meta.keep_read().unwrap();
    assert!(read.unreadable.is_empty(), "{:?}", read.unreadable);
    assert_eq!(read.diverged, [0x0000_0200_0000_062c]);
}

/// A damaged value of `local` costs what it says and no more.
#[test]
fn a_damaged_note_of_the_acknowledged_streams_does_not_end_the_read() {
    let dir = tempfile::tempdir().unwrap();
    drop(Meta::open(dir.path()).unwrap());
    let meta = Meta::open_copy_to_read(dir.path()).unwrap();
    meta.insert_raw_for_tests("local", b"stream_acked", b"not a list")
        .unwrap();
    let read = meta.keep_read().unwrap();
    assert_eq!(read.unreadable.len(), 1, "{:?}", read.unreadable);
}
