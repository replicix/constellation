//! `node.kept_aside` and `node.kept_aside_export` against a real (offline)
//! engine: a kept change is shown, counted, and its content can be read
//! back from the object store alone, after the file is gone.

use super::ops::tests::{fixture, fixture_on, Fixture};
use super::*;
use constellation_control::dispatch_in_process;
use constellation_meta::{BackupTx, LogRecord, Rid};
use serde_json::{json, Value};

fn call(f: &Fixture, method: &str, params: Value) -> Value {
    f.rt.block_on(dispatch_in_process(
        &router(&f.svc),
        &Principal::InProcess,
        method,
        params,
    ))
    .unwrap_or_else(|e| panic!("{method}: {}", e.message))
}

#[test]
fn a_kept_change_is_exported_from_the_store_alone() {
    const AT: usize = 2 * 1024 * 1024 + 5;
    let f = fixture(&[&[]]);
    // `data` is base64, as the protocol has bytes in JSON.
    let write = |offset: usize, data: &str, create: bool| {
        call(
            &f,
            "browse.write",
            json!({"path": "/f", "offset": offset, "data": data, "create": create}),
        )
    };
    // Two chunks and a hole between them.
    write(0, "Zmlyc3Q=", true);
    write(AT, "bGFzdA==", false);
    let mut want = vec![0u8; AT + 4];
    want[..5].copy_from_slice(b"first");
    want[AT..].copy_from_slice(b"last");

    let ino = call(&f, "browse.stat", json!({"path": "/f"}))["ino"]
        .as_u64()
        .unwrap();
    for i in 0.. {
        if f.svc.meta.pending_upload_count().unwrap() == 0 {
            break;
        }
        assert!(i < 600, "the content was not uploaded");
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    let (_, manifest) = f.svc.meta.attr_and_manifest(ino).unwrap().unwrap();
    let manifest = manifest.expect("a file with content");

    // A backup's row with that content, that the next epoch leaves out.
    let rid = Rid {
        node: 9,
        incarnation: 1,
        seq: 1,
    };
    let row = |first: u64, records| BackupTx {
        first,
        last: first,
        records,
        origin: (0, 0),
    };
    let write_record = LogRecord::WriteManifest {
        ino,
        base_manifest: None,
        manifest,
        size: want.len() as u64,
        time_ns: 1,
        mtime_ns: 1,
    };
    f.svc
        .meta
        .backup_append(
            1001,
            &[row(1, vec![write_record, LogRecord::Completed { rid }])],
        )
        .unwrap();
    f.svc
        .meta
        .backup_append(1002, &[row(2, Vec::new())])
        .unwrap();
    f.svc.meta.backup_trim(1002, 0, &[]).unwrap();
    call(&f, "browse.delete", json!({"path": "/f"}));
    call(&f, "gc.run", json!({}));

    let listed = call(&f, "node.kept_aside", json!({}));
    let entries = listed["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 1, "{listed}");
    let id = entries[0]["id"].as_str().unwrap().to_string();
    assert_eq!(entries[0]["contents"], "in S3", "{listed}");
    let status = call(&f, "node.status", json!({}));
    assert_eq!(status["kept_aside"]["count"], 1, "{status}");
    assert!(status["kept_aside"]["bytes"].as_u64().unwrap() > 0);
    let kept = f.svc.kept_aside_manifest(&id, Some(ino)).unwrap();

    // A row trimmed on the holder's word before this node read the log that
    // far is shown on its own.
    let rid = Rid {
        node: 9,
        incarnation: 1,
        seq: 2,
    };
    let record = LogRecord::Completed { rid };
    let delete = LogRecord::Unlink {
        parent: 1,
        name: "g".into(),
        time_ns: 1,
    };
    f.svc
        .meta
        .backup_append(1003, &[row(3, vec![delete, record])])
        .unwrap();
    f.svc.meta.backup_trim(1003, 3, &[]).unwrap();
    let status = call(&f, "node.status", json!({}));
    assert_eq!(status["kept_aside"]["not_yet_judged"], 1, "{status}");
    assert_eq!(status["unshipped"]["not_yet_judged"], 1, "{status}");
    assert_eq!(status["unshipped"]["kept"], 1, "{status}");
    assert_eq!(call(&f, "node.kept_aside", json!({}))["not_yet_judged"], 1);

    // Another node of the same store, with an empty cache.
    let other = tempfile::tempdir().unwrap();
    std::os::unix::fs::symlink(f.dir.path().join("backend"), other.path().join("backend")).unwrap();
    let g = fixture_on(other, None, &[&[]], None);
    let browser = g.svc.browser(&Principal::InProcess).unwrap();
    let mut got = Vec::new();
    browser
        .export(&kept, |bytes| {
            got.extend_from_slice(&bytes);
            true
        })
        .unwrap();
    assert!(got == want, "{} bytes, want {}", got.len(), want.len());
    // Content that the bucket does not have is named as missing.
    std::fs::remove_dir_all(f.dir.path().join("backend/chunks")).unwrap();
    let listed = call(&f, "node.kept_aside", json!({}));
    // (The write that made them is still cached here.)
    let contents = listed["entries"][0]["contents"].as_str().unwrap();
    assert!(contents.starts_with("not in S3"), "{listed}");

    // A row that was kept goes like any other, and with it what it counted for.
    let named = json!({"changes": [{
        "id": id, "fingerprint": listed["entries"][0]["fingerprint"],
    }], "only_copy": true});
    call(&f, "node.kept_aside_settle", named);
    assert_eq!(f.svc.meta.kept_aside_count().unwrap(), 0);
    assert!(f.svc.meta.stored_change(&id).unwrap().is_none());
}

/// A late delete that must not run any more is listed and counted by its id, with the
/// name it was about; it has no place in a journal.
#[test]
fn a_late_change_that_was_set_aside_is_listed() {
    let f = fixture(&[&[]]);
    let rid = Rid {
        node: 9,
        incarnation: 3,
        seq: 7,
    };
    let gone = constellation_meta::MutateOp::Unlink {
        parent: 1,
        name: "g".into(),
    };
    let meta = &f.svc.meta;
    meta.queue_replay(rid, &gone, &Default::default()).unwrap();
    let queued = meta.pending_replays().unwrap();
    let why = constellation_meta::Refusal {
        reason: meta.late_replay_text(&queued[0]).unwrap(),
        ts_unix: 1,
    };
    meta.set_replay_aside(queued[0].queue_seq, why).unwrap();

    let listed = call(&f, "node.kept_aside", json!({}));
    let entries = listed["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 1, "{listed}");
    assert_eq!(entries[0]["id"], "9.3.7", "{listed}");
    let what = entries[0]["changes"][0].as_str().unwrap();
    assert!(what.contains("/g"), "{listed}");
    let status = call(&f, "node.status", json!({}));
    assert_eq!(status["kept_aside"]["count"], 1, "{status}");
    let line = status["kept_aside"]["changes"][0].as_str().unwrap();
    assert!(
        line.contains("9.3.7") && !line.contains("0:0-0"),
        "{status}"
    );
}

/// Numbers that a holder gives again over rows stored here show in `status`. A row sent again
/// as it was does not. The rows here are of the stored tail only and never reached this node's
/// tree, so its contents are not old: the warning says "may", as the two are not told apart.
#[test]
fn numbers_given_again_show_in_the_status() {
    let f = fixture(&[&[]]);
    let row = |seq| BackupTx {
        first: 1,
        last: 1,
        records: vec![
            LogRecord::Create {
                parent: 1,
                name: format!("held{seq}"),
                ino: 1000 + seq,
                mode: 0o644,
                uid: 0,
                gid: 0,
                time_ns: 1,
            },
            LogRecord::Completed {
                rid: Rid {
                    node: 9,
                    incarnation: 1,
                    seq,
                },
            },
        ],
        origin: (0, 0),
    };
    let send = |seq| {
        f.svc
            .meta
            .backup_append_above(1001, &[row(seq)], false)
            .unwrap()
    };
    f.svc.meta.backup_append(1001, &[row(1)]).unwrap();
    send(1);
    let status = call(&f, "node.status", json!({}));
    assert_eq!(status["old_contents"], Value::Null, "{status}");

    send(2);
    let status = call(&f, "node.status", json!({}));
    let old = &status["old_contents"];
    assert_eq!(old["warning"], api::OLD_CONTENTS_WARNING, "{status}");
    assert!(
        api::OLD_CONTENTS_WARNING.starts_with("this node may show OLD file contents"),
        "not that it does"
    );
    for name in ["held1", "held2"] {
        let got = constellation_meta::MetaStore::lookup(&*f.svc.meta, 1, name).unwrap();
        assert!(got.is_none(), "{name} never reached the tree");
    }
    assert_eq!(old["epoch"], 1001, "{status}");
    assert_eq!(old["first_number"], 1, "{status}");
    assert_eq!(old["times"], 1, "{status}");
    assert_eq!(old["kept_changes"], 1, "{status}");
    assert_eq!(old["error"], Value::Null, "{status}");
}

/// A node that cannot follow the log says so in `status`, and does not call itself settled.
#[test]
fn a_node_that_cannot_follow_the_log_is_not_settled_in_the_status() {
    let f = fixture(&[&[]]);
    // Nothing left to send.
    constellation_meta::MetaStore::ack_journal(&*f.svc.meta, u64::MAX).unwrap();
    let status = call(&f, "node.status", json!({}));
    assert_eq!(status["cannot_follow_log"], Value::Null, "{status}");
    assert_eq!(status["pending"], api::NOTHING_PENDING, "{status}");

    // The running core overwrites what is set here at its next event: ask again then.
    let status = (0..100)
        .map(|_| {
            f.svc.core.lock().unwrap().cannot_follow = Some(7);
            call(&f, "node.status", json!({}))
        })
        .find(|status| !status["cannot_follow_log"].is_null())
        .expect("the state shows");
    let said = status["cannot_follow_log"].as_str().unwrap_or_default();
    assert!(
        said.starts_with(constellation_authority::core::CANNOT_FOLLOW_WARNING)
            && said.ends_with("(log segment 7)"),
        "{status}"
    );
    assert_ne!(status["pending"], api::NOTHING_PENDING, "{status}");
}
