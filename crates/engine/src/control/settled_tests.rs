//! `kept-aside --settled` against a real (offline) engine, over its socket.

use super::ops::tests::{fixture, Fixture};
use super::*;
use crate::savefile::NewFile;
use constellation_control::dispatch_in_process;
use constellation_control::methods::BrowseRead;
use constellation_control::proto::types::BrowseReadParams;
use constellation_control::transport::UnixSocketListener;
use constellation_control::Client;
use constellation_meta::{Meta, MetaStore, MutateOp, Refusal, Rid};
use futures::StreamExt as _;
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::process::Command;

fn call(f: &Fixture, method: &str, params: Value) -> Value {
    f.rt.block_on(dispatch_in_process(
        &router(&f.svc),
        &Principal::InProcess,
        method,
        params,
    ))
    .unwrap_or_else(|e| panic!("{method}: {}", e.message))
}

fn rid(seq: u64) -> Rid {
    Rid {
        node: 9,
        incarnation: 3,
        seq,
    }
}

fn set_aside(meta: &Meta, seq: u64, op: &MutateOp) {
    meta.queue_replay(rid(seq), op, &Default::default())
        .unwrap();
    let queued = meta.pending_replays().unwrap();
    let queued = queued.iter().find(|q| q.rid == rid(seq)).unwrap();
    let why = Refusal {
        reason: meta.late_replay_text(queued).unwrap(),
        ts_unix: 1,
    };
    meta.set_replay_aside(queued.queue_seq, why).unwrap();
}

fn unlink(name: &str) -> MutateOp {
    MutateOp::Unlink {
        parent: 1,
        name: name.into(),
    }
}

/// `/f` with `content`, uploaded; the write of it as an operation.
fn write(f: &Fixture, content: &str) -> MutateOp {
    call(
        f,
        "browse.write",
        json!({"path": "/f", "create": true, "truncate": true,
               "data": constellation_control::proto::base64_encode(content.as_bytes())}),
    );
    let ino = call(f, "browse.stat", json!({"path": "/f"}))["ino"]
        .as_u64()
        .unwrap();
    for i in 0.. {
        if f.svc.meta.pending_upload_count().unwrap() == 0 {
            break;
        }
        assert!(i < 600, "the content was not uploaded");
        std::thread::sleep(Duration::from_millis(100));
    }
    let (_, manifest) = f.svc.meta.attr_and_manifest(ino).unwrap().unwrap();
    MutateOp::SetManifest {
        ino,
        base_manifest: None,
        manifest: manifest.expect("a file with content"),
        size: content.len() as u64,
        mtime_ns: None,
        ctime_ns: None,
    }
}

fn ids(f: &Fixture) -> Vec<String> {
    let listed = call(f, "node.kept_aside", json!({}));
    let entries = listed["entries"].as_array().unwrap().iter();
    entries
        .map(|e| e["id"].as_str().unwrap().to_owned())
        .collect()
}

/// The command, up to its removal and with it.
fn settle(
    f: &Fixture,
    ids: &[&str],
    only_copy: bool,
    to: &Path,
    before_removal: impl FnOnce(&Path) -> anyhow::Result<()>,
) -> anyhow::Result<(PathBuf, String)> {
    let file = NewFile::create_anywhere(to, &f.dir.path().join("state"))?;
    settle_to(f, ids, only_copy, file, before_removal)
}

fn settle_to(
    f: &Fixture,
    ids: &[&str],
    only_copy: bool,
    file: NewFile,
    before_removal: impl FnOnce(&Path) -> anyhow::Result<()>,
) -> anyhow::Result<(PathBuf, String)> {
    settle_with(f, router(&f.svc), ids, only_copy, file, before_removal)
}

fn settle_with(
    f: &Fixture,
    router: Router,
    ids: &[&str],
    only_copy: bool,
    file: NewFile,
    before_removal: impl FnOnce(&Path) -> anyhow::Result<()>,
) -> anyhow::Result<(PathBuf, String)> {
    let ids: Vec<String> = ids.iter().map(|id| id.to_string()).collect();
    over_socket(f, router, |client| async move {
        settled::settle(&client, &ids, only_copy, file, before_removal).await
    })
}

fn over_socket<F: std::future::Future>(
    f: &Fixture,
    router: Router,
    run: impl FnOnce(Client) -> F,
) -> F::Output {
    let sock = tempfile::tempdir().unwrap();
    let sock = sock.path().join("s");
    f.rt.block_on(async {
        let listener = UnixSocketListener::bind(&sock).unwrap();
        let _server =
            constellation_control::server::serve_router(listener, Arc::new(router)).unwrap();
        run(Client::connect_unix(&sock).await.unwrap()).await
    })
}

fn unpack(archive: &Path) -> tempfile::TempDir {
    let out = tempfile::tempdir().unwrap();
    let tar = Command::new("tar")
        .arg("-xf")
        .arg(archive)
        .arg("-C")
        .arg(out.path())
        .output()
        .unwrap();
    assert!(tar.status.success() && tar.stderr.is_empty(), "{tar:?}");
    out
}

#[test]
fn a_change_that_is_put_right_goes_once_it_is_in_a_file() {
    let f = fixture(&[&[]]);
    set_aside(&f.svc.meta, 1, &unlink("g"));
    set_aside(&f.svc.meta, 2, &unlink("h"));
    let out = tempfile::tempdir().unwrap();
    let to = out.path().join("one.tar");
    let (file, removed) = settle(&f, &["9.3.1", "9.3.1"], false, &to, |_| Ok(())).unwrap();
    assert_eq!(file, to.canonicalize().unwrap());
    assert!(
        removed.contains("9.3.1") && removed.contains("\"g\""),
        "{removed}"
    );
    assert_eq!(ids(&f), ["9.3.2"], "only the one that was named");

    let there = unpack(&to);
    let about = std::fs::read(there.path().join("9.3.1/change.json")).unwrap();
    let about: Value = serde_json::from_slice(&about).unwrap();
    assert_eq!(
        about["stored"][0]["change"]["operation"]["Unlink"]["name"], "g",
        "{about}"
    );
    let what = about["listed"]["changes"][0].as_str().unwrap();
    assert!(what.contains("/g"), "{about}");
    assert!(!about["stored"][0]["stored"].as_str().unwrap().is_empty());

    // The last one: nothing holds up an `export` any more, also after a restart.
    settle(&f, &["9.3.2"], false, &out.path().join("two.tar"), |_| {
        Ok(())
    })
    .unwrap();
    assert_eq!(
        call(&f, "node.status", json!({}))["kept_aside"],
        Value::Null
    );
    assert_eq!(f.svc.meta.set_aside_count().unwrap(), 0);
}

#[test]
fn content_that_no_file_has_needs_a_word_and_is_saved() {
    let f = fixture(&[&[]]);
    let late = write(&f, "what was written late");
    set_aside(&f.svc.meta, 1, &late);
    let listed = call(&f, "node.kept_aside", json!({}));
    assert_eq!(listed["entries"][0]["contents"], "in S3", "{listed}");
    let out = tempfile::tempdir().unwrap();
    let to = out.path().join("kept.tar");

    // The file has it: no question.
    let stop = |_: &Path| anyhow::bail!("stopped");
    let e = settle(&f, &["9.3.1"], false, &to, stop).unwrap_err();
    assert_eq!(e.to_string(), "stopped");
    std::fs::remove_file(&to).unwrap();

    write(&f, "something newer");
    let e = settle(&f, &["9.3.1"], false, &to, |_| Ok(())).unwrap_err();
    assert!(e.to_string().contains("--only-copy"), "{e}");
    assert_eq!(ids(&f), ["9.3.1"]);
    assert_eq!(std::fs::read_dir(out.path()).unwrap().count(), 0);

    // Nor does a file that is deleted have it.
    let deleted = write(&f, "deleted since");
    set_aside(&f.svc.meta, 2, &deleted);
    call(&f, "browse.delete", json!({"path": "/f"}));
    let e = settle(&f, &["9.3.2"], false, &to, |_| Ok(())).unwrap_err();
    assert!(e.to_string().contains("--only-copy"), "{e}");
    assert_eq!(ids(&f), ["9.3.1", "9.3.2"]);

    settle(&f, &["9.3.1"], true, &to, |_| Ok(())).unwrap();
    assert_eq!(ids(&f), ["9.3.2"]);
    let there = unpack(&to);
    let MutateOp::SetManifest { ino, .. } = late else {
        unreachable!()
    };
    let content = there.path().join(format!("9.3.1/1-inode-{ino}.content"));
    assert_eq!(std::fs::read(content).unwrap(), b"what was written late");
}

#[test]
fn a_stop_between_the_file_and_the_removal_loses_nothing() {
    let f = fixture(&[&[]]);
    set_aside(&f.svc.meta, 1, &unlink("g"));
    let out = tempfile::tempdir().unwrap();
    let to = out.path().join("a.tar");
    let stop = |file: &Path| {
        unpack(file);
        anyhow::bail!("stopped")
    };
    settle(&f, &["9.3.1"], false, &to, stop).unwrap_err();
    assert_eq!(ids(&f), ["9.3.1"], "it goes after the file, never before");
    unpack(&to);
    // The next try takes another file.
    let e = settle(&f, &["9.3.1"], false, &to, |_| Ok(())).unwrap_err();
    assert!(e.to_string().contains("exists already"), "{e}");
    settle(&f, &["9.3.1"], false, &out.path().join("b.tar"), |_| Ok(())).unwrap();
    assert!(ids(&f).is_empty());
}

#[test]
fn a_change_that_is_not_what_was_saved_stays() {
    let f = fixture(&[&[]]);
    set_aside(&f.svc.meta, 1, &unlink("g"));
    set_aside(&f.svc.meta, 2, &unlink("h"));
    let out = tempfile::tempdir().unwrap();
    let to = |name: &str| out.path().join(name);
    // Another one of the same request comes while the file is written.
    let changes = |_: &Path| {
        set_aside(&f.svc.meta, 1, &unlink("other"));
        Ok(())
    };
    let e = settle(&f, &["9.3.2", "9.3.1"], false, &to("a"), changes).unwrap_err();
    assert!(e.to_string().contains("not what was saved"), "{e}");
    assert_eq!(ids(&f), ["9.3.1", "9.3.2"], "all of them stay");
    // Both go together, and both are in the file.
    settle(&f, &["9.3.1"], false, &to("b"), |_| Ok(())).unwrap();
    let about = std::fs::read(unpack(&to("b")).path().join("9.3.1/change.json")).unwrap();
    let about: Value = serde_json::from_slice(&about).unwrap();
    assert_eq!(about["stored"].as_array().unwrap().len(), 2, "{about}");
    assert_eq!(ids(&f), ["9.3.2"]);

    for unknown in ["all", "9.3.1", ""] {
        let e = settle(&f, &["9.3.2", unknown], false, &to("c"), |_| Ok(())).unwrap_err();
        assert!(e.to_string().contains("no kept change"), "{unknown}: {e}");
        assert_eq!(ids(&f), ["9.3.2"]);
    }
}

#[test]
fn content_that_cannot_be_read_keeps_its_change() {
    let f = fixture(&[&[]]);
    // (Known to the store alone, as from another node.)
    let mut late = write(&f, "gone");
    if let MutateOp::SetManifest { manifest, ino, .. } = &mut late {
        let mut gone = constellation_fs_core::manifest::Manifest::decode(manifest).unwrap();
        let hash = replicix_chunkfmt::ChunkHash::of(b"nobody has this");
        gone.chunks =
            constellation_fs_core::manifest::ChunkInfo::Inline([(0, hash)].into_iter().collect());
        *manifest = gone.encode();
        *ino += 1000;
    }
    set_aside(&f.svc.meta, 1, &late);
    let out = tempfile::tempdir().unwrap();
    let e = settle(&f, &["9.3.1"], true, &out.path().join("a"), |_| Ok(())).unwrap_err();
    assert!(e.to_string().contains("can't be saved"), "{e}");
    assert_eq!(ids(&f), ["9.3.1"]);
    assert_eq!(std::fs::read_dir(out.path()).unwrap().count(), 0);
}

/// Whether a file has the content can't be read: that is no yes.
#[test]
fn a_change_stays_while_nobody_can_say_where_its_content_is() {
    let f = fixture(&[&[]]);
    let late = write(&f, "late");
    set_aside(&f.svc.meta, 1, &late);
    let listed = call(&f, "node.kept_aside", json!({}));
    for only_copy in [false, true] {
        let named = serde_json::from_value(json!({"only_copy": only_copy, "changes": [
            {"id": "9.3.1", "fingerprint": listed["entries"][0]["fingerprint"]},
        ]}));
        constellation_meta::fail_reads_on_this_thread_for_tests("manifest", 0, 1);
        f.svc.settle_kept_aside(&named.unwrap()).unwrap_err();
        assert_eq!(ids(&f), ["9.3.1"]);
    }
}

/// The disk takes no more: what was written so far goes, the change stays.
#[test]
fn a_file_that_cannot_be_written_removes_nothing() {
    let f = fixture(&[&[]]);
    set_aside(&f.svc.meta, 1, &unlink("g"));
    let out = tempfile::tempdir().unwrap();
    let e = settle(&f, &["9.3.1"], false, &out.path().join("no/a"), |_| Ok(())).unwrap_err();
    assert!(e.to_string().contains("can't be opened"), "{e}");
    let file =
        NewFile::create_anywhere(&out.path().join("a"), &f.dir.path().join("state")).unwrap();
    let e = settle_to(&f, &["9.3.1"], false, file.full_for_tests(), |_| Ok(())).unwrap_err();
    assert!(e.to_string().contains("No space left"), "{e}");
    assert_eq!(ids(&f), ["9.3.1"]);
    assert_eq!(std::fs::read_dir(out.path()).unwrap().count(), 0);
}

/// What arrives ends early and nothing says so: the daemon's part broke off.
#[test]
fn an_archive_that_is_cut_off_removes_nothing() {
    use constellation_control::methods::NodeKeptAsideSave;
    let f = fixture(&[&[]]);
    set_aside(&f.svc.meta, 1, &unlink("g"));
    let out = tempfile::tempdir().unwrap();
    let broken = |pieces: Vec<bytes::Bytes>| {
        let mut router = Router::new();
        unary::<NodeKeptAside>(&mut router, &f.svc, |s, _, _| s.kept_aside());
        unary::<NodeKeptAsideSettle>(&mut router, &f.svc, |s, _, p| s.settle_kept_aside(&p));
        router.register_chunks::<NodeKeptAsideSave, _, _, _>(move |_, _| {
            let pieces = pieces.clone().into_iter().map(Ok);
            async move { Ok(futures::stream::iter(pieces)) }
        });
        let file = NewFile::create_anywhere(&out.path().join("a"), &f.dir.path().join("state"));
        settle_with(&f, router, &["9.3.1"], false, file.unwrap(), |_| Ok(()))
    };
    let header = settled::header("9.3.1", "change.json", 9).to_vec();
    for pieces in [
        vec![],
        vec![header.clone().into()],
        vec![vec![0; 40].into()],
    ] {
        let e = broken(pieces).unwrap_err();
        assert!(e.to_string().contains("ended early"), "{e}");
        assert_eq!(ids(&f), ["9.3.1"]);
        assert_eq!(std::fs::read_dir(out.path()).unwrap().count(), 0);
    }
}

/// Where no file lasts: the archive goes out, and only the checksum of what arrived
/// removes the changes, in whatever order they are named.
#[test]
fn changes_go_for_the_checksum_of_their_archive() {
    use sha2::{Digest, Sha256};
    let f = fixture(&[&[]]);
    let late = write(&f, "what was written late");
    set_aside(&f.svc.meta, 1, &late);
    set_aside(&f.svc.meta, 2, &unlink("g"));
    let ids_given = ["9.3.1".to_owned(), "9.3.2".to_owned()];
    let with = |client: Client, sha256: Option<String>| {
        let mut ids = ids_given.to_vec();
        if sha256.is_some() {
            ids.reverse();
            ids.push(ids[0].clone());
        }
        async move {
            let mut out = Vec::new();
            match sha256 {
                None => settled::send(&client, &ids, false, &mut out).await?,
                Some(sha256) => drop(settled::settle_saved(&client, &ids, false, &sha256).await?),
            }
            anyhow::Ok(out)
        }
    };
    let call = |sha256| over_socket(&f, router(&f.svc), |client| with(client, sha256));
    let archive = call(None).unwrap();
    assert_eq!(ids(&f).len(), 2, "sending removes nothing");
    let sum = |bytes: &[u8]| -> String {
        let sum = Sha256::digest(bytes);
        sum.iter().map(|b| format!("{b:02x}")).collect()
    };
    for not_whole in [&archive[..archive.len() - 1], &archive[..512], &[]] {
        let e = call(Some(sum(not_whole))).unwrap_err();
        assert!(e.to_string().contains("not the checksum"), "{e}");
        assert_eq!(ids(&f).len(), 2);
    }
    let out = tempfile::tempdir().unwrap();
    std::fs::write(out.path().join("a"), &archive).unwrap();
    assert!(unpack(&out.path().join("a"))
        .path()
        .join("9.3.2/change.json")
        .exists());
    call(Some(sum(&archive))).unwrap();
    assert!(ids(&f).is_empty());
}

#[test]
fn the_archive_has_the_size_of_a_large_file() {
    use std::io::Write;
    for size in [0, 511, (1 << 33) - 1, 1 << 33, 1 << 40] {
        let folder = "ab".repeat(48);
        let name = format!("1-inode-{}.content", u64::MAX);
        let mut tar = Command::new("tar")
            .args(["-tvf", "-"])
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap();
        let head = settled::header(&folder, &name, size);
        tar.stdin.take().unwrap().write_all(&head).unwrap();
        let said = String::from_utf8(tar.wait_with_output().unwrap().stdout).unwrap();
        assert!(
            said.contains(&format!(" {size} ")) && said.contains(&format!("{folder}/{name}")),
            "{size}: {said}"
        );
    }
}

fn read(f: &Fixture, path: String) -> Vec<u8> {
    over_socket(f, router(&f.svc), |client| async move {
        let params = BrowseReadParams {
            path,
            offset: 0,
            length: None,
        };
        let mut chunks = client.call_chunks::<BrowseRead>(params).await.unwrap();
        let mut bytes = Vec::new();
        while let Some(piece) = chunks.next().await {
            bytes.extend_from_slice(&piece.unwrap());
        }
        bytes
    })
}

/// A running engine takes two files and a rename out of its queue again, all refused. The
/// files, one of them empty, are there as conflict copies before their entries go; the
/// rename is listed, counted, and can be removed with the command.
#[test]
fn a_refused_file_is_copied_and_a_refused_rename_is_listed() {
    let f = fixture(&[&[]]);
    let meta = &f.svc.meta;
    let MutateOp::SetManifest { manifest, size, .. } = write(&f, "what was written") else {
        unreachable!()
    };
    let taken = |name: &str| {
        call(
            &f,
            "browse.write",
            json!({"path": format!("/{name}"), "create": true, "data": ""}),
        );
        meta.allocate_ino(1).unwrap()
    };
    let (empty, full) = (taken("empty"), taken("full"));
    let name = |ino, name: &str| MutateOp::Create {
        parent: 1,
        name: name.into(),
        ino,
        mode: 0o600,
        uid: 0,
        gid: 0,
    };
    let content = MutateOp::Publish {
        ino: full,
        parent: 1,
        name: "full".into(),
        manifest,
        size,
        mode: 0o600,
        uid: 0,
        gid: 0,
        mtime_ns: 1,
        xattrs: Vec::new(),
        noreplace: true,
    };
    let moved = MutateOp::Rename {
        parent: 1,
        name: "old".into(),
        new_parent: 1,
        new_name: "new".into(),
        noreplace: false,
    };
    let copy_of = |file: &str| -> Option<String> {
        let dir = constellation_meta::reintegrate::CONFLICT_DIR;
        let at = meta.lookup(1, dir).unwrap()?;
        let copies = meta.readdir(at.ino).unwrap();
        let mut copies = copies.iter().filter(|c| c.name.starts_with(file));
        copies.next().map(|c| format!("/{dir}/{}", c.name))
    };
    for (seq, op) in [(1, &name(empty, "empty")), (2, &content), (3, &moved)] {
        meta.queue_replay(rid(seq), op, &Default::default())
            .unwrap();
    }
    for i in 0.. {
        // (The queue first: what is gone from it then must be there now.)
        let queue = meta.pending_replays().unwrap();
        let waits = |seq| queue.iter().any(|q| q.rid == rid(seq));
        assert!(waits(1) || copy_of("empty").is_some());
        assert!(waits(2) || copy_of("full").is_some());
        assert!(waits(3) || ids(&f) == ["9.3.3"]);
        if queue.is_empty() {
            break;
        }
        assert!(i < 6_000, "still queued: {queue:?}");
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(read(&f, copy_of("empty").unwrap()), b"");
    assert_eq!(read(&f, copy_of("full").unwrap()), b"what was written");
    let status = call(&f, "node.status", json!({}));
    assert_eq!(status["kept_aside"]["count"], 1, "{status}");
    let line = status["kept_aside"]["changes"][0].as_str().unwrap();
    assert!(
        line.contains("refused: ") && line.contains("/old to /new"),
        "{line}"
    );
    let out = tempfile::tempdir().unwrap();
    settle(&f, &["9.3.3"], false, &out.path().join("a.tar"), |_| Ok(())).unwrap();
    assert!(ids(&f).is_empty());
    let status = call(&f, "node.status", json!({}));
    assert_eq!(status["kept_aside"], Value::Null, "{status}");
}
