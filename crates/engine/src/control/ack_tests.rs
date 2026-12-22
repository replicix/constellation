//! A control call that journals its rows here answers when they are as safe as
//! an acknowledged mutation's: with `ack = s3`, when the log has them. The log
//! is held up by hand; what a node that takes over would find is what an
//! engine with an empty state directory reads from a copy of the bucket.

use super::ops::tests::{fixture_on, Fixture};
use super::*;
use constellation_control::dispatch_in_process;
use constellation_control::proto::ErrorKind;
use constellation_meta::MetaStore;
use constellation_store_s3::FsMeta;
use serde_json::{json, Value};
use std::path::Path;
use std::sync::mpsc::RecvTimeoutError;

/// Long enough for a call that does not wait to have answered. (Too short on
/// a busy machine, a call that answers too early goes unnoticed; one that
/// waits never fails for it.)
const ANSWERS_AT_ONCE: Duration = Duration::from_secs(3);

fn call(f: &Fixture, method: &str, params: Value) -> Result<Value, ControlError> {
    f.rt.block_on(dispatch_in_process(
        &router(&f.svc),
        &Principal::InProcess,
        method,
        params,
    ))
}

/// An engine on a new filesystem with `ack = s3`, one directory with one
/// snapshot in it, all of it in the log.
fn engine() -> Fixture {
    let f = fixture_on(
        tempfile::tempdir().unwrap(),
        Some(FsMeta {
            ack_policy: Some("s3".into()),
            ..FsMeta::new(1024 * 1024, "raw")
        }),
        &[&[]],
        None,
    );
    call(&f, "browse.mkdir", json!({"path": "/vol"})).unwrap();
    call(&f, "snapshot.create", json!({"selector": "/vol@first"})).unwrap();
    // A plain mutation's answer is the one that is not under test: once this
    // one is given, the log has everything before it.
    call(&f, "browse.mkdir", json!({"path": "/settled"})).unwrap();
    f
}

fn each_dir(dir: &Path, f: &mut impl FnMut(&Path)) {
    f(dir);
    for entry in std::fs::read_dir(dir).unwrap() {
        let entry = entry.unwrap();
        if entry.file_type().unwrap().is_dir() {
            each_dir(&entry.path(), f);
        }
    }
}

/// The log takes no segment until this is dropped (by a failing test too: an
/// engine whose log is held up does not stop).
struct HeldLog(PathBuf);

impl HeldLog {
    fn of(f: &Fixture) -> HeldLog {
        let root = f.dir.path().join("backend").canonicalize().unwrap();
        let hold = crate::local_dir::log_hold_of(&root);
        std::fs::write(&hold, "").unwrap();
        HeldLog(hold)
    }
}

impl Drop for HeldLog {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// What another node finds if this one and its disk are gone now.
fn without_this_node(f: &Fixture) -> Fixture {
    let copy = tempfile::tempdir().unwrap();
    let from = f.dir.path().join("backend");
    each_dir(&from, &mut |dir| {
        let to = copy
            .path()
            .join("backend")
            .join(dir.strip_prefix(&from).unwrap());
        std::fs::create_dir_all(&to).unwrap();
        for entry in std::fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            // (An object being written has a staging name, gone at any time.)
            if entry.file_type().is_ok_and(|t| t.is_file()) {
                let _ = std::fs::copy(entry.path(), to.join(entry.file_name()));
            }
        }
    });
    fixture_on(copy, None, &[&[]], None)
}

fn snapshots(f: &Fixture) -> Vec<(String, bool)> {
    let listing = call(f, "snapshot.list", json!({})).unwrap();
    let rows = listing["snapshots"].as_array().unwrap();
    rows.iter()
        .map(|row| {
            (
                row["name"].as_str().unwrap().to_string(),
                row["held"].as_bool().unwrap_or(false),
            )
        })
        .collect()
}

/// The calls that journal rows themselves, and whether an engine has their
/// effect.
type Change = (&'static str, Value, fn(&Fixture) -> bool);

fn changes() -> Vec<Change> {
    vec![
        ("snapshot.create", json!({"selector": "/vol@second"}), |f| {
            snapshots(f).iter().any(|(name, _)| name == "second")
        }),
        (
            "snapshot.hold",
            json!({"id": "/vol@first", "held": true, "by": "user:ops"}),
            |f| snapshots(f).contains(&("first".into(), true)),
        ),
        ("snapshot.delete", json!({"selector": "/vol@first"}), |f| {
            !snapshots(f).iter().any(|(name, _)| name == "first")
        }),
        (
            "snapshot.delete_many",
            json!({"selectors": ["/vol@first"]}),
            |f| !snapshots(f).iter().any(|(name, _)| name == "first"),
        ),
        (
            "clone.create",
            json!({"selector": "/vol@first", "destination": "/copy"}),
            |f| call(f, "browse.stat", json!({"path": "/copy"})).is_ok(),
        ),
        ("quota.set", json!({"max_bytes": 1 << 30}), |f| {
            call(f, "quota.get", json!({})).unwrap()["max_bytes"] == json!(1 << 30)
        }),
    ]
}

/// An answered change is there for the node that takes over when this one and
/// its disk are lost right after the answer.
#[test]
fn an_answered_control_change_survives_the_loss_of_the_node() {
    let mut wrong = Vec::new();
    for (method, params, there) in changes() {
        let f = engine();
        let held = HeldLog::of(&f);
        std::thread::scope(|scope| {
            let (send, answer) = std::sync::mpsc::channel();
            let f = &f;
            scope.spawn(move || send.send(call(f, method, params)));
            match answer.recv_timeout(ANSWERS_AT_ONCE) {
                Ok(early) => {
                    if early.is_ok() && !there(&without_this_node(f)) {
                        wrong.push(format!("{method}: lost with the node after {early:?}"));
                    } else {
                        wrong.push(format!("{method}: did not wait for the log: {early:?}"));
                    }
                    drop(held);
                }
                Err(_) => {
                    drop(held);
                    let answered = answer.recv().unwrap();
                    let next = without_this_node(f);
                    if answered.is_err() || !there(&next) {
                        wrong.push(format!("{method}: waited, then {answered:?}"));
                    }
                }
            }
        });
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// The commands that end a delegation answer, a refusal too, once this node's
/// journal is on its disk and as safe as an acknowledged mutation's; so does
/// "no such snapshot", without the disk. Only an epoch's abandon does not wait:
/// the claim that ends it runs after the answer.
#[test]
fn an_answer_that_rests_on_the_journal_waits_for_it() {
    let f = engine();
    let held = HeldLog::of(&f);
    // A row that is not in the log yet.
    f.svc.meta.mkdir(1, "pending", 0o755, 0, 0).unwrap();
    let epoch = call(&f, "repair.abandon", json!({"epoch": 7})).unwrap_err();
    assert_eq!(epoch.kind, ErrorKind::Failed, "{epoch}");
    std::thread::scope(|scope| {
        let f = &f;
        let answers = [
            ("repair.abandon", json!({"gen": 7}), true),
            ("repair.abandon", json!({"node": 7, "force": true}), true),
            ("designation.undelegate", json!({"path": "/vol"}), true),
            ("snapshot.delete", json!({"selector": "/vol@none"}), false),
        ]
        .map(|(method, params, sync)| {
            let (send, answer) = std::sync::mpsc::channel();
            let synced = f.svc.meta.sync_count();
            scope.spawn(move || send.send(call(f, method, params)));
            let early = answer.recv_timeout(ANSWERS_AT_ONCE);
            let waits = early == Err(RecvTimeoutError::Timeout);
            let synced = !sync || f.svc.meta.sync_count() > synced;
            (method, answer, waits, synced)
        });
        drop(held);
        for (method, answer, waits, synced) in answers {
            assert!(waits, "{method} did not wait for the log");
            assert!(synced, "{method} did not sync the disk");
            let refused = answer.recv().unwrap().unwrap_err();
            assert_eq!(refused.kind, ErrorKind::Failed, "{method}: {refused}");
        }
    });
}

/// A wait that runs out says that the outcome is unknown, as a transient
/// error; the waits hold up no other call; and a retry answers for the row
/// the first attempt left, once that one is safe.
#[test]
fn a_change_nobody_confirms_in_time_is_unknown_not_failed() {
    let f = engine();
    let mut held = Some(HeldLog::of(&f));
    // (Not the clone: its barrier has the log take the rows before it first.)
    let slow = ["snapshot.create", "snapshot.hold", "quota.set"];
    let tried: Vec<Change> = changes()
        .into_iter()
        .filter(|(method, ..)| slow.contains(method))
        .collect();
    // Each waits 30 s, all of them at once: one after the other they would
    // need three times that.
    let deadline = Instant::now() + Duration::from_secs(60);
    std::thread::scope(|scope| {
        let (f, held) = (&f, &mut held);
        let answers: Vec<_> = tried
            .iter()
            .map(|(method, params, _)| {
                let (send, answer) = std::sync::mpsc::channel();
                scope.spawn(move || send.send(call(f, method, params.clone())));
                // One after the other into the journal.
                std::thread::sleep(Duration::from_secs(1));
                (method, answer)
            })
            .collect();
        let late = "no answer in the time of one wait";
        let answers: Vec<_> = answers
            .into_iter()
            .map(|(method, answer)| {
                let left = deadline.saturating_duration_since(Instant::now());
                (method, answer.recv_timeout(left).map_err(|_| late))
            })
            .collect();
        if answers.iter().any(|(_, answer)| answer.is_err()) {
            held.take();
            panic!("{answers:?}");
        }
        for (method, answer) in answers {
            let error = answer.unwrap().unwrap_err();
            assert_eq!(error.kind, ErrorKind::Unavailable, "{method}: {error}");
            assert!(
                crate::control_ack::is_unknown(&error.message),
                "{method}: {error}"
            );
        }
    });
    // The retry finds the row, and does not answer from it yet.
    std::thread::scope(|scope| {
        let (send, answer) = std::sync::mpsc::channel();
        let f = &f;
        let retry = || call(f, "snapshot.create", json!({"selector": "/vol@second"}));
        scope.spawn(move || send.send(retry()));
        assert_eq!(
            answer.recv_timeout(ANSWERS_AT_ONCE).unwrap_err(),
            RecvTimeoutError::Timeout
        );
        held.take();
        let error = answer.recv().unwrap().unwrap_err();
        assert!(error.message.contains("already exists"), "{error}");
    });
    let next = without_this_node(&f);
    for (method, _, there) in &tried {
        assert!(there(&next), "{method}");
    }
}
