//! A node whose metadata store cannot be written any more applies nothing that
//! the others do: it must not answer from what it has.

use super::durable_ack_tests::holder_fs;
use super::*;
use constellation_fs_core::types::ROOT_INO;
use constellation_meta::{LogRecord, TouchSet};
use constellation_vfs::{Blocking, Caller, OpCtx, OpKind, Vfs};
use std::io::Write;

/// The bounded mount's view, its store poisoned, and a change of another node
/// that the log brings. Each line says what one call did.
fn answers_of_a_poisoned_node() -> ! {
    let meta = Arc::new(Meta::open_in_memory().unwrap());
    let file = meta.create(ROOT_INO, "file", 0o644, 0, 0).unwrap().ino;
    let (fs, _tmp, _core) = holder_fs(meta.clone(), false);
    let say = |what: &str, did: String| {
        println!("{what}: {did}");
        std::io::stdout().flush().unwrap();
    };
    meta.serve_a_node().unwrap();
    meta.poison_for_tests();
    let change = LogRecord::Setattr {
        ino: file,
        mode: Some(0o600),
        uid: None,
        gid: None,
        size: None,
        atime_ns: None,
        mtime_ns: None,
        time_ns: 1,
    };
    let applied = meta.apply_segment(1, 1, &[change], &TouchSet::default());
    say("apply", format!("{:?}", applied.map(drop)));
    let caller = Caller::root();
    let ctx = OpCtx::new(OpKind::Getattr, &caller);
    let attr = Blocking::run(|r| fs.getattr(&ctx, file, None, r));
    say("getattr", format!("{:?}", attr.map(|a| a.mode & 0o7777)));
    say(
        "listing",
        format!("{:?}", meta.readdir(ROOT_INO).map(|d| d.len())),
    );
    say(
        "create",
        format!("{:?}", meta.create(ROOT_INO, "g", 0o644, 0, 0).map(drop)),
    );
    say("sync", format!("{:?}", meta.sync()));
    std::process::exit(0);
}

#[test]
fn a_node_whose_store_is_poisoned_answers_nothing() {
    const CHILD: &str = "CONSTELLATION_POISONED_STORE_CHILD";
    const NAME: &str = "view::poisoned_store_tests::a_node_whose_store_is_poisoned_answers_nothing";
    if std::env::var_os(CHILD).is_some() {
        answers_of_a_poisoned_node();
    }
    let out = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", NAME, "--nocapture"])
        .env(CHILD, "1")
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&out.stdout);
    use std::os::unix::process::ExitStatusExt;
    assert_eq!(out.status.signal(), Some(6), "{}\n{said}", out.status);
    assert!(!said.contains("getattr: Ok"), "{said}");
}
