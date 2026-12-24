// CONSTELLATION PATCH (CONSTELLATION-PATCH.md, change 13): a write that waits for
// the flush of old memtables does not wait on once nobody flushes any more.
#![expect(clippy::expect_used, reason = "tests: a failed step is a failed test")]

use crate::{Database, KeyspaceCreateOptions};
use std::time::Duration;
use test_log::test;

#[test]
fn a_waiting_write_ends_when_the_database_is_poisoned() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    // No worker: nothing is ever flushed.
    let db = Database::builder(dir.path())
        .worker_threads_unchecked(0)
        .open()?;
    let ks = db.keyspace("full", KeyspaceCreateOptions::default)?;
    for i in 0u8..4 {
        ks.insert([i], b"x")?;
        ks.rotate_memtable()?;
    }
    let (tx, rx) = std::sync::mpsc::channel();
    let writer = ks.clone();
    std::thread::spawn(move || {
        let _ = tx.send(writer.insert(b"waits", b"x"));
    });
    let early = rx.recv_timeout(Duration::from_millis(500));
    assert!(early.is_err(), "the write did not wait: {early:?}");
    db.poison_for_tests();
    rx.recv_timeout(Duration::from_secs(10))
        .expect("the write waits for good")?;
    assert!(ks.insert(b"next", b"x").is_err());
    Ok(())
}
