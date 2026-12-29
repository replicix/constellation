// CONSTELLATION PATCH (CONSTELLATION-PATCH.md, change 15): a table is never
// durable before the journal holds the rest of its transactions.
#![expect(
    clippy::expect_used,
    clippy::indexing_slicing,
    reason = "tests: a failed step is a failed test"
)]

use super::rotation::test_hooks;
use crate::{Database, Guard, Keyspace, KeyspaceCreateOptions, PersistMode};
use lsm_tree::AbstractTree;
use std::{
    collections::{BTreeMap, HashMap},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};
use test_log::test;

/// Each journal file's bytes as of its last sync: what a power loss leaves of
/// it at worst. Tables, versions and folders were synced when written.
#[derive(Clone, Default)]
struct Disk(Arc<Mutex<HashMap<PathBuf, Vec<u8>>>>);

impl Disk {
    fn record(&self, path: &Path) {
        if path.extension().is_some_and(|e| e == "jnl") {
            let bytes = std::fs::read(path).expect("read a synced journal");
            self.0
                .lock()
                .expect("disk")
                .insert(path.to_path_buf(), bytes);
        }
    }

    fn watch(folder: &Path) -> Self {
        let disk = Self::default();
        let recorder = disk.clone();
        test_hooks::set_sync_hook(folder, move |path| recorder.record(path));
        disk
    }

    /// A copy of the database in `from` as a power loss right now leaves it.
    /// Every flush asked for has finished; a compaction may still be running,
    /// so a copy during which files came or went is taken again.
    fn power_loss(&self, from: &Path) -> tempfile::TempDir {
        for _ in 0..1_000 {
            let before = listing(from);
            let to = tempfile::tempdir().expect("image folder");
            if self.copy(from, to.path()).is_ok() && listing(from) == before {
                return to;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        panic!("the database did not come to rest");
    }

    fn copy(&self, from: &Path, to: &Path) -> std::io::Result<()> {
        std::fs::create_dir_all(to)?;
        for entry in std::fs::read_dir(from)? {
            let entry = entry?;
            let (path, target) = (entry.path(), to.join(entry.file_name()));
            if entry.file_type()?.is_dir() {
                self.copy(&path, &target)?;
                continue;
            }
            std::fs::copy(&path, &target)?;
            if path.extension().is_some_and(|e| e == "jnl") {
                let len = std::fs::metadata(&path)?.len();
                let synced = self.0.lock().expect("disk").get(&path).cloned();
                let synced = synced.unwrap_or_default();
                std::fs::write(&target, &synced).expect("cut a journal");
                std::fs::OpenOptions::new()
                    .write(true)
                    .open(&target)
                    .expect("open")
                    .set_len(len.max(synced.len() as u64))
                    .expect("set_len");
            }
        }
        Ok(())
    }
}

/// Every file under `folder` with its length.
fn listing(folder: &Path) -> BTreeMap<PathBuf, u64> {
    let mut files = BTreeMap::new();
    let Ok(entries) = std::fs::read_dir(folder) else {
        return files;
    };
    for entry in entries.flatten() {
        match entry.metadata() {
            Ok(m) if m.is_dir() => files.extend(listing(&entry.path())),
            Ok(m) => {
                files.insert(entry.path(), m.len());
            }
            Err(_) => {}
        }
    }
    files
}

fn open(folder: &Path) -> crate::Result<Database> {
    Database::builder(folder).worker_threads(1).open()
}

fn keyspace(db: &Database, name: &str) -> crate::Result<Keyspace> {
    db.keyspace(name, KeyspaceCreateOptions::default)
}

fn key(i: u64) -> [u8; 8] {
    i.to_be_bytes()
}

fn number(bytes: &[u8]) -> u64 {
    u64::from_be_bytes(bytes.try_into().expect("8 bytes"))
}

fn wait_until(what: &str, done: impl Fn() -> bool) {
    let started = Instant::now();
    while !done() {
        assert!(started.elapsed() < Duration::from_secs(30), "waiting: {what}");
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// Own rows (`ns` and `journal` of one transaction each): a flush of
/// `journal` alone must not leave rows whose `ns` half a power loss drops.
#[test]
fn a_flushed_keyspace_does_not_outlive_its_partners() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let disk = Disk::watch(dir.path());
    let db = open(dir.path())?;
    let ns = keyspace(&db, "ns")?;
    let journal = keyspace(&db, "journal")?;
    db.persist(PersistMode::SyncAll)?;

    for i in 0..2_100u64 {
        let mut batch = db.batch();
        batch.insert(&ns, key(i), "file");
        batch.insert(&journal, key(i), "create");
        batch.commit()?;
    }
    journal.rotate_memtable_and_wait()?;
    assert!(journal.tree.table_count() > 0, "journal is in a table");

    let image = disk.power_loss(dir.path());
    test_hooks::clear(dir.path());
    let after = open(image.path())?;
    let (ns, journal) = (keyspace(&after, "ns")?, keyspace(&after, "journal")?);
    let (mut files, mut rows, mut torn) = (0, 0, 0);
    for i in 0..2_100u64 {
        let file = ns.contains_key(key(i))?;
        let row = journal.contains_key(key(i))?;
        files += u64::from(file);
        rows += u64::from(row);
        torn += u64::from(file != row);
    }
    assert_eq!(torn, 0, "{rows} journal rows, {files} files");
    assert_eq!(rows, 2_100, "the flush made its transactions durable");
    Ok(())
}

/// A follower's cursor: after a rotation, a flush of `local` alone must not
/// leave `applied_seq` ahead of the contents. Tailing goes on from the
/// cursor, so what it covers and `ns` lacks never arrives.
#[test]
fn a_flushed_cursor_is_not_ahead_of_the_contents() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let disk = Disk::watch(dir.path());
    let db = open(dir.path())?;
    let ns = keyspace(&db, "ns")?;
    let local = keyspace(&db, "local")?;

    let apply = |db: &Database, ns: &Keyspace, local: &Keyspace, seq: u64| -> crate::Result<()> {
        let mut batch = db.batch();
        batch.insert(ns, key(seq), "content");
        batch.insert(local, "applied_seq", key(seq));
        batch.commit()
    };
    for seq in 1..=10 {
        apply(&db, &ns, &local, seq)?;
    }
    db.rotate_journal_and_evict()?;
    for seq in 11..=20 {
        apply(&db, &ns, &local, seq)?;
    }
    local.rotate_memtable_and_wait()?;

    let image = disk.power_loss(dir.path());
    test_hooks::clear(dir.path());
    let after = open(image.path())?;
    let (ns, local) = (keyspace(&after, "ns")?, keyspace(&after, "local")?);
    let applied = number(&local.get("applied_seq")?.expect("a cursor"));
    assert!(applied >= 10, "the synced segments: {applied}");

    // What a follower does next: it applies the segments after its cursor.
    for seq in applied + 1..=20 {
        apply(&after, &ns, &local, seq)?;
    }
    let lost: Vec<u64> = (1..=20)
        .filter(|seq| !ns.contains_key(key(*seq)).expect("read"))
        .collect();
    assert!(lost.is_empty(), "cursor {applied}, segments never applied: {lost:?}");
    Ok(())
}

/// Random transactions over several keyspaces, with flushes of single
/// keyspaces, journal syncs and rotations in between, and a power loss after
/// any step: what comes back is the state after some prefix of the
/// transactions, no shorter than the last sync.
#[test]
fn a_power_loss_drops_only_a_tail_of_whole_transactions() -> crate::Result<()> {
    const NAMES: [&str; 4] = ["a", "b", "c", "d"];
    type State = Vec<BTreeMap<Vec<u8>, Vec<u8>>>;

    for seed in 1..=8u64 {
        let mut random = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15);
        let mut next = move |n: u64| {
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            random % n
        };

        let dir = tempfile::tempdir()?;
        let disk = Disk::watch(dir.path());
        let db = open(dir.path())?;
        let handles: Vec<Keyspace> = NAMES
            .iter()
            .map(|n| keyspace(&db, n))
            .collect::<crate::Result<_>>()?;
        // states[k]: after the first k transactions.
        let mut states: Vec<State> = vec![vec![BTreeMap::new(); NAMES.len()]];
        let mut synced = 0;
        let mut images = 0;

        for step in 0..120u64 {
            match next(10) {
                0 => {
                    let ks = &handles[next(4) as usize];
                    ks.rotate_memtable_and_wait()?;
                }
                1 => {
                    db.persist(PersistMode::SyncAll)?;
                    synced = states.len() - 1;
                }
                2 => db.rotate_journal_and_evict()?,
                _ => {
                    let mut state = states.last().expect("initial").clone();
                    let mut batch = db.batch();
                    let touched = 1 + next(15);
                    for (i, ks) in handles.iter().enumerate() {
                        if touched & (1 << i) == 0 {
                            continue;
                        }
                        let k = key(next(12)).to_vec();
                        if next(5) == 0 {
                            batch.remove(ks, k.clone());
                            state[i].remove(&k);
                        } else {
                            batch.insert(ks, k.clone(), key(step).to_vec());
                            state[i].insert(k, key(step).to_vec());
                        }
                    }
                    batch.commit()?;
                    states.push(state);
                }
            }
            if next(8) != 0 {
                continue;
            }

            images += 1;
            let image = disk.power_loss(dir.path());
            let after = open(image.path())?;
            let mut found: State = Vec::new();
            for name in NAMES {
                let mut rows = BTreeMap::new();
                for guard in keyspace(&after, name)?.iter() {
                    let (k, v) = guard.into_inner()?;
                    rows.insert(k.to_vec(), v.to_vec());
                }
                found.push(rows);
            }
            assert!(
                states[synced..].contains(&found),
                "seed {seed} step {step}: torn or too short (synced {synced} of {}): {found:?}",
                states.len() - 1,
            );
        }
        assert!(images > 3, "seed {seed}: {images} power losses");
        test_hooks::clear(dir.path());
    }
    Ok(())
}

/// The memtables to flush are chosen before the journal sync: one sealed
/// while the sync runs waits for the next flush, with its own sync.
#[test]
fn a_memtable_sealed_during_the_sync_is_not_in_that_flush() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let disk = Disk::default();
    let db = open(dir.path())?;
    let ns = keyspace(&db, "ns")?;
    let journal = keyspace(&db, "journal")?;

    let commit = |db: &Database, ns: &Keyspace, journal: &Keyspace, i: u64| {
        let mut batch = db.batch();
        batch.insert(ns, key(i), "file");
        batch.insert(journal, key(i), "create");
        batch.commit()
    };
    db.persist(PersistMode::SyncAll)?;
    for entry in std::fs::read_dir(dir.path())? {
        disk.record(&entry?.path());
    }
    commit(&db, &ns, &journal, 1)?;

    {
        let (disk, folder) = (disk.clone(), dir.path().to_path_buf());
        let (db, ns, journal) = (db.clone(), ns.clone(), journal.clone());
        let once = AtomicBool::new(false);
        test_hooks::set_sync_hook(dir.path(), move |path| {
            disk.record(path);
            if !once.swap(true, Ordering::SeqCst) {
                commit(&db, &ns, &journal, 2).expect("commit");
                journal.rotate_memtable().expect("rotate");
                // The next flush syncs and fails: it writes no table.
                test_hooks::fail_syncs(&folder);
            }
        });
    }
    journal.rotate_memtable()?;
    wait_until("the second flush fails", || db.is_poisoned());

    let image = disk.power_loss(dir.path());
    test_hooks::clear(dir.path());
    let after = open(image.path())?;
    let (ns, journal) = (keyspace(&after, "ns")?, keyspace(&after, "journal")?);
    for i in 1..=2 {
        assert_eq!(
            ns.contains_key(key(i))?,
            journal.contains_key(key(i))?,
            "transaction {i} is torn"
        );
    }
    Ok(())
}

/// A failed sync flushes nothing, poisons the database, and no later persist
/// succeeds (the kernel reports a failed write-back only once).
#[test]
fn a_failed_journal_sync_flushes_nothing() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let db = open(dir.path())?;
    let ks = keyspace(&db, "ks")?;
    ks.insert("a", "a")?;
    test_hooks::fail_syncs(dir.path());
    ks.rotate_memtable()?;
    wait_until("the flush fails", || db.is_poisoned());
    assert_eq!(ks.tree.table_count(), 0);
    assert_eq!(ks.sealed_memtable_count(), 1);
    test_hooks::clear(dir.path());
    assert!(db.persist(PersistMode::SyncAll).is_err());
    Ok(())
}

/// After a failed sync no later persist of the journal succeeds, also one that
/// runs before the database is told it is poisoned (a flush worker's sync and
/// a caller's persist run side by side).
#[test]
fn a_persist_after_a_failed_sync_fails_too() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let db = open(dir.path())?;
    keyspace(&db, "ks")?.insert("a", "a")?;
    let journal = &db.supervisor.journal;
    test_hooks::fail_syncs(dir.path());
    assert!(journal.persist(PersistMode::SyncAll).is_err());
    test_hooks::clear(dir.path());
    assert!(journal.persist(PersistMode::SyncAll).is_err());
    assert!(journal.sync_through(Some(u64::MAX)).is_err());
    Ok(())
}

/// A clear makes the emptied keyspace durable at once, so what was committed
/// before it must be durable too.
#[test]
fn a_clear_does_not_outlive_earlier_commits() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let disk = Disk::watch(dir.path());
    let db = open(dir.path())?;
    let kept = keyspace(&db, "kept")?;
    let cleared = keyspace(&db, "cleared")?;
    cleared.insert("old", "x")?;
    cleared.rotate_memtable_and_wait()?;
    kept.insert("before", "x")?;
    cleared.clear()?;

    let image = disk.power_loss(dir.path());
    test_hooks::clear(dir.path());
    let after = open(image.path())?;
    assert!(keyspace(&after, "kept")?.contains_key("before")?);
    assert!(!keyspace(&after, "cleared")?.contains_key("old")?);
    Ok(())
}

/// An ingestion flushes its keyspace's memtable.
#[test]
fn an_ingestion_does_not_outlive_earlier_commits() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let disk = Disk::watch(dir.path());
    let db = open(dir.path())?;
    let ns = keyspace(&db, "ns")?;
    let other = keyspace(&db, "other")?;
    let mut batch = db.batch();
    batch.insert(&ns, "a", "x");
    batch.insert(&other, "a", "x");
    batch.commit()?;
    let mut ingestion = other.start_ingestion()?;
    ingestion.write("b", "x")?;
    ingestion.finish()?;

    let image = disk.power_loss(dir.path());
    test_hooks::clear(dir.path());
    let after = open(image.path())?;
    assert_eq!(
        keyspace(&after, "ns")?.contains_key("a")?,
        keyspace(&after, "other")?.contains_key("a")?,
    );
    Ok(())
}

/// An ingestion holds the journal writer while it takes the keyspace's flush
/// lock, so a flush must not hold that lock while its sync takes the writer.
#[test]
fn a_flush_and_an_ingestion_of_one_keyspace_do_not_deadlock() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let db = open(dir.path())?;
    let ks = keyspace(&db, "ks")?;
    ks.insert("a", "a")?;

    let (paused, at_sync) = std::sync::mpsc::channel();
    let once = AtomicBool::new(false);
    let paused = Mutex::new(paused);
    test_hooks::set_flush_sync_hook(dir.path(), move || {
        if !once.swap(true, Ordering::SeqCst) {
            paused.lock().expect("sender").send(()).expect("the test waits");
            // Long enough for the ingestion to take what it takes.
            std::thread::sleep(Duration::from_millis(500));
        }
    });
    ks.rotate_memtable()?;
    at_sync.recv_timeout(Duration::from_secs(30)).expect("the flush");

    let (done, ingested) = std::sync::mpsc::channel();
    let ingesting = ks.clone();
    std::thread::spawn(move || {
        let ingest = || {
            let mut ingestion = ingesting.start_ingestion()?;
            ingestion.write("b", "b")?;
            ingestion.finish()
        };
        done.send(ingest()).ok();
    });
    let Ok(ingested) = ingested.recv_timeout(Duration::from_secs(20)) else {
        // A drop would wait for the stuck threads.
        std::mem::forget((db, ks, dir));
        panic!("the ingestion and the flush wait for each other");
    };
    ingested?;
    wait_until("the flush ends", || ks.tree.sealed_memtable_count() == 0);
    ks.insert("c", "c")?;
    test_hooks::clear(dir.path());
    Ok(())
}

/// The syncs of a clear and an ingestion count as any other: after a failed
/// one they write nothing.
#[test]
fn a_clear_and_an_ingestion_fail_after_a_failed_sync() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let db = open(dir.path())?;
    let (ks, other) = (keyspace(&db, "ks")?, keyspace(&db, "other")?);
    ks.insert("a", "a")?;
    test_hooks::fail_syncs(dir.path());
    assert!(db.supervisor.journal.persist(PersistMode::SyncAll).is_err());
    test_hooks::clear(dir.path());

    let mut ingestion = other.start_ingestion()?;
    ingestion.write("b", "b")?;
    assert!(ingestion.finish().is_err(), "an ingestion after a failed sync");
    assert_eq!(other.tree.table_count(), 0);
    assert!(ks.clear().is_err(), "a clear after a failed sync");
    assert!(ks.contains_key("a")?);
    Ok(())
}

/// A commit that syncs is on disk when it returns. If its sync fails, or one before it
/// did, nobody ever reads its rows, and no later persist succeeds.
#[test]
fn a_commit_that_syncs_is_read_only_from_the_disk() -> crate::Result<()> {
    let commit = |db: &Database, ks: &Keyspace, key: &str| {
        let mut batch = db.batch().durability(Some(PersistMode::SyncAll));
        batch.insert(ks, key, "x");
        batch.commit()
    };
    for failed_before in [false, true] {
        let dir = tempfile::tempdir()?;
        let disk = Disk::watch(dir.path());
        let db = open(dir.path())?;
        let ks = keyspace(&db, "ks")?;
        commit(&db, &ks, "synced")?;
        let image = disk.power_loss(dir.path());
        assert!(keyspace(&open(image.path())?, "ks")?.contains_key("synced")?);

        test_hooks::fail_syncs(dir.path());
        if failed_before {
            assert!(db.supervisor.journal.persist(PersistMode::SyncAll).is_err());
            test_hooks::clear(dir.path());
        }
        assert!(commit(&db, &ks, "lost").is_err());
        assert!(!ks.contains_key("lost")?);
        test_hooks::clear(dir.path());
        assert!(db.supervisor.journal.persist(PersistMode::SyncAll).is_err());
    }
    Ok(())
}

/// The other way round: an ingestion's or a clear's own failed sync fails
/// every later persist.
#[test]
fn a_persist_after_a_failed_clear_or_ingestion_sync_fails() -> crate::Result<()> {
    for ingest in [false, true] {
        let dir = tempfile::tempdir()?;
        let db = open(dir.path())?;
        let ks = keyspace(&db, "ks")?;
        ks.insert("a", "a")?;
        test_hooks::fail_syncs(dir.path());
        if ingest {
            let mut ingestion = ks.start_ingestion()?;
            ingestion.write("b", "b")?;
            assert!(ingestion.finish().is_err());
        } else {
            assert!(ks.clear().is_err());
        }
        test_hooks::clear(dir.path());
        assert!(db.supervisor.journal.persist(PersistMode::SyncAll).is_err());
    }
    Ok(())
}

/// A rotation beside a persist syncs the file the persist synced, through the
/// same open file: the kernel's one report of a failed write-back may go to
/// the rotation, so the persist must hear of the rotation's sync.
#[test]
fn a_persist_hears_of_a_rotation_beside_it_whose_sync_failed() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let db = open(dir.path())?;
    keyspace(&db, "ks")?.insert("a", "a")?;
    {
        let (db, folder) = (db.clone(), dir.path().to_path_buf());
        let once = AtomicBool::new(false);
        test_hooks::set_synced_hook(dir.path(), move || {
            if !once.swap(true, Ordering::SeqCst) {
                test_hooks::fail_seals(&folder);
                assert!(db.rotate_journal_and_evict().is_err(), "the rotation");
            }
        });
    }
    let persisted = db.supervisor.journal.persist(PersistMode::SyncAll);
    test_hooks::clear(dir.path());
    assert!(persisted.is_err(), "the persist after the failed seal");
    assert!(db.supervisor.journal.persist(PersistMode::SyncAll).is_err());
    Ok(())
}

/// The keys `1..=n` of the two keyspaces each transaction writes, as the
/// copy in `folder` brings them back; `None` if it refuses to open.
fn opened(folder: &Path) -> Option<[Vec<u64>; 2]> {
    let read = || -> crate::Result<[Vec<u64>; 2]> {
        let db = open(folder)?;
        let mut found = [Vec::new(), Vec::new()];
        for (rows, name) in found.iter_mut().zip(["ns", "local"]) {
            for guard in keyspace(&db, name)?.iter() {
                rows.push(number(&guard.key()?));
            }
        }
        Ok(found)
    };
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(read))
        .ok()
        .and_then(Result::ok)
}

fn copy_folder(from: &Path, to: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(to)?;
    for entry in std::fs::read_dir(from)? {
        let entry = entry?;
        let (path, target) = (entry.path(), to.join(entry.file_name()));
        if entry.file_type()?.is_dir() {
            copy_folder(&path, &target)?;
        } else {
            std::fs::copy(&path, &target)?;
        }
    }
    Ok(())
}

fn both(db: &Database, ns: &Keyspace, local: &Keyspace, i: u64) -> crate::Result<()> {
    let mut batch = db.batch();
    batch.insert(ns, key(i), "row");
    batch.insert(local, key(i), "row");
    batch.commit()
}

/// The newest journal cut at every batch boundary and inside every batch, from
/// what is on disk to what was written, with the tail gone, zeroed or holding
/// old bytes: every image opens with the same prefix in both keyspaces, no
/// shorter than what was on disk, or refuses.
#[test]
fn a_cut_of_the_newest_journal_at_any_point_loses_only_a_whole_tail() -> crate::Result<()> {
    for rotated in [false, true] {
        let dir = tempfile::tempdir()?;
        let disk = Disk::watch(dir.path());
        let db = open(dir.path())?;
        let (ns, local) = (keyspace(&db, "ns")?, keyspace(&db, "local")?);
        for i in 1..=5 {
            both(&db, &ns, &local, i)?;
        }
        if rotated {
            db.rotate_journal_and_evict()?;
        }
        let journal = db.supervisor.journal.path()?;
        // `ends[n]`: where the journal ends with `5 + n` transactions.
        let mut ends = vec![db.supervisor.journal.get_writer()?.pos()?];
        db.persist(PersistMode::SyncAll)?;
        for i in 6..=15 {
            both(&db, &ns, &local, i)?;
            ends.push(db.supervisor.journal.get_writer()?.pos()?);
            if i == 10 {
                local.rotate_memtable_and_wait()?;
            }
        }
        assert_eq!(journal, db.supervisor.journal.path()?, "one journal");
        let written = std::fs::read(&journal)?;
        let synced = disk.0.lock().expect("disk").get(&journal).cloned();
        let synced = synced.unwrap_or_default();
        let on_disk = |end: u64| synced.get(..end as usize) == written.get(..end as usize);
        let first = ends.iter().rposition(|end| on_disk(*end)).expect("synced");

        let mut cuts = Vec::new();
        for n in first..ends.len() {
            cuts.push((ends[n], 5 + n as u64));
            if let Some(next) = ends.get(n + 1) {
                cuts.push(((ends[n] + next) / 2, 5 + n as u64));
            }
        }
        let name = journal.file_name().expect("a file");
        let end = ends[ends.len() - 1] as usize;
        // Control: a copy nothing was done to opens with every row.
        let all: Vec<u64> = (1..=15).collect();
        let image = tempfile::tempdir()?;
        copy_folder(dir.path(), image.path())?;
        assert_eq!(Some([all.clone(), all]), opened(image.path()), "rotated={rotated}");

        for (cut, whole) in cuts {
            let boundary = ends.contains(&cut);
            for tail in ["gone", "zeros", "old bytes"] {
                let image = tempfile::tempdir()?;
                copy_folder(dir.path(), image.path())?;
                let cut = cut as usize;
                let mut bytes = written[..cut].to_vec();
                match tail {
                    "gone" => {}
                    "zeros" => bytes.resize(written.len(), 0),
                    _ => {
                        bytes.extend(written[..end].iter().cycle().take(end - cut + 64));
                        bytes.resize(written.len().max(bytes.len()), 0);
                    }
                }
                std::fs::write(image.path().join(name), bytes)?;
                let found = opened(image.path());
                // Control: a journal that ends with a whole transaction opens.
                assert!(
                    found.is_some() || !(boundary && tail == "gone"),
                    "rotated={rotated} cut at {cut} did not open"
                );
                let Some([ns, local]) = found else {
                    continue;
                };
                let want: Vec<u64> = (1..=whole).collect();
                assert!(
                    ns == want && local == want,
                    "rotated={rotated} cut at {cut} ({tail}), {whole} whole on disk: \
                     ns {ns:?}, local {local:?}"
                );
            }
        }
        test_hooks::clear(dir.path());
    }
    Ok(())
}

/// Every file under `folder` with its bytes.
fn contents(folder: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    listing(folder)
        .into_keys()
        .map(|file| {
            let bytes = std::fs::read(&file).expect("read");
            (file, bytes)
        })
        .collect()
}

/// A table or a version file missing or empty after the journal that held its
/// rows is gone: the store refuses, or has every row, never fewer.
#[test]
fn a_missing_or_empty_table_or_version_file_is_not_opened_with_fewer_rows() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let db = open(dir.path())?;
    let (ns, local) = (keyspace(&db, "ns")?, keyspace(&db, "local")?);
    for i in 1..=5 {
        both(&db, &ns, &local, i)?;
    }
    ns.rotate_memtable_and_wait()?;
    local.rotate_memtable_and_wait()?;
    db.rotate_journal_and_evict()?;
    wait_until("the old journal is gone", || {
        let files = listing(dir.path()).into_keys();
        files.filter(|f| f.extension().is_some_and(|e| e == "jnl")).count() == 1
    });
    db.persist(PersistMode::SyncAll)?;
    drop((ns, local, db));

    let want: Vec<u64> = (1..=5).collect();
    // Control: a copy nothing was done to opens with every row.
    let image = tempfile::tempdir()?;
    copy_folder(dir.path(), image.path())?;
    assert_eq!(Some([want.clone(), want.clone()]), opened(image.path()));
    let mut silent = Vec::new();
    for file in listing(dir.path()).into_keys() {
        if file.extension().is_some_and(|e| e == "jnl") {
            continue;
        }
        let relative = file.strip_prefix(dir.path()).expect("inside");
        for gone in [true, false] {
            let image = tempfile::tempdir()?;
            copy_folder(dir.path(), image.path())?;
            let target = image.path().join(relative);
            if gone {
                std::fs::remove_file(&target)?;
            } else {
                std::fs::write(&target, [])?;
            }
            let before = contents(image.path());
            match opened(image.path()) {
                Some(found) => {
                    if found.iter().any(|rows| *rows != want) {
                        silent.push((relative.to_path_buf(), gone, found));
                    }
                }
                // A table that is missing or empty fails the open in the
                // tree itself; what that open tidies is the trees' own.
                None => match open(image.path()).map(drop) {
                    Err(crate::Error::Damaged(error)) => {
                        assert!(contents(image.path()) == before, "{error}");
                    }
                    _ => {
                        let after = contents(image.path());
                        let lost: Vec<&PathBuf> = before
                            .keys()
                            .filter(|file| !after.contains_key(*file))
                            .filter(|file| !file.starts_with(image.path().join("keyspaces/0")))
                            .filter(|file| {
                                file.ends_with("current")
                                    || file.parent().is_some_and(|p| p.ends_with("tables"))
                            })
                            .collect();
                        assert!(lost.is_empty(), "{relative:?}, removed: {gone}: {lost:?}");
                    }
                },
            }
        }
    }
    assert!(silent.is_empty(), "opened with fewer rows (file, removed, found): {silent:#?}");
    Ok(())
}

/// What was lost is named, with the folder, and nothing in the folder is
/// deleted or changed.
#[test]
fn a_refused_database_says_which_file_it_lost() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let db = open(dir.path())?;
    let (ns, local) = (keyspace(&db, "ns")?, keyspace(&db, "local")?);
    both(&db, &ns, &local, 1)?;
    ns.rotate_memtable_and_wait()?;
    local.rotate_memtable_and_wait()?;
    both(&db, &ns, &local, 2)?;
    db.persist(PersistMode::SyncAll)?;
    drop((ns, local, db));
    // (what is removed, the file the error names)
    for (lost, named) in [
        ("version", "version"),
        ("keyspaces/0/current", "keyspaces/0/current"),
        ("keyspaces/1/current", "keyspaces/1/current"),
        ("keyspaces/2", "keyspaces/2/current"),
        ("keyspaces/0/tables", "keyspaces/0/tables"),
        // The registry is gone with everything: the journal has records.
        ("keyspaces", "keyspaces/0/current"),
    ] {
        let image = tempfile::tempdir()?;
        copy_folder(dir.path(), image.path())?;
        // Control: the copy as it is opens.
        drop(open(image.path())?);
        let path = image.path().join(lost);
        if path.is_dir() {
            std::fs::remove_dir_all(path)?;
        } else {
            std::fs::remove_file(path)?;
        }
        // What an open of the list of keyspaces tidies away stays too.
        let unused = ["keyspaces/0/v999999", "keyspaces/0/tables/999999"];
        if image.path().join("keyspaces/0/tables").is_dir() {
            for file in unused {
                std::fs::write(image.path().join(file), "unused")?;
            }
        }
        let before = contents(image.path());
        let error = open(image.path()).map(drop).expect_err(lost).to_string();
        assert!(error.contains(named), "{lost}: {error}");
        assert!(error.contains(&image.path().display().to_string()), "{error}");
        assert!(contents(image.path()) == before, "{lost}: the folder changed");
        assert!(!image.path().join(lost).exists(), "{lost} was made anew");
    }
    Ok(())
}

/// What a kill leaves in the middle of the first creation of a database opens.
#[test]
fn a_killed_first_creation_opens() -> crate::Result<()> {
    let full = tempfile::tempdir()?;
    drop(open(full.path())?);
    let marker = std::fs::read(full.path().join("version"))?;
    // How far the creation got.
    for step in 0..9 {
        let dir = tempfile::tempdir()?;
        let at = |file: &str| dir.path().join(file);
        std::fs::write(at("lock"), [])?;
        if step >= 1 {
            std::fs::create_dir(at("keyspaces"))?;
        }
        if step >= 2 {
            std::fs::write(at("0.jnl"), [])?;
        }
        if step >= 3 {
            std::fs::write(at("0.jnl"), vec![0; 1 << 20])?;
        }
        if step >= 4 {
            std::fs::write(at("version"), [])?;
        }
        if step == 5 {
            std::fs::write(at("version"), &marker[..2])?;
        }
        if step >= 6 {
            std::fs::write(at("version"), &marker)?;
        }
        if step >= 7 {
            std::fs::create_dir_all(at("keyspaces/0/tables"))?;
        }
        if step >= 8 {
            std::fs::write(at("keyspaces/0/v0"), b"half")?;
        }
        let db = open(dir.path()).unwrap_or_else(|e| panic!("step {step}: {e}"));
        keyspace(&db, "ks")?.insert("a", "a")?;
        db.persist(PersistMode::SyncAll)?;
        drop(db);
        assert!(keyspace(&open(dir.path())?, "ks")?.contains_key("a")?, "step {step}");
    }
    Ok(())
}

/// What a kill leaves in the middle of a keyspace's creation, of its removal
/// and of a change of a version file opens, with every other row.
#[test]
fn a_killed_keyspace_creation_or_removal_opens() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let db = open(dir.path())?;
    let kept = keyspace(&db, "kept")?;
    kept.insert("a", "a")?;
    let gone = keyspace(&db, "gone")?;
    gone.insert("b", "b")?;
    gone.rotate_memtable_and_wait()?;
    let gone_folder = gone.tree.tree_config().path.clone();
    let left = tempfile::tempdir()?;
    copy_folder(&gone_folder, left.path())?;
    db.delete_keyspace(gone)?;
    db.persist(PersistMode::SyncAll)?;
    drop((kept, db));

    let at = |file: &str| dir.path().join("keyspaces").join(file);
    // A creation: the folder, then the tables folder, a version, and the
    // current version file, before the registration.
    std::fs::create_dir(at("7"))?;
    std::fs::create_dir_all(at("8/tables"))?;
    std::fs::create_dir_all(at("9/tables"))?;
    std::fs::write(at("9/v0"), b"half")?;
    // A removal: unregistered, then the current version file, then the rest.
    let _ = std::fs::remove_dir_all(&gone_folder);
    copy_folder(left.path(), &gone_folder)?;
    std::fs::remove_file(gone_folder.join("current"))?;
    // A change of a version file: the next one, and a temporary file.
    std::fs::write(at("1/v999"), b"half")?;
    std::fs::write(at("1/.tmpAbCdEf"), b"half")?;

    let db = open(dir.path())?;
    assert!(keyspace(&db, "kept")?.contains_key("a")?);
    assert!(!keyspace(&db, "gone")?.contains_key("b")?);
    Ok(())
}

/// A rotated journal says the database was in use, blank as it may be.
#[test]
fn a_database_that_lost_every_keyspace_after_a_rotation_is_refused() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    drop(open(dir.path())?);
    std::fs::remove_dir_all(dir.path().join("keyspaces"))?;
    // Control: with only the first journal it is a first creation's rest.
    let image = tempfile::tempdir()?;
    copy_folder(dir.path(), image.path())?;
    drop(open(image.path())?);
    std::fs::rename(dir.path().join("0.jnl"), dir.path().join("1.jnl"))?;
    let error = open(dir.path()).map(drop).expect_err("refused").to_string();
    assert!(error.contains("keyspaces/0/current"), "{error}");
    Ok(())
}

/// Control of the above: an open that is not refused does tidy them away.
#[test]
fn an_open_removes_what_the_list_of_keyspaces_no_longer_uses() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    keyspace(&open(dir.path())?, "ns")?;
    let unused = ["keyspaces/0/v999999", "keyspaces/0/tables/999999"];
    for file in unused {
        std::fs::write(dir.path().join(file), "unused")?;
    }
    drop(open(dir.path())?);
    for file in unused {
        assert!(!dir.path().join(file).exists(), "{file}");
    }
    Ok(())
}
