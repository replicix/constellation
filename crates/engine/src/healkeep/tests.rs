//! The cells of `heal keep`: a node's store on disk, a bucket with the log it
//! shipped, and chunks in the bucket and in the node's cache.

use super::*;
use constellation_authority::segment::{decode, encode};
use constellation_fs_core::manifest::Manifest;
use constellation_meta::BackupTx;
use constellation_store_s3::faulty::{Calls, Fault, FaultyStore, OpKind};
use constellation_store_s3::SharedE2eKeys;
use futures::TryStreamExt;
use object_store::ObjectStoreExt;
use replicix_chunkfmt::codec::CompressionSetting;
use std::os::unix::fs::PermissionsExt;
use std::sync::Mutex;
use tempfile::TempDir;

const EPOCH: u64 = 7;
const CHUNK: u32 = 4096;

struct World {
    dir: TempDir,
    store: Arc<FaultyStore>,
    fs: FsMeta,
    meta: Option<Meta>,
    log: LogStore,
    row: u64,
    seq: u64,
    keys: Option<SharedE2eKeys>,
}

fn content(len: usize, seed: u8) -> Vec<u8> {
    (0..len).map(|i| (i % 251) as u8 ^ seed).collect()
}

/// Every file under `dir` with its checksum, and every folder.
fn sums(dir: &Path) -> Vec<(PathBuf, [u8; 32])> {
    files_under(dir)
        .unwrap()
        .into_iter()
        .map(|(path, _)| {
            let hash = sha256_of(&mut File::open(dir.join(&path)).unwrap()).unwrap();
            (path, hash)
        })
        .collect()
}

impl World {
    async fn new() -> World {
        Self::of(false).await
    }

    /// `e2e`: an encrypted file system.
    async fn of(e2e: bool) -> World {
        let dir = TempDir::new().unwrap();
        let store = FaultyStore::new();
        let mut fs = FsMeta::new(CHUNK, "raw");
        let keys = e2e.then(|| {
            let block = replicix_chunkfmt::create_keyring_block("pw").unwrap();
            let keys = constellation_store_s3::unlock(&block, "pw").unwrap();
            fs.e2e = true;
            fs.keyring = Some(block);
            keys
        });
        ChunkStore::new(store.clone()).create_fs(&fs).await.unwrap();
        std::fs::create_dir_all(dir.path().join("state/cache")).unwrap();
        std::fs::create_dir(dir.path().join("out")).unwrap();
        let meta = Meta::open(dir.path().join("state/meta.db")).unwrap();
        meta.set_node_prefix(1).unwrap();
        meta.kv_set("fs_uuid", &fs.uuid.to_string()).unwrap();
        meta.kv_set("node_id", "1").unwrap();
        let log = match &keys {
            Some(keys) => LogStore::new_e2e(store.clone(), keys.clone()),
            None => LogStore::new(store.clone()),
        }
        .with_partition(PARTITION);
        World {
            keys,
            dir,
            store,
            fs,
            meta: Some(meta),
            log,
            row: 0,
            seq: 0,
        }
    }

    fn chunk_store(&self) -> ChunkStore {
        match &self.keys {
            Some(keys) => ChunkStore::new_e2e(self.store.clone(), keys.clone()),
            None => ChunkStore::new(self.store.clone()),
        }
    }

    fn meta(&self) -> &Meta {
        self.meta.as_ref().unwrap()
    }

    fn state(&self) -> PathBuf {
        self.dir.path().join("state")
    }

    fn keep(&self) -> PathBuf {
        self.dir.path().join("out/keep")
    }

    /// What the node did since the last time is the next segment.
    async fn ship(&mut self) {
        let rows = self.meta().peek_journal_after(self.row).unwrap();
        let (seqs, records): (Vec<u64>, Vec<LogRecord>) = rows.into_iter().unzip();
        self.row = *seqs.last().expect("something to ship");
        let origins = vec![(0, 0); seqs.len()];
        let body = encode(1, EPOCH, self.row, &seqs, &origins, &records).unwrap();
        self.seq += 1;
        self.log.put_segment(self.seq, &body).await.unwrap();
        self.meta().ack_journal(self.row).unwrap();
        self.meta().set_applied_seq(self.seq).unwrap();
    }

    fn cache_path(&self, hash: ChunkHash) -> PathBuf {
        let name = hash.to_hex();
        let cache = self.state().join("cache");
        cache.join(&name[..2]).join(&name[2..4]).join(name)
    }

    fn cache(&self, hash: ChunkHash, data: &[u8]) {
        let path = self.cache_path(hash);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, data).unwrap();
    }

    /// Give `ino` the contents `data`, its chunks cached and, if `up`, in the
    /// bucket. Returns the chunks.
    async fn write(&self, ino: Ino, data: &[u8], up: bool) -> Vec<ChunkHash> {
        let chunks = self.chunk_store();
        let mut hashes = Vec::new();
        for block in data.chunks(CHUNK as usize) {
            let hash = chunks.hash(block);
            if up {
                chunks
                    .put_chunk(&hash, block, CompressionSetting::RAW)
                    .await
                    .unwrap();
            }
            self.cache(hash, block);
            hashes.push(hash);
        }
        let (manifest, spilled) =
            Manifest::from_chunks(CHUNK, data.len() as u64, hashes.clone(), 64, |b| {
                chunks.hash(b)
            });
        assert!(spilled.is_none());
        self.meta()
            .set_manifest(ino, &manifest.encode(), data.len() as u64)
            .unwrap();
        hashes
    }

    async fn file(&self, name: &str, data: &[u8], up: bool) -> (Ino, Vec<ChunkHash>) {
        let ino = self.meta().create(ROOT_INO, name, 0o640, 5, 6).unwrap().ino;
        let chunks = self.write(ino, data, up).await;
        (ino, chunks)
    }

    fn options(&self, step: Box<dyn Fn(Step) -> std::io::Result<()> + Send + Sync>) -> Options {
        Options {
            state_dir: self.state(),
            to: self.keep(),
            dry_run: false,
            bucket_folder: None,
            stop: watch::channel(false).1,
            progress: Box::new(|_| {}),
            step,
        }
    }

    async fn run_with(&mut self, options: Options) -> Result<Outcome, Error> {
        self.meta = None;
        let before = sums(&self.state());
        let objects = self.objects().await;
        let bucket = self.store.clone();
        let result = run(bucket, self.keys.clone(), &self.fs, options).await;
        assert_eq!(sums(&self.state()), before, "the node's folder changed");
        assert_eq!(self.objects().await, objects, "the bucket changed");
        result
    }

    async fn objects(&self) -> Vec<(String, u64, Option<String>)> {
        let listed: Vec<_> = self.store.inner().list(None).try_collect().await.unwrap();
        let mut objects: Vec<_> = listed
            .into_iter()
            .map(|o| (o.location.to_string(), o.size, o.e_tag))
            .collect();
        objects.sort();
        objects
    }

    async fn run(&mut self) -> Result<Outcome, Error> {
        let options = self.options(Box::new(|_| Ok(())));
        self.run_with(options).await
    }

    fn json(&self, name: &str) -> serde_json::Value {
        serde_json::from_slice(&std::fs::read(self.keep().join(name)).unwrap()).unwrap()
    }

    /// The checksums of `KEEP` are those of its files, all of them.
    fn check_sums(&self) {
        let listed = std::fs::read_to_string(self.keep().join("SHA256SUMS")).unwrap();
        let mut expected = String::new();
        for (path, hash) in sums(&self.keep()) {
            if path != Path::new("SHA256SUMS") {
                expected += &format!("{}  {}\n", hex(&hash), path.display());
            }
        }
        assert_eq!(listed, expected);
        assert!(!self.keep().join("work").exists());
    }

    /// The bytes of each version that has a file, with the places it was found.
    fn kept(&self) -> Vec<(Vec<u8>, String)> {
        let list = self.json("list.json");
        let versions = list["versions"].as_array().unwrap();
        versions
            .iter()
            .filter_map(|v| {
                let file = v["file"].as_str()?;
                let bytes = std::fs::read(self.keep().join(file)).unwrap();
                Some((bytes, v["found_in"].to_string()))
            })
            .collect()
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_shipped_everything_has_nothing_of_its_own() {
    let mut world = World::new().await;
    world.meta().mkdir(ROOT_INO, "d", 0o755, 1, 1).unwrap();
    world.file("f", &content(9000, 1), true).await;
    world.ship().await;
    let out = world.run().await.unwrap();
    assert_eq!(out.code, 0, "{}", out.listing);
    world.check_sums();
    assert_eq!(world.json("node.json")["complete"], true);
}

#[tokio::test(flavor = "multi_thread")]
async fn what_was_not_shipped_is_kept_with_its_bytes_and_what_the_log_had() {
    let mut world = World::new().await;
    let (ino, _) = world.file("f", &content(9000, 1), true).await;
    world.ship().await;
    world.write(ino, &content(5000, 2), false).await;
    world.meta().mkdir(ROOT_INO, "u", 0o755, 0, 0).unwrap();
    let out = world.run().await.unwrap();
    assert_eq!(out.code, 10, "{}", out.listing);
    world.check_sums();
    let kept = world.kept();
    let of = |bytes: &[u8]| kept.iter().filter(|(b, _)| b == bytes).count();
    assert_eq!(of(&content(5000, 2)), 1, "{}", out.listing);
    assert_eq!(of(&content(9000, 1)), 1, "{}", out.listing);
    assert!(
        out.listing.contains("mkdir /u [not shipped]"),
        "{}",
        out.listing
    );
    // The node's chunks exist nowhere else.
    assert_eq!(world.json("node.json")["chunks_only_in_cache"], 2);
    assert_eq!(world.json("node.json")["versions"], 2);
}

/// A row that the view does not show, and that no segment has.
#[tokio::test(flavor = "multi_thread")]
async fn a_change_that_is_only_a_row_is_listed_as_nowhere_else() {
    let mut world = World::new().await;
    world.meta().mkdir(ROOT_INO, "d", 0o755, 0, 0).unwrap();
    world.ship().await;
    let row = |first: u64, name: &str| BackupTx {
        first,
        last: first,
        records: vec![LogRecord::Mkdir {
            parent: ROOT_INO,
            name: name.into(),
            ino: 900 + first,
            mode: 0o755,
            uid: 0,
            gid: 0,
            time_ns: 1,
        }],
        origin: (0, 0),
    };
    world
        .meta()
        .backup_append(EPOCH, &[row(1, "lost")])
        .unwrap();
    let out = world.run().await.unwrap();
    assert_eq!(out.code, 10, "{}", out.listing);
    let line = "mkdir /lost [backup of the sequencer, epoch 7] NOWHERE ELSE";
    assert!(out.listing.contains(line), "{}", out.listing);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_row_that_the_log_and_the_view_have_is_not_something_to_save() {
    let mut world = World::new().await;
    world.meta().mkdir(ROOT_INO, "d", 0o755, 0, 0).unwrap();
    let records = world.meta().peek_journal_after(0).unwrap();
    let records: Vec<LogRecord> = records.into_iter().map(|(_, r)| r).collect();
    world.ship().await;
    let copy = BackupTx {
        first: 1,
        last: 1,
        records,
        origin: (0, 0),
    };
    world.meta().backup_append(EPOCH, &[copy]).unwrap();
    let out = world.run().await.unwrap();
    assert_eq!(out.code, 0, "{}", out.listing);
    let line = "in the log and in this node's view";
    assert!(out.listing.contains(line), "{}", out.listing);
}

#[tokio::test(flavor = "multi_thread")]
async fn what_is_not_known_or_does_not_decode_is_kept_raw_and_the_rest_too() {
    let mut world = World::new().await;
    world.meta().mkdir(ROOT_INO, "u", 0o755, 0, 0).unwrap();
    world.ship().await;
    world.meta().mkdir(ROOT_INO, "v", 0o755, 0, 0).unwrap();
    world.meta().kv_set("brand_new_key", "what").unwrap();
    world
        .meta()
        .insert_raw_for_tests("completed", &[5; 20], b"\xff\xff")
        .unwrap();
    // Tables that a node's own open decodes.
    for table in ["pending_replay", "kept_aside"] {
        world
            .meta()
            .insert_raw_for_tests(table, &6u64.to_be_bytes(), b"\xff\xff")
            .unwrap();
    }
    let out = world.run().await.unwrap();
    assert_eq!(out.code, 14, "{}", out.listing);
    world.check_sums();
    assert!(out.listing.contains("mkdir /v"), "{}", out.listing);
    assert!(out.listing.contains("brand_new_key"), "{}", out.listing);
    for table in ["completed", "pending_replay", "kept_aside"] {
        let named = format!("table {table}");
        assert!(out.listing.contains(&named), "{}", out.listing);
    }
    let raw = sums(&world.keep().join("unreadable"));
    let bytes: BTreeSet<Vec<u8>> = raw
        .iter()
        .map(|(name, _)| std::fs::read(world.keep().join("unreadable").join(name)).unwrap())
        .collect();
    let expected: BTreeSet<Vec<u8>> = [
        b"brand_new_key".to_vec(),
        b"what".to_vec(),
        [5; 20].to_vec(),
        6u64.to_be_bytes().to_vec(),
        b"\xff\xff".to_vec(),
    ]
    .into();
    assert_eq!(bytes, expected);
    assert_eq!(world.json("node.json")["complete"], false);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_chunk_that_is_nowhere_makes_the_version_incomplete_and_is_named() {
    let mut world = World::new().await;
    world.meta().mkdir(ROOT_INO, "d", 0o755, 0, 0).unwrap();
    world.ship().await;
    let data = content(9000, 3);
    let (_, chunks) = world.file("f", &data, false).await;
    std::fs::remove_file(world.cache_path(chunks[1])).unwrap();
    let out = world.run().await.unwrap();
    assert_eq!(out.code, 13, "{}", out.listing);
    let range = format!(
        "bytes 4096..8192 are nowhere (chunk {})",
        chunks[1].to_hex()
    );
    assert!(out.listing.contains(&range), "{}", out.listing);
    let (bytes, _) = world.kept().remove(0);
    let mut expected = data.clone();
    expected[4096..8192].fill(0);
    assert_eq!(bytes, expected);
    assert!(world.keep().join("files/1.incomplete").is_file());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_damaged_cache_file_is_not_used_where_the_bucket_has_the_chunk() {
    let mut world = World::new().await;
    world.meta().mkdir(ROOT_INO, "d", 0o755, 0, 0).unwrap();
    world.ship().await;
    let data = content(3000, 4);
    let (_, chunks) = world.file("f", &data, true).await;
    std::fs::write(world.cache_path(chunks[0]), b"wrong").unwrap();
    let out = world.run().await.unwrap();
    assert_eq!(out.code, 10, "{}", out.listing);
    assert_eq!(world.kept()[0].0, data);
    assert_eq!(world.json("node.json")["damaged_chunks_in_cache"], 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bucket_that_does_not_answer_is_no_missing_chunk() {
    let mut world = World::new().await;
    world.meta().mkdir(ROOT_INO, "d", 0o755, 0, 0).unwrap();
    world.ship().await;
    let (_, chunks) = world.file("f", &content(3000, 5), true).await;
    std::fs::remove_file(world.cache_path(chunks[0])).unwrap();
    world
        .store
        .script(OpKind::Get, "chunks/", Calls::Every, Fault::Status(503));
    let Err(error) = world.run().await else {
        panic!("a result");
    };
    assert_eq!(error.exit_code(), 1, "{error}");
    assert!(
        error.to_string().contains("could not be fetched"),
        "{error}"
    );
    assert!(!world.keep().exists());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_run_that_ends_anywhere_leaves_no_keep_and_the_next_one_refuses() {
    for at in [
        Step::Copying,
        Step::Copied,
        Step::FileWritten(1),
        Step::Listed,
        Step::Summed,
        Step::BeforeRename,
    ] {
        let mut world = World::new().await;
        world.meta().mkdir(ROOT_INO, "d", 0o755, 0, 0).unwrap();
        world.ship().await;
        world.file("f", &content(3000, 6), false).await;
        let reached = Arc::new(Mutex::new(false));
        let seen = reached.clone();
        let options = world.options(Box::new(move |step| {
            if step != at {
                return Ok(());
            }
            *seen.lock().unwrap() = true;
            Err(std::io::Error::from_raw_os_error(libc::ENOSPC))
        }));
        let Err(error) = world.run_with(options).await else {
            panic!("a result at {at:?}");
        };
        assert!(*reached.lock().unwrap(), "{at:?} was not reached");
        assert_eq!(error.exit_code(), 1, "{error}");
        assert!(!world.keep().exists(), "{at:?}");
        let Err(error) = world.run().await else {
            panic!("a second result at {at:?}");
        };
        assert!(error.to_string().contains(INTERRUPTED), "{at:?}: {error}");
        assert!(!world.keep().exists(), "{at:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn folders_and_files_are_their_owners_alone_from_the_start() {
    let mut world = World::new().await;
    world.meta().mkdir(ROOT_INO, "d", 0o755, 0, 0).unwrap();
    world.ship().await;
    world.file("f", &content(3000, 7), false).await;
    let modes = Arc::new(Mutex::new(Vec::new()));
    let seen = modes.clone();
    let unfinished = with_suffix(&world.keep(), UNFINISHED);
    let options = world.options(Box::new(move |_| {
        let mode = |path: &Path| std::fs::metadata(path).unwrap().permissions().mode() & 0o7777;
        let mut seen = seen.lock().unwrap();
        seen.push((unfinished.clone(), mode(&unfinished), 0o700));
        for (path, meta) in files_under(&unfinished)? {
            // (The store's own files in the copy are as the database makes them.)
            let ours = !path.starts_with("work/replay.db") && !path.starts_with("work/meta.db");
            if ours {
                seen.push((path.clone(), meta.permissions().mode() & 0o7777, 0o600));
            }
        }
        Ok(())
    }));
    // SAFETY: sets the mask of this test's process; nextest and the gates run
    // each test binary with its own.
    let old = unsafe { libc::umask(0) };
    let result = world.run_with(options).await;
    // SAFETY: as above.
    unsafe { libc::umask(old) };
    result.unwrap();
    let modes = modes.lock().unwrap();
    assert!(modes.len() > 8, "{modes:?}");
    for (path, mode, expected) in modes.iter() {
        assert_eq!(mode, expected, "{}", path.display());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_folder_that_must_not_be_written_is_refused() {
    let mut world = World::new().await;
    world.meta().mkdir(ROOT_INO, "d", 0o755, 0, 0).unwrap();
    world.ship().await;
    world.meta = None;
    let state = world.state();
    let out = world.dir.path().join("out");
    std::os::unix::fs::symlink(&state, out.join("link")).unwrap();
    std::fs::create_dir(out.join("there")).unwrap();
    let cases = [
        (state.join("keep"), None, "outside the node's"),
        (out.join("link/keep"), None, "outside the node's"),
        (world.dir.path().to_path_buf(), None, "exists already"),
        (out.join("there"), None, "exists already"),
        (out.join("keep"), Some(out.clone()), "outside the bucket's"),
    ];
    for (to, bucket_folder, why) in cases {
        let options = Options {
            to,
            bucket_folder,
            ..world.options(Box::new(|_| Ok(())))
        };
        let Err(error) = world.run_with(options).await else {
            panic!("a result: {why}");
        };
        assert!(error.to_string().contains(why), "{why}: {error}");
    }
    // No store: refused, and nothing is made.
    let options = Options {
        state_dir: world.dir.path().join("nothing"),
        ..world.options(Box::new(|_| Ok(())))
    };
    let Err(error) = run(world.store.clone(), None, &world.fs, options).await else {
        panic!("a result without a store");
    };
    assert!(error.to_string().contains("has no meta.db"), "{error}");
    assert!(!world.dir.path().join("nothing").exists());
    assert!(!world.keep().exists());
}

#[tokio::test(flavor = "multi_thread")]
async fn another_file_systems_folder_is_refused_and_a_gap_in_the_log_says_so() {
    let mut world = World::new().await;
    world.meta().mkdir(ROOT_INO, "a", 0o755, 0, 0).unwrap();
    world.ship().await;
    world.meta().mkdir(ROOT_INO, "b", 0o755, 0, 0).unwrap();
    world.ship().await;
    let fs = world.fs.clone();
    world.fs = FsMeta::new(CHUNK, "raw");
    let Err(error) = world.run().await else {
        panic!("a result for another file system");
    };
    assert!(
        error.to_string().contains("not of this file system"),
        "{error}"
    );
    std::fs::remove_dir_all(with_suffix(&world.keep(), UNFINISHED)).unwrap();
    world.fs = fs;
    let first = constellation_store_s3::layout::log_segment(PARTITION, 1);
    world.log.inner().delete(&first).await.unwrap();
    let Err(error) = world.run().await else {
        panic!("a result over a gap");
    };
    assert_eq!(error.exit_code(), 12, "{error}");
    assert!(!world.keep().exists());
}

/// The node's view is wrong, and no row says so.
#[tokio::test(flavor = "multi_thread")]
async fn a_view_that_is_not_the_logs_is_found() {
    let mut world = World::new().await;
    world.meta().mkdir(ROOT_INO, "right", 0o755, 0, 0).unwrap();
    let rows = world.meta().peek_journal_after(0).unwrap();
    let records: Vec<LogRecord> = rows.into_iter().map(|(_, r)| r).collect();
    let body = encode(2, EPOCH, 0, &[], &[], &records).unwrap();
    // The node applies it; the log has another change under that number.
    // (The answer to the request is there, so that only the view differs.)
    let answers: Vec<LogRecord> = records
        .iter()
        .filter(|r| matches!(r, LogRecord::Completed { .. }))
        .cloned()
        .collect();
    let other = encode(2, EPOCH, 0, &[], &[], &answers).unwrap();
    world.log.put_segment(1, &other).await.unwrap();
    let fresh = Meta::open(world.dir.path().join("fresh")).unwrap();
    fresh.set_node_prefix(1).unwrap();
    let mut epoch = 0;
    crate::shipper::replay_segment(&fresh, 1, &decode(&body).unwrap(), &mut epoch).unwrap();
    fresh.kv_set("fs_uuid", &world.fs.uuid.to_string()).unwrap();
    world.meta = None;
    std::fs::remove_dir_all(world.state().join("meta.db")).unwrap();
    drop(fresh);
    std::fs::rename(
        world.dir.path().join("fresh"),
        world.state().join("meta.db"),
    )
    .unwrap();
    let out = world.run().await.unwrap();
    assert_eq!(out.code, 10, "{}", out.listing);
    assert!(
        out.listing.contains("node /right, log -"),
        "{}",
        out.listing
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dry_run_lists_and_leaves_nothing() {
    let mut world = World::new().await;
    world.meta().mkdir(ROOT_INO, "d", 0o755, 0, 0).unwrap();
    world.ship().await;
    let (_, chunks) = world.file("f", &content(9000, 8), false).await;
    std::fs::remove_file(world.cache_path(chunks[0])).unwrap();
    let options = Options {
        dry_run: true,
        ..world.options(Box::new(|_| Ok(())))
    };
    let out = world.run_with(options).await.unwrap();
    assert_eq!(out.code, 13, "{}", out.listing);
    assert!(out.listing.contains("bytes 0..4096"), "{}", out.listing);
    assert_eq!(sums(&world.dir.path().join("out")), []);
}

#[tokio::test(flavor = "multi_thread")]
async fn sparse_files_links_symlinks_xattrs_and_odd_names_come_out_as_they_are() {
    let mut world = World::new().await;
    world.meta().mkdir(ROOT_INO, "d", 0o755, 0, 0).unwrap();
    world.ship().await;
    let (ino, chunks) = world.file("sparse", &content(3000, 9), false).await;
    let size = 3 * u64::from(CHUNK) + 100;
    let blocks = [(0, chunks[0])].into_iter().collect();
    let (manifest, _) = Manifest::from_sparse_chunks(CHUNK, size, blocks, 64, ChunkHash::of);
    world
        .meta()
        .set_manifest(ino, &manifest.encode(), size)
        .unwrap();
    world.meta().link(ino, ROOT_INO, "second").unwrap();
    world
        .meta()
        .set_xattr(ino, "user.a", b"xyz", constellation_meta::SetXattrMode::Set)
        .unwrap();
    world
        .meta()
        .symlink(ROOT_INO, "to", "../far", 0, 0)
        .unwrap();
    world
        .meta()
        .create(ROOT_INO, "bad\nname", 0o600, 0, 0)
        .unwrap();
    let out = world.run().await.unwrap();
    assert_eq!(out.code, 10, "{}", out.listing);
    let list = world.json("list.json");
    let versions = list["versions"].as_array().unwrap();
    let of = |path: &str| {
        let found = versions.iter().find(|v| {
            v["paths"]
                .as_array()
                .unwrap()
                .iter()
                .any(|p| p.as_str() == Some(path))
                && v["found_in"].to_string().contains("this node's view")
        });
        found.unwrap_or_else(|| panic!("no {path}: {}", out.listing))
    };
    let sparse = of("/sparse");
    assert!(sparse["paths"].to_string().contains("/second"), "{sparse}");
    assert_eq!(sparse["xattrs"][0][0], "user.a");
    assert_eq!(sparse["xattrs"][0][1], hex(b"xyz"));
    let file = world.keep().join(sparse["file"].as_str().unwrap());
    let mut expected = content(3000, 9);
    expected.resize(size as usize, 0);
    assert_eq!(std::fs::read(&file).unwrap(), expected);
    assert!(std::fs::metadata(&file).unwrap().blocks() * 512 < size);
    assert_eq!(of("/to")["link_target"], "../far");
    assert_eq!(of("/bad\nname")["size"], 0);
    assert!(!out.listing.contains("bad\nname"), "{}", out.listing);
}

/// What is written is read again from the disk, each file and then all of it.
#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_does_not_read_back_is_no_result() {
    for at_the_end in [false, true] {
        let mut world = World::new().await;
        world.meta().mkdir(ROOT_INO, "d", 0o755, 0, 0).unwrap();
        world.ship().await;
        world.file("f", &content(3000, 10), false).await;
        let file = with_suffix(&world.keep(), UNFINISHED).join("files/1");
        let options = world.options(Box::new(move |step| {
            let now = match step {
                Step::FileClosed(_) => !at_the_end,
                Step::Summed => at_the_end,
                _ => false,
            };
            if now {
                // (As long as the file: only the bytes differ.)
                std::fs::write(&file, content(3000, 99))?;
            }
            Ok(())
        }));
        let Err(error) = world.run_with(options).await else {
            panic!("a result, at_the_end = {at_the_end}");
        };
        assert!(error.to_string().contains("does not read back"), "{error}");
        // (Each check has its own words: the other must not stand in for it.)
        let at_once = error.to_string().contains("as it was written");
        assert_eq!(at_once, !at_the_end, "{error}");
        assert!(!world.keep().exists());
    }
}

/// A private file of a scratch folder is taken, apart from the lost changes.
#[tokio::test(flavor = "multi_thread")]
async fn a_private_file_of_a_scratch_folder_is_taken_and_counts_for_nothing() {
    let mut world = World::new().await;
    world.meta().mkdir(ROOT_INO, "d", 0o755, 0, 0).unwrap();
    world.ship().await;
    let data = content(5000, 11);
    let chunks = ChunkStore::new(world.store.clone());
    let hashes: Vec<ChunkHash> = data
        .chunks(CHUNK as usize)
        .map(|block| {
            let hash = chunks.hash(block);
            world.cache(hash, block);
            hash
        })
        .collect();
    let (manifest, _) = Manifest::from_chunks(CHUNK, 5000, hashes, 64, ChunkHash::of);
    let ino = world.meta().allocate_ino(ROOT_INO).unwrap();
    world
        .meta()
        .scratch_create(ROOT_INO, "half", ino, 0o600, 0, 0)
        .unwrap();
    world
        .meta()
        .scratch_set_manifest(ino, &manifest.encode(), 5000, None, None)
        .unwrap();
    let out = world.run().await.unwrap();
    assert_eq!(out.code, 0, "{}", out.listing);
    let taken = world.keep().join(format!("files/scratch-{ino}"));
    assert_eq!(std::fs::read(taken).unwrap(), data);
    let line = format!("half (inode {ino}, 5000 bytes)");
    assert!(out.listing.contains(&line), "{}", out.listing);
}

/// A folder that left, or is read only, is read like any other.
#[tokio::test(flavor = "multi_thread")]
async fn a_folder_that_left_or_is_read_only_is_read() {
    let mut world = World::new().await;
    world.meta().mkdir(ROOT_INO, "d", 0o755, 0, 0).unwrap();
    world.ship().await;
    world.meta().kv_set("left", "1").unwrap();
    world.meta().kv_set("read_only_member", "1").unwrap();
    assert_eq!(world.run().await.unwrap().code, 0);
}

#[test]
fn a_constellation_mount_is_told_from_other_fuse_mounts() {
    assert_eq!(
        target_on("fuse.constellation", Some(false)),
        On::Constellation
    );
    assert_eq!(target_on("fuse", Some(true)), On::Constellation);
    assert_eq!(target_on("fuse", None), On::Constellation);
    assert_eq!(target_on("fuse", Some(false)), On::Fuse);
    assert_eq!(target_on("fuse.sshfs", Some(false)), On::Fuse);
    assert_eq!(target_on("fuseblk", Some(false)), On::Fuse);
    assert_eq!(target_on("ext4", Some(true)), On::Other);
}

/// An older copy of a node's folder is read like the newest one.
#[tokio::test(flavor = "multi_thread")]
async fn an_older_copy_of_a_folder_is_read() {
    let mut world = World::new().await;
    world.meta().mkdir(ROOT_INO, "a", 0o755, 0, 0).unwrap();
    world.ship().await;
    world.meta = None;
    let store = world.state().join("meta.db");
    let older = world.dir.path().join("older");
    for (path, _) in files_under(&store).unwrap() {
        let to = older.join(&path);
        std::fs::create_dir_all(to.parent().unwrap()).unwrap();
        std::fs::copy(store.join(path), to).unwrap();
    }
    world.meta = Some(Meta::open(&store).unwrap());
    world.meta().mkdir(ROOT_INO, "b", 0o755, 0, 0).unwrap();
    world.ship().await;
    world.meta = None;
    std::fs::remove_dir_all(&store).unwrap();
    std::fs::rename(&older, &store).unwrap();
    let out = world.run().await.unwrap();
    // It had applied less than the log has: compared with where it was.
    assert_eq!(out.code, 0, "{}", out.listing);
    assert_eq!(world.json("node.json")["applied"], 1);
    assert_eq!(world.json("node.json")["log_end"], 2);
}

// ------------------------------------------------- the reviewers' cells

use constellation_meta::{MutateOp, Rid};

fn row_of(first: u64, records: Vec<LogRecord>) -> BackupTx {
    BackupTx {
        first,
        last: first,
        records,
        origin: (0, 0),
    }
}

const RID: Rid = Rid {
    node: 9,
    incarnation: 1,
    seq: 4,
};

impl World {
    /// Another node's segment, which the node does not apply.
    async fn segment(&mut self, records: &[LogRecord]) {
        let body = encode(2, EPOCH, 0, &[], &[], records).unwrap();
        self.seq += 1;
        self.log.put_segment(self.seq, &body).await.unwrap();
        self.meta().set_applied_seq(self.seq).unwrap();
    }

    /// The node noted `RID` as executed, at `position` (0: from the log).
    fn answered(&self, position: u64) {
        let mut value = position.to_be_bytes().to_vec();
        value.extend_from_slice(&1i64.to_be_bytes());
        self.meta()
            .insert_raw_for_tests("completed", &RID.to_key(), &value)
            .unwrap();
    }
}

fn refused() -> LogRecord {
    LogRecord::Refused {
        rid: RID,
        code: constellation_types::Code::from_wire(17),
    }
}

/// The same change once before in the log does not make this one logged.
#[tokio::test(flavor = "multi_thread")]
async fn a_change_that_the_log_had_once_before_is_not_in_the_log() {
    let mut world = World::new().await;
    world.meta().create(ROOT_INO, "a", 0o644, 0, 0).unwrap();
    world.meta().unlink(ROOT_INO, "a").unwrap();
    world.meta().create(ROOT_INO, "a", 0o644, 0, 0).unwrap();
    world.ship().await;
    let again = LogRecord::Unlink {
        parent: ROOT_INO,
        name: "a".into(),
        time_ns: 5,
    };
    world
        .meta()
        .backup_append(EPOCH, &[row_of(1, vec![again])])
        .unwrap();
    let out = world.run().await.unwrap();
    assert_eq!(out.code, 10, "{}", out.listing);
    assert!(out.listing.contains("NOWHERE ELSE"), "{}", out.listing);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_row_whose_request_the_log_refused_is_not_in_the_log() {
    let mut world = World::new().await;
    let op = MutateOp::Mkdir {
        parent: ROOT_INO,
        name: "x".into(),
        ino: 77,
        mode: 0o755,
        uid: 0,
        gid: 0,
    };
    let made = LogRecord::Mkdir {
        parent: ROOT_INO,
        name: "x".into(),
        ino: 77,
        mode: 0o755,
        uid: 0,
        gid: 0,
        time_ns: 0,
    };
    let gone = LogRecord::Rmdir {
        parent: ROOT_INO,
        name: "x".into(),
        time_ns: 0,
    };
    world.segment(&[made, gone, refused()]).await;
    world
        .meta()
        .queue_replay(RID, &op, &Default::default())
        .unwrap();
    let out = world.run().await.unwrap();
    assert_eq!(out.code, 10, "{}", out.listing);
    assert!(
        out.listing.contains("refused in the log"),
        "{}",
        out.listing
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_request_that_only_a_note_names_is_listed() {
    let mut world = World::new().await;
    world.meta().mkdir(ROOT_INO, "d", 0o755, 0, 0).unwrap();
    world.ship().await;
    world
        .meta()
        .backup_append(EPOCH, &[row_of(1, vec![LogRecord::Completed { rid: RID }])])
        .unwrap();
    world.answered(5);
    let out = world.run().await.unwrap();
    assert_eq!(out.code, 13, "{}", out.listing);
    assert!(out.listing.contains("only a note"), "{}", out.listing);
}

/// The exit code and what is listed as only a note, of a node with no answer
/// noted and what `note` puts into its store.
async fn only_noted(note: impl FnOnce(&Meta)) -> (i32, usize, String) {
    let mut world = World::new().await;
    world.meta().mkdir(ROOT_INO, "d", 0o755, 0, 0).unwrap();
    world.ship().await;
    note(world.meta());
    let out = world.run().await.unwrap();
    let noted = world.json("list.json")["only_a_note"]
        .as_array()
        .unwrap()
        .len();
    (out.code, noted, out.listing)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_change_known_by_its_request_alone_is_listed() {
    let (code, noted, listing) =
        only_noted(|meta| meta.keep_request_along_for_tests(RID, false).unwrap()).await;
    assert_eq!((code, noted), (13, 1), "{listing}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_kept_aside_request_without_a_change_is_listed() {
    let (code, noted, listing) =
        only_noted(|meta| meta.keep_request_for_tests(EPOCH, RID).unwrap()).await;
    assert_eq!((code, noted), (13, 1), "{listing}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_request_that_was_kept_aside_is_not_listed_twice() {
    let (_, noted, listing) =
        only_noted(|meta| meta.keep_request_along_for_tests(RID, true).unwrap()).await;
    assert_eq!(noted, 0, "{listing}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_request_that_the_log_has_an_outcome_of_is_not_listed() {
    let mut world = World::new().await;
    world.segment(&[LogRecord::Completed { rid: RID }]).await;
    world
        .meta()
        .keep_request_along_for_tests(RID, false)
        .unwrap();
    let out = world.run().await.unwrap();
    let noted = &world.json("list.json")["only_a_note"];
    assert_eq!(noted.as_array().unwrap().len(), 0, "{}", out.listing);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_request_whose_change_another_table_has_is_not_only_noted() {
    let mut world = World::new().await;
    queued(
        &world,
        1,
        MutateOp::Records {
            records: vec![created("a", 901)],
        },
    );
    let rid = Rid { seq: 1, ..RID };
    world
        .meta()
        .keep_request_along_for_tests(rid, false)
        .unwrap();
    let out = world.run().await.unwrap();
    let noted = &world.json("list.json")["only_a_note"];
    assert_eq!(noted.as_array().unwrap().len(), 0, "{}", out.listing);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_answer_noted_as_logged_that_no_segment_has_is_not_passed_over() {
    let mut world = World::new().await;
    world.meta().mkdir(ROOT_INO, "d", 0o755, 0, 0).unwrap();
    world.ship().await;
    world.answered(0);
    let out = world.run().await.unwrap();
    assert_eq!(out.code, 13, "{}", out.listing);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_request_that_the_log_refused_was_not_found() {
    let mut world = World::new().await;
    world.segment(&[refused()]).await;
    world.answered(5);
    let out = world.run().await.unwrap();
    assert_eq!(out.code, 13, "{}", out.listing);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_damaged_inode_row_costs_that_inode_and_no_more() {
    let mut world = World::new().await;
    world.meta().mkdir(ROOT_INO, "d", 0o755, 0, 0).unwrap();
    world.ship().await;
    let (ino, _) = world.file("f", &content(3000, 12), false).await;
    world.meta().mkdir(ROOT_INO, "other", 0o755, 0, 0).unwrap();
    let key = constellation_mtree::keys::inode(ino);
    world
        .meta()
        .insert_raw_for_tests("ns", &key, b"\xff\xff")
        .unwrap();
    let out = world.run().await.unwrap();
    assert_eq!(out.code, 14, "{}", out.listing);
    assert!(out.listing.contains("/other"), "{}", out.listing);
    assert!(world.kept().iter().any(|(b, _)| *b == content(3000, 12)));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_spilled_value_that_is_gone_costs_that_inode_and_no_more() {
    let mut world = World::new().await;
    world.meta().mkdir(ROOT_INO, "d", 0o755, 0, 0).unwrap();
    world.ship().await;
    // Enough chunks that the chunk list is stored apart from the inode.
    let data = content(40 * CHUNK as usize, 13);
    world.file("big", &data, false).await;
    world.meta().mkdir(ROOT_INO, "other", 0o755, 0, 0).unwrap();
    world.meta().clear_table_for_tests("blobs").unwrap();
    let out = world.run().await.unwrap();
    assert_eq!(out.code, 14, "{}", out.listing);
    assert!(out.listing.contains("/other"), "{}", out.listing);
    assert!(world.kept().iter().any(|(b, _)| *b == data));
}

/// What a row changes is in `KEEP`, not only its path.
#[tokio::test(flavor = "multi_thread")]
async fn the_values_of_a_rows_change_are_in_the_list() {
    let mut world = World::new().await;
    world.meta().mkdir(ROOT_INO, "d", 0o755, 0, 0).unwrap();
    world.ship().await;
    let records = vec![
        LogRecord::SetXattr {
            ino: ROOT_INO,
            name: "user.v".into(),
            value: vec![201, 202, 203],
            time_ns: 1,
        },
        LogRecord::Symlink {
            parent: ROOT_INO,
            name: "s".into(),
            ino: 78,
            target: "far-away-target".into(),
            uid: 0,
            gid: 0,
            time_ns: 1,
        },
    ];
    world
        .meta()
        .backup_append(EPOCH, &[row_of(1, records)])
        .unwrap();
    let out = world.run().await.unwrap();
    assert_eq!(out.code, 10, "{}", out.listing);
    let list = world.json("list.json");
    let records = &list["rows"][0]["records"];
    assert_eq!(
        records[0]["set_xattr"]["value"],
        serde_json::json!([201, 202, 203])
    );
    assert_eq!(records[1]["symlink"]["target"], "far-away-target");
}

/// A file that was only sized is all holes, and whole.
#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_was_only_sized_is_whole() {
    let mut world = World::new().await;
    world.meta().mkdir(ROOT_INO, "d", 0o755, 0, 0).unwrap();
    world.ship().await;
    let ino = world.meta().create(ROOT_INO, "t", 0o644, 0, 0).unwrap().ino;
    world
        .meta()
        .setattr(ino, None, None, None, Some(100_000), None, None)
        .unwrap();
    let out = world.run().await.unwrap();
    assert_eq!(out.code, 10, "{}", out.listing);
    assert!(world.kept().iter().any(|(b, _)| *b == vec![0; 100_000]));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cache_file_that_cant_be_read_is_taken_from_the_bucket() {
    let mut world = World::new().await;
    world.meta().mkdir(ROOT_INO, "d", 0o755, 0, 0).unwrap();
    world.ship().await;
    let data = content(3000, 14);
    let (_, chunks) = world.file("f", &data, true).await;
    let path = world.cache_path(chunks[0]);
    std::fs::remove_file(&path).unwrap();
    std::fs::create_dir(&path).unwrap();
    std::fs::write(path.join("in-the-way"), b"x").unwrap();
    let out = world.run().await.unwrap();
    assert_eq!(out.code, 10, "{}", out.listing);
    assert_eq!(world.kept()[0].0, data);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_chunk_to_send_that_no_version_names_is_counted() {
    let mut world = World::new().await;
    world.meta().mkdir(ROOT_INO, "d", 0o755, 0, 0).unwrap();
    world.ship().await;
    let mut key = vec![7; 32];
    key.extend_from_slice(&5u64.to_be_bytes());
    world
        .meta()
        .insert_raw_for_tests("pending_upload", &key, b"")
        .unwrap();
    let out = world.run().await.unwrap();
    assert_eq!(out.code, 0, "{}", out.listing);
    assert_eq!(world.json("node.json")["chunks_to_send_in_no_version"], 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_name_with_a_control_character_has_the_logs_version_too() {
    let mut world = World::new().await;
    let (ino, _) = world.file("bad\nname", &content(3000, 15), true).await;
    world.ship().await;
    world.write(ino, &content(2000, 16), false).await;
    let out = world.run().await.unwrap();
    assert!(
        world.kept().iter().any(|(b, places)| {
            *b == content(3000, 15) && places.contains("the log at its end")
        }),
        "{}",
        out.listing
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_encrypted_file_system_gives_the_right_bytes() {
    let mut world = World::of(true).await;
    world.meta().mkdir(ROOT_INO, "d", 0o755, 0, 0).unwrap();
    world.ship().await;
    let (up, only_here) = (content(9000, 21), content(5000, 22));
    world.file("up", &up, true).await;
    world.file("here", &only_here, false).await;
    let out = world.run().await.unwrap();
    assert_eq!(out.code, 10, "{}", out.listing);
    let kept = world.kept();
    for data in [&up, &only_here] {
        assert!(kept.iter().any(|(b, _)| b == data), "{}", out.listing);
    }
    assert_eq!(world.json("node.json")["chunks_only_in_cache"], 2);
}

/// Written and `fsync`ed while S3 was away, then the node killed (its folder
/// is taken as it lies, with the engine still up): the bytes are in `KEEP`.
#[test]
fn what_was_fsynced_with_s3_away_is_in_keep() {
    use crate::view::fsync_drain_tests as drain;
    let node = drain::node_with(
        false,
        crate::writeback::WriteMode::Back,
        Some(Some(Duration::from_secs(3))),
    );
    let view = drain::view(&node);
    let caller = constellation_vfs::Caller::new(0, 0, None);
    let (backend, away) = (node.dir().join("backend"), node.dir().join("away"));
    std::fs::rename(&backend, &away).unwrap();
    std::fs::write(&backend, b"S3 is away").unwrap();
    let data = drain::noise(23, 3 * 1024 * 1024);
    let ino = drain::write_and_close(&view, &caller, "f", &data);
    let answered = drain::try_open_fsync_close(&view, &caller, ino);
    assert!(!drain::pending_of(&node, ino).is_empty(), "{answered:?}");

    let copy = node.dir().join("killed");
    let state = node.dir().join("state");
    for (path, _) in files_under(&state).unwrap() {
        let to = copy.join(&path);
        std::fs::create_dir_all(to.parent().unwrap()).unwrap();
        std::fs::copy(state.join(&path), to).unwrap();
    }
    std::fs::remove_file(&backend).unwrap();
    std::fs::rename(&away, &backend).unwrap();

    let url = format!("file://{}", backend.display());
    let keep = node.dir().join("keep");
    let out = node.rt.block_on(async {
        let bucket = crate::backend::open_backend(&url).await.unwrap();
        let fs = ChunkStore::new(bucket.clone()).load_fs().await.unwrap();
        let options = Options {
            state_dir: copy,
            to: keep.clone(),
            dry_run: false,
            bucket_folder: None,
            stop: watch::channel(false).1,
            progress: Box::new(|_| {}),
            step: Box::new(|_| Ok(())),
        };
        run(bucket, None, &fs, options).await.unwrap()
    });
    let kept = files_under(&keep.join("files")).unwrap();
    assert!(
        kept.iter()
            .any(|(path, _)| std::fs::read(keep.join("files").join(path)).unwrap() == data),
        "fsync answered {answered:?}:\n{}",
        out.listing
    );
}

/// The list of a large unsent file's chunks is a chunk to send too.
#[tokio::test(flavor = "multi_thread")]
async fn a_chunk_list_still_to_be_sent_is_no_chunk_without_a_version() {
    let mut world = World::new().await;
    world.meta().mkdir(ROOT_INO, "d", 0o755, 0, 0).unwrap();
    world.ship().await;
    let data = content(8 * CHUNK as usize, 31);
    let chunks = world.chunk_store();
    let hashes: Vec<ChunkHash> = data
        .chunks(CHUNK as usize)
        .map(|block| {
            let hash = chunks.hash(block);
            world.cache(hash, block);
            hash
        })
        .collect();
    let (manifest, list) =
        Manifest::from_chunks(CHUNK, data.len() as u64, hashes, 2, |b| chunks.hash(b));
    let list = list.expect("a list stored apart");
    let hash = chunks.hash(&list);
    world.cache(hash, &list);
    let ino = world
        .meta()
        .create(ROOT_INO, "big", 0o640, 0, 0)
        .unwrap()
        .ino;
    world
        .meta()
        .set_manifest(ino, &manifest.encode(), data.len() as u64)
        .unwrap();
    let mut key = hash.0.to_vec();
    key.extend_from_slice(&ino.to_be_bytes());
    world
        .meta()
        .insert_raw_for_tests("pending_upload", &key, b"")
        .unwrap();
    let out = world.run().await.unwrap();
    assert_eq!(out.code, 10, "{}", out.listing);
    assert!(world.kept().iter().any(|(b, _)| *b == data));
    assert_eq!(world.json("node.json")["chunks_to_send_in_no_version"], 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_may_show_old_contents_says_so() {
    let mut world = World::new().await;
    world.meta().mkdir(ROOT_INO, "d", 0o755, 0, 0).unwrap();
    world.ship().await;
    let note = postcard::to_allocvec(&(3u64, 41u64, 5i64, 2u64, 6u64)).unwrap();
    world
        .meta()
        .insert_raw_for_tests("local", b"given_again_note", &note)
        .unwrap();
    let out = world.run().await.unwrap();
    assert_eq!(out.code, 0, "{}", out.listing);
    assert!(out.listing.contains("OLD CONTENTS"), "{}", out.listing);
    assert_eq!(world.json("node.json")["may_show_old_contents"]["from"], 41);
}

/// The age of the node's version of a file, as `list.json` says it.
fn age_in_view(world: &World) -> String {
    let list = world.json("list.json");
    let versions = list["versions"].as_array().unwrap();
    let of_view = versions.iter().find(|v| {
        let places = v["found_in"].to_string();
        v["kind"] == "file" && places.contains("this node's view")
    });
    of_view.unwrap()["age"].as_str().unwrap().to_string()
}

/// A node whose view is behind: what it shows is marked as older than what the
/// log has, unless a change of its own writes the same bytes.
#[tokio::test(flavor = "multi_thread")]
async fn a_version_that_the_log_replaced_is_marked_older() {
    for written_again in [false, true] {
        let mut world = World::new().await;
        let (ino, _) = world.file("one", b"first", true).await;
        world.ship().await;
        world.meta = None;
        let store = world.state().join("meta.db");
        let behind = world.dir.path().join("behind");
        for (path, _) in files_under(&store).unwrap() {
            let to = behind.join(&path);
            std::fs::create_dir_all(to.parent().unwrap()).unwrap();
            std::fs::copy(store.join(path), to).unwrap();
        }
        world.meta = Some(Meta::open(&store).unwrap());
        world.write(ino, b"second save", true).await;
        world.ship().await;
        world.meta = None;
        std::fs::remove_dir_all(&store).unwrap();
        std::fs::rename(&behind, &store).unwrap();
        world.meta = Some(Meta::open(&store).unwrap());
        // It says it applied both, and shows the first.
        world.meta().set_applied_seq(2).unwrap();
        if written_again {
            // (Writing what is there is no change.)
            world.write(ino, b"in between", true).await;
            world.write(ino, b"first", true).await;
        }
        let out = world.run().await.unwrap();
        assert_eq!(out.code, 10, "{}", out.listing);
        let age = age_in_view(&world);
        assert_eq!(age.starts_with(OLDER), !written_again, "{age}");
        assert_eq!(age.contains("can't be told"), written_again, "{age}");
        let summary = out.summary.to_string();
        let said = summary.contains("are OLDER than");
        assert_eq!(said, !written_again, "{summary}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_version_that_the_log_never_had_is_not_called_older() {
    let mut world = World::new().await;
    let (ino, _) = world.file("one", b"first", true).await;
    world.ship().await;
    world.write(ino, b"not shipped", true).await;
    let out = world.run().await.unwrap();
    let age = age_in_view(&world);
    assert!(
        age.contains("never had these bytes"),
        "{age}: {}",
        out.listing
    );
}

/// What the log got after the position that the node had applied is not the
/// node's alone. What the log has removed since stays listed.
#[tokio::test(flavor = "multi_thread")]
async fn what_the_log_has_from_later_is_not_only_here() {
    for removed in [false, true] {
        let mut world = World::new().await;
        world.meta().mkdir(ROOT_INO, "d", 0o755, 0, 0).unwrap();
        world.ship().await;
        world.meta().mkdir(ROOT_INO, "later", 0o755, 0, 0).unwrap();
        world.ship().await;
        if removed {
            let gone = LogRecord::Rmdir {
                parent: ROOT_INO,
                name: "later".into(),
                time_ns: 9,
            };
            world.segment(&[gone]).await;
        }
        world.meta().set_applied_seq(1).unwrap();
        let out = world.run().await.unwrap();
        let listed = out.listing.contains("OnlyOnThisNode: node /later");
        let later = out.listing.contains("NOT only on this node");
        let said = out.listing.contains("removed it since");
        assert_eq!(
            (listed, later, said),
            (removed, !removed, removed),
            "{}",
            out.listing
        );
        assert_eq!(out.code, if removed { 10 } else { 0 }, "{}", out.listing);
    }
}

/// The log's end having the same name is not having the same result.
#[tokio::test(flavor = "multi_thread")]
async fn a_name_that_the_log_has_with_another_result_stays_listed() {
    let mut world = World::new().await;
    let f = world.meta().create(ROOT_INO, "f", 0o644, 0, 0).unwrap().ino;
    world.write(f, b"in the log", true).await;
    world.ship().await;
    // This node only: a folder, and new contents of the file.
    world.meta().mkdir(ROOT_INO, "same", 0o755, 0, 0).unwrap();
    world.write(f, b"only on this node", false).await;
    // Another node's folder of the same name.
    let other = LogRecord::Mkdir {
        parent: ROOT_INO,
        name: "same".into(),
        ino: 900,
        mode: 0o700,
        uid: 1,
        gid: 1,
        time_ns: 1,
    };
    world.segment(&[other]).await;
    world.meta().set_applied_seq(1).unwrap();
    let out = world.run().await.unwrap();
    assert_eq!(out.code, 10, "{}", out.listing);
    // (The root's link count is the log's, and may be "later".)
    for name in ["/same", "/f"] {
        let later = format!("  {name}: the log has it");
        assert!(!out.listing.contains(&later), "{name}: {}", out.listing);
    }
    for name in ["node /same", "node /f"] {
        assert!(out.listing.contains(name), "{name}: {}", out.listing);
    }
    let files = world.keep().join("files");
    let saved = files_under(&files).unwrap();
    assert!(
        saved.iter().any(|(path, _)| {
            std::fs::read(files.join(path)).is_ok_and(|read| read == b"only on this node")
        }),
        "{}",
        out.listing
    );
}

/// What a queued change made is written out though no view has it: under its
/// last name, with its attributes and contents; a removed one is named once.
#[tokio::test(flavor = "multi_thread")]
async fn what_only_rows_made_is_written_out_under_its_last_name() {
    let mut world = World::new().await;
    world.meta().mkdir(ROOT_INO, "base", 0o755, 0, 0).unwrap();
    world.ship().await;
    let (at, chunk) = (900u64, content(100, 3));
    let hash = world.chunk_store().hash(&chunk);
    world.cache(hash, &chunk);
    let (manifest, _) =
        Manifest::from_chunks(CHUNK, 100, vec![hash], 64, |b| world.chunk_store().hash(b));
    let made = |name: &str, ino: Ino| LogRecord::Create {
        parent: ROOT_INO,
        name: name.into(),
        ino,
        mode: 0o640,
        uid: 5,
        gid: 6,
        time_ns: 10,
    };
    let records = vec![
        LogRecord::Mkdir {
            parent: ROOT_INO,
            name: "dir".into(),
            ino: at,
            mode: 0o700,
            uid: 5,
            gid: 6,
            time_ns: 10,
        },
        made("empty", at + 1),
        made("old", at + 2),
        LogRecord::WriteManifest {
            ino: at + 2,
            base_manifest: None,
            manifest: manifest.encode(),
            size: 100,
            mtime_ns: 11,
            time_ns: 11,
        },
        LogRecord::Rename {
            parent: ROOT_INO,
            name: "old".into(),
            new_parent: at,
            new_name: "new".into(),
            time_ns: 12,
        },
        made("gone", at + 3),
        LogRecord::Unlink {
            parent: ROOT_INO,
            name: "gone".into(),
            time_ns: 13,
        },
    ];
    world
        .meta()
        .backup_append(EPOCH, &[row_of(1, records)])
        .unwrap();
    let out = world.run().await.unwrap();
    assert_eq!(out.code, 10, "{}", out.listing);
    let list = world.json("list.json");
    let of = |path: &str| {
        list["versions"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|v| v["paths"][0] == path && v["age"].is_null())
            .cloned()
            .collect::<Vec<_>>()
    };
    for (path, kind, size) in [("/dir", "folder", 0), ("/empty", "file", 0)] {
        assert_eq!(of(path).len(), 1, "{path}: {}", out.listing);
        assert_eq!(of(path)[0]["kind"], kind, "{}", out.listing);
        assert_eq!(of(path)[0]["size"], size);
    }
    let moved = of("/dir/new");
    assert_eq!(moved.len(), 1, "{}", out.listing);
    let file = world.keep().join(moved[0]["file"].as_str().unwrap());
    assert_eq!(std::fs::read(file).unwrap(), chunk);
    assert!(
        of("/old").is_empty() && of("/gone").is_empty(),
        "{}",
        out.listing
    );
    for line in [
        "created as /old, now /dir/new",
        "/gone: created, and removed again by this node",
        "Only on this node, by kind: file 2, folder 1.",
        "mkdir 1",
    ] {
        assert!(out.listing.contains(line), "{line}: {}", out.listing);
    }
}

/// The versions of `list` at `path`: inode and age.
fn at_path(list: &serde_json::Value, path: &str) -> Vec<(u64, Option<String>)> {
    list["versions"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|v| v["paths"][0] == path)
        .map(|v| {
            let age = v["age"].as_str().map(str::to_string);
            (v["inode"].as_u64().unwrap(), age)
        })
        .collect()
}

fn queued(world: &World, seq: u64, op: MutateOp) {
    let rid = Rid { seq, ..RID };
    world
        .meta()
        .queue_replay(rid, &op, &Default::default())
        .unwrap();
}

/// Saving a file twice through a temporary name, both queued: the second is
/// the current one, though the two renames are the same bytes.
#[tokio::test(flavor = "multi_thread")]
async fn a_name_used_again_by_queued_changes_is_the_last_ones() {
    let mut world = World::new().await;
    let create = |ino| MutateOp::Create {
        parent: ROOT_INO,
        name: "t".into(),
        ino,
        mode: 0o644,
        uid: 0,
        gid: 0,
    };
    let rename = || MutateOp::Rename {
        parent: ROOT_INO,
        name: "t".into(),
        new_parent: ROOT_INO,
        new_name: "doc".into(),
        noreplace: false,
    };
    for (seq, op) in [create(901), rename(), create(902), rename()]
        .into_iter()
        .enumerate()
    {
        queued(&world, seq as u64 + 1, op);
    }
    let out = world.run().await.unwrap();
    let list = world.json("list.json");
    assert_eq!(at_path(&list, "/doc"), [(902, None)], "{}", out.listing);
    assert!(at_path(&list, "/t").is_empty(), "{}", out.listing);
}

/// A removal in one table and a creation in another: which was later is not
/// told by the tables' order, so the file is not called removed.
#[tokio::test(flavor = "multi_thread")]
async fn a_removal_from_another_table_does_not_remove() {
    let mut world = World::new().await;
    queued(
        &world,
        1,
        MutateOp::Create {
            parent: ROOT_INO,
            name: "f".into(),
            ino: 906,
            mode: 0o644,
            uid: 0,
            gid: 0,
        },
    );
    let gone = LogRecord::Unlink {
        parent: ROOT_INO,
        name: "f".into(),
        time_ns: 1,
    };
    world
        .meta()
        .backup_append(EPOCH, &[row_of(1, vec![gone])])
        .unwrap();
    let out = world.run().await.unwrap();
    let list = world.json("list.json");
    let listed = at_path(&list, "/f");
    assert_eq!(listed.len(), 1, "{}", out.listing);
    assert_eq!(listed[0].0, 906);
    let age = listed[0].1.clone().unwrap_or_default();
    assert!(age.starts_with("which is later"), "{age}: {}", out.listing);
}

/// What the file system's rules refuse is not done: it is listed as such.
#[tokio::test(flavor = "multi_thread")]
async fn a_queued_change_that_the_rules_refuse_is_not_applied() {
    let mut world = World::new().await;
    world.meta().mkdir(ROOT_INO, "x", 0o755, 0, 0).unwrap();
    world.ship().await;
    queued(
        &world,
        1,
        MutateOp::Mkdir {
            parent: ROOT_INO,
            name: "x".into(),
            ino: 903,
            mode: 0o755,
            uid: 0,
            gid: 0,
        },
    );
    let out = world.run().await.unwrap();
    assert_eq!(out.code, 10, "{}", out.listing);
    assert!(
        out.listing.contains("Not applied to what the log has"),
        "{}",
        out.listing
    );
    let list = world.json("list.json");
    let refused = at_path(&list, "/x");
    let age = refused
        .iter()
        .find(|v| v.0 == 903)
        .and_then(|v| v.1.clone());
    assert!(
        age.is_some_and(|a| a.starts_with("not applied")),
        "{}",
        out.listing
    );
}

/// An exchange swaps the names, not the files.
#[tokio::test(flavor = "multi_thread")]
async fn an_exchange_among_queued_changes_swaps_the_names() {
    let mut world = World::new().await;
    for (seq, (name, ino)) in [("a", 904), ("b", 905)].into_iter().enumerate() {
        queued(
            &world,
            seq as u64 + 1,
            MutateOp::Create {
                parent: ROOT_INO,
                name: name.into(),
                ino,
                mode: 0o644,
                uid: 0,
                gid: 0,
            },
        );
    }
    let swap = LogRecord::Exchange {
        parent: ROOT_INO,
        name: "a".into(),
        new_parent: ROOT_INO,
        new_name: "b".into(),
        time_ns: 0,
        ino: 0,
        new_ino: 0,
    };
    queued(
        &world,
        3,
        MutateOp::Records {
            records: vec![swap],
        },
    );
    let out = world.run().await.unwrap();
    let list = world.json("list.json");
    assert_eq!(at_path(&list, "/a"), [(905, None)], "{}", out.listing);
    assert_eq!(at_path(&list, "/b"), [(904, None)], "{}", out.listing);
}

/// A file that the log knows, with contents that only this node has: the
/// summary counts it.
#[tokio::test(flavor = "multi_thread")]
async fn the_summary_counts_contents_that_the_log_never_had() {
    let mut world = World::new().await;
    let f = world.meta().create(ROOT_INO, "f", 0o644, 0, 0).unwrap().ino;
    world.write(f, b"in the log", true).await;
    world.ship().await;
    world.write(f, b"only on this node", false).await;
    let out = world.run().await.unwrap();
    assert!(
        out.summary.contains("Only on this node, by kind: file 1."),
        "{}",
        out.summary
    );
}

fn created(name: &str, ino: Ino) -> LogRecord {
    LogRecord::Create {
        parent: ROOT_INO,
        name: name.into(),
        ino,
        mode: 0o644,
        uid: 0,
        gid: 0,
        time_ns: 1,
    }
}

fn renamed(name: &str, new_name: &str) -> LogRecord {
    LogRecord::Rename {
        parent: ROOT_INO,
        name: name.into(),
        new_parent: ROOT_INO,
        new_name: new_name.into(),
        time_ns: 1,
    }
}

fn mode_set(ino: Ino) -> LogRecord {
    LogRecord::Setattr {
        ino,
        mode: Some(0o600),
        uid: None,
        gid: None,
        size: None,
        atime_ns: None,
        mtime_ns: None,
        time_ns: 1,
    }
}

fn backup(world: &World, records: Vec<Vec<LogRecord>>) {
    let rows: Vec<BackupTx> = records
        .into_iter()
        .zip(1..)
        .map(|(records, first)| row_of(first, records))
        .collect();
    world.meta().backup_append(EPOCH, &rows).unwrap();
}

/// A table waits at a row that needs another table's change: what follows it
/// in its own table does not run before it.
#[tokio::test(flavor = "multi_thread")]
async fn a_table_keeps_its_order_while_it_waits() {
    let mut world = World::new().await;
    let records = |records| MutateOp::Records { records };
    queued(&world, 1, records(vec![renamed("t", "doc")]));
    queued(&world, 2, records(vec![created("t", 902)]));
    queued(&world, 3, records(vec![renamed("t", "doc")]));
    backup(&world, vec![vec![created("t", 901)]]);
    let out = world.run().await.unwrap();
    let list = world.json("list.json");
    assert_eq!(at_path(&list, "/doc"), [(902, None)], "{}", out.listing);
}

/// The kept-aside table does not keep the order of its rows: the requests'
/// numbers do.
#[tokio::test(flavor = "multi_thread")]
async fn kept_aside_rows_run_in_the_order_of_their_requests() {
    let mut world = World::new().await;
    for i in 0..8 {
        let done = |seq| LogRecord::Completed {
            rid: Rid { seq, ..RID },
        };
        let renames = renamed(&format!("f{i}"), &format!("g{i}"));
        for records in [
            vec![created(&format!("f{i}"), 910 + i), done(2 * i + 1)],
            vec![renames, done(2 * i + 2)],
        ] {
            // (One number for all: the hash of each row orders them.)
            world
                .meta()
                .keep_aside_for_tests(EPOCH, row_of(1, records))
                .unwrap();
        }
    }
    let out = world.run().await.unwrap();
    let list = world.json("list.json");
    for i in 0..8 {
        let found = at_path(&list, &format!("/g{i}"));
        assert_eq!(found, [(910 + i, None)], "{}", out.listing);
    }
    assert!(
        !out.listing.contains("Not applied to what"),
        "{}",
        out.listing
    );
}

/// Removing an attribute that is there is done, wherever the node keeps it.
#[tokio::test(flavor = "multi_thread")]
async fn an_attribute_is_removed_wherever_it_is_kept() {
    let set = |ino, value: usize| LogRecord::SetXattr {
        ino,
        name: "user.a".into(),
        value: vec![7; value],
        time_ns: 1,
    };
    let removed = |ino, name: &str| LogRecord::RemoveXattr {
        ino,
        name: name.into(),
        time_ns: 1,
    };
    let records = vec![
        created("small", 901),
        set(901, 8),
        removed(901, "user.a"),
        created("large", 902),
        set(902, 20_000),
        removed(902, "user.a"),
        removed(901, "user.none"),
    ];
    let mut world = World::new().await;
    queued(&world, 1, MutateOp::Records { records });
    let out = world.run().await.unwrap();
    assert!(out.summary.contains("not applied 1."), "{}", out.summary);
    assert!(
        out.listing.contains("there is no such attribute"),
        "{}",
        out.listing
    );
}

/// A row of the kept-aside table with `rid`'s request, or none.
fn kept(world: &World, rid: Option<(u64, u32, u64)>, record: LogRecord) {
    let mut records = vec![record];
    records.extend(rid.map(|(node, incarnation, seq)| LogRecord::Completed {
        rid: Rid {
            node,
            incarnation,
            seq,
        },
    }));
    // (One number for all: the hash of each row orders them.)
    world
        .meta()
        .keep_aside_for_tests(EPOCH, row_of(1, records))
        .unwrap();
}

fn mode_of(ino: Ino, mode: u32) -> LogRecord {
    let mut record = mode_set(ino);
    if let LogRecord::Setattr { mode: of, .. } = &mut record {
        *of = Some(mode);
    }
    record
}

/// The mode and age of each version at `path`.
fn modes(list: &serde_json::Value, path: &str) -> Vec<(u64, bool)> {
    let versions = list["versions"].as_array().unwrap().iter();
    let at = versions.filter(|v| v["paths"].as_array().unwrap().iter().any(|p| p == path));
    let mut modes: Vec<(u64, bool)> = at
        .map(|v| {
            let untold = v["age"]
                .as_str()
                .is_some_and(|a| a.contains("can't be told"));
            (v["mode"].as_u64().unwrap(), untold)
        })
        .collect();
    modes.sort_unstable();
    modes
}

/// Runs a file made and changed by one run of node 9 and then changed by
/// `other`, for eight files, and answers the versions of each.
async fn changed_twice(other: impl Fn(u64) -> Option<(u64, u32, u64)>) -> Vec<Vec<(u64, bool)>> {
    let mut world = World::new().await;
    for i in 0..8 {
        let ino = 910 + i;
        kept(
            &world,
            Some((9, 1, 100 + i)),
            created(&format!("f{i}"), ino),
        );
        kept(&world, Some((9, 1, 200 + i)), mode_of(ino, 0o600));
        kept(&world, other(i), mode_of(ino, 0o640));
    }
    world.run().await.unwrap();
    let list = world.json("list.json");
    (0..8).map(|i| modes(&list, &format!("/f{i}"))).collect()
}

/// A later mount of a node numbers its requests anew: the mount comes first.
#[tokio::test(flavor = "multi_thread")]
async fn a_later_mounts_change_is_the_last_one() {
    let found = changed_twice(|i| Some((9, 2, i))).await;
    assert_eq!(found, vec![vec![(0o640, false)]; 8]);
}

#[tokio::test(flavor = "multi_thread")]
async fn which_of_two_nodes_changed_a_file_later_is_not_known() {
    let found = changed_twice(|i| Some((2, 1, i))).await;
    assert_eq!(found, vec![vec![(0o600, true), (0o640, true)]; 8]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_row_that_names_no_request_has_no_known_place() {
    let found = changed_twice(|_| None).await;
    assert_eq!(found, vec![vec![(0o600, true), (0o640, true)]; 8]);
}

/// A change that a drop took out and that only this node's copy still has.
#[tokio::test(flavor = "multi_thread")]
async fn the_copy_of_a_dropped_change_is_written_out() {
    let mut world = World::new().await;
    let done = LogRecord::Completed {
        rid: Rid { seq: 1, ..RID },
    };
    world
        .meta()
        .keep_along_for_tests(row_of(1, vec![created("dropped", 901), done]))
        .unwrap();
    let out = world.run().await.unwrap();
    let list = world.json("list.json");
    assert_eq!(at_path(&list, "/dropped"), [(901, None)], "{}", out.listing);
    assert!(
        out.listing.contains("taken out by a drop"),
        "{}",
        out.listing
    );
    assert_eq!(out.code, 10, "{}", out.listing);
}

/// A row that waits has done nothing: run again it does not take a new file of
/// the name it moved.
#[tokio::test(flavor = "multi_thread")]
async fn a_row_that_waits_has_done_nothing() {
    let mut world = World::new().await;
    let records = |records| MutateOp::Records { records };
    queued(&world, 1, records(vec![created("t", 901)]));
    queued(&world, 2, records(vec![renamed("t", "doc"), mode_set(950)]));
    backup(&world, vec![vec![created("x", 950)]]);
    let out = world.run().await.unwrap();
    let list = world.json("list.json");
    let inodes = |path| at_path(&list, path).iter().map(|v| v.0).collect::<Vec<_>>();
    assert_eq!(inodes("/doc"), [901], "{}", out.listing);
    assert!(
        !out.listing.contains("Not applied to what"),
        "{}",
        out.listing
    );
}

/// Every change is counted and named, of whatever kind, and the removal of a
/// snapshot that is not there is not one that was done.
#[tokio::test(flavor = "multi_thread")]
async fn a_change_with_nothing_to_act_on_is_listed_as_not_applied() {
    let mut world = World::new().await;
    let records = vec![
        created("a", 901),
        LogRecord::SnapDelete {
            id: "gone".into(),
            path: "/d".into(),
            name: "s".into(),
        },
        mode_set(901),
        mode_set(901),
    ];
    queued(&world, 1, MutateOp::Records { records });
    let out = world.run().await.unwrap();
    let line = "Changes read: 4: in the log 0, done on a copy 3, copies held in another table \
                too 0, not applied 1.";
    assert!(out.summary.contains(line), "{}", out.summary);
    assert!(
        out.listing.contains("delete snapshot /d (s) [")
            && out.listing.contains("no such snapshot"),
        "{}",
        out.listing
    );
}

/// Only the creation is certainly first: what the maker's table wrote and what
/// another wrote are both kept, and neither is called the later one.
#[tokio::test(flavor = "multi_thread")]
async fn writes_of_two_tables_are_both_kept() {
    let mut world = World::new().await;
    let write = |seed: u8| {
        let data = content(100, seed);
        let hash = world.chunk_store().hash(&data);
        world.cache(hash, &data);
        let (manifest, _) =
            Manifest::from_chunks(CHUNK, 100, vec![hash], 64, |b| world.chunk_store().hash(b));
        LogRecord::WriteManifest {
            ino: 901,
            base_manifest: None,
            manifest: manifest.encode(),
            size: 100,
            mtime_ns: 1,
            time_ns: 1,
        }
    };
    let made = vec![created("f", 901), write(1)];
    queued(&world, 1, MutateOp::Records { records: made });
    backup(&world, vec![vec![write(2)]]);
    let out = world.run().await.unwrap();
    let list = world.json("list.json");
    let listed = at_path(&list, "/f");
    assert_eq!(listed.len(), 2, "{}", out.listing);
    for (_, age) in listed {
        let age = age.unwrap_or_default();
        assert!(age.starts_with("which is later"), "{age}: {}", out.listing);
    }
    assert!(
        out.summary.contains("Only on this node, by kind: file 2."),
        "{}",
        out.summary
    );
}

/// A change of the mode alone, of a file whose contents the log has, counts.
#[tokio::test(flavor = "multi_thread")]
async fn a_mode_that_only_this_node_has_is_counted() {
    let mut world = World::new().await;
    let f = world.meta().create(ROOT_INO, "f", 0o644, 0, 0).unwrap().ino;
    world.write(f, b"in the log", true).await;
    world.ship().await;
    queued(
        &world,
        1,
        MutateOp::Records {
            records: vec![mode_set(f)],
        },
    );
    world.meta().apply_records(&[mode_set(f)]).unwrap();
    let out = world.run().await.unwrap();
    assert!(
        out.summary.contains("Only on this node, by kind: file 1."),
        "{}",
        out.summary
    );
    assert!(out.listing.contains("differ"), "{}", out.listing);
}

/// Every change that was read is counted once, in one class.
#[tokio::test(flavor = "multi_thread")]
async fn every_change_read_is_counted_once() {
    let mut world = World::new().await;
    world.meta().mkdir(ROOT_INO, "x", 0o755, 0, 0).unwrap();
    world.ship().await;
    let made = vec![created("a", 901)];
    queued(
        &world,
        1,
        MutateOp::Records {
            records: made.clone(),
        },
    );
    let mut copy = made;
    copy.push(LogRecord::Completed {
        rid: Rid { seq: 1, ..RID },
    });
    backup(&world, vec![copy]);
    queued(
        &world,
        2,
        MutateOp::Mkdir {
            parent: ROOT_INO,
            name: "x".into(),
            ino: 903,
            mode: 0o755,
            uid: 0,
            gid: 0,
        },
    );
    let out = world.run().await.unwrap();
    let line = "Changes read: 3: in the log 0, done on a copy 1, copies held in another table too 1, not applied 1.";
    assert!(out.summary.contains(line), "{}", out.summary);
    assert!(
        !out.listing.contains("NOT ACCOUNTED FOR"),
        "{}",
        out.listing
    );
    assert_eq!(out.code, 10, "{}", out.listing);
}
