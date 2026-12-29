use super::*;
use crate::mtree_publish::{test_meta, TreePublisher};
use constellation_authority::segment::encode;
use constellation_meta::{CloneSpec, SetXattrMode, SnapshotRow};
use constellation_store_s3::faulty::{Calls, Fault, FaultyStore, OpKind};
use constellation_store_s3::{CommitPayload, E2eKeys};
use futures::TryStreamExt;
use object_store::PutPayload;
use tempfile::TempDir;

const EPOCH: u64 = 7;

/// A node with its publisher.
struct Node {
    meta: Arc<Meta>,
    publisher: TreePublisher,
    _nodes: TempDir,
}

impl Node {
    fn new(world_log: &LogStore, id: u64) -> Node {
        let meta = Arc::new(test_meta());
        meta.set_node_prefix(id).unwrap();
        let nodes = TempDir::new().unwrap();
        let reader = ChainReader::for_log(world_log, nodes.path()).unwrap();
        let mut publisher = TreePublisher::new(
            meta.clone(),
            reader.cache,
            reader.blobs,
            reader.chain,
            reader.config,
            id,
        );
        publisher.restore().unwrap();
        Node {
            meta,
            publisher,
            _nodes: nodes,
        }
    }

    async fn publish(&mut self) -> u64 {
        let commit = self.publisher.publish(EPOCH).await.unwrap();
        commit.expect("a commit").seq
    }
}

/// A bucket, and node 1, which writes its log.
struct World {
    store: Arc<FaultyStore>,
    keys: Option<SharedE2eKeys>,
    log: LogStore,
    node: Node,
    /// The last row of node 1's journal that is in the log.
    row: u64,
    seq: u64,
}

impl World {
    fn new() -> World {
        World::with_keys(None)
    }

    fn with_keys(keys: Option<SharedE2eKeys>) -> World {
        let store = FaultyStore::new();
        let log = match keys.clone() {
            Some(keys) => LogStore::new_e2e(store.clone(), keys),
            None => LogStore::new(store.clone()),
        }
        .with_partition(PARTITION);
        World {
            store,
            keys,
            node: Node::new(&log, 1),
            log,
            row: 0,
            seq: 0,
        }
    }

    fn meta(&self) -> Arc<Meta> {
        self.node.meta.clone()
    }

    /// What node 1 did since the last time is the next segment.
    async fn ship(&mut self) -> u64 {
        let rows = self.node.meta.peek_journal_after(self.row).unwrap();
        let (seqs, records): (Vec<u64>, Vec<LogRecord>) = rows.into_iter().unzip();
        self.row = *seqs.last().expect("something to ship");
        let origins = vec![(0, 0); seqs.len()];
        let body = encode(1, EPOCH, self.row, &seqs, &origins, &records).unwrap();
        self.seq += 1;
        self.log.put_segment(self.seq, &body).await.unwrap();
        self.node.meta.ack_journal(self.row).unwrap();
        self.node.meta.set_applied_seq(self.seq).unwrap();
        self.seq
    }

    /// Another node's segment, which node 1 applies like every node.
    async fn foreign(&mut self, epoch: u64, records: &[LogRecord]) -> u64 {
        let body = encode(2, epoch, 0, &[], &[], records).unwrap();
        self.seq += 1;
        self.log.put_segment(self.seq, &body).await.unwrap();
        let segment = decode(&body).unwrap();
        replay_segment(&self.node.meta, self.seq, &segment, &mut EPOCH.clone()).unwrap();
        self.seq
    }

    async fn commit(&mut self) -> u64 {
        self.ship().await;
        self.node.publish().await
    }

    /// Node 2 with the whole log, but with `instead` in the place of segment
    /// `at`: its view is wrong, and it does not know. (Put there by hand: in a
    /// cluster it is a row under a number that the log has for another change.)
    async fn divergent(&self, at: u64, instead: &[LogRecord]) -> Node {
        let node = Node::new(&self.log, 2);
        let mut epoch = 0;
        for seq in 1..=self.seq {
            let body = self.log.get_segment(seq).await.unwrap();
            let mut segment = decode(&body).unwrap();
            if seq == at {
                segment.records = instead.to_vec();
                (segment.rows, segment.origins) = (Vec::new(), Vec::new());
            }
            replay_segment(&node.meta, seq, &segment, &mut epoch).unwrap();
        }
        node
    }

    /// A commit that follows the newest one, with `edits` made to its tree by
    /// hand.
    async fn tampered(&self, edits: Vec<constellation_mtree::Edit>) -> u64 {
        self.tampered_with_count(edits, 0).await
    }

    /// [`Self::tampered`], and the commit counts `more` entries than there are.
    async fn tampered_with_count(
        &self,
        mut edits: Vec<constellation_mtree::Edit>,
        more: u64,
    ) -> u64 {
        edits.sort();
        let nodes = TempDir::new().unwrap();
        let reader = ChainReader::for_log(&self.log, nodes.path()).unwrap();
        reader.cache.refresh_catalog().await.unwrap();
        let newest = *reader.chain.list_from(1).await.unwrap().last().unwrap();
        let commit = reader.chain.get(newest).await.unwrap().unwrap();
        let (tree, parent) = (reader.tree().unwrap(), commit.root(SHARD0).unwrap());
        let mut agg = commit.agg;
        for (key, value) in &edits {
            let there = tree.get(&parent, key).unwrap();
            assert_ne!(&there, value, "the edit changes nothing");
            agg.keys = agg.keys + u64::from(value.is_some()) - u64::from(there.is_some());
        }
        agg.keys += more;
        let root = tree.apply(&parent, &edits).unwrap();
        let packs = reader.cache.seal_packs().await.unwrap();
        let payload = CommitPayload::single_root(root, packs)
            .with_author(2, EPOCH)
            .with_agg(agg)
            .with_applied(commit.applied);
        let seq = newest + 1;
        reader.chain.create(&payload.at(seq, 1)).await.unwrap();
        seq
    }

    /// The value of `key` in the newest commit's tree.
    async fn in_commit(&self, key: &[u8]) -> Vec<u8> {
        let nodes = TempDir::new().unwrap();
        let reader = ChainReader::for_log(&self.log, nodes.path()).unwrap();
        reader.cache.refresh_catalog().await.unwrap();
        let newest = *reader.chain.list_from(1).await.unwrap().last().unwrap();
        let commit = reader.chain.get(newest).await.unwrap().unwrap();
        let tree = reader.tree().unwrap();
        let root = commit.root(SHARD0).unwrap();
        tree.get(&root, key).unwrap().expect("in the tree")
    }

    async fn objects(&self) -> Vec<(String, Option<String>)> {
        let listed = self.store.inner().list(None);
        let listed: Vec<_> = listed.try_collect().await.unwrap();
        let mut objects: Vec<_> = (listed.into_iter())
            .map(|object| (object.location.to_string(), object.e_tag))
            .collect();
        objects.sort();
        objects
    }

    async fn overwrite(&self, seq: u64, body: Vec<u8>) {
        let key = layout::log_segment(PARTITION, seq);
        let inner = self.store.inner();
        inner.put(&key, PutPayload::from(body)).await.unwrap();
    }

    async fn delete(&self, seq: u64) {
        let key = layout::log_segment(PARTITION, seq);
        self.store.inner().delete(&key).await.unwrap();
    }

    /// The check. Whatever it finds, it leaves the bucket and its folder as
    /// they were.
    async fn try_check(&self, commit: Option<u64>, keep: usize) -> Result<Report> {
        let before = self.objects().await;
        let report = self.check_growing(commit, keep).await;
        assert_eq!(self.objects().await, before, "the check changed the bucket");
        report
    }

    async fn check_growing(&self, commit: Option<u64>, keep: usize) -> Result<Report> {
        let (_run, stop) = watch::channel(false);
        self.check_until(stop, commit, keep).await
    }

    async fn check_until(
        &self,
        stop: watch::Receiver<bool>,
        commit: Option<u64>,
        keep: usize,
    ) -> Result<Report> {
        let within = TempDir::new().unwrap();
        std::fs::write(within.path().join("mine"), b"kept").unwrap();
        let options = Options {
            commit,
            work_dir: Some(within.path().to_path_buf()),
            max_differences: keep,
            stop,
            progress: Box::new(|_| {}),
        };
        let report = run(self.store.clone(), self.keys.clone(), options).await;
        let left: Vec<_> = (std::fs::read_dir(within.path()).unwrap())
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(left, ["mine"], "the check's folder stays");
        report
    }

    async fn check(&self, commit: Option<u64>) -> Report {
        self.try_check(commit, 100).await.unwrap()
    }
}

fn mkdir(parent: Ino, name: &str, ino: Ino) -> LogRecord {
    LogRecord::Mkdir {
        parent,
        name: name.into(),
        ino,
        mode: 0o755,
        uid: 0,
        gid: 0,
        time_ns: 5,
    }
}

fn create(parent: Ino, name: &str, ino: Ino) -> LogRecord {
    LogRecord::Create {
        parent,
        name: name.into(),
        ino,
        mode: 0o644,
        uid: 0,
        gid: 0,
        time_ns: 5,
    }
}

fn write(ino: Ino, byte: u8) -> LogRecord {
    LogRecord::WriteManifest {
        ino,
        base_manifest: None,
        manifest: vec![byte; 8],
        size: 8,
        time_ns: 6,
        mtime_ns: 6,
    }
}

async fn snapshot_row(world: &World, name: &str, seq: u64, root: Option<NodeHash>) -> SnapshotRow {
    let nodes = TempDir::new().unwrap();
    let reader = ChainReader::for_log(&world.log, nodes.path()).unwrap();
    let commit = reader.chain.get(seq).await.unwrap().unwrap();
    let root = root.unwrap_or_else(|| commit.root(SHARD0).unwrap());
    let ino = ROOT_INO;
    SnapshotRow {
        id: keys::snapshot_id("/", name),
        path: "/".into(),
        name: name.into(),
        root_hash: SnapshotRoot { seq, root, ino }.encode(),
        created_unix_ms: 1,
        origin: 0,
        policy_ino: 0,
        held: false,
        creator: 1,
        held_by: None,
        refer_bytes: None,
    }
}

/// Everything a file system can hold, in several commits.
async fn full_history(world: &mut World) -> Vec<u64> {
    let meta = world.meta();
    let mut commits = Vec::new();
    let dir = meta.mkdir(ROOT_INO, "d", 0o755, 1, 1).unwrap().ino;
    for i in 0..300 {
        let ino = meta.create(dir, &format!("f{i}"), 0o644, 1, 1).unwrap().ino;
        meta.set_manifest(ino, &[7; 8], 8).unwrap();
    }
    commits.push(world.commit().await);

    let ino = |name: &str| meta.child_ino(dir, name).unwrap().unwrap();
    meta.rename(dir, "f1", ROOT_INO, "moved").unwrap();
    meta.unlink(dir, "f2").unwrap();
    meta.link(ino("f3"), ROOT_INO, "hard").unwrap();
    meta.symlink(dir, "sym", "../moved", 1, 1).unwrap();
    for i in 0..40 {
        let name = format!("user.k{i}");
        meta.set_xattr(ino("f4"), &name, b"vvvv", SetXattrMode::Set)
            .unwrap();
    }
    meta.set_xattr(ino("f5"), "user.big", &[1; 3000], SetXattrMode::Set)
        .unwrap();
    meta.set_manifest(ino("f6"), &[9; 4096], 1 << 20).unwrap();
    commits.push(world.commit().await);

    let row = snapshot_row(world, "s", commits[1], None).await;
    assert!(meta.record_new_snapshot(&row).unwrap());
    let spec = |parent_index, name: &str, kind| CloneSpec {
        parent_index,
        name: name.into(),
        kind,
        mode: 0o755,
        uid: 1,
        gid: 1,
        size: 0,
        mtime_ns: 3,
        target: None,
        manifest: None,
        xattrs: vec![("user.x".into(), b"y".to_vec())],
    };
    use constellation_fs_core::InodeKind;
    let specs = [
        spec(None, "", InodeKind::Dir),
        spec(Some(0), "sub", InodeKind::Dir),
    ];
    meta.eager_clone("/", "s", &row.root_hash, "/copy", &specs)
        .unwrap();
    meta.set_quota(Some(1 << 40)).unwrap();
    meta.mkdir(ROOT_INO, "gone", 0o755, 1, 1).unwrap();
    meta.rmdir(ROOT_INO, "gone").unwrap();
    commits.push(world.commit().await);
    commits
}

async fn every_commit_equals_the_log(mut world: World) {
    let commits = full_history(&mut world).await;
    for commit in commits.iter().copied().map(Some).chain([None]) {
        let report = world.check(commit).await;
        assert_eq!(report.verdict, Verdict::Equal, "{commit:?}: {report:#?}");
        assert_eq!(report.exit_code(), 0);
        assert_eq!(report.commit, commit.or(commits.last().copied()));
        assert_eq!(report.segments, report.applied);
        assert_eq!(report.log_end, world.seq);
        assert_eq!(report.hit_nothing.total, 0, "{report:#?}");
        assert_eq!(report.contradicts_itself.total, 0, "{report:#?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_right_commit_equals_the_log() {
    every_commit_equals_the_log(World::new()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_right_commit_equals_the_log_of_an_encrypted_file_system() {
    let keys: SharedE2eKeys = Arc::new(E2eKeys::generate());
    every_commit_equals_the_log(World::with_keys(Some(keys))).await;
}

/// A node with a wrong view publishes. Its own comparison finds nothing: that
/// is what the check is for.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_commit_of_a_wrong_view_is_found() {
    let mut world = World::new();
    let meta = world.meta();
    let dir = meta.mkdir(ROOT_INO, "r", 0o755, 0, 0).unwrap().ino;
    let file = meta.create(dir, "both", 0o644, 0, 0).unwrap().ino;
    let right = world.commit().await;
    meta.create(dir, "in-the-log", 0o644, 0, 0).unwrap();
    let at = world.ship().await;
    let wrong = [create(dir, "in-the-view", 9_000), write(file, 3)];
    let mut other = world.divergent(at, &wrong).await;
    let newest = other.publish().await;
    assert!(newest > right);

    let mut issues = Vec::new();
    let own = crate::fsck::check_metadata_tree(&world.log, &other.meta, None, &mut issues);
    own.await.unwrap();
    assert!(issues.is_empty(), "{issues:?}");

    let report = world.check(None).await;
    assert_eq!(report.exit_code(), 10, "{report:#?}");
    assert_eq!(report.author, Some(2));
    let lines: Vec<_> = (report.differences.iter())
        .map(|d| {
            let (commit, log) = (d.path_in_commit.as_deref(), d.path_in_log.as_deref());
            (d.kinds.clone(), commit, log)
        })
        .collect();
    let same = Some("/r/both");
    let kinds = vec![Kind::Size, Kind::Content];
    let mut expected = vec![
        (kinds, same, same),
        (vec![Kind::OnlyInLog], None, Some("/r/in-the-log")),
        (vec![Kind::OnlyInCommit], Some("/r/in-the-view"), None),
    ];
    expected.sort();
    let mut lines = lines;
    lines.sort();
    assert_eq!(lines, expected);
    assert_eq!(report.different, 3);
    assert_eq!(world.check(Some(right)).await.verdict, Verdict::Equal);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_log_with_a_gap_is_not_checkable() {
    for (missing, why) in [
        (1, "the log begins at segment 2"),
        (2, "segment 2 is missing"),
        (4, "segment 4 is missing"),
    ] {
        let mut world = World::new();
        for i in 0..4 {
            let name = format!("d{i}");
            world.meta().mkdir(ROOT_INO, &name, 0o755, 0, 0).unwrap();
            world.ship().await;
        }
        world.node.publish().await;
        world.meta().mkdir(ROOT_INO, "later", 0o755, 0, 0).unwrap();
        world.ship().await;
        world.delete(missing).await;
        let report = world.check(None).await;
        assert_eq!(report.exit_code(), 12, "{report:#?}");
        assert_eq!(report.reason.as_deref(), Some(why));
        assert_eq!((report.segments, report.applied), (0, 4));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_log_after_the_commit_is_not_needed() {
    let mut world = World::new();
    world.meta().mkdir(ROOT_INO, "a", 0o755, 0, 0).unwrap();
    world.commit().await;
    for name in ["b", "c"] {
        world.meta().mkdir(ROOT_INO, name, 0o755, 0, 0).unwrap();
        world.ship().await;
    }
    let report = world.check(None).await;
    assert_eq!((report.verdict, report.log_end), (Verdict::Equal, 3));
    world.delete(2).await;
    assert_eq!(world.check(None).await.verdict, Verdict::Equal);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_segment_that_cannot_be_read_is_not_a_difference() {
    let mut world = World::new();
    for name in ["a", "b", "c"] {
        world.meta().mkdir(ROOT_INO, name, 0o755, 0, 0).unwrap();
        world.ship().await;
    }
    world.node.publish().await;
    let good = world.log.get_segment(2).await.unwrap();

    let mut old = good.clone();
    old[0] = 1;
    let old = world.log.seal_segment(2, &old).unwrap();
    for body in [old, b"no segment".to_vec()] {
        world.overwrite(2, body).await;
        let report = world.check(None).await;
        assert_eq!(report.exit_code(), 12, "{report:#?}");
        let why = report.reason.unwrap();
        assert!(why.starts_with("segment 2 can't be read: "), "{why}");
    }

    // A store that does not answer says nothing of the log.
    let body = world.log.seal_segment(2, &good).unwrap();
    world.overwrite(2, body).await;
    let segment = layout::log_segment(PARTITION, 2);
    for (calls, finished) in [(Calls::First(1), true), (Calls::Every, false)] {
        let fault = Fault::Timeout;
        world
            .store
            .script(OpKind::Get, segment.as_ref(), calls, fault);
        let checked = world.try_check(None, 100).await;
        world.store.clear();
        match checked {
            Ok(report) => assert_eq!((report.verdict, finished), (Verdict::Equal, true)),
            Err(error) => {
                let error = format!("{error:#}");
                assert!(!finished && error.contains("segment 2"), "{error}");
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tree_that_cannot_be_read_is_not_checkable() {
    let mut world = World::new();
    world.meta().mkdir(ROOT_INO, "a", 0o755, 0, 0).unwrap();
    let commit = world.commit().await;
    world
        .store
        .script(OpKind::Get, "packs/", Calls::Every, Fault::Timeout);
    world.try_check(None, 100).await.unwrap_err();
    world.store.clear();

    for (object, _) in world.objects().await {
        if object.starts_with("packs/") {
            let key = object_store::path::Path::from(object);
            world.store.inner().delete(&key).await.unwrap();
        }
    }
    let report = world.check(None).await;
    assert_eq!(report.exit_code(), 12, "{report:#?}");
    let body = PutPayload::from_static(b"{}");
    let key = layout::commit(commit);
    world.store.inner().put(&key, body).await.unwrap();
    let report = world.check(None).await;
    assert_eq!(report.exit_code(), 12, "{report:#?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_commit_is_nothing_to_check_and_a_missing_one_an_error() {
    let mut world = World::new();
    assert_eq!(world.check(None).await.verdict, Verdict::NothingToCheck);
    world.meta().mkdir(ROOT_INO, "a", 0o755, 0, 0).unwrap();
    let newest = world.commit().await;
    let error = world.try_check(Some(99), 100).await.unwrap_err();
    let expected = format!("there is no commit 99; the newest one is {newest}");
    assert_eq!(error.to_string(), expected);
}

/// The top folder's times are those of the store's creation until a record
/// touches it, and the log has no record of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_times_of_an_untouched_top_folder_are_no_difference() {
    let mut world = World::new();
    world.meta().set_quota(Some(1 << 40)).unwrap();
    world.commit().await;
    let report = world.check(None).await;
    assert_eq!(report.verdict, Verdict::Equal, "{report:#?}");
    let said = |line: &String| line.starts_with("the times of the top folder");
    assert!(report.not_compared.iter().any(said), "{report:#?}");

    // Its other attributes are compared.
    let mut world = World::new();
    world.meta().set_quota(Some(1 << 40)).unwrap();
    let at = world.ship().await;
    let chmod = LogRecord::Setattr {
        ino: ROOT_INO,
        mode: Some(0o700),
        uid: None,
        gid: None,
        size: None,
        atime_ns: None,
        mtime_ns: None,
        time_ns: 5,
    };
    let quota = LogRecord::SetQuota {
        max_logical_bytes: Some(1 << 40),
    };
    let mut other = world.divergent(at, &[quota, chmod]).await;
    other.publish().await;
    let report = world.check(None).await;
    assert_eq!(report.exit_code(), 10, "{report:#?}");
    assert_eq!(report.totals, BTreeMap::from([(Kind::OwnerMode, 1)]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_segment_of_a_lost_lease_is_skipped_as_by_every_node() {
    let mut world = World::new();
    world.meta().mkdir(ROOT_INO, "a", 0o755, 0, 0).unwrap();
    world.ship().await;
    world
        .foreign(EPOCH - 1, &[mkdir(ROOT_INO, "late", 9_000)])
        .await;
    world.meta().mkdir(ROOT_INO, "b", 0o755, 0, 0).unwrap();
    world.commit().await;
    let report = world.check(None).await;
    assert_eq!(report.verdict, Verdict::Equal, "{report:#?}");
    assert_eq!((report.segments, report.fenced), (3, 1));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn records_of_files_the_log_never_had_are_listed() {
    let mut world = World::new();
    let meta = world.meta();
    let gone = meta.create(ROOT_INO, "gone", 0o644, 0, 0).unwrap().ino;
    meta.unlink(ROOT_INO, "gone").unwrap();
    let folder = meta.mkdir(ROOT_INO, "folder", 0o755, 0, 0).unwrap().ino;
    meta.rmdir(ROOT_INO, "folder").unwrap();
    world.ship().await;
    // Late, but on files that were there.
    let late = LogRecord::SetXattr {
        ino: folder,
        name: "user.a".into(),
        value: b"b".to_vec(),
        time_ns: 9,
    };
    world.foreign(EPOCH, &[write(gone, 1), late]).await;
    let rid = constellation_meta::Rid {
        node: 2,
        incarnation: 3,
        seq: 4,
    };
    let records = [
        write(9_000, 1),
        LogRecord::Completed { rid },
        create(9_001, "x\n", 9_002),
    ];
    let at = world.foreign(EPOCH, &records).await;
    world.meta().mkdir(ROOT_INO, "b", 0o755, 0, 0).unwrap();
    world.commit().await;
    let report = world.check(None).await;
    assert_eq!(report.verdict, Verdict::Equal, "{report:#?}");
    let hits: Vec<_> = (report.hit_nothing.first.iter())
        .map(|hit| (hit.segment, hit.node, hit.record, hit.inode))
        .collect();
    assert_eq!(hits, [(at, 2, "write", 9_000), (at, 2, "create", 9_002)]);
    assert_eq!(report.hit_nothing.total, 2);
    let first = &report.hit_nothing.first;
    assert_eq!(first[0].request.as_deref(), Some("2:3:4"));
    assert_eq!(first[1].name.as_deref(), Some("x\\n"));
    let summary = report.summary();
    assert!(summary.starts_with("2 recorded changes refer to"));
    let last = summary.lines().last().unwrap();
    assert!(last.contains("shows exactly what the log says"), "{last}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_snapshot_is_checked_by_its_commit() {
    let mut world = World::new();
    let meta = world.meta();
    meta.mkdir(ROOT_INO, "a", 0o755, 0, 0).unwrap();
    let right = world.commit().await;
    let row = snapshot_row(&world, "good", right, None).await;
    meta.record_new_snapshot(&row).unwrap();
    let second = world.commit().await;
    meta.mkdir(ROOT_INO, "b", 0o755, 0, 0).unwrap();
    let at = world.ship().await;
    let mut other = world.divergent(at, &[mkdir(ROOT_INO, "c", 9_000)]).await;
    other.publish().await;
    assert_eq!(world.check(None).await.exit_code(), 10);
    for commit in [right, second] {
        let report = world.check(Some(commit)).await;
        assert_eq!(report.verdict, Verdict::Equal, "{report:#?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_snapshot_with_another_tree_than_its_commit_is_found() {
    let mut world = World::new();
    let meta = world.meta();
    meta.mkdir(ROOT_INO, "a", 0o755, 0, 0).unwrap();
    let right = world.commit().await;
    let row = snapshot_row(&world, "bad", right, Some(NodeHash([5; 32]))).await;
    meta.record_new_snapshot(&row).unwrap();
    world.commit().await;
    let report = world.check(None).await;
    assert_eq!(report.exit_code(), 10, "{report:#?}");
    assert_eq!(report.totals, BTreeMap::from([(Kind::Snapshot, 1)]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn all_differences_are_counted_and_the_first_ones_listed() {
    let mut world = World::new();
    let dir = (world.meta().mkdir(ROOT_INO, "d", 0o755, 0, 0).unwrap()).ino;
    world.ship().await;
    let file = |i: u64| create(dir, &format!("f{i:04}"), 9_000 + i);
    let all: Vec<_> = (0..1_000).map(file).collect();
    let at = world.foreign(EPOCH, &all).await;
    let mut other = world.divergent(at, &[]).await;
    other.publish().await;
    let report = world.try_check(None, 5).await.unwrap();
    assert_eq!(report.exit_code(), 10);
    assert_eq!(report.different, 1_000);
    assert_eq!(report.totals, BTreeMap::from([(Kind::OnlyInLog, 1_000)]));
    let paths: Vec<_> = (report.differences.iter())
        .map(|line| line.path_in_log.clone().unwrap())
        .collect();
    let expected: Vec<_> = (0..5).map(|i| format!("/d/f{i:04}")).collect();
    assert_eq!(paths, expected);
}

/// A folder that is missing on one side: its name, and the links of the folder
/// above it, which its name does not explain.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_missing_folder_also_shows_in_the_links_of_the_one_above() {
    let mut world = World::new();
    let above = (world.meta().mkdir(ROOT_INO, "r", 0o755, 0, 0).unwrap()).ino;
    world.ship().await;
    let at = world.foreign(EPOCH, &[mkdir(above, "new", 9_000)]).await;
    let mut other = world.divergent(at, &[]).await;
    other.publish().await;
    let report = world.check(None).await;
    assert_eq!(report.exit_code(), 10, "{report:#?}");
    let lines: Vec<_> = (report.differences.iter())
        .map(|line| (line.kinds.clone(), line.path_in_log.as_deref()))
        .collect();
    let expected = [
        (vec![Kind::LinkCount], Some("/r")),
        (vec![Kind::OnlyInLog], Some("/r/new")),
    ];
    assert_eq!(lines, expected);
}

/// One line for what one change did, whatever number of entries it is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_second_name_that_is_missing_is_one_difference() {
    let mut world = World::new();
    let meta = world.meta();
    let file = meta.create(ROOT_INO, "one", 0o644, 0, 0).unwrap().ino;
    world.ship().await;
    let (parent, name) = (ROOT_INO, "two".to_string());
    let link = LogRecord::Link {
        ino: file,
        parent,
        name,
        time_ns: 5,
    };
    let at = world.foreign(EPOCH, &[link]).await;
    let mut other = world.divergent(at, &[]).await;
    other.publish().await;
    let report = world.check(None).await;
    assert_eq!(report.different, 1, "{report:#?}");
    let line = &report.differences[0];
    assert_eq!(line.path_in_log.as_deref(), Some("/two"));
    assert_eq!(line.inode_in_log, Some(file));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_times_that_differ_are_a_result_of_their_own() {
    let mut world = World::new();
    let file = (world.meta().create(ROOT_INO, "f", 0o644, 0, 0).unwrap()).ino;
    world.ship().await;
    let touch = |mtime| LogRecord::Setattr {
        ino: file,
        mode: None,
        uid: None,
        gid: None,
        size: None,
        atime_ns: None,
        mtime_ns: Some(mtime),
        time_ns: i64::MAX / 2,
    };
    let at = world.foreign(EPOCH, &[touch(5)]).await;
    let mut other = world.divergent(at, &[touch(6)]).await;
    other.publish().await;
    let report = world.check(None).await;
    assert_eq!(report.exit_code(), 11, "{report:#?}");
    assert_eq!((report.different, report.times_differ), (0, 1));
    assert_eq!(report.times[0].path_in_log.as_deref(), Some("/f"));
}

/// A publish that writes only the keys that a node has marked can leave a
/// commit of parts that don't fit: every one of them has to be seen.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_file_that_is_missing_under_an_old_name_entry_is_found() {
    let mut world = World::new();
    let meta = world.meta();
    let file = meta.create(ROOT_INO, "b", 0o644, 0, 0).unwrap().ino;
    world.commit().await;
    let name = keys::dentry(ROOT_INO, b"b");
    let old = world.in_commit(&name).await;
    meta.set_manifest(file, &[7; 8], 8).unwrap();
    world.commit().await;
    let edits = vec![(name, Some(old)), (keys::inode(file), None)];
    world.tampered(edits).await;
    let report = world.check(None).await;
    assert_eq!(report.exit_code(), 10, "{report:#?}");
    assert_eq!(report.totals, BTreeMap::from([(Kind::OnlyInLog, 1)]));
    assert_eq!(report.differences[0].path_in_log.as_deref(), Some("/b"));
}

type Change = fn(&mut Attrs);

/// The first real case: names of a wrong view, and the folder's number of links
/// as the log has it. Nothing of the folder's own entry differs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_folder_whose_links_do_not_fit_its_subfolders_is_found() {
    let mut world = World::new();
    let above = (world.meta().mkdir(ROOT_INO, "r", 0o755, 0, 0).unwrap()).ino;
    let there = (world.meta().mkdir(above, "there", 0o755, 0, 0).unwrap()).ino;
    world.commit().await;
    let inode = world.in_commit(&keys::inode(there)).await;
    let attrs = InodeRecord::decode(&inode).unwrap().attrs;
    let edits = vec![
        (keys::inode(9_000), Some(inode)),
        (
            keys::dentry(above, b"extra"),
            Some(DentryRecord::new(9_000, attrs).encode()),
        ),
        (keys::rdentry(9_000, above, b"extra"), Some(Vec::new())),
    ];
    world.tampered(edits).await;
    let report = world.check(None).await;
    assert_eq!(report.exit_code(), 10, "{report:#?}");
    assert_eq!(report.totals, BTreeMap::from([(Kind::OnlyInCommit, 1)]));
    assert_eq!(report.contradicts_itself.total, 1);
    let wrong = &report.contradicts_itself.first[0];
    assert_eq!((wrong.path.as_str(), wrong.inode), ("/r", above));
    assert!(wrong.what.contains("3 links, and 4 for"), "{wrong:?}");
    assert!(report
        .summary()
        .contains("also contradicts itself: 1 times"));
}

/// Folders that move, replace one another and change places keep the numbers of
/// links right, in every commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn folders_that_move_are_no_contradiction() {
    let mut world = World::new();
    let meta = world.meta();
    let dir = |parent, name: &str| meta.mkdir(parent, name, 0o755, 0, 0).unwrap().ino;
    let (a, b) = (dir(ROOT_INO, "a"), dir(ROOT_INO, "b"));
    let (sub, full) = (dir(a, "sub"), dir(a, "full"));
    dir(full, "inner");
    dir(full, "gone");
    dir(b, "empty");
    meta.create(b, "file", 0o644, 0, 0).unwrap();
    let mut commits = vec![world.commit().await];

    // Into another folder, and over an empty one there.
    meta.rename(a, "sub", b, "sub").unwrap();
    commits.push(world.commit().await);
    meta.rename(a, "full", b, "empty").unwrap();
    commits.push(world.commit().await);
    // Two folders of different folders change places; then a folder and a file.
    meta.exchange(b, "empty", ROOT_INO, "a").unwrap();
    commits.push(world.commit().await);
    meta.exchange(ROOT_INO, "a", b, "file").unwrap();
    commits.push(world.commit().await);
    meta.rmdir(full, "gone").unwrap();
    dir(sub, "last");
    commits.push(world.commit().await);

    for commit in commits {
        let report = world.check(Some(commit)).await;
        assert_eq!(report.exit_code(), 0, "{report:#?}");
        assert_eq!(report.contradicts_itself.total, 0, "{report:#?}");
    }
}

/// The log itself can say what doesn't fit: a second name of a folder.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_commit_that_is_as_wrong_as_the_log_is_no_clean_one() {
    let mut world = World::new();
    let ino = (world.meta().mkdir(ROOT_INO, "r", 0o755, 0, 0).unwrap()).ino;
    world.ship().await;
    let link = LogRecord::Link {
        ino,
        parent: ROOT_INO,
        name: "again".into(),
        time_ns: 5,
    };
    world.foreign(EPOCH, &[link]).await;
    world.node.publish().await;
    let report = world.check(None).await;
    assert_eq!(report.exit_code(), 13, "{report:#?}");
    assert_eq!((report.different, report.times_differ), (0, 0));
    assert!(report.contradicts_itself.total > 0);
}

/// A name of a file that has no entry, and a file with a wrong number of links.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn names_and_files_that_do_not_fit_are_found() {
    let mut world = World::new();
    let meta = world.meta();
    let a = meta.create(ROOT_INO, "a", 0o644, 0, 0).unwrap().ino;
    let b = meta.create(ROOT_INO, "b", 0o644, 0, 0).unwrap().ino;
    meta.link(b, ROOT_INO, "b2").unwrap();
    world.commit().await;
    let inode = world.in_commit(&keys::inode(b)).await;
    let edits = vec![
        (keys::inode(a), None),
        (keys::inode(b), edited(&inode, |attrs| attrs.nlink += 1)),
    ];
    world.tampered(edits).await;
    let report = world.check(None).await;
    let found: Vec<_> = (report.contradicts_itself.first.iter())
        .map(|wrong| (wrong.path.as_str(), wrong.inode))
        .collect();
    assert_eq!(found.len(), 2, "{report:#?}");
    assert_eq!(found[1], ("/a", a));
    assert_eq!(found[0].1, b);
}

/// A change of a file's entry, and of the copy in its name's entry.
fn edited(value: &[u8], change: impl Fn(&mut Attrs)) -> Option<Vec<u8>> {
    let mut record = InodeRecord::decode(value).unwrap();
    change(&mut record.attrs);
    Some(record.encode())
}

fn edited_copy(value: &[u8], change: impl Fn(&mut Attrs)) -> Option<Vec<u8>> {
    let mut record = DentryRecord::decode(value).unwrap();
    change(record.attrs.as_mut().unwrap());
    Some(record.encode())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_missing_way_back_to_the_name_is_found() {
    let (links, later): (Change, Change) = (|attrs| attrs.nlink += 1, |attrs| attrs.mtime_ns += 1);
    for (change, kinds) in [
        (links, vec![Kind::LinkCount, Kind::ReverseName]),
        (later, vec![Kind::ReverseName]),
    ] {
        let mut world = World::new();
        let file = (world.meta().create(ROOT_INO, "b", 0o644, 0, 0).unwrap()).ino;
        world.commit().await;
        let (inode, name) = (keys::inode(file), keys::dentry(ROOT_INO, b"b"));
        let edits = vec![
            (keys::rdentry(file, ROOT_INO, b"b"), None),
            (
                inode.clone(),
                edited(&world.in_commit(&inode).await, change),
            ),
            (
                name.clone(),
                edited_copy(&world.in_commit(&name).await, change),
            ),
        ];
        world.tampered(edits).await;
        let report = world.check(None).await;
        assert_eq!(report.exit_code(), 10, "{report:#?}");
        let found: Vec<_> = report.totals.keys().copied().collect();
        assert_eq!(found, kinds, "{report:#?}");
    }
}

/// The attributes kept with a name are not the file's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wrong_copy_in_the_folder_is_found() {
    let (size, later): (Change, Change) = (|attrs| attrs.size += 1, |attrs| attrs.mtime_ns += 1);
    for (of_the_file, of_the_copy, code) in [
        (None, size, 10),
        (Some(later), size, 10),
        (None, later, 13),
        (Some(later), later, 11),
    ] {
        let mut world = World::new();
        let file = (world.meta().create(ROOT_INO, "b", 0o644, 0, 0).unwrap()).ino;
        world.commit().await;
        let (inode, name) = (keys::inode(file), keys::dentry(ROOT_INO, b"b"));
        let mut edits = Vec::new();
        if let Some(change) = of_the_file {
            let value = edited(&world.in_commit(&inode).await, change);
            edits.push((inode, value));
        }
        let value = edited_copy(&world.in_commit(&name).await, of_the_copy);
        edits.push((name, value));
        world.tampered(edits).await;
        let report = world.check(None).await;
        assert_eq!(report.exit_code(), code, "{report:#?}");
        assert_eq!(report.different, u64::from(code == 10));
        assert_eq!(
            report.times_differ,
            u64::from(code != 10 || of_the_file.is_some())
        );
    }
}

/// Separate xattrs that the file's entry doesn't speak of.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stray_xattr_is_found() {
    for with_times in [false, true] {
        let mut world = World::new();
        let file = (world.meta().create(ROOT_INO, "b", 0o644, 0, 0).unwrap()).ino;
        world.commit().await;
        let mut edits = vec![(keys::xattr(file, b"user.a"), Some(b"v".to_vec()))];
        if with_times {
            let inode = keys::inode(file);
            let value = edited(&world.in_commit(&inode).await, |attrs| attrs.mtime_ns += 1);
            edits.push((inode, value));
        }
        world.tampered(edits).await;
        let report = world.check(None).await;
        assert_eq!(report.exit_code(), 10, "{report:#?}");
        assert_eq!(report.totals, BTreeMap::from([(Kind::Xattrs, 1)]));
    }
}

/// A tree with fewer entries than its commit says is not the commit's tree.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tree_that_is_not_as_large_as_its_commit_says_is_not_checkable() {
    let mut world = World::new();
    let file = (world.meta().create(ROOT_INO, "b", 0o644, 0, 0).unwrap()).ino;
    world.commit().await;
    for (more, code) in [(0, 13), (1, 12)] {
        let inode = keys::inode(file);
        let value = edited(&world.in_commit(&inode).await, |attrs| attrs.mtime_ns += 1);
        world.tampered_with_count(vec![(inode, value)], more).await;
        let report = world.check(None).await;
        assert_eq!(report.exit_code(), code, "{report:#?}");
    }
}

/// The index of a pack is read, its nodes are not: is the pack gone, or was it
/// only not read?
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pack_that_is_not_read_is_not_one_that_is_gone() {
    let mut world = World::new();
    world.meta().mkdir(ROOT_INO, "a", 0o755, 0, 0).unwrap();
    world.commit().await;
    let listed = world.objects().await.into_iter().map(|(object, _)| object);
    let bodies: Vec<_> = listed
        .filter(|object| object.starts_with("packs/") && !object.ends_with(".idx"))
        .collect();
    assert!(!bodies.is_empty());
    // An index comes first: the first read of a path with the pack's name.
    for body in &bodies {
        world
            .store
            .script(OpKind::Get, body, Calls::From(2), Fault::Timeout);
    }
    let error = world.try_check(None, 100).await.unwrap_err();
    world.store.clear();
    let error = format!("{error:#}");
    assert!(error.contains("a part of the commit's tree"), "{error}");
    for body in &bodies {
        let key = object_store::path::Path::from(body.as_str());
        world.store.inner().delete(&key).await.unwrap();
    }
    let report = world.check(None).await;
    assert_eq!(report.exit_code(), 12, "{report:#?}");
}

/// Nodes go on: the result is that of the commit chosen at the start.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_growing_log_changes_nothing() {
    let mut world = World::new();
    world.meta().mkdir(ROOT_INO, "a", 0o755, 0, 0).unwrap();
    let chosen = world.commit().await;
    let before = world.objects().await;
    world.meta().mkdir(ROOT_INO, "b", 0o755, 0, 0).unwrap();
    world.commit().await;
    // Out of the bucket again, until the check has begun.
    let inner = world.store.inner();
    let mut later = Vec::new();
    for (object, _) in world.objects().await {
        if !before.iter().any(|(known, _)| *known == object) {
            let key = object_store::path::Path::from(object);
            let body = inner.get(&key).await.unwrap().bytes().await.unwrap();
            inner.delete(&key).await.unwrap();
            later.push((key, body));
        }
    }
    assert!(later.len() >= 3, "a segment, a pack and a commit");
    let first = layout::log_segment(PARTITION, 1);
    let faulty = world.store.clone();
    faulty.script(OpKind::Get, first.as_ref(), Calls::First(1), Fault::Timeout);
    let adding = tokio::spawn(async move {
        while faulty.calls(OpKind::Get, first.as_ref()) == 0 {
            tokio::task::yield_now().await;
        }
        for (key, body) in later {
            inner.put(&key, PutPayload::from(body)).await.unwrap();
        }
        assert_eq!(faulty.calls(OpKind::Get, first.as_ref()), 1, "too late");
    });
    let report = world.check_growing(None, 100).await.unwrap();
    adding.await.unwrap();
    assert_eq!(report.verdict, Verdict::Equal, "{report:#?}");
    assert_eq!((report.commit, report.log_end), (Some(chosen), 1));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_check_that_is_stopped_has_no_result() {
    let mut world = World::new();
    world.meta().mkdir(ROOT_INO, "a", 0o755, 0, 0).unwrap();
    world.commit().await;
    // The log does not answer, so it can only end by the stop.
    world
        .store
        .script(OpKind::Get, "log/", Calls::Every, Fault::Timeout);
    let (stop, stopped) = watch::channel(true);
    let error = world.check_until(stopped, None, 100).await.unwrap_err();
    assert_eq!(error.to_string(), "it was interrupted");
    drop(stop);
}
