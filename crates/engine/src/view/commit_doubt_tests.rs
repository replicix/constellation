//! A manifest commit that ends in doubt may have landed, and another node may
//! have written over it since. What became of it is found out before anything
//! of the session is committed again: bytes that landed are not laid over the
//! file a second time.

use super::chunk_image_tests::{pattern, read_all, shared, view, Shared};
use super::durable_ack_tests::holder_fs;
use super::*;
use constellation_authority::core::LeaseState;
use constellation_authority::{ClientReply, Config, Now};
use constellation_fs_core::types::ROOT_INO;
use constellation_meta::{MutateOp, MutateOutcome, Rid, RowCommit};
use constellation_vfs::{CancelToken, FallocateMode};
use replicix_objcas::lease::now_unix_ms;

pub(super) const CHUNK: usize = 16;
/// What node 1 writes: the second half of chunk 1 and the first of chunk 2.
const AT: usize = 24;
const OWN: &[u8] = b"written here, C1";
/// What node 2 writes over it.
const NEWER: &[u8] = b"node 2 was later";

/// [`Nodes::at_a_cut`].
type AtACut = fn(&Nodes) -> Option<ClientReply>;

/// Node 1 (`here`, the lease holder at first) and node 2 (`there`) with one
/// file of four chunks.
pub(super) struct Nodes {
    pub(super) s: Shared,
    pub(super) here: View,
    pub(super) there: View,
    pub(super) ino: Ino,
    core: tokio::sync::mpsc::UnboundedReceiver<SyncRequest>,
    /// The rids the core was given.
    /// The closer's signal ends its wait for the lock token, under these locks.
    interrupted: Option<Arc<crate::locks::ClusterLocks>>,
    asked: Mutex<HashSet<Rid>>,
    /// Called for each truncate that the sequencer is asked for: its answer, if it does not
    /// make it.
    pub(super) at_a_cut: Mutex<Option<AtACut>>,
    /// Node 1 loses its lease while it waits for its answer to be durable.
    deposed_at_the_answer: bool,
}

pub(super) fn old() -> Vec<u8> {
    pattern(4 * CHUNK, 5)
}

pub(super) fn with(mut file: Vec<u8>, at: usize, data: &[u8]) -> Vec<u8> {
    file.resize(file.len().max(at + data.len()), 0);
    file[at..at + data.len()].copy_from_slice(data);
    file
}

/// Whether `rid`'s op is done, as the sequencer remembers it.
fn done(s: &Shared, rid: Rid) -> bool {
    s.meta.completed_outcome(rid).unwrap().is_some()
}

/// The sequencer's answer: an op it knows is not run again.
pub(super) fn sequencer(s: &Shared, op: &MutateOp, rid: Rid) -> ClientReply {
    let accepted = MutateOutcome::Accepted {
        epoch: 1,
        records: Vec::new(),
    };
    if done(s, rid) {
        return ClientReply::Outcome(accepted);
    }
    ClientReply::Outcome(
        match constellation_meta::execute_mutate(&s.meta, op, Some(rid)) {
            Ok(_) => accepted,
            Err(MetaError::Conflict) => match op {
                MutateOp::SetManifest { ino, .. } => MutateOutcome::Conflict {
                    manifest: s.meta.manifest(*ino).unwrap(),
                },
                op => panic!("{op:?}"),
            },
            Err(error) => MutateOutcome::Errno(error.code()),
        },
    )
}

/// What `program` answers, with the other end of its view's `SyncHandle` served:
/// `upload` says whether the chunks are in S3, and `answer` is the sequencer's.
pub(super) fn serve<T: Send>(
    core: &mut tokio::sync::mpsc::UnboundedReceiver<SyncRequest>,
    mut answer: impl FnMut(&MutateOp, Rid) -> ClientReply,
    program: impl FnOnce() -> T + Send,
    mut upload: impl FnMut() -> Result<(), crate::sync::SyncFailure>,
) -> T {
    std::thread::scope(|scope| {
        let program = scope.spawn(program);
        let started = std::time::Instant::now();
        loop {
            match core.try_recv() {
                Ok(SyncRequest::DrainInode { reply, .. }) => {
                    let _ = reply.send(upload());
                }
                Ok(SyncRequest::Submit { op, rid, reply, .. }) => {
                    let _ = reply.send(answer(&op, rid));
                }
                Ok(_) => {}
                Err(_) if program.is_finished() => break,
                Err(_) => {
                    assert!(started.elapsed() < Duration::from_secs(60), "stuck");
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
        }
        program.join().unwrap()
    })
}

impl Nodes {
    pub(super) fn new() -> Self {
        Self::on(shared())
    }

    pub(super) fn on(s: Shared) -> Self {
        let mut here = view(&s, "staging-here", CHUNK as u32, 1 << 30);
        let there = view(&s, "staging-there", CHUNK as u32, 1 << 30);
        let ino = s.meta.create(ROOT_INO, "f", 0o644, 0, 0).unwrap().ino;
        there.do_write(ino, 0, &old()).unwrap();
        there.flush_inode(ino, false).unwrap();
        let (mut holder, _dir, core) = holder_fs(s.meta.clone(), false);
        here.sync = holder.sync.take();
        let session = s.meta.session();
        session.set_durable(false, u64::MAX, false, RowCommit::LONE, true);
        Self {
            s,
            here,
            there,
            ino,
            core,
            interrupted: None,
            asked: Mutex::default(),
            at_a_cut: Mutex::default(),
            deposed_at_the_answer: false,
        }
    }

    /// Another node is the sequencer from now on: node 1 asks it.
    pub(super) fn ask_another(&mut self) {
        let sync = self.here.sync.as_mut().unwrap();
        sync.lease = Arc::new(crate::lease::LeaseView::default());
    }

    pub(super) fn write_there(&self, at: usize, data: &[u8]) {
        self.there.do_write(self.ino, at as u64, data).unwrap();
        self.there.flush_inode(self.ino, false).unwrap();
    }

    /// Node 1 closes the file; `answer` is the core's to each commit it is
    /// given. `lapses`: node 1's lease ends once its own commit is journaled,
    /// so that one is in doubt. `meanwhile` runs before the core hears of it.
    pub(super) fn close(
        &mut self,
        lapses: bool,
        meanwhile: impl FnOnce(&Self),
        answer: impl Fn(&Self, &MutateOp, Rid) -> ClientReply,
    ) -> Result<(), Code> {
        let mut meanwhile = Some(meanwhile);
        let mut core = std::mem::replace(&mut self.core, tokio::sync::mpsc::unbounded_channel().1);
        let nodes = &*self;
        let lease = nodes.here.sync.as_ref().unwrap().lease.clone();
        let closed = std::thread::scope(|scope| {
            let close = scope.spawn(move || {
                // (A thread-local hook: set on the thread that closes.)
                if lapses {
                    constellation_meta::set_after_write_hook_for_tests(Some(Box::new(move || {
                        lease.mirror(
                            &LeaseState::default(),
                            Now::same(now_unix_ms()),
                            &Config::defaults(1, 1),
                            false,
                        );
                    })));
                }
                let scope = nodes.interrupted.as_ref().map(|l| l.interrupted_scope());
                let r = nodes.here.flush_inode(nodes.ino, false);
                drop(scope);
                constellation_meta::set_after_write_hook_for_tests(None);
                r
            });
            let started = std::time::Instant::now();
            let mut drained = false;
            loop {
                let request = core.try_recv();
                if matches!(
                    request,
                    Ok(SyncRequest::DrainInode { .. } | SyncRequest::Submit { .. })
                ) {
                    if let Some(meanwhile) = meanwhile.take() {
                        meanwhile(nodes);
                    }
                }
                match request {
                    Ok(SyncRequest::DrainInode { reply, .. }) => {
                        drained = true;
                        reply.send(Ok(())).unwrap();
                    }
                    Ok(SyncRequest::Submit {
                        op,
                        rid,
                        in_doubt,
                        reply,
                        ..
                    }) => {
                        // (Asked for, it may run elsewhere.)
                        assert!(drained || !in_doubt, "S3 may lack chunks of {rid:?}");
                        let new = nodes.asked.lock().unwrap().insert(rid);
                        assert!(new || in_doubt, "{rid:?} asked for as if it were new");
                        reply.send(answer(nodes, &op, rid)).unwrap();
                    }
                    Ok(SyncRequest::Nudge | SyncRequest::Journaled)
                        if nodes.deposed_at_the_answer =>
                    {
                        let lease = &nodes.here.sync.as_ref().unwrap().lease;
                        lease.mirror(
                            &LeaseState::default(),
                            Now::same(now_unix_ms()),
                            &Config::defaults(1, 1),
                            false,
                        );
                        let session = nodes.s.meta.session();
                        session.set_durable(false, 0, true, RowCommit::LONE, false);
                    }
                    Ok(_) => {}
                    Err(_) if close.is_finished() => break,
                    Err(_) => {
                        assert!(
                            started.elapsed() < Duration::from_secs(60),
                            "the close is stuck"
                        );
                        std::thread::sleep(Duration::from_millis(1));
                    }
                }
            }
            close.join().unwrap()
        });
        self.core = core;
        closed
    }

    /// What `op` answers, run as a program's calls on node 1 are: the core says
    /// that every chunk is in S3, and is the sequencer of whatever it is given.
    pub(super) fn served<T: Send>(&mut self, op: impl FnOnce(&Self) -> T + Send) -> T {
        self.served_with(op, |_| Ok(()))
    }

    /// [`Self::served`]; `upload` says whether the chunks are in S3, each time.
    pub(super) fn served_with<T: Send>(
        &mut self,
        op: impl FnOnce(&Self) -> T + Send,
        mut upload: impl FnMut(&Self) -> Result<(), crate::sync::SyncFailure>,
    ) -> T {
        let mut core = std::mem::replace(&mut self.core, tokio::sync::mpsc::unbounded_channel().1);
        let nodes = &*self;
        let answer = |op: &MutateOp, rid| {
            let cuts = matches!(op, MutateOp::Setattr { size: Some(_), .. });
            let hook = nodes.at_a_cut.lock().unwrap().filter(|_| cuts);
            hook.and_then(|hook| hook(nodes))
                .unwrap_or_else(|| sequencer(&nodes.s, op, rid))
        };
        let answered = serve(&mut core, answer, move || op(nodes), || upload(nodes));
        self.core = core;
        answered
    }

    pub(super) fn close_until_known(&mut self) -> Result<(), Code> {
        self.close(false, |_| {}, |n, op, rid| sequencer(&n.s, op, rid))
    }

    pub(super) fn file(&self) -> Vec<u8> {
        read_all(&self.there, self.ino)
    }
}

/// The bytes of a file with `manifest`.
fn content(fs: &View, manifest: &Manifest) -> Vec<u8> {
    let mut file = vec![0; manifest.file_len as usize];
    for (idx, hash) in fs.chunk_list(manifest).unwrap() {
        let start = idx as usize * CHUNK;
        let chunk = fs.fetch_chunk_for_inode(None, &hash).unwrap();
        let len = chunk.len().min(file.len() - start);
        file[start..start + len].copy_from_slice(&chunk[..len]);
    }
    file
}

/// The content of the one conflict copy that `fs` has queued.
pub(super) fn conflict_copy(fs: &View) -> Vec<u8> {
    let queued = fs.meta.pending_replays().unwrap();
    let [copy] = queued.as_slice() else {
        panic!("not one copy: {queued:?}");
    };
    let MutateOp::Publish { manifest, .. } = &copy.op else {
        panic!("{copy:?}");
    };
    content(fs, &Manifest::decode(manifest).unwrap())
}

/// Node 1's own commit is in doubt, but landed; node 2 writes over it and is
/// answered. The close goes on: node 2's bytes stay.
#[test]
fn a_close_in_doubt_does_not_replace_a_newer_write() {
    let mut nodes = Nodes::new();
    nodes.here.do_write(nodes.ino, AT as u64, OWN).unwrap();
    let closed = nodes.close(
        true,
        |n| n.write_there(AT, NEWER),
        |n, op, rid| sequencer(&n.s, op, rid),
    );
    assert_eq!(closed, Ok(()));
    assert_eq!(nodes.file(), with(old(), AT, NEWER));
    assert!(!nodes.here.writes.has_session(nodes.ino));
}

/// The same commit, rolled back: node 1's bytes arrive all the same, beside
/// what node 2 wrote elsewhere.
#[test]
fn a_close_whose_commit_was_rolled_back_commits_again() {
    let mut nodes = Nodes::new();
    nodes.here.do_write(nodes.ino, AT as u64, OWN).unwrap();
    let closed = nodes.close(
        true,
        |n| {
            // (Node 1's commit undone, then node 2's.)
            n.write_there(0, &old());
            n.write_there(0, b"there");
        },
        |n, op, rid| match done(&n.s, rid) {
            // The one that was undone: it never runs.
            true => ClientReply::Outcome(MutateOutcome::Abandoned),
            false => sequencer(&n.s, op, rid),
        },
    );
    assert_eq!(closed, Ok(()));
    assert_eq!(nodes.file(), with(with(old(), 0, b"there"), AT, OWN));
}

/// What node 1's program does to the file after the close that failed.
#[derive(Clone, Copy, Debug)]
enum Since {
    Nothing,
    /// In a chunk that the commit in doubt left alone.
    WriteElsewhere,
    /// Into both chunks of the commit in doubt, over some of its bytes.
    WriteInto,
    /// The same bytes once more.
    WriteTheSame,
    Extend,
    Cut,
    CutAndExtend,
    PunchAChunk,
    /// Zero a chunk, and write into it.
    ZeroAndWrite,
}

impl Since {
    fn run(self, fs: &View, ino: Ino) {
        let write = |at: usize, data: &[u8]| {
            fs.do_write(ino, at as u64, data).unwrap();
        };
        let zero = |mode| {
            fs.do_fallocate(ino, CHUNK as u64, CHUNK as u64, mode)
                .unwrap()
        };
        match self {
            Since::Nothing => {}
            Since::WriteElsewhere => write(56, b"later"),
            Since::WriteInto => write(28, b"later"),
            Since::WriteTheSame => write(AT, OWN),
            Since::Extend => write(70, b"later"),
            Since::Cut => fs.truncate(ino, 28).unwrap(),
            Since::CutAndExtend => {
                fs.truncate(ino, 28).unwrap();
                fs.truncate(ino, 50).unwrap();
            }
            Since::PunchAChunk => zero(FallocateMode::PUNCH_HOLE | FallocateMode::KEEP_SIZE),
            Since::ZeroAndWrite => {
                zero(FallocateMode::ZERO_RANGE);
                write(20, b"later");
            }
        }
    }

    /// `file` once this is done to it.
    fn expected(self, mut file: Vec<u8>) -> Vec<u8> {
        match self {
            Since::Nothing => file,
            Since::WriteElsewhere => with(file, 56, b"later"),
            Since::WriteInto => with(file, 28, b"later"),
            Since::WriteTheSame => with(file, AT, OWN),
            Since::Extend => with(file, 70, b"later"),
            Since::Cut => file[..28].to_vec(),
            Since::CutAndExtend => {
                file.truncate(28);
                file.resize(50, 0);
                file
            }
            Since::PunchAChunk => with(file, CHUNK, &[0; CHUNK]),
            Since::ZeroAndWrite => with(with(file, CHUNK, &[0; CHUNK]), 20, b"later"),
        }
    }

    const ALL: [Since; 9] = [
        Since::Nothing,
        Since::WriteElsewhere,
        Since::WriteInto,
        Since::WriteTheSame,
        Since::Extend,
        Since::Cut,
        Since::CutAndExtend,
        Since::PunchAChunk,
        Since::ZeroAndWrite,
    ];
}

/// A close that ended in doubt is `EIO`, and the session stays. The commit had
/// landed (node 1's own as the holder, or one it forwarded), and node 2 writes
/// over it. The next close brings in what was written since, and nothing else.
#[test]
fn the_close_after_one_in_doubt_does_not_replace_a_newer_write() {
    let mut wrong = Vec::new();
    for own_commit in [true, false] {
        for since in Since::ALL {
            let mut nodes = Nodes::new();
            nodes.here.do_write(nodes.ino, AT as u64, OWN).unwrap();
            if !own_commit {
                let h = nodes.here.sync.as_mut().unwrap();
                h.lease = Arc::new(crate::lease::LeaseView::default());
            }
            let closed = nodes.close(
                own_commit,
                |_| {},
                |n, op, rid| {
                    sequencer(&n.s, op, rid);
                    ClientReply::InDoubt
                },
            );
            assert_eq!(closed, Err(Code::Io));
            assert_eq!(nodes.file(), with(old(), AT, OWN), "setup: it landed");
            nodes.write_there(AT, NEWER);
            since.run(&nodes.here, nodes.ino);
            let seen = read_all(&nodes.here, nodes.ino);
            assert_eq!(nodes.close_until_known(), Ok(()), "{since:?}");
            let expected = since.expected(with(old(), AT, NEWER));
            if nodes.file() != expected {
                wrong.push((own_commit, since));
            }
            // (Node 1 read its own bytes until then.)
            assert_eq!(seen.len(), expected.len(), "{since:?}");
            assert!(!nodes.here.writes.has_session(nodes.ino));
        }
    }
    assert!(wrong.is_empty(), "newer bytes are gone: {wrong:?}");
}

/// Node 2 makes the file longer, or shorter, before the close: the commit that
/// ends in doubt, and landed, is one laid over that. What node 1 publishes next
/// leaves the file at that length, not at the one it had here before.
#[test]
fn the_close_after_a_rebased_one_in_doubt_keeps_the_new_length() {
    let longer = |n: &Nodes| n.write_there(100, b"longer");
    let shorter = |n: &Nodes| {
        n.there.truncate(n.ino, 20).unwrap();
        n.there.flush_inode(n.ino, false).unwrap();
    };
    let over_longer = with(with(old(), 100, b"longer"), AT, OWN);
    let over_shorter = with(old()[..20].to_vec(), AT, OWN);
    for (change, landed) in [
        (&longer as &dyn Fn(&Nodes), over_longer),
        (&shorter, over_shorter),
    ] {
        for since in Since::ALL {
            let mut nodes = Nodes::new();
            nodes.here.do_write(nodes.ino, AT as u64, OWN).unwrap();
            change(&nodes);
            let h = nodes.here.sync.as_mut().unwrap();
            h.lease = Arc::new(crate::lease::LeaseView::default());
            let closed = nodes.close(
                false,
                |_| {},
                |n, op, rid| match sequencer(&n.s, op, rid) {
                    ClientReply::Outcome(MutateOutcome::Accepted { .. }) => ClientReply::InDoubt,
                    refused => refused,
                },
            );
            assert_eq!(closed, Err(Code::Io));
            assert_eq!(nodes.file(), landed, "setup: it landed, rebased");
            since.run(&nodes.here, nodes.ino);
            assert_eq!(nodes.close_until_known(), Ok(()), "{since:?}");
            let expected = since.expected(landed.clone());
            assert_eq!(nodes.file(), expected, "{since:?}");
        }
    }
}

/// A chunk of the landed commit is written into again and sealed, and node 2
/// punched it meanwhile. The sealed copy has the bytes from before the hole: it
/// is made again, without them.
#[test]
fn a_sealed_copy_from_before_the_answer_does_not_fill_a_newer_hole() {
    let mut nodes = Nodes::new();
    let (ino, chunk) = (nodes.ino, CHUNK as u64);
    nodes.here.do_write(ino, AT as u64, OWN).unwrap();
    let closed = nodes.close(
        true,
        |_| {},
        |n, op, rid| {
            sequencer(&n.s, op, rid);
            ClientReply::InDoubt
        },
    );
    assert_eq!(closed, Err(Code::Io));

    let punch = FallocateMode::PUNCH_HOLE | FallocateMode::KEEP_SIZE;
    nodes.there.do_fallocate(ino, chunk, chunk, punch).unwrap();
    nodes.there.flush_inode(ino, false).unwrap();
    nodes.here.do_write(ino, 28, b"up").unwrap();
    {
        let manifest = nodes.here.load_manifest(ino).unwrap();
        let chunks = nodes.here.chunk_list(&manifest).unwrap();
        let base = ImageBase {
            chunks: &chunks,
            file_len: manifest.file_len,
        };
        let mut writes = nodes.here.writes.lock(ino);
        let ws = writes.get_mut(&ino).unwrap();
        nodes.here.seal_chunks(ino, ws, [1], &base).unwrap();
        assert!(ws.sealed.contains_key(&1), "setup: not sealed");
    }
    assert_eq!(nodes.close_until_known(), Ok(()));
    let punched = with(with(old(), AT, OWN), CHUNK, &[0; CHUNK]);
    assert_eq!(nodes.file(), with(punched, 28, b"up"));
}

/// As above, but the commit never lands: all of the session is published.
#[test]
fn the_close_after_one_that_never_landed_publishes_everything() {
    for since in Since::ALL {
        let mut nodes = Nodes::new();
        nodes.here.do_write(nodes.ino, AT as u64, OWN).unwrap();
        let h = nodes.here.sync.as_mut().unwrap();
        h.lease = Arc::new(crate::lease::LeaseView::default());
        let first = Mutex::new(None);
        let closed = nodes.close(
            false,
            |_| {},
            |_, _, rid| {
                *first.lock().unwrap() = Some(rid);
                ClientReply::InDoubt
            },
        );
        assert_eq!(closed, Err(Code::Io));
        since.run(&nodes.here, nodes.ino);
        let first = first.into_inner().unwrap();
        let closed = nodes.close(
            false,
            |_| {},
            |n, op, rid| match Some(rid) == first {
                true => ClientReply::Outcome(MutateOutcome::Abandoned),
                false => sequencer(&n.s, op, rid),
            },
        );
        assert_eq!(closed, Ok(()), "{since:?}");
        let expected = since.expected(with(old(), AT, OWN));
        assert_eq!(nodes.file(), expected, "{since:?}");
    }
}

/// The commit never lands, and node 2 changed the file meanwhile. What node 1 cut off
/// before the commit in doubt is cut off node 2's file, which changed in another part. What
/// it wrote past the old end is not put behind node 2's, which is shorter now.
#[test]
fn a_cut_from_before_the_doubt_is_made_in_a_newer_file_and_an_append_gives_way() {
    let close_twice = |change: &dyn Fn(&View, Ino), change_there: &dyn Fn(&Nodes)| {
        let mut nodes = Nodes::new();
        change(&nodes.here, nodes.ino);
        let h = nodes.here.sync.as_mut().unwrap();
        h.lease = Arc::new(crate::lease::LeaseView::default());
        let first = Mutex::new(None);
        let closed = nodes.close(
            false,
            |_| {},
            |_, _, rid| {
                *first.lock().unwrap() = Some(rid);
                ClientReply::InDoubt
            },
        );
        assert_eq!(closed, Err(Code::Io));
        change_there(&nodes);
        let first = first.into_inner().unwrap();
        let closed = nodes.close(
            false,
            |_| {},
            |n, op, rid| match Some(rid) == first {
                true => ClientReply::Outcome(MutateOutcome::Abandoned),
                false => sequencer(&n.s, op, rid),
            },
        );
        (closed, nodes.file(), nodes)
    };

    let (closed, cut, _) = close_twice(
        &|here, ino| {
            here.truncate(ino, 28).unwrap();
            here.truncate(ino, 50).unwrap();
        },
        &|nodes| nodes.write_there(0, b"there"),
    );
    let mut expected = with(old(), 0, b"there");
    expected.truncate(28);
    expected.resize(50, 0);
    assert_eq!(closed, Ok(()));
    assert_eq!(cut, expected, "what was cut off is back");

    let (closed, extended, nodes) = close_twice(
        &|here, ino| {
            here.do_write(ino, 70, b"later").unwrap();
        },
        &|nodes| {
            nodes.there.truncate(nodes.ino, 30).unwrap();
            nodes.there.flush_inode(nodes.ino, false).unwrap();
        },
    );
    assert_eq!(closed, Err(Code::Io));
    assert_eq!(extended, old()[..30]);
    assert_eq!(conflict_copy(&nodes.here), with(old(), 70, b"later"));
}

/// As long as nobody knows what became of a commit, every close is `EIO`, asks
/// for that one, and commits nothing else. The sequencer may forget the op
/// only once its outcome is known here (`SyncHandle::acked`).
#[test]
fn a_commit_in_doubt_is_asked_for_until_it_is_known() {
    let mut nodes = Nodes::new();
    nodes.here.do_write(nodes.ino, AT as u64, OWN).unwrap();
    let asked = Mutex::new(Vec::new());
    for round in 0..3 {
        let closed = nodes.close(
            round == 0,
            |_| {},
            |_, _, rid| {
                asked.lock().unwrap().push(rid);
                ClientReply::InDoubt
            },
        );
        assert_eq!(closed, Err(Code::Io));
        assert!(nodes.here.writes.has_session(nodes.ino));
    }
    let asked = asked.into_inner().unwrap();
    assert_eq!(asked.len(), 3);
    assert!(asked.iter().all(|rid| *rid == asked[0]), "{asked:?}");
    assert!(done(&nodes.s, asked[0]), "the holder's own commit has it");
    let acked = nodes.here.sync.as_ref().unwrap().acked.clone();
    assert!(!acked.lock().unwrap().contains(&asked[0].seq));
    assert_eq!(nodes.close_until_known(), Ok(()));
    assert!(acked.lock().unwrap().contains(&asked[0].seq));
}

/// A truncate made node 1's file longer: a session that has only the length,
/// for the close to publish.
fn longer(nodes: &Nodes, size: u64) {
    let (here, ino) = (&nodes.here, nodes.ino);
    here.writers.lock().unwrap().insert(ino, 1);
    let truncating = here.begin_truncate(ino, size).unwrap().unwrap();
    let truncate = MutateOp::Setattr {
        ino,
        mode: None,
        uid: None,
        gid: None,
        size: Some(size),
        atime_ns: None,
        mtime_ns: None,
    };
    constellation_meta::execute_mutate(&nodes.s.meta, &truncate, None).unwrap();
    here.end_truncate(truncating, ino, size).unwrap();
    assert!(here.writes.has_session(ino), "setup: nothing to publish");
}

/// Node 2 cuts the file.
fn cut_there(nodes: &Nodes, size: u64) {
    nodes.there.truncate(nodes.ino, size).unwrap();
    nodes.there.flush_inode(nodes.ino, false).unwrap();
}

/// The commit of a longer length is in doubt, and node 2 cuts the file after
/// it: whether it landed or never ran, the file stays cut.
#[test]
fn a_longer_length_in_doubt_gives_way_to_a_later_cut() {
    for landed in [true, false] {
        let mut nodes = Nodes::new();
        let h = nodes.here.sync.as_mut().unwrap();
        h.lease = Arc::new(crate::lease::LeaseView::default());
        longer(&nodes, 100);
        let closed = nodes.close(
            false,
            |_| {},
            |n, op, rid| {
                if landed {
                    sequencer(&n.s, op, rid);
                }
                ClientReply::InDoubt
            },
        );
        assert_eq!(closed, Err(Code::Io), "landed: {landed}");
        assert!(nodes.here.writes.has_session(nodes.ino));
        cut_there(&nodes, 40);
        assert_eq!(nodes.close_until_known(), Ok(()), "landed: {landed}");
        assert_eq!(nodes.file(), old()[..40], "landed: {landed}");
        assert!(!nodes.here.writes.has_session(nodes.ino));
    }
}

/// Node 1's own commit of a longer length gave way to node 2's cut, and node 1
/// loses its lease before that answer is durable. The commit that was refused
/// is asked for by its rid, refused again, and the file stays cut.
#[test]
fn a_longer_length_that_gave_way_stays_so_in_doubt() {
    let mut nodes = Nodes::new();
    longer(&nodes, 100);
    cut_there(&nodes, 40);
    let (mut holder, _dir, core) = holder_fs(nodes.s.meta.clone(), true);
    (nodes.here.sync, nodes.core) = (holder.sync.take(), core);
    nodes.deposed_at_the_answer = true;
    let session = nodes.s.meta.session();
    session.set_durable(true, 0, false, RowCommit::LONE, false);
    let doubted = Mutex::new(Vec::new());
    let closed = nodes.close(
        false,
        |_| {},
        |n, op, rid| {
            let answer = sequencer(&n.s, op, rid);
            let refused = matches!(answer, ClientReply::Outcome(MutateOutcome::Conflict { .. }));
            doubted.lock().unwrap().push(refused);
            answer
        },
    );
    assert_eq!(closed, Ok(()));
    // (By its rid, and once more under a new one.)
    assert_eq!(doubted.into_inner().unwrap(), [true, true]);
    assert_eq!(nodes.file(), old()[..40]);
    assert!(!nodes.here.writes.has_session(nodes.ino));
}

/// What `nodes`' file has once the commit in doubt landed and `since` was done
/// here, the session closed.
fn landed_and_then(nodes: &mut Nodes, since: impl FnOnce(&Nodes)) -> Vec<u8> {
    let closed = nodes.close(
        true,
        |_| {},
        |n, op, rid| {
            sequencer(&n.s, op, rid);
            ClientReply::InDoubt
        },
    );
    assert_eq!(closed, Err(Code::Io));
    since(nodes);
    assert_eq!(nodes.close_until_known(), Ok(()));
    nodes.file()
}

/// The cut of the landed commit is in its manifest: what the commit put past
/// the cut stays there.
#[test]
fn a_cut_that_landed_is_not_made_again() {
    let mut nodes = Nodes::new();
    nodes.here.truncate(nodes.ino, 20).unwrap();
    nodes.here.do_write(nodes.ino, 40, b"later").unwrap();
    let file = landed_and_then(&mut nodes, |n| {
        n.here.do_write(n.ino, 46, b"x").unwrap();
    });
    let landed = with(old()[..20].to_vec(), 40, b"later");
    assert_eq!(file, with(landed, 46, b"x"));
}

/// Zeros written since into a chunk of zeros leave no copy of it, and node 2
/// writes into that chunk: both are there after the close.
#[test]
fn a_chunk_of_zeros_since_the_doubt_keeps_a_newer_write() {
    let mut nodes = Nodes::new();
    let (ino, chunk) = (nodes.ino, CHUNK as u64);
    let punch = FallocateMode::PUNCH_HOLE | FallocateMode::KEEP_SIZE;
    nodes.here.do_fallocate(ino, chunk, chunk, punch).unwrap();
    let file = landed_and_then(&mut nodes, |n| {
        n.here.do_write(ino, 28, &[0; 2]).unwrap();
        let manifest = n.here.load_manifest(ino).unwrap();
        let chunks = n.here.chunk_list(&manifest).unwrap();
        let base = ImageBase {
            chunks: &chunks,
            file_len: manifest.file_len,
        };
        {
            let mut writes = n.here.writes.lock(ino);
            let ws = writes.get_mut(&ino).unwrap();
            n.here.seal_chunks(ino, ws, [1], &base).unwrap();
            assert!(ws.holes.contains(1), "setup: not a hole");
        }
        n.write_there(18, b"there");
    });
    let punched = with(old(), CHUNK, &[0; CHUNK]);
    assert_eq!(file, with(punched, 18, b"there"));
}

/// Node 1 has a session with the manifest from before node 2's cut, and the
/// size from after it, and wrote past the cut. Its commit, laid over node 2's
/// change, ends in doubt; `answer` is what the same close hears then.
fn close_across_a_cut(
    meanwhile: impl FnOnce(&Nodes, &[u8]),
    answer: MutateOutcome,
) -> (Nodes, Result<(), Code>) {
    let mut nodes = Nodes::new();
    let ino = nodes.ino;
    let manifest = nodes.here.load_manifest(ino).unwrap();
    let before = nodes.s.meta.manifest(ino).unwrap().unwrap();
    let meta = &nodes.s.meta;
    meta.setattr(ino, None, None, None, Some(20), None, None)
        .unwrap();
    let here = &nodes.here;
    here.write_state(&mut here.writes.lock(ino), ino, &manifest)
        .unwrap();
    here.do_write(ino, 40, b"later").unwrap();
    let closed = nodes.close(
        true,
        |n| meanwhile(n, &before),
        |n, op, rid| match done(&n.s, rid) {
            true => ClientReply::Outcome(answer.clone()),
            false => sequencer(&n.s, op, rid),
        },
    );
    (nodes, closed)
}

/// The cut and node 1's commit are both undone, so that the manifest from
/// before is the file's again: node 1's next commit, over that one, does not
/// bring back what its session no longer had.
#[test]
fn a_cut_from_before_the_session_holds_for_the_commit_after_one_undone() {
    let undo = |n: &Nodes, before: &[u8]| {
        let meta = &n.s.meta;
        let now = meta.manifest(n.ino).unwrap().unwrap();
        meta.set_manifest_with_base(n.ino, Some(&now), before, 64, None, None)
            .unwrap();
    };
    let (nodes, closed) = close_across_a_cut(undo, MutateOutcome::Abandoned);
    assert_eq!(closed, Ok(()));
    let expected = with(old()[..20].to_vec(), 40, b"later");
    assert_eq!(nodes.file(), expected);
}

/// The same close cannot learn the outcome: nor does the conflict copy have
/// what the session no longer had.
#[test]
fn a_cut_from_before_the_session_holds_for_its_conflict_copy() {
    let trimmed = MutateOutcome::Errno(constellation_meta::OUTCOME_TRIMMED_CODE);
    let (nodes, closed) = close_across_a_cut(|_, _| {}, trimmed);
    assert_eq!(closed, Err(Code::Io));
    let expected = with(old()[..20].to_vec(), 40, b"later");
    assert_eq!(conflict_copy(&nodes.here), expected);
}

/// The caller of the `fsync` gives up while the core still has the commit: its
/// rid is not reported, and the next publication asks for it.
#[test]
fn an_interrupted_fsync_leaves_its_commit_to_be_asked_for() {
    let mut nodes = Nodes::new();
    nodes.here.do_write(nodes.ino, AT as u64, OWN).unwrap();
    let h = nodes.here.sync.as_mut().unwrap();
    h.lease = Arc::new(crate::lease::LeaseView::default());
    let mut core = std::mem::replace(&mut nodes.core, tokio::sync::mpsc::unbounded_channel().1);
    // (An `fsync`'s wait polls: its runtime must run.)
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    nodes.here.rt = rt.handle().clone();
    let cancel = CancelToken::new();
    let waits = crate::fsync_wait::FsyncWaits::new(None);
    let (here, ino) = (&nodes.here, nodes.ino);
    let (rid, closed) = std::thread::scope(|scope| {
        let token = cancel.clone();
        let fsync =
            scope.spawn(move || waits.run(ino, Some(token), || here.flush_inode(ino, false)));
        let rid = loop {
            match core.blocking_recv().unwrap() {
                SyncRequest::DrainInode { reply, .. } => reply.send(Ok(())).unwrap(),
                SyncRequest::Submit { op, rid, reply, .. } => {
                    cancel.cancel();
                    // (Answered once nobody listens.)
                    while !reply.is_closed() {
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    sequencer(&nodes.s, &op, rid);
                    break rid;
                }
                _ => {}
            }
        };
        (rid, fsync.join().unwrap())
    });
    assert_eq!(closed, Err(Code::Intr));
    nodes.core = core;
    let acked = nodes.here.sync.as_ref().unwrap().acked.clone();
    assert!(!acked.lock().unwrap().contains(&rid.seq));
    nodes.write_there(AT, NEWER);
    assert_eq!(nodes.close_until_known(), Ok(()));
    assert_eq!(nodes.asked.lock().unwrap().iter().next(), Some(&rid));
    assert_eq!(nodes.file(), with(old(), AT, NEWER));
    assert!(acked.lock().unwrap().contains(&rid.seq));
}

/// A signal ends the wait for the lock token of the question what became of the
/// commit: nothing was asked, so the commit stays in doubt under its rid.
#[test]
fn an_interrupted_question_leaves_the_commit_in_doubt() {
    let mut nodes = Nodes::new();
    nodes.here.do_write(nodes.ino, AT as u64, OWN).unwrap();
    // (It lands unheard.)
    let closed = nodes.close(
        true,
        |_| {},
        |n, op, rid| {
            sequencer(&n.s, op, rid);
            ClientReply::InDoubt
        },
    );
    assert_eq!(closed, Err(Code::Io));
    nodes.interrupted = Some(Arc::new(crate::locks::ClusterLocks {
        meta: nodes.s.meta.clone(),
        tx: tokio::sync::mpsc::unbounded_channel().0,
        inval: None,
        lineage: Default::default(),
        owner_wait_max: Duration::from_secs(50),
        poll_hint: Duration::from_millis(50),
        waits: Default::default(),
        orphans: Default::default(),
        kq: Default::default(),
    }));
    assert!(nodes.close_until_known().is_err());
    nodes.interrupted = None;
    nodes.write_there(AT, NEWER);
    assert_eq!(nodes.close_until_known(), Ok(()));
    assert_eq!(nodes.asked.lock().unwrap().len(), 1, "committed again");
    assert_eq!(nodes.file(), with(old(), AT, NEWER));
}

/// The commit in doubt was undone, and with it the claims that send its chunks
/// to S3. Asked for, it may run elsewhere: they are claimed again before.
#[test]
fn a_commit_asked_for_has_its_chunks_sent_to_s3() {
    let mut nodes = Nodes::new();
    nodes.here.do_write(nodes.ino, AT as u64, OWN).unwrap();
    let closed = nodes.close(true, |_| {}, |_, _, _| ClientReply::InDoubt);
    assert_eq!(closed, Err(Code::Io));
    nodes.s.meta.clear_pending_uploads().unwrap();
    let closed = nodes.close(
        false,
        |_| {},
        |n, op, rid| {
            let MutateOp::SetManifest { manifest, .. } = op else {
                panic!("{op:?}");
            };
            let manifest = Manifest::decode(manifest).unwrap();
            let claimed = n.s.meta.pending_uploads_for_ino(n.ino).unwrap();
            for (idx, hash) in n.here.chunk_list(&manifest).unwrap() {
                assert!(claimed.contains(&hash), "S3 may lack chunk {idx}");
            }
            sequencer(&n.s, op, rid)
        },
    );
    assert_eq!(closed, Ok(()));
}

/// `repair drop-held` gives up a chunk that the commit in doubt names: asked
/// for, it would publish that chunk. The session goes with it.
#[test]
fn a_dropped_chunk_of_a_commit_in_doubt_ends_the_session() {
    let mut nodes = Nodes::new();
    nodes.here.do_write(nodes.ino, AT as u64, OWN).unwrap();
    let closed = nodes.close(true, |_| {}, |_, _, _| ClientReply::InDoubt);
    assert_eq!(closed, Err(Code::Io));
    let manifest = nodes.here.load_manifest(nodes.ino).unwrap();
    let lost = nodes.here.chunk_list(&manifest).unwrap()[&1];
    // (Written again, the session itself no longer names it.)
    nodes.here.do_write(nodes.ino, AT as u64, NEWER).unwrap();
    let live = nodes.here.live_write_sessions(nodes.ino);
    assert!(live.hashes.contains(&lost));
    let fate = nodes
        .here
        .fail_write_session_naming(nodes.ino, &BTreeSet::from([lost]));
    assert_eq!(fate, SessionFate::Failed);
}

/// However a session with a commit in doubt ends, its rid is reported: the
/// sequencer need not keep the outcome for it any longer.
#[test]
fn a_rid_in_doubt_is_reported_however_its_session_ends() {
    type End = fn(Nodes);
    let ends: [(&str, End); 3] = [
        ("dropped", |n| assert!(n.here.drop_writes(n.ino))),
        ("the file deleted", |n| {
            n.s.meta.unlink(ROOT_INO, "f").unwrap();
            assert_eq!(n.here.flush_inode(n.ino, false), Ok(()));
            n.here.drop_deleted_if_closed(n.ino);
        }),
        ("unmounted", |n| drop(n.here)),
    ];
    for (how, end) in ends {
        let mut nodes = Nodes::new();
        nodes.here.do_write(nodes.ino, AT as u64, OWN).unwrap();
        let closed = nodes.close(true, |_| {}, |_, _, _| ClientReply::InDoubt);
        assert_eq!(closed, Err(Code::Io));
        let asked = nodes.asked.lock().unwrap().iter().next().copied().unwrap();
        let acked = nodes.here.sync.as_ref().unwrap().acked.clone();
        assert!(!acked.lock().unwrap().contains(&asked.seq), "{how}");
        end(nodes);
        assert!(acked.lock().unwrap().contains(&asked.seq), "{how}");
    }
}

/// This node may not ask now (its epoch is frozen), which says nothing of the
/// commit: `EIO`, and nothing else is committed.
#[test]
fn a_commit_that_cannot_be_asked_for_stays_in_doubt() {
    let mut nodes = Nodes::new();
    nodes.here.do_write(nodes.ino, AT as u64, OWN).unwrap();
    let closed = nodes.close(true, |_| {}, |_, _, _| ClientReply::InDoubt);
    assert_eq!(closed, Err(Code::Io));
    nodes.write_there(AT, NEWER);
    let frozen = Arc::new(std::sync::atomic::AtomicBool::new(true));
    nodes.here.sync.as_mut().unwrap().epoch_frozen = Some(frozen.clone());
    let closed = nodes.close(false, |_| {}, |_, _, rid| panic!("asked for {rid:?}"));
    assert_eq!(closed, Err(Code::Io));
    assert!(nodes.here.writes.has_session(nodes.ino));
    assert_eq!(nodes.file(), with(old(), AT, NEWER));

    frozen.store(false, std::sync::atomic::Ordering::Relaxed);
    assert_eq!(nodes.close_until_known(), Ok(()));
    assert_eq!(nodes.file(), with(old(), AT, NEWER));
}

/// Nobody can tell the outcome of the commit any more. The session could
/// replace what node 2 wrote, so it is not published: `EIO` once, and all of
/// it, with what was written since, is in a conflict copy.
#[test]
fn a_commit_nobody_remembers_leaves_a_conflict_copy() {
    for since in Since::ALL {
        let mut nodes = Nodes::new();
        nodes.here.do_write(nodes.ino, AT as u64, OWN).unwrap();
        let closed = nodes.close(true, |_| {}, |_, _, _| ClientReply::InDoubt);
        assert_eq!(closed, Err(Code::Io));
        nodes.write_there(AT, NEWER);
        since.run(&nodes.here, nodes.ino);
        let asked = Mutex::new(Vec::new());
        let closed = nodes.close(
            false,
            |_| {},
            |_, _, rid| {
                asked.lock().unwrap().push(rid);
                let trimmed = constellation_meta::OUTCOME_TRIMMED_CODE;
                ClientReply::Outcome(MutateOutcome::Errno(trimmed))
            },
        );
        assert_eq!(closed, Err(Code::Io), "{since:?}");
        let asked = asked.into_inner().unwrap();
        assert_eq!(asked.len(), 1);
        let acked = nodes.here.sync.as_ref().unwrap().acked.clone();
        let copy = nodes.here.meta.pending_replays().unwrap()[0].rid;
        for rid in [asked[0], copy] {
            assert!(acked.lock().unwrap().contains(&rid.seq), "{rid:?}");
        }
        assert_eq!(nodes.file(), with(old(), AT, NEWER));
        let session = since.expected(with(old(), AT, OWN));
        assert_eq!(conflict_copy(&nodes.here), session, "{since:?}");
        assert!(!nodes.here.writes.has_session(nodes.ino));
        assert_eq!(nodes.close_until_known(), Ok(()));
    }
}

/// A mount's first client op is not done from the start: a floor of 0, which
/// says that nothing is done, does not name it.
#[test]
fn the_first_rid_of_a_mount_is_not_done_from_the_start() {
    let nodes = Nodes::new();
    let first = nodes.here.sync.as_ref().unwrap().new_rid();
    let nothing_done = constellation_meta::FloorPins::default();
    assert!(!nothing_done.kills(first.seq), "{first:?}");
}
