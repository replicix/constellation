//! ADR-91 (M2 option A, Fable round 2 N1-N3): a flush names the grant its
//! data was written under (`WriteState.under`, the stamp), whoever flushes
//! it and whatever locks remain. Each test writes a file under a grant `gF`
//! this node holds, then publishes it with the commit held in transit after
//! every local gate: a scripted core receives the forward (`Submit`) and
//! judges its tag as the executor ("node 1") would, at a clock past `gF`'s
//! window (outwaited there only: this node still honours `gF`). Data written
//! under `gF` must then be refused there (`token_rejections` rises) and
//! never executed.
use super::durable_ack_tests::holder_fs;
use super::*;
use constellation_fs_core::types::ROOT_INO;
use constellation_meta::locks::{GrantId, HeldGrant, LocalLock, LockMode, LockTag};
use constellation_vfs::{Blocking, Caller, OpCtx, OpKind, Vfs};

const GF: GrantId = GrantId { node: 9, seq: 1 };
const GG: GrantId = GrantId { node: 9, seq: 2 };

/// How far past this node's clock the executor judges: past `gF`'s window
/// (20 s), inside `gG`'s (600 s).
const AHEAD_MS: u64 = 60_000;

struct Stamped {
    fs: View,
    meta: Arc<Meta>,
    /// The executor that judges the forwarded commits ("node 1").
    node1: Arc<Meta>,
    _dir: tempfile::TempDir,
    core: tokio::sync::mpsc::UnboundedReceiver<SyncRequest>,
    _locks_core: tokio::sync::mpsc::UnboundedReceiver<SyncRequest>,
}

/// A view with cluster locks. `forwards`: not the holder, so every commit
/// goes to the core as a `Submit` (in transit until the test answers it).
fn stamped(forwards: bool) -> Stamped {
    let meta = Arc::new(Meta::open_in_memory().unwrap());
    let (mut fs, dir, core) = holder_fs(meta.clone(), false);
    let (tx, locks_core) = tokio::sync::mpsc::unbounded_channel();
    {
        let h = fs.sync.as_mut().unwrap();
        if forwards {
            h.lease = Arc::new(crate::lease::LeaseView::default());
        }
        h.locks = Some(Arc::new(crate::locks::ClusterLocks {
            meta: meta.clone(),
            tx,
            inval: None,
            lineage: Default::default(),
            owner_wait_max: std::time::Duration::from_millis(100),
            poll_hint: std::time::Duration::from_millis(50),
            waits: Default::default(),
            orphans: Default::default(),
            kq: Default::default(),
        }));
    }
    fs.caps.cluster_locks = true;
    Stamped {
        fs,
        meta,
        node1: Arc::new(Meta::open_in_memory().unwrap()),
        _dir: dir,
        core,
        _locks_core: locks_core,
    }
}

impl Stamped {
    fn file(&self, name: &str) -> Ino {
        self.meta.create(ROOT_INO, name, 0o644, 0, 0).unwrap().ino
    }

    /// `id` held here on `ino`, honoured for `ms` more.
    fn hold(&self, ino: Ino, id: GrantId, ms: u64) {
        let now = crate::locks::now().honour;
        let until = now.plus(ms);
        self.meta.locks().install_held(
            ino,
            HeldGrant {
                id,
                mode: LockMode::Exclusive,
                until,
                renew_at: until,
                owner: 9,
                recalled: false,
                position: constellation_meta::Position::ZERO,
                renewing: None,
                releasing: false,
                first_use: false,
                idle_since: None,
                installed: now,
                lapsing: None,
                written: false,
                route: None,
                turns: 0,
                laundered: None,
                relaunders: 0,
            },
        );
    }

    fn lock(&self, ino: Ino, owner: u64) {
        assert_eq!(
            self.meta.locks().local_set(
                ino,
                LocalLock {
                    owner,
                    pid: 0,
                    pid_start: 0,
                    write: true,
                    start: 0,
                    end: u64::MAX,
                },
                crate::locks::now(),
            ),
            constellation_meta::locks::LocalOutcome::Done
        );
    }

    fn unlock(&self, ino: Ino, owner: u64) {
        let _woke = self
            .meta
            .locks()
            .local_unlock(ino, owner, 0, u64::MAX, crate::locks::now());
        assert!(self.meta.locks().local_locks(ino).is_empty());
    }

    fn write(&self, ino: Ino, data: &[u8]) {
        assert_eq!(self.fs.do_write(ino, 0, data), Ok(data.len() as u32));
    }

    fn rejections(&self) -> u64 {
        self.node1.locks().stats().token_rejections
    }

    /// Run `publish` while serving its requests as the core: drains and
    /// barriers succeed; each forwarded commit (`Submit`) is recorded with
    /// whether `watch`'s release is held back then (ADR-91 R1), judged by
    /// node 1 at a clock `AHEAD_MS` past this node's, and answered by
    /// `answer` (its tag, the verdict). A commit node 1 refused also has
    /// `gF` found lost here (its renewal answered so), so the refused op is
    /// not reissued.
    fn serve<T: Send>(
        &mut self,
        watch: Ino,
        publish: impl FnOnce(&View) -> T + Send,
        mut answer: impl FnMut(&LockTag, bool) -> constellation_meta::MutateOutcome,
    ) -> (T, Vec<Submitted>) {
        let mut seen = Vec::new();
        let (fs, meta, node1, core) = (&self.fs, &self.meta, &self.node1, &mut self.core);
        let out = std::thread::scope(|scope| {
            let run = scope.spawn(|| publish(fs));
            let started = std::time::Instant::now();
            loop {
                match core.try_recv() {
                    Ok(SyncRequest::DrainInode { reply, .. }) => {
                        let _ = reply.send(Ok(()));
                    }
                    Ok(SyncRequest::Barrier { reply, .. }) => {
                        let _ = reply.send(Ok(()));
                    }
                    Ok(SyncRequest::Recall { reply, .. }) => {
                        let _ = reply.send(());
                    }
                    Ok(SyncRequest::Submit { tag, reply, .. }) => {
                        let held = meta.locks().release_held_by_ino(watch, crate::locks::now());
                        let judged = node1
                            .locks()
                            .check_tag(&tag, crate::locks::now().plus(AHEAD_MS))
                            .is_ok();
                        if !judged {
                            meta.locks().drop_held(watch, GF);
                        }
                        let outcome = answer(&tag, judged);
                        seen.push(Submitted {
                            grants: tag.0.iter().map(|t| t.grant).collect(),
                            r1_held: held,
                            executed: matches!(
                                outcome,
                                constellation_meta::MutateOutcome::Accepted { .. }
                            ),
                        });
                        let _ = reply.send(constellation_authority::ClientReply::Outcome(outcome));
                    }
                    Ok(_) => {}
                    Err(_) if run.is_finished() => break,
                    Err(_) => {
                        assert!(
                            started.elapsed() < std::time::Duration::from_secs(30),
                            "the publication is stuck: {seen:?}"
                        );
                        std::thread::sleep(std::time::Duration::from_millis(1));
                    }
                }
            }
            run.join().unwrap()
        });
        (out, seen)
    }
}

/// One forwarded commit as the core saw it.
#[derive(Debug)]
struct Submitted {
    grants: Vec<GrantId>,
    /// `watch`'s release was held back (ADR-91 R1) while it was in transit.
    r1_held: bool,
    /// Node 1 executed it.
    executed: bool,
}

/// Node 1's verdict: execute what passed, refuse (`LockLapsed`) the rest.
fn judge(_: &LockTag, passed: bool) -> constellation_meta::MutateOutcome {
    if passed {
        accepted()
    } else {
        constellation_meta::MutateOutcome::LockLapsed
    }
}

fn accepted() -> constellation_meta::MutateOutcome {
    constellation_meta::MutateOutcome::Accepted {
        epoch: 1,
        records: Vec::new(),
    }
}

/// X19 (N3, killer of `x_stamp_off`): owner 5 writes F under `gF`, unlocks
/// F and keeps its lock on G; its close of F then publishes under its own
/// tag, which names only `gG`. The commit passes every local gate (`gF` is
/// honoured here), and node 1 has outwaited `gF` (not `gG`) by the time it
/// lands: the stamp makes the commit name `gF`, so it is refused there and
/// nothing executes. Before, it landed under `gG`, over what F's next
/// holder may have written.
#[test]
fn xfile_stamp_x19_a_flush_after_the_unlock_names_the_grant_its_data_was_written_under() {
    let mut f = stamped(true);
    let (file, other) = (f.file("f"), f.file("g"));
    f.hold(file, GF, 20_000);
    f.hold(other, GG, 600_000);
    f.lock(file, 5);
    f.lock(other, 5);
    f.write(file, b"written under gF");
    f.unlock(file, 5);
    let locks = f.fs.cluster_locks().unwrap().clone();
    let (flushed, seen) = f.serve(
        file,
        |fs| {
            let _close = locks.tag_scope(None, Some(5), None);
            fs.flush_inode(file, false)
        },
        judge,
    );
    assert!(!seen.is_empty(), "nothing was forwarded");
    assert!(
        seen.iter().all(|s| s.grants.contains(&GF)),
        "a commit of data written under gF did not name it: {seen:?}"
    );
    assert_eq!(f.rejections(), 1, "node 1 refused no token: {seen:?}");
    assert!(seen.iter().all(|s| !s.executed), "executed: {seen:?}");
    assert_eq!(flushed, Err(Code::Io));
}

/// N2: the stamp, and the release hold, come from the flush itself, not
/// from a caller's scope: owner 5 locked only F, wrote and unlocked, so no
/// local lock is left (`lockers_none()`, every scope inert) while `gF` is
/// still held here. A flush then names `gF` and holds F's release while its
/// commit is in transit (R1), and node 1, past `gF`, refuses it.
#[test]
fn xfile_stamp_n2_a_flush_with_no_local_lock_names_and_holds_its_grant() {
    let mut f = stamped(true);
    let file = f.file("f");
    f.hold(file, GF, 20_000);
    f.lock(file, 5);
    f.write(file, b"written under gF");
    f.unlock(file, 5);
    assert!(f.meta.locks().lockers_none());
    let (flushed, seen) = f.serve(file, |fs| fs.flush_inode(file, false), judge);
    assert!(!seen.is_empty(), "nothing was forwarded");
    assert!(
        seen.iter().all(|s| s.grants.contains(&GF)),
        "the commit does not name gF: {seen:?}"
    );
    assert!(
        seen.iter().all(|s| s.r1_held),
        "F's release was not held while the commit was in transit: {seen:?}"
    );
    assert_eq!(f.rejections(), 1, "node 1 refused no token: {seen:?}");
    assert!(seen.iter().all(|s| !s.executed), "executed: {seen:?}");
    assert_eq!(flushed, Err(Code::Io));
    assert!(
        !f.meta
            .locks()
            .release_held_by_ino(file, crate::locks::now()),
        "the flush's hold outlived it"
    );
}

/// N2: `syncfs` passes the publication fence (`gF` is honoured here when
/// it looks), and its commit is then refused at node 1, which outwaited
/// `gF`: the sync answers `EIO` and nothing executes.
#[test]
fn xfile_stamp_n2_sync_view_passes_the_gate_and_is_refused_at_the_executor() {
    let mut f = stamped(true);
    let file = f.file("f");
    f.hold(file, GF, 20_000);
    f.lock(file, 5);
    f.write(file, b"written under gF");
    f.unlock(file, 5);
    let caller = Caller::new(0, 0, None);
    let (synced, seen) = f.serve(
        file,
        |fs| {
            Blocking::run(|r| fs.sync_view(&OpCtx::new(OpKind::Fsync, &caller), r))
                .map_err(|e| e.code())
        },
        judge,
    );
    assert!(!seen.is_empty(), "nothing was forwarded");
    assert!(
        seen.iter().all(|s| s.grants.contains(&GF)),
        "the sync's commit does not name gF: {seen:?}"
    );
    assert_eq!(f.rejections(), 1, "node 1 refused no token: {seen:?}");
    assert!(seen.iter().all(|s| !s.executed), "executed: {seen:?}");
    assert_eq!(synced, Err(Code::Io));
}

/// N1: the stamp is taken by any write while a grant on the file is held
/// here and the session has none yet, not only by the session's first
/// write. F is written with no grant (nothing to stamp), then owner 5 locks
/// it under `gF`, writes and unlocks: the flush names `gF` (the earlier
/// unlocked bytes share its fate) and node 1, past `gF`, refuses it.
#[test]
fn xfile_stamp_n1_a_write_under_a_grant_stamps_a_session_begun_without_one() {
    let mut f = stamped(true);
    let file = f.file("f");
    f.write(file, b"written with no grant");
    f.hold(file, GF, 20_000);
    f.lock(file, 5);
    f.write(file, b"written under gF");
    f.unlock(file, 5);
    let (flushed, seen) = f.serve(file, |fs| fs.flush_inode(file, false), judge);
    assert!(!seen.is_empty(), "nothing was forwarded");
    assert!(
        seen.iter().all(|s| s.grants.contains(&GF)),
        "the commit does not name gF: {seen:?}"
    );
    assert_eq!(f.rejections(), 1, "node 1 refused no token: {seen:?}");
    assert!(seen.iter().all(|s| !s.executed), "executed: {seen:?}");
    assert_eq!(flushed, Err(Code::Io));
}

/// A mismatch always discards: data stamped with `gF`, while the grant
/// held on F now is another lineage (`g2`, another minter's: installed here
/// directly, a turn change the fence did not see — this approximates the
/// ways a grant can end untainted). The flush neither sends it under `g2`
/// (or the caller's tag) nor keeps it: discarded, `EIO`, reported once.
#[test]
fn xfile_stamp_a_mismatched_stamp_discards_and_never_falls_back() {
    let mut f = stamped(true);
    let file = f.file("f");
    f.hold(file, GF, 20_000);
    f.lock(file, 5);
    f.write(file, b"written under gF");
    f.unlock(file, 5);
    let g2 = GrantId { node: 8, seq: 1 };
    f.hold(file, g2, 600_000);
    assert_eq!(f.meta.locks().held(file).map(|h| h.id), Some(g2));
    let (flushed, seen) = f.serve(file, |fs| fs.flush_inode(file, false), judge);
    assert!(seen.is_empty(), "a mismatched stamp was sent: {seen:?}");
    assert_eq!(flushed, Err(Code::Io));
    assert!(!f.fs.writes.has_session(file), "the data was kept");
    assert_ne!(
        f.meta.locks().error_seq(file),
        0,
        "the discard is reported to the file's descriptions"
    );
}

/// Review 9 S-5: `syncfs` goes on after a file whose flush discards (a
/// mismatched stamp: `Err(Io)`), publishes the others, and answers `EIO`
/// once. Before, it returned at the first one and left the rest unpublished.
/// (The files are synced in shard order: several of each, one discarding
/// ahead of one that publishes is asserted. Each publishing file's commit
/// is seen at the core, as a forward.)
#[test]
fn xfile_stamp_s5_sync_view_goes_on_after_a_file_it_discards() {
    let mut f = stamped(true);
    let (mut bad, mut good) = (Vec::new(), Vec::new());
    for i in 0..8u64 {
        let b = f.file(&format!("bad{i}"));
        f.hold(
            b,
            GrantId {
                node: 9,
                seq: 10 + i,
            },
            20_000,
        );
        f.lock(b, 5);
        f.write(b, b"written under gF");
        f.unlock(b, 5);
        // A turn change the fence did not see: another lineage now.
        f.hold(
            b,
            GrantId {
                node: 8,
                seq: 10 + i,
            },
            600_000,
        );
        bad.push(b);
        let g = f.file(&format!("good{i}"));
        f.write(g, b"plain");
        good.push(g);
    }
    let order = f.fs.writes.pending_inos();
    let first_good = order.iter().position(|i| good.contains(i)).unwrap();
    assert!(
        order.iter().take(first_good).any(|i| bad.contains(i)),
        "no discarding file is synced before a publishing one: {order:?}"
    );
    let caller = Caller::new(0, 0, None);
    let (synced, seen) = f.serve(
        bad[0],
        |fs| {
            Blocking::run(|r| fs.sync_view(&OpCtx::new(OpKind::Fsync, &caller), r))
                .map_err(|e| e.code())
        },
        judge,
    );
    assert_eq!(synced, Err(Code::Io));
    assert_eq!(
        seen.len(),
        good.len(),
        "a publishing file's commit never reached the core: {seen:?}"
    );
    assert!(
        seen.iter().all(|s| s.grants.is_empty()),
        "a discarded file's commit was sent: {seen:?}"
    );
}

/// ADR-91 I1: a release's flush whose commit is refused for an id the
/// executor's table ended without a note of the id's own (its minter's
/// ended-floor is above it) fails: `flush_for_lock` answers `false`, which
/// the driver sends as `LockFlushed(ok=false)` (the core retries, then ends
/// the release and taints the file). The window alone would pass it.
#[test]
fn xfile_stamp_a_release_flush_refused_by_the_floor_fails() {
    use crate::locks::LockFlush;
    let mut f = stamped(true);
    let file = f.file("f");
    f.hold(file, GF, 600_000);
    f.lock(file, 5);
    f.write(file, b"written under gF");
    f.unlock(file, 5);
    // The executor ended a later id of GF's minter (no note for GF itself).
    f.node1.locks().seed_ids(100);
    let later = f.node1.locks().grant(
        GF.node,
        4,
        50,
        constellation_meta::locks::LockMode::Exclusive,
        constellation_authority::WaitMs(i64::MAX / 2),
        0,
    );
    f.node1.locks().forget(later);
    let (ok, seen) = f.serve(file, |fs| fs.flush_for_lock(file, GF).ok, judge);
    assert!(!seen.is_empty(), "nothing was forwarded");
    assert!(seen.iter().all(|s| !s.executed), "executed: {seen:?}");
    assert!(!ok, "the refused release flush reported success");
}

/// The stamp travels with the data: through the rebase retry of one flush
/// (a `Conflict`), and through a failed flush whose session is put back
/// (requeued) and published by the next one. Every forward names `gF`.
#[test]
fn xfile_stamp_a_retry_and_a_requeue_carry_the_stamp() {
    let mut f = stamped(true);
    let file = f.file("f");
    f.hold(file, GF, 600_000);
    f.lock(file, 5);
    f.write(file, b"written under gF");
    f.unlock(file, 5);
    let mut script = vec![
        constellation_meta::MutateOutcome::Conflict { manifest: None },
        constellation_meta::MutateOutcome::Errno(Code::Io),
    ]
    .into_iter();
    let (first, mut seen) = f.serve(
        file,
        |fs| fs.flush_inode(file, false),
        |_, _| script.next().expect("more forwards than scripted"),
    );
    assert_eq!(first, Err(Code::Io), "{seen:?}");
    assert_eq!(seen.len(), 2, "the rebase did not retry: {seen:?}");
    assert!(
        f.fs.writes.has_session(file),
        "the failed flush's data was not put back"
    );
    let (second, more) = f.serve(file, |fs| fs.flush_inode(file, false), |_, _| accepted());
    assert_eq!(second, Ok(()), "{more:?}");
    seen.extend(more);
    assert_eq!(seen.len(), 3, "{seen:?}");
    assert!(
        seen.iter().all(|s| s.grants.contains(&GF)),
        "a retried or requeued commit lost the stamp: {seen:?}"
    );
}

/// The stamp is in the commit's journaled tag, so a replay carries it: the
/// holder's own commit of data written under `gF` (no local lock left),
/// rolled back by a deposition and queued for replay, names `gF`.
#[test]
fn xfile_stamp_a_replay_of_the_flush_carries_the_stamp() {
    let f = stamped(false);
    let file = f.file("f");
    f.hold(file, GF, 600_000);
    f.lock(file, 5);
    f.write(file, b"written under gF");
    f.unlock(file, 5);
    f.meta.set_holder_epoch(1);
    f.fs.flush_inode(file, false).unwrap();
    f.meta.set_holder_epoch(0);
    f.meta.strand_below_epoch(2).unwrap();
    let queued = f.meta.pending_replays().unwrap();
    let commit = queued
        .iter()
        .find(|q| {
            matches!(&q.op, constellation_meta::MutateOp::SetManifest { ino, .. } if *ino == file)
        })
        .unwrap_or_else(|| panic!("the commit is queued for replay: {queued:?}"));
    assert!(
        commit.lock_tag.0.iter().any(|t| t.grant == GF),
        "the replay lost the stamp: {:?}",
        commit.lock_tag
    );
}

/// A commit in doubt whose file is closed again by a process that holds a lock
/// (on another file) under no honoured grant: its rid is not asked for, and as
/// with any commit of such a process, the bytes go to a conflict copy.
#[test]
fn a_commit_in_doubt_of_a_fenced_caller_is_kept_as_a_conflict_copy() {
    let mut f = stamped(true);
    let (file, other) = (f.file("f"), f.file("g"));
    f.write(file, b"in doubt");
    let nobody_answers = |_: &LockTag, _| constellation_meta::MutateOutcome::Busy;
    let (closed, seen) = f.serve(file, |fs| fs.flush_inode(file, false), nobody_answers);
    assert_eq!((closed, seen.len()), (Err(Code::Io), 1));
    assert!(f.fs.writes.has_session(file));
    f.write(file, b"in doubt, and more");

    f.hold(other, GG, 600_000);
    f.lock(other, 5);
    assert!(f.meta.locks().drop_held(other, GG));
    let locks = f.fs.cluster_locks().unwrap().clone();
    let (closed, seen) = f.serve(
        file,
        |fs| {
            let _close = locks.tag_scope(None, Some(5), None);
            fs.flush_inode(file, false)
        },
        judge,
    );
    assert_eq!(closed, Err(Code::Io));
    assert!(seen.is_empty(), "asked under no honoured grant: {seen:?}");
    let copies = f.meta.pending_replays().unwrap();
    let [copy] = copies.as_slice() else {
        panic!("not one copy: {copies:?}");
    };
    let constellation_meta::MutateOp::Publish { manifest, .. } = &copy.op else {
        panic!("{copy:?}");
    };
    let len = Manifest::decode(manifest).unwrap().file_len;
    assert_eq!(len, 18, "the copy lacks what was written after the doubt");
}
