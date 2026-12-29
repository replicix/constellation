//! ADR-87, decision 3: the `--fsync-mode s3` barrier waits for the writes
//! other sequencers answered this node for until their outcome is in the
//! log this node applied, as acknowledged (U8, U8b-U8j). A child of `tests`
//! (it uses its `Harness`). Every test drives the real core with a real
//! `Meta` as the replica; the sequencer is a second `Meta` that executes the
//! op and whose records are delivered as a log segment.

use super::*;
use crate::replica::Replica;
use constellation_meta::locks::LockTag;
use constellation_types::Code;
use std::collections::{BTreeMap, VecDeque};

/// The text a barrier fails with when it cannot read the writes it waits
/// for (T1) and when one did not reach the bucket as acknowledged (P1).
const T1: &str = "barrier: cannot read this node's forwarded writes yet:";
const P1: &str =
    "barrier: a forwarded write acknowledged to this node did not reach the bucket as acknowledged";

/// The sequencer: node 1's store, which executes the requester's ops.
struct Sequencer {
    meta: Meta,
    next: u64,
}

/// What the sequencer did with one op of node 2.
pub(super) struct Executed {
    rid: Rid,
    op: MutateOp,
    records: Vec<LogRecord>,
}

impl Sequencer {
    fn new() -> Sequencer {
        let meta = Meta::open_in_memory().unwrap();
        meta.set_node_prefix(1).unwrap();
        Sequencer { meta, next: 1 }
    }

    /// `create name` in the root, as node 2's op `rid`.
    fn exec(&mut self, name: &str) -> Executed {
        let op = MutateOp::Create {
            parent: ROOT_INO,
            name: name.into(),
            ino: self.meta.allocate_ino(ROOT_INO).unwrap(),
            mode: 0o644,
            uid: 0,
            gid: 0,
        };
        self.exec_op(op)
    }

    /// `op`, as node 2's next op.
    fn exec_op(&mut self, op: MutateOp) -> Executed {
        let rid = Rid {
            node: 2,
            incarnation: 1,
            seq: self.next,
        };
        self.next += 1;
        let mut records = constellation_meta::execute_tagged(
            &self.meta,
            &op,
            Some(rid),
            &LockTag::NONE,
            Now::same(1_000),
        )
        .expect("the sequencer executes the op");
        if !records
            .iter()
            .any(|r| matches!(r, LogRecord::Completed { rid: x } if *x == rid))
        {
            records.push(LogRecord::Completed { rid });
        }
        Executed { rid, op, records }
    }
}

/// A log segment of node 1's tenure 1 carrying `records`.
fn segment(records: &[LogRecord]) -> Vec<u8> {
    crate::segment::encode(1, 1, 0, &[], &[], records).unwrap()
}

/// The requester, node 2 (no lease, an empty journal), with a shadow of each
/// of the sequencer's ops installed, as the accepted replies leave it.
pub(super) fn requester_with_shadows(names: &[&str]) -> (Harness, Vec<Executed>) {
    let (h, _seq, ex) = requester_and_sequencer(names);
    (h, ex)
}

/// [`requester_with_shadows`], and the sequencer that went on.
fn requester_and_sequencer(names: &[&str]) -> (Harness, Sequencer, Vec<Executed>) {
    let mut seq = Sequencer::new();
    let ex: Vec<Executed> = names.iter().map(|n| seq.exec(n)).collect();
    let h = Harness::new(2);
    for e in &ex {
        let installed = h
            .meta
            .install_shadow(e.rid, 1, &e.op, &e.records)
            .expect("install the shadow");
        assert!(installed.installed(), "{installed:?}");
    }
    (h, seq, ex)
}

fn forwarded_barrier(op: OpId, ino: Option<constellation_fs_core::Ino>) -> Event {
    Event::Control {
        op,
        req: Control::Barrier {
            ino,
            forwarded: true,
        },
    }
}

/// Runs the core as the driver would: timers fire at once, uploads finish,
/// S3 answers (a segment `supply`ed is the answer to the run that asks for
/// it), and everything the barrier ops get answered is kept.
#[derive(Default)]
struct Drive {
    queue: VecDeque<Event>,
    answers: BTreeMap<OpId, Result<ControlOk, String>>,
    segment: Option<(Seq, Vec<u8>)>,
    /// How many segment PUTs fail before one succeeds.
    fail_puts: u32,
    /// `after_ms` of every poll timer set, and `complete` of every upload
    /// pass asked for, since the last `forget`.
    poll_delays: Vec<u64>,
    complete_passes: Vec<bool>,
}

impl Drive {
    fn supply(&mut self, seq: Seq, payload: Vec<u8>) {
        self.segment = Some((seq, payload));
    }

    fn forget(&mut self) {
        self.poll_delays.clear();
        self.complete_passes.clear();
    }

    fn absorb(&mut self, out: &[Action]) {
        for action in out {
            match action {
                Action::ControlDone { op, result } => {
                    self.answers.insert(*op, result.clone());
                }
                Action::SetTimer {
                    id,
                    after_ms,
                    kind: TimerKind::Poll,
                } => {
                    self.poll_delays.push(*after_ms);
                    self.queue.push_back(Event::Timer { id: *id });
                }
                Action::UploadDirtyChunks { op, complete, .. } => {
                    self.complete_passes.push(*complete);
                    self.queue.push_back(Event::UploadsDone {
                        op: *op,
                        result: UploadResult::Done { held: 0 },
                    });
                }
                Action::Publish { op, .. } | Action::FollowHead { op } => {
                    self.queue
                        .push_back(Event::PublishDone { op: *op, ok: true });
                }
                Action::S3 { op, req } => {
                    let result = match req {
                        S3Op::SegmentPut { .. } if self.fail_puts > 0 => {
                            self.fail_puts -= 1;
                            S3Result::SegmentPut(Err(CasFailure::Failed("injected".into())))
                        }
                        S3Op::SegmentPut { .. } => S3Result::SegmentPut(Ok(())),
                        S3Op::SegmentRun { from, .. }
                            if self.segment.as_ref().is_some_and(|(s, _)| s == from) =>
                        {
                            let (seq, payload) = self.segment.take().expect("checked");
                            S3Result::SegmentRun(Ok(vec![(seq, payload)]))
                        }
                        S3Op::SegmentRun { .. } => S3Result::SegmentRun(Ok(Vec::new())),
                        S3Op::SegmentGap { .. } => S3Result::SegmentGap(Ok(None)),
                        S3Op::HeartbeatRead => S3Result::Heartbeats(Ok(Vec::new())),
                        S3Op::InboxRun { .. } => S3Result::InboxRun(Ok(Vec::new())),
                        _ => continue,
                    };
                    self.queue.push_back(Event::S3 { op: *op, result });
                }
                _ => {}
            }
        }
    }

    /// Steps `h` with `event`, keeping what comes out.
    fn step(&mut self, h: &mut Harness, event: Event) -> Vec<Action> {
        let out = h.step(event);
        self.absorb(&out);
        out
    }

    /// Processes up to `steps` queued events; it stops after the step of a
    /// failed segment PUT (the round that ship ended is the last thing it
    /// ran).
    fn run(&mut self, h: &mut Harness, steps: usize) {
        for _ in 0..steps {
            let Some(event) = self.queue.pop_front() else {
                break;
            };
            let failed_put = matches!(
                &event,
                Event::S3 {
                    result: S3Result::SegmentPut(Err(_)),
                    ..
                }
            );
            let out = h.step(event);
            self.absorb(&out);
            if failed_put {
                break;
            }
        }
    }

    fn answer(&self, op: OpId) -> Option<&Result<ControlOk, String>> {
        self.answers.get(&op)
    }
}

const BARRIER: OpId = OpId(1 << 50);

/// Whether the barrier `op` is answered `Done`.
fn is_done(d: &Drive, op: OpId) -> bool {
    matches!(d.answer(op), Some(Ok(ControlOk::Done)))
}

/// The error of the barrier `op`, if it failed.
fn failed_with(d: &Drive, op: OpId) -> Option<&str> {
    match d.answer(op) {
        Some(Err(error)) => Some(error.as_str()),
        _ => None,
    }
}

/// Admits a forwarded barrier on `h` and lets rounds run until it has been
/// through the journal phase: on a node with nothing in its journal, a few
/// rounds.
fn admitted(h: &mut Harness, d: &mut Drive, op: OpId) {
    d.step(h, forwarded_barrier(op, Some(ROOT_INO)));
    d.run(h, 300);
}

/// U8: a forwarded barrier, one live shadow, an empty journal, is not done
/// at a round's end; it is done once a segment carrying the rid's
/// `Completed` is applied.
#[test]
fn u8_barrier_waits_for_the_shadows_completion_in_the_log() {
    let (mut h, ex) = requester_with_shadows(&["a"]);
    let mut d = Drive::default();
    admitted(&mut h, &mut d, BARRIER);
    assert!(
        h.core.stats.rounds_completed >= 2,
        "rounds ran: {}",
        h.core.stats.rounds_completed
    );
    assert!(
        d.answer(BARRIER).is_none(),
        "the barrier answered before the log carried the write: {:?}",
        d.answer(BARRIER)
    );
    assert_eq!(h.core.barriers.len(), 1, "still waiting");
    d.supply(1, segment(&ex[0].records));
    d.run(&mut h, 300);
    assert!(is_done(&d, BARRIER), "{:?}", d.answer(BARRIER));
    assert!(h.core.barriers.is_empty());
    assert_eq!(h.core.stats.barriers_forwarded_waited, 1);
    let entry = h.meta.completed_entry(ex[0].rid).unwrap();
    assert!(
        matches!(
            entry,
            Some((constellation_meta::CompletedOutcome::Executed { .. }, 0))
        ),
        "the log's row: {entry:?}"
    );
}

/// U8b: the same with this node's own op carried by the holder's stream
/// first and adopted as the reply (`StreamedOwn`).
#[test]
fn u8b_barrier_waits_for_a_streamed_own_op() {
    let mut seq = Sequencer::new();
    let e = seq.exec("a");
    let mut h = Harness::new(2);
    h.meta
        .install_streamed(1, 1, 1, e.records.len() as u64, &e.records)
        .expect("the stream installs the transaction");
    assert!(
        h.meta.adopt_streamed(e.rid, &e.op, &LockTag::NONE).unwrap(),
        "the reply adopts it"
    );
    let live = h.meta.forwarded_awaiting_log().unwrap();
    assert_eq!(
        live,
        vec![(e.rid, constellation_meta::FwdKind::StreamedOwn)]
    );
    let mut d = Drive::default();
    admitted(&mut h, &mut d, BARRIER);
    assert!(
        d.answer(BARRIER).is_none(),
        "answered before the log carried it: {:?}",
        d.answer(BARRIER)
    );
    d.supply(1, segment(&e.records));
    d.run(&mut h, 300);
    assert!(is_done(&d, BARRIER), "{:?}", d.answer(BARRIER));
}

/// A refused replay's record names the inodes the op mutates.
fn strand_and_refuse(h: &mut Harness, rid: Rid, d: &mut Drive) {
    let stranded = Replica::strand_below_epoch(&h.meta, 2).unwrap();
    assert_eq!(stranded.shadows, 1, "the shadow was rolled back");
    let queue = h.meta.pending_replays().unwrap();
    assert_eq!(queue.len(), 1);
    assert!(queue[0].acked, "its client was answered");
    assert_eq!(queue[0].rid, rid);
    let mut out = Vec::new();
    h.core.on_replay_outcome(
        h.clk(),
        queue[0].queue_seq,
        rid,
        Some(MutateOutcome::Errno(Code::Invalid)),
        &h.meta,
        &mut out,
    );
    assert!(
        out.iter().any(|a| matches!(a, Action::ConflictCopy { .. })),
        "the refused replay starts its conflict copy: {out:?}"
    );
    d.absorb(&out);
}

/// U8c: a shadow stranded after admission whose replay ended as a conflict
/// copy fails the barrier with P1; so does one the log refused.
#[test]
fn u8c_a_replay_that_became_a_conflict_copy_fails_the_barrier() {
    let (mut h, ex) = requester_with_shadows(&["a"]);
    let mut d = Drive::default();
    admitted(&mut h, &mut d, BARRIER);
    assert!(d.answer(BARRIER).is_none(), "{:?}", d.answer(BARRIER));
    strand_and_refuse(&mut h, ex[0].rid, &mut d);
    d.run(&mut h, 300);
    let error = failed_with(&d, BARRIER)
        .unwrap_or_else(|| panic!("the barrier did not fail: {:?}", d.answer(BARRIER)));
    assert!(error.starts_with(P1), "{error}");
    // A divergence record keeps the rid only: the text names both kinds.
    assert!(
        error.ends_with(": refused or conflict copy)"),
        "the text of a divergence record: {error}"
    );
    assert!(h.core.barriers.is_empty());
}

#[test]
fn u8c_a_write_the_log_refused_fails_the_barrier() {
    let (mut h, ex) = requester_with_shadows(&["a"]);
    let mut d = Drive::default();
    admitted(&mut h, &mut d, BARRIER);
    assert!(d.answer(BARRIER).is_none(), "{:?}", d.answer(BARRIER));
    d.supply(
        1,
        segment(&[LogRecord::Refused {
            rid: ex[0].rid,
            code: Code::Invalid,
        }]),
    );
    d.run(&mut h, 300);
    let error = failed_with(&d, BARRIER)
        .unwrap_or_else(|| panic!("the barrier did not fail: {:?}", d.answer(BARRIER)));
    assert!(error.starts_with(P1), "{error}");
}

/// An attempt that did not finish the copy leaves the entry queued.
#[test]
fn an_unfinished_conflict_copy_keeps_its_entry() {
    let (mut h, ex) = requester_with_shadows(&["a"]);
    let mut d = Drive::default();
    strand_and_refuse(&mut h, ex[0].rid, &mut d);
    let queue = h.meta.pending_replays().unwrap();
    let mut out = Vec::new();
    h.core
        .on_conflict_copy_done(h.clk(), queue[0].queue_seq, false, &h.meta, &mut out);
    assert_eq!(h.meta.pending_replays().unwrap().len(), 1);
}

/// U8c2: the strand came before the fsync. (a) The acknowledged replay is
/// pending at admission, so it is in the barrier's snapshot; it is refused
/// before a round has ended, and the barrier fails.
#[test]
fn u8c2_a_replay_pending_at_admission_is_waited_for() {
    let (mut h, ex) = requester_with_shadows(&["a"]);
    let stranded = Replica::strand_below_epoch(&h.meta, 2).unwrap();
    assert_eq!(stranded.shadows, 1);
    let mut d = Drive::default();
    // No inode: only the rid in the snapshot can fail it.
    d.step(&mut h, forwarded_barrier(BARRIER, None));
    assert!(d.answer(BARRIER).is_none(), "{:?}", d.answer(BARRIER));
    let queue = h.meta.pending_replays().unwrap();
    assert!(queue[0].acked);
    let mut out = Vec::new();
    h.core.on_replay_outcome(
        h.clk(),
        queue[0].queue_seq,
        ex[0].rid,
        Some(MutateOutcome::Errno(Code::Invalid)),
        &h.meta,
        &mut out,
    );
    d.absorb(&out);
    d.run(&mut h, 300);
    let error = failed_with(&d, BARRIER)
        .unwrap_or_else(|| panic!("the barrier did not fail: {:?}", d.answer(BARRIER)));
    assert!(error.starts_with(P1), "{error}");
}

/// U8c2 (b): the replay settled before any barrier was admitted: the
/// divergence is on record for the inode, the first barrier on it reports
/// it and removes the record, the next one is clean.
#[test]
fn u8c2_a_divergence_settled_before_admission_is_reported_once() {
    let (mut h, ex) = requester_with_shadows(&["a"]);
    let mut d = Drive::default();
    strand_and_refuse(&mut h, ex[0].rid, &mut d);
    // The conflict copy is made and the entry forgotten.
    let queue = h.meta.pending_replays().unwrap();
    let mut out = Vec::new();
    h.core
        .on_conflict_copy_done(h.clk(), queue[0].queue_seq, true, &h.meta, &mut out);
    assert!(h.meta.pending_replays().unwrap().is_empty());
    d.absorb(&out);
    d.step(&mut h, forwarded_barrier(BARRIER, Some(ROOT_INO)));
    d.run(&mut h, 300);
    let error = failed_with(&d, BARRIER)
        .unwrap_or_else(|| panic!("the barrier did not fail: {:?}", d.answer(BARRIER)));
    assert!(error.starts_with(P1), "{error}");
    let second = OpId(BARRIER.0 + 1);
    d.step(&mut h, forwarded_barrier(second, Some(ROOT_INO)));
    d.run(&mut h, 300);
    assert!(
        is_done(&d, second),
        "the divergence is reported once: {:?}",
        d.answer(second)
    );
}

/// The directory that [`stranded_own`] makes.
const MADE: u64 = (2 << 40) | 1;

/// A row that node 2 ran alone as the holder, stranded by the next tenure: its entry in
/// the replay queue. Its reply never left unless `answered`.
fn stranded_own(answered: bool) -> (Harness, Rid, u64) {
    let h = Harness::new(2);
    h.meta.set_holder_epoch(1);
    let rid = Rid {
        node: 2,
        incarnation: 1,
        seq: 1,
    };
    let op = MutateOp::Mkdir {
        parent: ROOT_INO,
        name: "a".into(),
        ino: MADE,
        mode: 0o755,
        uid: 0,
        gid: 0,
    };
    // (A row that a holder with peers was told is committed is kept as a copy.)
    let class = constellation_meta::PendingClass::set(constellation_meta::RowCommit::LONE);
    constellation_meta::execute_mutate(&h.meta, &op, Some(rid)).unwrap();
    drop(class);
    h.meta.set_holder_epoch(0);
    let stranded = Replica::strand_below_epoch(&h.meta, 2).unwrap();
    assert_eq!(stranded.locals, 1);
    let queued = h.meta.pending_replays().unwrap()[0].queue_seq;
    if !answered {
        h.meta.mark_replay_unacked(queued).unwrap();
    }
    (h, rid, queued)
}

/// U8c3: the same for an op that this node answered itself, as the holder, and whose
/// row its tenure did not ship: refused while a barrier waits for it, or before. One
/// whose reply never left is nobody's to hear of.
#[test]
fn u8c3_a_refused_replay_of_an_own_answer_fails_the_barrier_once() {
    for (waiting, answered) in [(true, true), (false, true), (true, false), (false, false)] {
        let case = format!("waiting {waiting}, answered {answered}");
        let (mut h, rid, queued) = stranded_own(answered);
        let mut d = Drive::default();
        if waiting {
            d.step(&mut h, forwarded_barrier(BARRIER, Some(ROOT_INO)));
            assert!(d.answer(BARRIER).is_none(), "{case}");
        }
        let mut out = Vec::new();
        let refused = Some(MutateOutcome::Errno(Code::Exists));
        h.core
            .on_replay_outcome(h.clk(), queued, rid, refused, &h.meta, &mut out);
        h.core
            .on_conflict_copy_done(h.clk(), queued, true, &h.meta, &mut out);
        d.absorb(&out);
        // (For whoever has it open, in every `--fsync-mode`.)
        for ino in [ROOT_INO, MADE] {
            let told = h.meta.locks().error_seq(ino) > 0;
            assert_eq!(told, answered, "{case}, inode {ino}");
        }
        if !waiting {
            d.step(&mut h, forwarded_barrier(BARRIER, Some(ROOT_INO)));
        }
        d.run(&mut h, 300);
        let first = d.answer(BARRIER).expect("the barrier ends");
        match first {
            Ok(_) => assert!(!answered, "{case}"),
            Err(error) => assert!(answered && error.starts_with(P1), "{case}: {error}"),
        }
        let second = OpId(BARRIER.0 + 1);
        d.step(&mut h, forwarded_barrier(second, Some(ROOT_INO)));
        d.run(&mut h, 300);
        assert!(is_done(&d, second), "{case}: {:?}", d.answer(second));
    }
}

/// A write that an operator dropped, back at its writer: the holder answers the replay
/// with the refusal before this node's log has it. What never reached S3 is to be
/// looked for before the copy is made. Any other refusal asks for no look.
/// Fails before: nothing was noted, and the copy could name a chunk that is nowhere.
#[test]
fn a_drop_told_as_an_answer_is_noted_for_the_copy() {
    for code in [constellation_meta::DROPPED_CODE, Code::ReadOnly] {
        let mut h = Harness::new(2);
        let rid = Rid {
            node: 2,
            incarnation: 1,
            seq: 40,
        };
        let chunk = replicix_chunkfmt::ChunkHash::of(b"mine");
        h.meta.add_pending_upload(&chunk, MADE).unwrap();
        let write = MutateOp::SetManifest {
            ino: MADE,
            base_manifest: None,
            manifest: b"written".to_vec(),
            size: 4,
            mtime_ns: None,
            ctime_ns: None,
        };
        h.meta
            .queue_replay(rid, &write, &Default::default())
            .unwrap();
        let queued = h.meta.pending_replays().unwrap()[0].queue_seq;
        let mut out = Vec::new();
        let answer = Some(MutateOutcome::Errno(code));
        h.core
            .on_replay_outcome(h.clk(), queued, rid, answer, &h.meta, &mut out);
        assert!(
            out.iter().any(|a| matches!(a, Action::ConflictCopy { .. })),
            "{out:?}"
        );
        let noted = h.meta.replay_given_up(queued).unwrap();
        let wanted = (code == constellation_meta::DROPPED_CODE).then_some(vec![chunk]);
        assert_eq!(noted.map(|given_up| given_up.lost), wanted);
    }
}

/// A dropped write is back at its writer, and since the drop the file was written by
/// another node, or is gone, or another file has its name. The writer's change never
/// runs again: first its rid is settled, then its content becomes a conflict copy.
/// Fails before: this node, the next holder, ran it over what the file has now.
#[test]
fn a_dropped_write_never_runs_over_what_came_after_it() {
    let set = |manifest: &[u8]| LogRecord::WriteManifest {
        ino: MADE,
        base_manifest: None,
        manifest: manifest.to_vec(),
        size: 4,
        time_ns: 5,
        mtime_ns: 5,
    };
    let made = |ino| LogRecord::Create {
        parent: ROOT_INO,
        name: "a".into(),
        ino,
        mode: 0o644,
        uid: 0,
        gid: 0,
        time_ns: 1,
    };
    let gone = LogRecord::Unlink {
        parent: ROOT_INO,
        name: "a".into(),
        time_ns: 6,
    };
    let since = [
        vec![set(b"theirs")],
        vec![gone.clone()],
        vec![gone, made(MADE + 1)],
    ];
    for since in since {
        let mut h = Harness::new(2);
        h.meta.set_node_prefix(2).unwrap();
        let rid = Rid {
            node: 2,
            incarnation: 1,
            seq: 40,
        };
        let write = MutateOp::SetManifest {
            ino: MADE,
            base_manifest: None,
            manifest: b"mine".to_vec(),
            size: 4,
            mtime_ns: None,
            ctime_ns: None,
        };
        let dropped = LogRecord::DropHeld {
            ino: MADE,
            chunks: vec![replicix_chunkfmt::ChunkHash::of(b"mine")],
            rolled_back: vec![((1, 9), Some(rid))],
            fills: Vec::new(),
            queued: Vec::new(),
        };
        let apply = |h: &Harness, seq, records: &[LogRecord]| {
            // (A drop needs its row's number, which is above what it names.)
            let is_drop = |r: &LogRecord| matches!(r, LogRecord::DropHeld { .. });
            let rows: Vec<u64> = match records.iter().any(is_drop) {
                true => (10..).take(records.len()).collect(),
                false => Vec::new(),
            };
            Replica::apply_segment(&h.meta, seq, 1, 0, &rows, &[], records).unwrap();
        };
        apply(&h, 1, &[made(MADE)]);
        h.meta
            .queue_replay(rid, &write, &Default::default())
            .unwrap();
        apply(&h, 2, &[dropped]);
        apply(&h, 3, &since);
        let now = (
            constellation_meta::MetaStore::manifest(&h.meta, MADE).unwrap(),
            name_in_root(&h, "a"),
        );

        h.meta.set_holder_epoch(2);
        let mut out = Vec::new();
        h.core
            .replay_queue_locally(h.clk(), &h.meta, &mut out)
            .unwrap();
        h.meta.set_holder_epoch(0);
        let run = constellation_meta::MetaStore::manifest(&h.meta, MADE).unwrap();
        assert_eq!(run, now.0, "it ran again: {out:?}");
        let code = constellation_meta::DROPPED_CODE;
        apply(&h, 4, &[LogRecord::Refused { rid, code }]);
        let mut out = Vec::new();
        h.core.on_drain_tick(h.clk(), &h.meta, &mut out);
        let copies = (out.iter())
            .filter(|a| matches!(a, Action::ConflictCopy { .. }))
            .count();
        assert_eq!(copies, 1, "{out:?}");
        assert_eq!(h.meta.pending_replays().unwrap()[0].op, write);
        let then = (
            constellation_meta::MetaStore::manifest(&h.meta, MADE).unwrap(),
            name_in_root(&h, "a"),
        );
        assert_eq!(then, now);
    }
}

fn name_in_root(h: &Harness, name: &str) -> Option<u64> {
    h.meta.lookup(ROOT_INO, name).unwrap().map(|attr| attr.ino)
}

/// U8c4: a refusal for a lock grant that had ended makes a conflict copy, whoever heard
/// of the op. Only one who was told that it is done is told that it was lost.
#[test]
fn u8c4_an_op_nobody_was_answered_for_is_not_reported_lost() {
    for answered in [true, false] {
        let (mut h, rid, _) = stranded_own(answered);
        let refused = [LogRecord::Refused {
            rid,
            code: super::super::client::LAPSED_CODE,
        }];
        Replica::apply_segment(&h.meta, 1, 2, 0, &[], &[], &refused).unwrap();
        let mut out = Vec::new();
        h.core.on_drain_tick(h.clk(), &h.meta, &mut out);
        assert!(
            out.iter().any(|a| matches!(a, Action::ConflictCopy { .. })),
            "premise, answered {answered}: {out:?}"
        );
        let told = h.meta.locks().error_seq(ROOT_INO) > 0;
        assert_eq!(told, answered);
        let recorded = h.meta.take_fwd_diverged(Some(ROOT_INO), &[]).unwrap();
        assert_eq!(recorded, answered.then_some(rid));
    }
}

/// U8c5: an op whose reply never left runs again when its client asks once more, and
/// that client is told that it is done. Taken back a second time, it is reported.
#[test]
fn u8c5_an_op_answered_at_its_second_run_is_reported_lost() {
    let (mut h, rid, first) = stranded_own(false);
    let queued = h.meta.pending_replays().unwrap().remove(0);
    assert!(queued.foreign, "premise: marked as not answered");
    h.meta.set_holder_epoch(2);
    let class = constellation_meta::PendingClass::set(constellation_meta::RowCommit::LONE);
    constellation_meta::execute_mutate(&h.meta, &queued.op, Some(rid)).unwrap();
    drop(class);
    h.meta.set_holder_epoch(0);
    let stranded = Replica::strand_below_epoch(&h.meta, 3).unwrap();
    assert_eq!(stranded.locals, 1);
    let queue = h.meta.pending_replays().unwrap();
    assert_eq!((queue.len(), queue[0].queue_seq), (1, first));
    let refused = Some(MutateOutcome::Errno(Code::Exists));
    let mut out = Vec::new();
    h.core
        .on_replay_outcome(h.clk(), first, rid, refused, &h.meta, &mut out);
    assert!(h.meta.locks().error_seq(MADE) > 0);
    let recorded = h.meta.take_fwd_diverged(Some(MADE), &[]).unwrap();
    assert_eq!(recorded, Some(rid));
}

/// U8d: a hint whose rid the log executed fails P1; with its refusal the
/// barrier is done.
#[test]
fn u8d_a_hint_judged_by_its_refusal() {
    for executed in [true, false] {
        let mut seq = Sequencer::new();
        let e = seq.exec("a");
        let mut h = Harness::new(2);
        // The hint stays outstanding until the log reaches position 100.
        let at = constellation_meta::Position {
            seq: 100,
            ..constellation_meta::Position::ZERO
        };
        let installed = h
            .meta
            .install_hint_committed(Some(e.rid), &e.records, at, 1, 0, false)
            .expect("install the hint");
        assert!(installed.installed(), "{installed:?}");
        assert_eq!(
            h.meta.forwarded_awaiting_log().unwrap(),
            vec![(e.rid, constellation_meta::FwdKind::Hint)]
        );
        let mut d = Drive::default();
        admitted(&mut h, &mut d, BARRIER);
        assert!(d.answer(BARRIER).is_none(), "{:?}", d.answer(BARRIER));
        let delivered = if executed {
            segment(&e.records)
        } else {
            segment(&[LogRecord::Refused {
                rid: e.rid,
                code: Code::Exists,
            }])
        };
        d.supply(1, delivered);
        d.run(&mut h, 300);
        if executed {
            let error = failed_with(&d, BARRIER)
                .unwrap_or_else(|| panic!("the barrier did not fail: {:?}", d.answer(BARRIER)));
            assert!(error.starts_with(P1), "{error}");
        } else {
            assert!(is_done(&d, BARRIER), "{:?}", d.answer(BARRIER));
        }
    }
}

/// U8e: the snapshot is fixed at admission: a shadow installed afterwards
/// does not delay the barrier.
#[test]
fn u8e_a_shadow_installed_after_admission_does_not_join_the_snapshot() {
    let (mut h, mut seq, ex) = requester_and_sequencer(&["a"]);
    let mut d = Drive::default();
    admitted(&mut h, &mut d, BARRIER);
    assert!(d.answer(BARRIER).is_none(), "{:?}", d.answer(BARRIER));
    let later = seq.exec("b");
    assert!(h
        .meta
        .install_shadow(later.rid, 1, &later.op, &later.records)
        .unwrap()
        .installed());
    d.supply(1, segment(&ex[0].records));
    d.run(&mut h, 300);
    assert!(
        is_done(&d, BARRIER),
        "the later shadow delayed the barrier: {:?}",
        d.answer(BARRIER)
    );
    assert_eq!(
        h.meta.forwarded_awaiting_log().unwrap(),
        vec![(later.rid, constellation_meta::FwdKind::Shadow)],
        "the later write is still outstanding"
    );
}

/// U8f: a node with no lease and an empty journal, a forwarded write
/// pending: the barrier is not failed after `BARRIER_ROUNDS` rounds or by
/// the "does not hold the write lease" check; it is done at the segment.
#[test]
fn u8f_a_leaseless_node_waits_past_the_round_bound() {
    let (mut h, ex) = requester_with_shadows(&["a"]);
    let mut d = Drive::default();
    admitted(&mut h, &mut d, BARRIER);
    assert!(
        h.core.stats.rounds_completed > u64::from(super::super::jobs::BARRIER_ROUNDS) + 2,
        "enough rounds ran: {}",
        h.core.stats.rounds_completed
    );
    assert!(d.answer(BARRIER).is_none(), "{:?}", d.answer(BARRIER));
    d.supply(1, segment(&ex[0].records));
    d.run(&mut h, 300);
    assert!(is_done(&d, BARRIER), "{:?}", d.answer(BARRIER));
}

/// U8g: reading the forwarded writes fails: the barrier stays in its first
/// phase, and fails with T1 after `BARRIER_ROUNDS` rounds. Never `Ok`.
#[test]
fn u8g_an_unreadable_snapshot_fails_transiently_and_never_ok() {
    let (mut h, _ex) = requester_with_shadows(&["a"]);
    constellation_meta::fail_forwarded_awaiting_log_on_this_thread_for_tests(1_000);
    let mut d = Drive::default();
    admitted(&mut h, &mut d, BARRIER);
    constellation_meta::fail_forwarded_awaiting_log_on_this_thread_for_tests(0);
    let error = failed_with(&d, BARRIER)
        .unwrap_or_else(|| panic!("the barrier did not fail: {:?}", d.answer(BARRIER)));
    assert!(error.starts_with(T1), "{error}");
    assert!(h.core.barriers.is_empty());
}

/// U8h: a barrier in its second phase survives a deposition (`fail_barriers`).
#[test]
fn u8h_the_forwarded_phase_survives_a_deposition() {
    let (mut h, ex) = requester_with_shadows(&["a"]);
    let mut d = Drive::default();
    admitted(&mut h, &mut d, BARRIER);
    assert!(d.answer(BARRIER).is_none(), "{:?}", d.answer(BARRIER));
    let mut out = Vec::new();
    h.core.deposed(h.clk(), 3, 5, 4, &h.meta, &mut out);
    d.absorb(&out);
    d.run(&mut h, 300);
    assert!(
        d.answer(BARRIER).is_none(),
        "the deposition failed or answered a barrier waiting for the log: {:?}",
        d.answer(BARRIER)
    );
    assert_eq!(h.core.barriers.len(), 1);
    d.supply(1, segment(&ex[0].records));
    d.run(&mut h, 300);
    assert!(is_done(&d, BARRIER), "{:?}", d.answer(BARRIER));
}

/// U8i: the root as requester. Its write went to a placed delegate, which
/// answered on its group; after admission the root appends the delegate's
/// batch, so the rid's `completed` row is nonzero and unshipped. The barrier
/// is not done until the root ships the row (a failed PUT leaves it
/// waiting), and is done when the shipped segment is acknowledged. This test
/// approximates the append by executing the rid here: the same `completed`
/// row (a journal position, unshipped).
#[test]
fn u8i_an_appended_row_counts_once_shipped() {
    let mut seq = Sequencer::new();
    let e = seq.exec("a");
    let mut h = Harness::new(1);
    h.hold(1, None);
    assert!(h
        .meta
        .install_shadow(e.rid, 1, &e.op, &e.records)
        .unwrap()
        .installed());
    let mut d = Drive::default();
    admitted(&mut h, &mut d, BARRIER);
    assert!(d.answer(BARRIER).is_none(), "{:?}", d.answer(BARRIER));
    // The append: the rid completes in this node's own journal.
    let other = MutateOp::Create {
        parent: ROOT_INO,
        name: "appended".into(),
        ino: h.meta.allocate_ino(ROOT_INO).unwrap(),
        mode: 0o644,
        uid: 0,
        gid: 0,
    };
    Replica::execute(&h.meta, &other, Some(e.rid), &LockTag::NONE, h.clk()).unwrap();
    let (outcome, position) = h.meta.completed_entry(e.rid).unwrap().expect("completed");
    assert!(
        matches!(
            outcome,
            constellation_meta::CompletedOutcome::Executed { .. }
        ) && position != 0,
        "a journal position: {position}"
    );
    // The first ship fails: a round ends with the row unshipped.
    d.fail_puts = 1;
    d.step(
        &mut h,
        Event::Control {
            op: OpId(BARRIER.0 + 1),
            req: Control::Nudge,
        },
    );
    d.run(&mut h, 300);
    assert!(
        d.answer(BARRIER).is_none(),
        "answered with the row unshipped: {:?}",
        d.answer(BARRIER)
    );
    // The next ship lands.
    d.run(&mut h, 300);
    assert!(is_done(&d, BARRIER), "{:?}", d.answer(BARRIER));
}

/// U8i, the deposition variant: a deposed node's rows leave its journal
/// unshipped. The barrier is neither done nor failed by that.
#[test]
fn u8i_a_deposed_nodes_unshipped_row_is_not_in_the_bucket() {
    let mut seq = Sequencer::new();
    let e = seq.exec("a");
    let mut h = Harness::new(1);
    h.hold(1, None);
    assert!(h
        .meta
        .install_shadow(e.rid, 1, &e.op, &e.records)
        .unwrap()
        .installed());
    let mut d = Drive::default();
    admitted(&mut h, &mut d, BARRIER);
    assert!(d.answer(BARRIER).is_none(), "{:?}", d.answer(BARRIER));
    let other = MutateOp::Create {
        parent: ROOT_INO,
        name: "appended".into(),
        ino: h.meta.allocate_ino(ROOT_INO).unwrap(),
        mode: 0o644,
        uid: 0,
        gid: 0,
    };
    Replica::execute(&h.meta, &other, Some(e.rid), &LockTag::NONE, h.clk()).unwrap();
    let mut out = Vec::new();
    h.core.deposed(h.clk(), 3, 5, 1, &h.meta, &mut out);
    d.absorb(&out);
    d.run(&mut h, 300);
    assert!(
        d.answer(BARRIER).is_none(),
        "answered for a row the deposition took out of the journal unshipped: {:?}",
        d.answer(BARRIER)
    );
}

/// U8j: 1,000 cancelled barriers leave none waiting, and a waiting
/// second-phase barrier neither spins rounds at zero delay nor asks for a
/// complete upload pass.
#[test]
fn u8j_cancelled_barriers_leave_none_waiting() {
    let (mut h, _ex) = requester_with_shadows(&["a"]);
    let mut d = Drive::default();
    for i in 0..1_000u64 {
        d.step(
            &mut h,
            forwarded_barrier(OpId(BARRIER.0 + i), Some(ROOT_INO)),
        );
    }
    assert_eq!(h.core.barriers.len(), 1_000, "all admitted");
    for i in 1..1_000u64 {
        d.step(
            &mut h,
            Event::Control {
                op: OpId((1 << 51) + i),
                req: Control::BarrierCancel {
                    op: OpId(BARRIER.0 + i),
                },
            },
        );
    }
    assert_eq!(
        h.core.barriers.len(),
        1,
        "cancelled barriers are still waiting"
    );
    d.run(&mut h, 5_000);
    assert!(d.answer(BARRIER).is_none(), "{:?}", d.answer(BARRIER));
    assert!(
        (1..1_000u64).all(|i| d.answer(OpId(BARRIER.0 + i)).is_none()),
        "a cancelled barrier is answered"
    );
    d.forget();
    d.run(&mut h, 500);
    assert!(
        !d.poll_delays.is_empty(),
        "rounds keep running while it waits: {} rounds, {} queued",
        h.core.stats.rounds_completed,
        d.queue.len()
    );
    assert!(
        d.poll_delays.iter().all(|ms| *ms > 0),
        "a barrier waiting for the log made a zero-delay round: {:?}",
        d.poll_delays
    );
    assert!(
        d.complete_passes.iter().all(|complete| !complete),
        "a barrier waiting for the log asked for a complete upload pass"
    );
}

/// U8k: a rid judged in the bucket is not read again, so its `completed` row
/// being pruned (past the retention) while a slower rid is still open does not
/// wedge the barrier. Admit {r1, r2}, apply r1's segment, prune r1's row with
/// the real prune, apply r2's segment: done.
#[test]
fn u8k_a_pruned_completed_row_of_a_judged_rid_does_not_wedge_the_barrier() {
    let (mut h, ex) = requester_with_shadows(&["a", "b"]);
    let mut d = Drive::default();
    admitted(&mut h, &mut d, BARRIER);
    assert!(d.answer(BARRIER).is_none(), "{:?}", d.answer(BARRIER));
    // (The segment carries r1's requester's floor as well: the row's rid is
    // dead, which ADR-88 (DF0) asks of a row the prune drops.)
    let mut records = ex[0].records.clone();
    records.push(LogRecord::RequesterFloor {
        node: ex[0].rid.node,
        incarnation: ex[0].rid.incarnation,
        floor: ex[0].rid.seq,
        pins: Vec::new(),
    });
    d.supply(1, segment(&records));
    d.run(&mut h, 300);
    assert!(
        d.answer(BARRIER).is_none(),
        "r2 is still open: {:?}",
        d.answer(BARRIER)
    );
    let first = h.meta.completed_entry(ex[0].rid).unwrap();
    assert!(
        matches!(
            first,
            Some((constellation_meta::CompletedOutcome::Executed { .. }, 0))
        ),
        "r1 is in the log: {first:?}"
    );
    // Past the retention (r1's rid is dead: its requester's floor reaches it,
    // ADR-88 (DF0)): r1's row goes, r2's, still open, stays.
    let pruned = h.meta.prune_completed(i64::MAX, 900_000).unwrap();
    assert!(pruned >= 1, "pruned {pruned}");
    assert!(
        h.meta.completed_entry(ex[0].rid).unwrap().is_none(),
        "r1's row is gone"
    );
    d.supply(2, segment(&ex[1].records));
    d.run(&mut h, 300);
    assert!(
        is_done(&d, BARRIER),
        "a judged rid was read again: {:?}",
        d.answer(BARRIER)
    );
    assert!(h.core.barriers.is_empty());
}

/// U8i-c: the ship that carries a rid's row is acknowledged after the node
/// was deposed. The row's journal position is then at or below the shipped
/// marker, but a deposed node judges nothing by it: the barrier waits until
/// the log's own row (position 0) is applied.
#[test]
fn u8i_c_a_deposed_nodes_shipped_row_waits_for_the_log() {
    let mut seq = Sequencer::new();
    let e = seq.exec("a");
    let mut h = Harness::new(1);
    h.hold(1, None);
    assert!(h
        .meta
        .install_shadow(e.rid, 1, &e.op, &e.records)
        .unwrap()
        .installed());
    let mut d = Drive::default();
    admitted(&mut h, &mut d, BARRIER);
    assert!(d.answer(BARRIER).is_none(), "{:?}", d.answer(BARRIER));
    let other = MutateOp::Create {
        parent: ROOT_INO,
        name: "appended".into(),
        ino: h.meta.allocate_ino(ROOT_INO).unwrap(),
        mode: 0o644,
        uid: 0,
        gid: 0,
    };
    Replica::execute(&h.meta, &other, Some(e.rid), &LockTag::NONE, h.clk()).unwrap();
    let (_, position) = h.meta.completed_entry(e.rid).unwrap().expect("completed");
    assert_ne!(position, 0, "a journal position");
    // The ship starts: its PUT is in flight (its answer is queued).
    d.step(
        &mut h,
        Event::Control {
            op: OpId(BARRIER.0 + 1),
            req: Control::Nudge,
        },
    );
    let is_put = |event: &Event| {
        matches!(
            event,
            Event::S3 {
                result: S3Result::SegmentPut(Ok(())),
                ..
            }
        )
    };
    for _ in 0..50 {
        if d.queue.iter().any(is_put) {
            break;
        }
        let Some(event) = d.queue.pop_front() else {
            break;
        };
        let out = h.step(event);
        d.absorb(&out);
    }
    assert!(
        d.queue.iter().any(is_put),
        "a segment PUT is in flight: {:?}",
        d.queue
    );
    // The deposition arrives before the PUT's answer.
    let mut out = Vec::new();
    h.core.deposed(h.clk(), 3, 5, 1, &h.meta, &mut out);
    assert!(h.core.lease.lost, "deposed");
    d.absorb(&out);
    // Only the queued answers: the barrier is judged at the ship's ack.
    while let Some(event) = d.queue.pop_front() {
        let ack = is_put(&event);
        let out = h.step(event);
        d.absorb(&out);
        if ack {
            break;
        }
    }
    let marker = h.meta.journal_acked_seq().unwrap();
    assert!(
        marker >= position,
        "the row shipped: marker {marker}, row {position}"
    );
    assert!(
        matches!(h.meta.completed_entry(e.rid).unwrap(), Some((_, p)) if p == position),
        "the row is still this node's own"
    );
    assert!(
        d.answer(BARRIER).is_none(),
        "a deposed node judged a row in the bucket by its shipped marker: {:?}",
        d.answer(BARRIER)
    );
}

/// U8l: a pending acknowledged replay whose refusal the replay forgets as
/// satisfied (an unlink refused ENOENT) counts as done when the log carries
/// that refusal; it is not a divergence.
#[test]
fn u8l_a_replay_refusal_the_replay_forgets_is_done() {
    let mut seq = Sequencer::new();
    let created = seq.exec("a");
    let removed = seq.exec_op(MutateOp::Unlink {
        parent: ROOT_INO,
        name: "a".into(),
    });
    let mut h = Harness::new(2);
    for e in [&created, &removed] {
        assert!(h
            .meta
            .install_shadow(e.rid, 1, &e.op, &e.records)
            .unwrap()
            .installed());
    }
    let stranded = Replica::strand_below_epoch(&h.meta, 2).unwrap();
    assert_eq!(stranded.shadows, 2, "both shadows rolled back");
    let mut d = Drive::default();
    // No inode: only the rids in the snapshot can fail it. Admitted with
    // both replays pending, so both are in it.
    d.step(&mut h, forwarded_barrier(BARRIER, None));
    assert!(d.answer(BARRIER).is_none(), "{:?}", d.answer(BARRIER));
    let queue = h.meta.pending_replays().unwrap();
    assert_eq!(queue.len(), 2);
    assert!(queue.iter().all(|q| q.acked), "its clients were answered");
    let mut out = Vec::new();
    for queued in &queue {
        let outcome = if queued.rid == removed.rid {
            MutateOutcome::Errno(Code::NotFound)
        } else {
            // (Its shadow is installed with the answer.)
            let shadow = h
                .meta
                .install_shadow(created.rid, 2, &created.op, &created.records);
            assert!(shadow.unwrap().installed());
            MutateOutcome::Accepted {
                epoch: 1,
                records: created.records.clone(),
            }
        };
        h.core.on_replay_outcome(
            h.clk(),
            queued.queue_seq,
            queued.rid,
            Some(outcome),
            &h.meta,
            &mut out,
        );
    }
    d.absorb(&out);
    d.run(&mut h, 300);
    assert!(
        h.meta.pending_replays().unwrap().is_empty(),
        "the replays are settled, the refusal forgotten as satisfied"
    );
    assert!(d.answer(BARRIER).is_none(), "{:?}", d.answer(BARRIER));
    // The log carries the root's outcomes: the create, and the unlink's
    // refusal.
    let mut records = created.records.clone();
    records.push(LogRecord::Refused {
        rid: removed.rid,
        code: Code::NotFound,
    });
    d.supply(1, segment(&records));
    d.run(&mut h, 300);
    assert!(
        is_done(&d, BARRIER),
        "a refusal the replay forgets failed the barrier: {:?}",
        d.answer(BARRIER)
    );
}
