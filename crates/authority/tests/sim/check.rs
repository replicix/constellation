//! The end-of-run checks, mirroring `constellation-model`'s properties:
//! `converged_at_quiescence`, `commits_are_log_prefixes`, exactly-once
//! over the log's `Completed { rid }` records, and (in `history.rs`)
//! linearizability.
//!
//! The oracle is the bucket's log replayed from scratch onto a fresh
//! `Meta` through the very same `Replica::apply_segment` the nodes use,
//! with the same epoch fencing — so "the state derived from the durable
//! log" is computed by production code, not by a second implementation.

use super::history::{HistEvt, NsOp, NsRet};
use super::node::CommitRecord;
use constellation_authority::segment::{self, Segment};
use constellation_authority::{BeyondGapClass, BeyondGapNote, Replica, Seq, Stats};
use constellation_fs_core::Ino;
use constellation_meta::{BackupTx, LogRecord, Meta, Rid};
use constellation_store_s3::LogStore;
use object_store::ObjectStore;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

/// A raw `ns` dump: key/value pairs in key order.
pub type Dump = Vec<(Vec<u8>, Vec<u8>)>;

pub struct Oracle {
    pub head: Seq,
    pub final_dump: Dump,
    /// `ns` dumps at the applied positions the commits claim.
    pub at: BTreeMap<Seq, Dump>,
    /// How many applied (unfenced) segments completed each rid.
    pub completed: HashMap<Rid, usize>,
    /// Where in the log each rid completed (segment, record index): the
    /// linearization order of every op that took effect.
    pub completed_at: HashMap<Rid, (u64, usize)>,
    /// Where in the log each refusal a namespace op can get (`ENOENT`,
    /// `EEXIST`) was journaled (segment, record index of its first such
    /// `Refused` row), in the same coordinates as `completed_at`, with the
    /// row's code: the state the sequencer evaluated the op at.
    pub refused_at: HashMap<Rid, ((u64, usize), NsRet)>,
    pub segments: usize,
    pub fenced: usize,
    /// Plan 43 C0: the applied (unfenced) segments, by seq: where each
    /// rid's completion is (I2c's verbatim check reads its epoch, node,
    /// rows, origins and records).
    pub unfenced: BTreeMap<Seq, Arc<Segment>>,
    /// One line per segment, for failure reports.
    pub describe: Vec<String>,
}

pub async fn replay_log(raw: Arc<dyn ObjectStore>, snapshots_at: &BTreeSet<Seq>) -> Oracle {
    let log = LogStore::new(raw);
    let meta = Meta::open_in_memory().expect("oracle meta");
    meta.set_node_prefix(4_000_000).expect("prefix");
    let mut seqs = log.list_segments().await.expect("list segments");
    seqs.sort_unstable();
    let mut max_epoch = 0u64;
    let mut completed: HashMap<Rid, usize> = HashMap::new();
    let mut completed_at: HashMap<Rid, (u64, usize)> = HashMap::new();
    let mut refused_at: HashMap<Rid, ((u64, usize), NsRet)> = HashMap::new();
    let mut at = BTreeMap::new();
    let mut fenced = 0;
    let mut head = 0;
    let mut describe = Vec::new();
    let mut unfenced = BTreeMap::new();
    let mut expected = seqs.first().copied().unwrap_or(1);
    if snapshots_at.contains(&0) {
        at.insert(0, meta.ns_dump().expect("dump"));
    }
    for seq in &seqs {
        assert_eq!(*seq, expected, "the log has a gap before {seq}");
        expected = seq + 1;
        let payload = log.get_segment(*seq).await.expect("segment");
        let seg = segment::decode(&payload).expect("decode");
        describe.push(format!(
            "seq {seq} epoch {} node {} through {} rows {:?} records {:?}",
            seg.epoch,
            seg.node,
            seg.through,
            seg.rows,
            seg.records
                .iter()
                .map(|r| match r {
                    LogRecord::Completed { rid } =>
                        format!("Completed({},{},{})", rid.node, rid.incarnation, rid.seq),
                    LogRecord::Create {
                        parent, name, ino, ..
                    } => format!("Create({parent:#x}/{name},{ino:#x})"),
                    LogRecord::Unlink { parent, name, .. } => format!("Unlink({parent:#x}/{name})"),
                    LogRecord::Rename {
                        parent,
                        name,
                        new_parent,
                        new_name,
                        ..
                    } => format!("Rename({parent:#x}/{name}->{new_parent:#x}/{new_name})"),
                    LogRecord::Refused { rid, code } => format!(
                        "Refused({},{},{};{})",
                        rid.node,
                        rid.incarnation,
                        rid.seq,
                        code.posix_name()
                    ),
                    LogRecord::DelegateNodeEnded { gen, .. } => format!("Ended(g{gen})"),
                    other => format!("{other:?}")
                        .split_whitespace()
                        .next()
                        .unwrap_or("?")
                        .to_string(),
                })
                .collect::<Vec<_>>()
        ));
        if seg.epoch > 0 && seg.epoch < max_epoch {
            fenced += 1;
            Replica::skip_segment(&meta, *seq).expect("skip");
        } else {
            for (i, rec) in seg.records.iter().enumerate() {
                match rec {
                    LogRecord::Completed { rid } => {
                        *completed.entry(*rid).or_default() += 1;
                        completed_at.entry(*rid).or_insert((*seq, i));
                    }
                    // Only the rows the session check judges: `ENOENT` and
                    // `EEXIST`. A frozen epoch's `EROFS` and an abandoned
                    // rid's row are final outcomes too, but no namespace
                    // state explains them, so no return of theirs is placed.
                    LogRecord::Refused { rid, code } => {
                        let ret = match code.posix_name() {
                            "ENOENT" => Some(NsRet::Enoent),
                            "EEXIST" => Some(NsRet::Eexist),
                            _ => None,
                        };
                        if let Some(ret) = ret {
                            refused_at.entry(*rid).or_insert(((*seq, i), ret));
                        }
                    }
                    _ => {}
                }
            }
            Replica::apply_segment(
                &meta,
                *seq,
                seg.epoch,
                seg.through,
                &seg.rows,
                &seg.origins,
                &seg.records,
            )
            .expect("apply");
            max_epoch = max_epoch.max(seg.epoch);
            unfenced.insert(*seq, Arc::new(seg));
        }
        head = *seq;
        if snapshots_at.contains(seq) {
            at.insert(*seq, meta.ns_dump().expect("dump"));
        }
    }
    Oracle {
        head,
        final_dump: meta.ns_dump().expect("dump"),
        at,
        completed,
        completed_at,
        refused_at,
        segments: seqs.len(),
        fenced,
        unfenced,
        describe,
    }
}

/// Directory and file timestamps are set, not merged, by replay
/// (`touch_times_tx`), so a shadow applied ahead of an older segment
/// leaves a different mtime/ctime than the plain replay does — a known
/// relaxation plan 30 §M12 turns into a max-merge. The checks compare
/// namespace content with times zeroed.
fn mask_times(k: &[u8], v: &[u8]) -> Vec<u8> {
    use constellation_mtree::record::{DentryRecord, InodeRecord};
    match k.first() {
        Some(1) => {
            if let Ok(mut rec) = InodeRecord::decode(v) {
                rec.attrs.mtime_ns = 0;
                rec.attrs.ctime_ns = 0;
                return rec.encode();
            }
        }
        Some(2) => {
            if let Ok(mut rec) = DentryRecord::decode(v) {
                // A remote dentry (plan 45) holds no times to mask.
                if let Some(attrs) = rec.attrs.as_mut() {
                    attrs.mtime_ns = 0;
                    attrs.ctime_ns = 0;
                }
                return rec.encode();
            }
        }
        _ => {}
    }
    v.to_vec()
}

fn describe_key(k: &[u8]) -> String {
    match k.first() {
        Some(1) if k.len() == 9 => format!(
            "inode {:#x}",
            u64::from_be_bytes(k[1..9].try_into().unwrap())
        ),
        Some(2) if k.len() > 9 => format!(
            "dentry {:#x}/{}",
            u64::from_be_bytes(k[1..9].try_into().unwrap()),
            String::from_utf8_lossy(&k[9..])
        ),
        _ => format!("key {k:?}"),
    }
}

fn first_difference(a: &[(Vec<u8>, Vec<u8>)], b: &[(Vec<u8>, Vec<u8>)]) -> Option<String> {
    let am: BTreeMap<_, _> = a
        .iter()
        .map(|(k, v)| (k.clone(), mask_times(k, v)))
        .collect();
    let bm: BTreeMap<_, _> = b
        .iter()
        .map(|(k, v)| (k.clone(), mask_times(k, v)))
        .collect();
    let mut diffs = Vec::new();
    for (k, v) in &am {
        match bm.get(k) {
            None => diffs.push(format!(
                "{} only on the left (value {:?})",
                describe_key(k),
                v
            )),
            Some(w) if w != v => diffs.push(format!(
                "{} differs (left {:?}, right {:?})",
                describe_key(k),
                v,
                w
            )),
            _ => {}
        }
    }
    for (k, w) in &bm {
        if !am.contains_key(k) {
            diffs.push(format!(
                "{} only on the right (value {:?})",
                describe_key(k),
                w
            ));
        }
    }
    if diffs.is_empty() {
        None
    } else {
        Some(diffs.join("; "))
    }
}

/// Every quiescent live replica equals the log-derived state.
pub fn check_convergence(replicas: &[(u64, Dump)], oracle: &Oracle) -> Result<(), String> {
    for (node, dump) in replicas {
        if let Some(diff) = first_difference(dump, &oracle.final_dump) {
            return Err(format!(
                "node {node} did not converge to the log-derived state at head {}: {diff}",
                oracle.head
            ));
        }
    }
    Ok(())
}

/// Every published state equals the log-derived state at its claimed
/// applied position.
pub fn check_commits(commits: &[CommitRecord], oracle: &Oracle) -> Result<(), String> {
    for c in commits {
        let Some(expected) = oracle.at.get(&c.applied) else {
            return Err(format!(
                "commit {} by node {} claims applied {} which the oracle did not snapshot",
                c.seq, c.node, c.applied
            ));
        };
        if let Some(diff) = first_difference(&c.dump, expected) {
            return Err(format!(
                "commit {} by node {} is not the log prefix at {}: {diff}",
                c.seq, c.node, c.applied
            ));
        }
    }
    Ok(())
}

/// What [`check_dropped_are_kept`] found of the answered changes that are not
/// in the log and that no node stores.
#[derive(Debug, Default)]
pub struct Dropped {
    /// Taken by a power loss: a node's own unsynced rows are gone with it,
    /// and not judged here.
    pub power_lost_unkept: usize,
    /// Refused on replay and kept as a conflict copy.
    pub kept_as_copy: usize,
    /// Unlinks refused `ENOENT`: the name is gone, as answered.
    pub unlinks_already_gone: usize,
    /// Refused on replay with no copy made (`recovery::conflict_copy` makes
    /// none of a rename or an exchange), by kind: nothing keeps them.
    pub refused_without_copy: BTreeMap<&'static str, Vec<Rid>>,
}

/// An answered change that is not in the log and that no node still stores as
/// what it was (journal, tail, copy, replay queue) was dropped: some node must
/// then keep it. `refused_replays`: the rids whose replay was refused and
/// went to the conflict copy; a change that is gone for any other reason has
/// no excuse here.
pub fn check_dropped_are_kept(
    events: &[HistEvt],
    lost_on_power_loss: &std::collections::HashSet<Rid>,
    oracle: &Oracle,
    stored: &std::collections::HashSet<Rid>,
    aside: &std::collections::HashSet<Rid>,
    refused_replays: &std::collections::HashSet<Rid>,
    // Whether the directory a name lives in is there. The clients make and
    // remove no directories, so one there at the end was there all along.
    parent_present: &dyn Fn(&str) -> bool,
) -> Result<Dropped, String> {
    let ops: HashMap<Rid, &NsOp> = events
        .iter()
        .filter_map(|e| match e {
            HistEvt::Invoke { rid, op, .. } => Some((*rid, op)),
            HistEvt::Return { .. } => None,
        })
        .collect();
    let mut gone: Vec<Rid> = events
        .iter()
        .filter_map(|e| match e {
            HistEvt::Return {
                rid,
                ret: NsRet::Ok,
                ..
            } => Some(*rid),
            _ => None,
        })
        .filter(|rid| {
            oracle.completed.get(rid).copied().unwrap_or(0) == 0
                && !stored.contains(rid)
                && !aside.contains(rid)
        })
        .collect();
    // The lowest unexplained rid is reported: the same text on every run.
    gone.sort_unstable();
    let mut found = Dropped::default();
    for rid in gone {
        let refused = oracle.refused_at.get(&rid).map(|(_, ret)| *ret);
        let replay_refused = refused_replays.contains(&rid);
        // Open (ADR-140): a rename or exchange refused on replay was
        // answered and takes no effect, and gets no copy. That class is
        // counted here and printed by the caller, not asserted: main loses
        // the same requests, and ADR-105, which keeps them as records, turns
        // the assertion on. It is told apart by its cause, the refused
        // replay; the same change gone any other way is red.
        let without_copy = match (ops.get(&rid), refused) {
            (Some(NsOp::Create(_) | NsOp::Link(..)), _) if replay_refused => {
                found.kept_as_copy += 1;
                continue;
            }
            // `unlink` answers `ENOENT` for a missing dentry and nothing
            // else (another file under the name is unlinked, a directory is
            // `EISDIR`). A missing parent is a missing dentry too, and is
            // not "gone, as answered": the parent must be there.
            (Some(NsOp::Unlink(name)), Some(NsRet::Enoent)) if parent_present(name) => {
                found.unlinks_already_gone += 1;
                continue;
            }
            (Some(NsOp::Rename(..)), Some(_)) if replay_refused => Some("rename"),
            (Some(NsOp::Exchange(..)), Some(_)) if replay_refused => Some("exchange"),
            _ => None,
        };
        if let Some(kind) = without_copy {
            found
                .refused_without_copy
                .entry(kind)
                .or_default()
                .push(rid);
        } else if lost_on_power_loss.contains(&rid) {
            found.power_lost_unkept += 1;
        } else {
            return Err(format!(
                "rid {rid:?} returned success, is not in the log, and no node keeps it"
            ));
        }
    }
    Ok(found)
}

/// No rid completes twice in the log; an op that returned success
/// completed exactly once; an op refused with an errno never completed.
/// Tentative ops are exempt from the "exactly" part (their replay may
/// still be pending, or became a conflict copy) but never from "at most
/// once". `lost_on_power_loss`: the rids of the crashed node's own clients
/// whose rows a power loss took from its journal (`Keep::Synced`), answered
/// from the OS buffers before it: ack=local's accepted loss (ADR-87: a node's
/// own unshipped writes can be lost on power loss, another node's never).
/// Such a rid may have returned success and completed nowhere.
pub fn check_exactly_once(
    returned: &[(Rid, NsRet)],
    tentative: &std::collections::HashSet<Rid>,
    lost_on_power_loss: &std::collections::HashSet<Rid>,
    oracle: &Oracle,
    converged: bool,
) -> Result<usize, String> {
    let mut excused = 0usize;
    // The lowest such rid, so the text does not depend on the map's hash
    // order.
    if let Some((rid, n)) = oracle
        .completed
        .iter()
        .filter(|(_, n)| **n > 1)
        .min_by_key(|(rid, _)| **rid)
    {
        return Err(format!("rid {rid:?} completed {n} times in the log"));
    }
    if !converged {
        return Ok(excused);
    }
    for (rid, ret) in returned {
        let n = oracle.completed.get(rid).copied().unwrap_or(0);
        // Plan 43 C2: a settled op never takes effect, tentative or not.
        if *ret == NsRet::Abandoned && n != 0 {
            return Err(format!(
                "rid {rid:?} was settled (Abandoned) but completed {n} times in the log"
            ));
        }
        if tentative.contains(rid) {
            continue;
        }
        match ret {
            NsRet::Ok if n == 0 && lost_on_power_loss.contains(rid) => excused += 1,
            NsRet::Ok if n != 1 => {
                return Err(format!(
                    "rid {rid:?} returned success but completed {n} times in the log"
                ))
            }
            NsRet::Eexist | NsRet::Enoent if n != 0 => {
                return Err(format!(
                    "rid {rid:?} was refused ({ret:?}) but completed {n} times in the log"
                ))
            }
            NsRet::Erofs if n != 0 => {
                return Err(format!(
                    "rid {rid:?} was refused (Erofs) but completed {n} times in the log"
                ))
            }
            _ => {}
        }
    }
    Ok(excused)
}

/// No client is told "in doubt" (`EIO`) for a rid whose outcome the
/// answering node already had: its completion was in an unfenced log
/// segment at or below the log sequence that node's replica had applied
/// when it answered. (An op accepted by a holder that then stalled, and
/// whose requester took the lease over, used to wait out its deadline
/// for a log that already carried it — or carried it through the
/// successor's own ship — and answer in doubt.)
pub fn check_in_doubt_answers(
    answers: &[(u64, Rid, Seq, u64)],
    oracle: &Oracle,
) -> Result<(), String> {
    for (node, rid, applied, _) in answers {
        if let Some((seq, _)) = oracle.completed_at.get(rid) {
            if *seq <= *applied {
                return Err(format!(
                    "node {node} answered rid {rid:?} in doubt with its completion already \
                     applied (log seq {seq} <= applied {applied}): a client was told EIO for \
                     a write that had landed"
                ));
            }
        }
    }
    Ok(())
}

/// Plan 43 C2 (§5.3 item 5, the coder spec's §7.1 item 6): a client told its
/// op was settled (`Abandoned`, the settled `EIO`) for a rid the log
/// completes, at any position: "failed" turned out to mean "not yet". (The
/// unsettled `EIO`, `InDoubt`, keeps [`no_late_landing`]'s weaker check.)
/// One description per rid.
pub fn no_settled_landing(acks: &[super::oracle::AckEntry], oracle: &Oracle) -> Vec<String> {
    let mut seen = BTreeSet::new();
    acks.iter()
        .filter(|a| !a.reply && a.kind == super::oracle::OutcomeKind::Abandoned)
        .filter(|a| seen.insert(a.rid))
        .filter_map(|a| {
            let at = oracle.completed_at.get(&a.rid)?;
            Some(format!(
                "I4: rid {:?} answered Abandoned on node {} at t={} ms but completed at {at:?}",
                a.rid, a.node, a.at_ms
            ))
        })
        .collect()
}

/// Plan 43 I4 `unacked_fails_never_lands_late`: a client told `EIO` (the
/// first in-doubt answer for the rid) for an op that then lands in the log
/// after an op its node invoked later — "failed" turned out to mean "not
/// yet". Returns the number of distinct rids that landed late and a
/// description of each.
///
/// The first `InDoubt` answer is the one the application sees (production
/// answers `EIO` at once and the application moves on), so it is the one
/// judged. The sim's `marker_writer` instead submits an in-doubt rid again
/// (the I2(b) dedup probe), and the resubmission's execution is the
/// client's own retry, not a late landing of the original: a rid the same
/// client submitted again after its first in-doubt answer (`submits`:
/// `(rid, tick)` of every client submission) is exempt. The unsettled `EIO`
/// itself stays counted by the sim's other checks.
///
/// A rid in `dropped` (`repair drop-held` rolled it back; value: the highest
/// log segment that had landed when the drop ran) whose completion is in a
/// later segment is the operator's replay landing when the operator acts, not
/// when the protocol does: exempt, as I5 excuses a dropped rid whose effect
/// survives. One completed in a segment at or before that mark was completed
/// by the protocol (a deposed holder's successor, from the tail): judged.
///
/// `overtakes(r, r2)`: whether `r2` may land before `r`, which ran once and
/// before its answer ([`LandedKeys::may_overtake`]). Every later op that
/// landed first is asked about, not only the first one found.
/// No longer seen: an op that ran before its `EIO`, its outcome not yet with
/// the requester, landing behind later ops that share nothing with it (also
/// one that rests on a read of it).
pub fn no_late_landing(
    in_doubt: &[(u64, Rid, Seq, u64)],
    invokes: &[(Rid, u64)],
    submits: &[(Rid, u64)],
    dropped: &BTreeMap<Rid, Seq>,
    oracle: &Oracle,
    overtakes: &dyn Fn(&Rid, &Rid) -> bool,
) -> (usize, Vec<String>) {
    let first = first_in_doubt(in_doubt);
    let mut late = Vec::new();
    for (r, (n, t)) in &first {
        let Some(p) = oracle.completed_at.get(r) else {
            continue;
        };
        if submits.iter().any(|(s, ts)| s == r && *ts > *t)
            || dropped.get(r).is_some_and(|head| p.0 > *head)
        {
            continue;
        }
        let after = invokes
            .iter()
            .filter(|(r2, t2)| r2.node == *n && r2 != r && *t2 > *t)
            .find_map(|(r2, t2)| {
                let p2 = oracle.completed_at.get(r2)?;
                (p2 < p && !overtakes(r, r2)).then_some((*r2, *t2, *p2))
            });
        if let Some((r2, t2, p2)) = after {
            late.push(format!(
                "I4 unacked_fails_never_lands_late: rid {r:?} answered in doubt on node {n} at tick {t} \
                 completed at {p:?}, after rid {r2:?} invoked at tick {t2} and completed at {p2:?}"
            ));
        }
    }
    (late.len(), late)
}

/// What one op of the log named, for [`no_late_landing`].
#[derive(Debug, Default, Clone)]
struct OpKeys {
    names: BTreeSet<(u64, String)>,
    /// Inodes created, changed, linked, removed, replaced or moved.
    inos: BTreeSet<u64>,
    /// The directories above every name and inode of the op, where it ran.
    /// Two ops may share one, unless one of them changes it.
    above: BTreeSet<u64>,
}

impl OpKeys {
    fn meets(&self, other: &OpKeys) -> bool {
        !self.names.is_disjoint(&other.names)
            || !self.inos.is_disjoint(&other.inos)
            || !self.inos.is_disjoint(&other.above)
            || !self.above.is_disjoint(&other.inos)
    }
}

/// The keys of every op the log completed, read off the log alone (not from
/// the ship plan this judges). An op whose keys the log does not give in full
/// has no entry, and may not be overtaken or overtake.
///
/// Read twice, and two ops share nothing only if both readings say so.
#[derive(Debug, Default)]
pub struct LandedKeys {
    /// The names an op whose keys are not known changed are not followed: what
    /// it made is unknown to every later op, but what it moved or removed still
    /// looks to be where it was.
    known_ops: HashMap<Rid, OpKeys>,
    /// The names follow every op, so a later one is not judged by a file that is
    /// no longer there. On its own this would also give keys to ops that have
    /// none in the other reading, and so excuse more.
    every_op: HashMap<Rid, OpKeys>,
}

impl LandedKeys {
    pub fn of(oracle: &Oracle) -> Self {
        LandedKeys {
            known_ops: Self::read(oracle, false),
            every_op: Self::read(oracle, true),
        }
    }

    /// The keys of every op. `follow`: an op whose keys are not known changes
    /// the names too.
    fn read(oracle: &Oracle, follow: bool) -> HashMap<Rid, OpKeys> {
        let mut out = HashMap::new();
        let mut twice = BTreeSet::new();
        let mut names: BTreeMap<(u64, String), u64> = BTreeMap::new();
        // The op being read: its keys, or `None` once a record of it does not
        // name all it touches. Records of no op (between two completions)
        // count to the next op: more keys, never fewer.
        let mut op = Some(OpKeys::default());
        let mut records = 0usize;
        // A log read from its middle does not name what came before.
        let whole = oracle.unfenced.keys().next().is_none_or(|s| *s <= 1);
        let mut drop_before = false;
        for rec in oracle.unfenced.values().flat_map(|seg| &seg.records) {
            let behind_drop = drop_before;
            drop_before = matches!(rec, LogRecord::DropHeld { .. });
            match rec {
                LogRecord::Completed { rid } => {
                    let read = op.take().filter(|_| whole && records > 0);
                    if out.contains_key(rid) || twice.contains(rid) {
                        out.remove(rid);
                        twice.insert(*rid);
                    } else if let Some(keys) = read {
                        out.insert(*rid, keys);
                    } else {
                        twice.insert(*rid);
                    }
                    (op, records) = (Some(OpKeys::default()), 0);
                }
                // The log's own bookkeeping names nothing.
                LogRecord::TailFollows { .. }
                | LogRecord::InboxAck { .. }
                | LogRecord::RequesterFloor { .. } => {}
                // `repair drop-held` writes its record as a transaction of its
                // own, which completes no op: it is not the next op's. Within
                // an op's records it would name what that op cannot vouch for.
                LogRecord::DropHeld { .. } if records == 0 => {}
                // Its second record (`oracle::Journaled::wrong_spans` judges it).
                LogRecord::DropHeldSpans { .. } if records == 0 && behind_drop => {}
                LogRecord::Refused { .. } => (op, records) = (Some(OpKeys::default()), 0),
                _ => {
                    records += 1;
                    let left = if follow {
                        names_left(rec, &names)
                    } else {
                        vec![]
                    };
                    if !op.as_mut().is_some_and(|op| op.add(rec, &mut names)) {
                        op = None;
                    }
                    for (name, ino) in left {
                        match ino {
                            Some(ino) => names.insert(name, ino),
                            None => names.remove(&name),
                        };
                    }
                }
            }
        }
        out
    }

    /// Whether `later` may land before `doubted`, an op in doubt: `doubted`
    /// ran before its answer and never after it, and the two share no name and
    /// no inode, a directory above one that the other changes included.
    /// Anything not known says no.
    pub fn may_overtake(
        &self,
        watch: &BTreeMap<Rid, super::oracle::EioWatch>,
        doubted: &Rid,
        later: &Rid,
    ) -> bool {
        let ran_before = watch
            .get(doubted)
            .is_some_and(|w| w.held_at_eio && w.ran.is_none() && w.behind_copy.is_none());
        ran_before
            && [&self.known_ops, &self.every_op].into_iter().all(|keys| {
                match (keys.get(doubted), keys.get(later)) {
                    (Some(a), Some(b)) => !a.meets(b),
                    _ => false,
                }
            })
    }
}

/// The names `rec` changes and the inode each has after it (`None`: gone, or not
/// known), from the `names` before it.
fn names_left(
    rec: &LogRecord,
    names: &BTreeMap<(u64, String), u64>,
) -> Vec<((u64, String), Option<u64>)> {
    match rec {
        LogRecord::Mkdir {
            parent, name, ino, ..
        }
        | LogRecord::Create {
            parent, name, ino, ..
        }
        | LogRecord::Symlink {
            parent, name, ino, ..
        }
        | LogRecord::Mknod {
            parent, name, ino, ..
        }
        | LogRecord::Link {
            parent, name, ino, ..
        } => vec![((*parent, name.clone()), Some(*ino))],
        LogRecord::Unlink { parent, name, .. } | LogRecord::Rmdir { parent, name, .. } => {
            vec![((*parent, name.clone()), None)]
        }
        LogRecord::Rename {
            parent,
            name,
            new_parent,
            new_name,
            ..
        } => {
            let from = (*parent, name.clone());
            let moved = names.get(&from).copied();
            vec![(from, None), ((*new_parent, new_name.clone()), moved)]
        }
        LogRecord::Exchange {
            parent,
            name,
            new_parent,
            new_name,
            ino,
            new_ino,
            ..
        } => {
            // As replay does it: what the names hold now is swapped, unless it
            // was already, or one of them is gone.
            let (a, b) = ((*parent, name.clone()), (*new_parent, new_name.clone()));
            let (at_a, at_b) = (names.get(&a).copied(), names.get(&b).copied());
            let swapped = at_a == Some(*new_ino) && at_b == Some(*ino);
            if swapped || at_a.is_none() || at_b.is_none() {
                vec![(a, at_a), (b, at_b)]
            } else {
                vec![(a, at_b), (b, at_a)]
            }
        }
        LogRecord::Clone { nodes, .. } => nodes
            .iter()
            .map(|node| ((node.parent, node.name.clone()), Some(node.ino)))
            .collect(),
        LogRecord::Setattr { .. }
        | LogRecord::WriteManifest { .. }
        | LogRecord::SetXattr { .. }
        | LogRecord::RemoveXattr { .. }
        | LogRecord::SnapCreate { .. }
        | LogRecord::SnapCreate2 { .. }
        | LogRecord::SnapDelete { .. }
        | LogRecord::SnapHold { .. }
        | LogRecord::SetQuota { .. }
        | LogRecord::Atime { .. }
        | LogRecord::Completed { .. }
        | LogRecord::Refused { .. }
        | LogRecord::Unvouched { .. }
        | LogRecord::InboxAck { .. }
        | LogRecord::RequesterFloor { .. }
        | LogRecord::NodeLeaving { .. }
        | LogRecord::TailFollows { .. }
        | LogRecord::TailFollowsThrough { .. }
        | LogRecord::TailOf { .. }
        | LogRecord::GroupAbandoned { .. }
        | LogRecord::DropHeld { .. }
        | LogRecord::DropHeldSpans { .. }
        | LogRecord::DelegateNode { .. }
        | LogRecord::DelegateNodeGroup { .. }
        | LogRecord::DelegateNodeEnded { .. }
        | LogRecord::SubtreeReleased { .. }
        | LogRecord::StreamReleased { .. }
        | LogRecord::ReleaseCut { .. } => vec![],
    }
}

impl OpKeys {
    /// Adds what `rec` names, and applies it to `names`. `false`: the record
    /// does not say all it touches.
    fn add(&mut self, rec: &LogRecord, names: &mut BTreeMap<(u64, String), u64>) -> bool {
        const ROOT: u64 = constellation_fs_core::types::ROOT_INO;
        match rec {
            LogRecord::Mkdir {
                parent, name, ino, ..
            }
            | LogRecord::Create {
                parent, name, ino, ..
            }
            | LogRecord::Symlink {
                parent, name, ino, ..
            }
            | LogRecord::Mknod {
                parent, name, ino, ..
            }
            | LogRecord::Link {
                parent, name, ino, ..
            } => {
                self.names.insert((*parent, name.clone()));
                self.inos.insert(*ino);
                names.insert((*parent, name.clone()), *ino);
                self.climb(*parent, names) && self.climb_names_of(*ino, names)
            }
            LogRecord::Unlink { parent, name, .. } | LogRecord::Rmdir { parent, name, .. } => {
                let key = (*parent, name.clone());
                let Some(ino) = names.get(&key).copied() else {
                    return false;
                };
                let known = self.climb(*parent, names) && self.climb_names_of(ino, names);
                names.remove(&key);
                self.names.insert(key);
                self.inos.insert(ino);
                known
            }
            LogRecord::Rename {
                parent,
                name,
                new_parent,
                new_name,
                ..
            }
            | LogRecord::Exchange {
                parent,
                name,
                new_parent,
                new_name,
                ..
            } => {
                let (from, to) = ((*parent, name.clone()), (*new_parent, new_name.clone()));
                let (moved, there) = (names.get(&from).copied(), names.get(&to).copied());
                let Some(moved) = moved else {
                    return false;
                };
                let mut known = self.climb(*parent, names) && self.climb(*new_parent, names);
                for ino in [Some(moved), there].into_iter().flatten() {
                    self.inos.insert(ino);
                    known &= self.climb_names_of(ino, names);
                }
                if matches!(rec, LogRecord::Exchange { .. }) {
                    let Some(there) = there else {
                        return false;
                    };
                    names.insert(from.clone(), there);
                } else {
                    names.remove(&from);
                }
                names.insert(to.clone(), moved);
                self.names.extend([from, to]);
                known
            }
            LogRecord::Setattr { ino, .. }
            | LogRecord::WriteManifest { ino, .. }
            | LogRecord::SetXattr { ino, .. }
            | LogRecord::RemoveXattr { ino, .. } => {
                self.inos.insert(*ino);
                *ino == ROOT || self.climb_names_of(*ino, names)
            }
            _ => false,
        }
    }

    /// `dir` and every directory above it. `false`: one has no known name.
    fn climb(&mut self, dir: u64, names: &BTreeMap<(u64, String), u64>) -> bool {
        let mut at = dir;
        while self.above.insert(at) && at != constellation_fs_core::types::ROOT_INO {
            let Some(((up, _), _)) = names.iter().find(|(_, ino)| **ino == at) else {
                return false;
            };
            at = *up;
        }
        true
    }

    /// The directories above every name `ino` has.
    fn climb_names_of(&mut self, ino: u64, names: &BTreeMap<(u64, String), u64>) -> bool {
        let dirs: Vec<u64> = names
            .iter()
            .filter(|(_, i)| **i == ino)
            .map(|((dir, _), _)| *dir)
            .collect();
        !dirs.is_empty() && dirs.into_iter().all(|dir| self.climb(dir, names))
    }
}

/// ADR-81, ADR-49's I4: an op whose client heard an unsettled `EIO` never
/// executes later. For each watched rid in `judged`, a violation if a store
/// ran it after the `EIO` (`EioWatch::ran`), or, failing closed, if no store
/// held its run at the `EIO` and the log completes it anyway. A run before the
/// `EIO` whose row lands after it is not judged here (plan 43's ordering,
/// [`no_late_landing`], is). Exempt: a run after a resubmission of the rid
/// that falls strictly between the `EIO` and the run (tighter than
/// [`no_late_landing`]'s "any resubmission after the answer"; with no run
/// seen, any resubmission after the `EIO`), and a rid `repair drop-held`
/// rolled back that the log completes past its drop's head or does not
/// complete at all (the operator's replay, which may not have landed by the
/// end of the run). Description by rid.
pub fn no_late_execution(
    watch: &BTreeMap<Rid, super::oracle::EioWatch>,
    judged: &BTreeSet<Rid>,
    submits: &[(Rid, u64)],
    dropped: &BTreeMap<Rid, Seq>,
    oracle: &Oracle,
) -> BTreeMap<Rid, String> {
    let mut late = BTreeMap::new();
    for (r, w) in watch.iter().filter(|(r, _)| judged.contains(r)) {
        let landed = oracle.completed_at.get(r);
        if dropped
            .get(r)
            .is_some_and(|head| landed.is_none_or(|p| p.0 > *head))
        {
            continue;
        }
        let resubmitted_before = |until: u64| {
            submits
                .iter()
                .any(|(s, ts)| s == r && *ts > w.tick && *ts < until)
        };
        let how = match w.ran {
            Some((node, tick, ms)) => {
                if resubmitted_before(tick) {
                    continue;
                }
                format!("executed by node {node} at tick {tick} (t={ms} ms)")
            }
            None if !w.held_at_eio && landed.is_some() => {
                if resubmitted_before(u64::MAX) {
                    continue;
                }
                "completed in the log with no store holding its run at the EIO (no run seen)"
                    .to_string()
            }
            None => continue,
        };
        let log = landed.map_or_else(
            || "not in the log".to_string(),
            |p| format!("completed at {p:?}"),
        );
        late.insert(
            *r,
            format!(
                "I4 unsettled_eio_never_executes_later: rid {r:?} answered an unsettled EIO on \
                 node {} at tick {} (t={} ms), {how}; {log}",
                w.node, w.tick, w.at_ms
            ),
        );
    }
    late
}

/// I4's first in-doubt answer of each rid: `(node, tick)` of the answer
/// with the least tick.
pub fn first_in_doubt(in_doubt: &[(u64, Rid, Seq, u64)]) -> BTreeMap<Rid, (u64, u64)> {
    let mut first: BTreeMap<Rid, (u64, u64)> = BTreeMap::new();
    for (node, rid, _, tick) in in_doubt {
        let e = first.entry(*rid).or_insert((*node, *tick));
        if *tick < e.1 {
            *e = (*node, *tick);
        }
    }
    first
}

/// The delegation origin `(gen, idx)` of the row that completed `rid` in the
/// log (`(0, 0)`: the shipper's own); `None` when the log does not complete
/// it or the segment carries no origin for the row.
pub fn completion_origin(oracle: &Oracle, rid: Rid) -> Option<(u64, u64)> {
    let (seq, idx) = oracle.completed_at.get(&rid)?;
    let seg = oracle.unfenced.get(seq)?;
    let j = seg
        .records
        .get(..*idx)?
        .iter()
        .filter(|rec| !matches!(rec, LogRecord::Atime { .. }))
        .count();
    seg.origins.get(j).copied()
}

/// R2X: who owned the op's keys at an instant (`Oracles::r2_owners`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum R2Owner {
    Delegate {
        node: u64,
        gen: u64,
        non_stealable: bool,
    },
    /// The root's keys, or a subtree the root answers for (cut).
    Root,
    /// Keys across live generations.
    Blocked,
    /// No delegation table was kept by then.
    NoTable,
}

/// R2X: what `r2_dark_holder` reads, all of it recorded by every run (no
/// fault flag, no probe).
pub struct R2Inputs<'a> {
    pub reach: &'a super::reach::Reach,
    /// Every unsettled `EIO` of the run.
    pub unsettled: &'a [super::oracle::Unsettled],
    /// The rid's runs by a peer's executor (`Oracles::peer_execs`).
    pub execs: &'a [super::oracle::PeerExec],
    /// When each node first held the rid's outcome (`Oracles::outcome_seen`).
    pub seen: Option<&'a BTreeMap<u64, u64>>,
    /// The rid's watch: its executor and the reach ms it began.
    pub watch: Option<(u64, u64)>,
    /// When the segment carrying the rid's first outcome reached the
    /// bucket (reach ms).
    pub archived_ms: Option<u64>,
    /// `completion_origin` of the rid.
    pub landed_origin: Option<(u64, u64)>,
    /// The owners of the op's keys at the requester over `[from, to]`
    /// (`Oracles::r2_owners`).
    pub owners: &'a dyn Fn(u64, u64) -> Result<Vec<(u64, R2Owner)>, String>,
}

/// R2X: a classified `r2-dark-holder` (ADR-75). `f_tail`: the holder's
/// darkness ended inside the last ask cycle before the `EIO` (`dark_end <=
/// t_eio`), classified only because the window ends at `t_eio - F`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct R2Class {
    pub holder: u64,
    pub t_exec: u64,
    pub t_eio: u64,
    pub dark_end: u64,
    pub t_back: u64,
    pub f_tail: bool,
}

/// R2X: the first clause that failed, named (`"iii: H=2 linked to node 1 at
/// 14969"`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct R2Miss(pub String);

/// R2X (ADR-75, `r2-dark-holder`): whether rid `r`, whose first in-doubt
/// answer (I4's) was `first = (R, tick0)`, is the one late landing the
/// simulation classifies apart from I4: a non-stealable holder H ran R's
/// forward, the answer never reached R, and H went dark to every node from
/// one ship step after the run until within one ask cycle (`F`, the
/// classifier's root floor) of R's `EIO`, so the row left H only when it
/// came back. Every lookup that finds nothing is a miss (fail closed). All
/// instants are reach ms.
///
/// - (ii) exactly one unsettled `EIO` of `r` on R at `tick0`, labelled the
///   non-stealable-holder class (`designation_held`, global truth) and not
///   `isolated_from_s3`; `t_eio` is its instant.
/// - (i) exactly one run `E` of `r` by a peer's executor: (a) for R's
///   forward of its own rid, by `H != R`; (b) before the `EIO`, with a
///   window: `t_exec + eps <= t_eio - F` (eps: the slowest one-way P2P
///   delay; this implies `t_eio - t_exec >= F`); (d) H no root at any
///   instant of `[t_exec, t_eio]`; (c) routed by `g != 0`, and every owner
///   of the op's keys over `[t_exec, t_vis]` is H's non-stealable `g`.
/// - (iii) H dark to every node ever attached over `[t_exec + eps, t_eio -
///   F]` (`Reach::dark_throughout`: a cut, H detached or stopped, or the
///   peer detached; a stopped peer does not count).
/// - (v) no answer carrying `r`'s outcome (from anyone) or saying the op ran
///   (a `Held` from H, or from a node whose store held the row by then)
///   reached R by `t_eio`. A root's `Held` of the settle before it held the
///   row says nothing of the rid.
/// - (iv) H back (`t_back`: the first instant after the window's start at
///   which it reaches a node) before the outcome is seen anywhere else
///   (`t_vis`: the first other store that holds it, or its arrival in the
///   bucket); the watch covered the rid from the run; and the row that
///   completed `r` in the log is of generation `g`.
pub fn r2_dark_holder(r: Rid, first: (u64, u64), inp: &R2Inputs<'_>) -> Result<R2Class, R2Miss> {
    let miss = |s: String| Err(R2Miss(s));
    let (req, tick0) = first;
    // (ii)
    let us: Vec<&super::oracle::Unsettled> = inp
        .unsettled
        .iter()
        .filter(|u| u.node == req && u.rid == r && u.tick == tick0)
        .collect();
    let [u] = us.as_slice() else {
        return miss(format!(
            "ii: {} unsettled EIO(s) of the rid on node {req} at tick {tick0}",
            us.len()
        ));
    };
    if !u.designation_held {
        return miss(format!(
            "ii: the EIO on node {req} at {} is not the non-stealable-holder class",
            u.at_ms
        ));
    }
    if u.isolated_from_s3 {
        return miss("ii: the EIO is isolated-from-s3".into());
    }
    let t_eio = u.at_ms;
    // (i)
    let [e] = inp.execs else {
        return miss(format!("i: {} runs by a peer's executor", inp.execs.len()));
    };
    let (h, t_exec, g) = (e.holder, e.at_ms, e.routed_gen);
    if r.node != req {
        return miss(format!(
            "i.a: a rid of node {} answered on node {req}",
            r.node
        ));
    }
    if e.from != req || h == req {
        return miss(format!(
            "i.a: node {h} ran node {}'s forward, not requester {req}'s",
            e.from
        ));
    }
    if t_exec >= t_eio {
        return miss(format!(
            "i.b: run at {t_exec}, not before the EIO at {t_eio}"
        ));
    }
    let eps = inp.reach.p2p_hi_ms();
    let floor = inp.reach.root_floor_ms();
    let start = t_exec.saturating_add(eps);
    let end = t_eio.saturating_sub(floor);
    if start > end {
        return miss(format!(
            "i.b: run at {t_exec} leaves no window before the EIO at {t_eio} (eps {eps}, F {floor})"
        ));
    }
    if let Some(at) = inp.reach.root_over(t_exec, t_eio, h) {
        return miss(format!("i.d: H={h} a root at {at}"));
    }
    // (iii)
    if let Err((at, n)) = inp.reach.dark_throughout(h, start, end) {
        return miss(format!("iii: H={h} linked to node {n} at {at}"));
    }
    // (v)
    // (From 0: no answer that tells anything can precede the run, and the
    // window then does not rest on the run's stamp. A `Held` says only that
    // its sender ran the op: it counts from H, and from another node whose
    // store held the row by then; a root's `Held` of the settle before it
    // held the row says nothing.)
    let told = outcome_told(inp.reach, req, r, t_eio, |from| from == h, inp.seen);
    if let Some((at, from)) = told {
        return miss(format!(
            "v: node {from}'s answer with the outcome reached node {req} at {at}"
        ));
    }
    // (iv) (A darkness that never ends never lets the row out either.)
    let (Some(t_back), Some(dark_end)) = (
        inp.reach.back_after(h, start),
        inp.reach.dark_until(h, start),
    ) else {
        return miss(format!("iv: H={h} never back"));
    };
    match inp.watch {
        Some((wh, from)) if wh == h && from <= t_exec => {}
        w => {
            return miss(format!(
                "iv: the rid's watch {w:?} does not cover the run at {t_exec}"
            ))
        }
    }
    let seen = inp
        .seen
        .into_iter()
        .flatten()
        .filter(|(n, _)| **n != h)
        .map(|(n, at)| (*at, format!("node {n}")))
        .chain(inp.archived_ms.map(|at| (at, "the log".to_string())))
        .min();
    let Some((t_vis, where_)) = seen else {
        return miss("iv: the outcome was never seen off the holder".into());
    };
    if t_vis < t_back {
        return miss(format!(
            "iv: {where_} had the outcome at {t_vis}, before H={h} was back at {t_back}"
        ));
    }
    // (i.c)
    if g == 0 {
        return miss("i.c: the forward was routed by generation 0".into());
    }
    let owners = (inp.owners)(t_exec, t_vis).map_err(|why| R2Miss(format!("i.c: {why}")))?;
    if owners.is_empty() {
        return miss("i.c: no owner of the op's keys".into());
    }
    for (at, o) in &owners {
        let ok = matches!(o, R2Owner::Delegate { node, gen, non_stealable: true }
            if *node == h && *gen == g);
        if !ok {
            return miss(format!(
                "i.c: at {at} the keys were {o:?}, not H={h}'s non-stealable generation {g}"
            ));
        }
    }
    // (iv, review S6) The row that landed is H's.
    match inp.landed_origin {
        Some((og, _)) if og == g => {}
        o => {
            return miss(format!(
                "iv: the landed row's origin {o:?} is not generation {g}"
            ))
        }
    }
    Ok(R2Class {
        holder: h,
        t_exec,
        t_eio,
        dark_end,
        t_back,
        f_tail: dark_end <= t_eio,
    })
}

/// ADR-75 clause (v): the first answer that reached `req` by `until` and told
/// it `r`'s outcome, as `(at, sender)`: one that carried the outcome, or a
/// `Held` from a node that ran the op (`ran`) or whose store held its row by
/// then (`seen`).
pub fn outcome_told(
    reach: &super::reach::Reach,
    req: u64,
    r: Rid,
    until: u64,
    ran: impl Fn(u64) -> bool,
    seen: Option<&BTreeMap<u64, u64>>,
) -> Option<(u64, u64)> {
    reach
        .outcome_replies_in(req, r, 0, until)
        .into_iter()
        .find(|&(at, from, outcome)| {
            outcome
                || ran(from)
                || seen
                    .and_then(|s| s.get(&from))
                    .is_some_and(|seen| *seen <= at)
        })
        .map(|(at, from, _)| (at, from))
}

/// ADR-59 part B (B0), `inode_numbers_unique`: no two creating records of the
/// log (a `Create`, `Mkdir`, `Symlink` or `Mknod`) carry one inode number.
/// `segments` are the applied (unfenced) segments' records, by seq. Strict:
/// an allocator that hands one number to two creates (295) is a defect of its
/// own, whatever else it explains. The failure names the rid each create
/// completed under (the `Completed` of its transaction), or the record place.
pub fn inode_numbers_unique<'a>(
    segments: impl IntoIterator<Item = (u64, &'a [LogRecord])>,
) -> Result<(), String> {
    let mut seen: HashMap<u64, (u64, usize)> = HashMap::new();
    let mut all: Vec<(u64, &[LogRecord])> = Vec::new();
    for (seq, records) in segments {
        all.push((seq, records));
    }
    let rid_near = |seq: u64, idx: usize| -> String {
        let records = all.iter().find(|(s, _)| *s == seq).map(|(_, r)| *r);
        let Some(records) = records else {
            return format!("segment {seq} #{idx}");
        };
        // The create's `Completed` follows it in the transaction (an adopted
        // tail's is just before it): the nearest one.
        let found = (idx..records.len())
            .chain((0..idx).rev())
            .find_map(|i| match &records[i] {
                LogRecord::Completed { rid } => Some(*rid),
                _ => None,
            });
        match found {
            Some(rid) => format!("rid {rid:?} (segment {seq} #{idx})"),
            None => format!("segment {seq} #{idx}"),
        }
    };
    for (seq, records) in &all {
        for (idx, rec) in records.iter().enumerate() {
            let ino = match rec {
                LogRecord::Create { ino, .. }
                | LogRecord::Mkdir { ino, .. }
                | LogRecord::Symlink { ino, .. }
                | LogRecord::Mknod { ino, .. } => *ino,
                _ => continue,
            };
            if let Some((s0, i0)) = seen.insert(ino, (*seq, idx)) {
                return Err(format!(
                    "inode_numbers_unique: inode {ino:#x} was created twice: by {} and by {}",
                    rid_near(s0, i0),
                    rid_near(*seq, idx)
                ));
            }
        }
    }
    Ok(())
}

/// The `Stats` that tell a state, not a count.
const LAST: [&str; 7] = [
    "floor_lag",
    "floor_pins",
    "deps_cap_open",
    "deps_cap_oldest_ms",
    "deleg_last_freeze_ms",
    "deleg_last_freeze_gen",
    "deleg_last_silent_gen",
];

/// A node's counters over all its incarnations: those `before` the running one,
/// and its own (`now`). A high-water mark (`max` in its name) is the highest of
/// them, a state (`LAST`) is the running one's, everything else is added up.
pub fn add_incarnation(before: &Stats, now: &Stats) -> Stats {
    use serde_json::Value;
    fn join(name: &str, before: &Value, now: &mut Value) {
        if let (Value::Array(before), Value::Array(now)) = (before, &mut *now) {
            for (b, n) in before.iter().zip(now) {
                join(name, b, n);
            }
            return;
        }
        let (b, n) = (
            before.as_u64().expect("a counter"),
            now.as_u64().expect("a counter"),
        );
        let high_water = name.contains("_max") || name == "inbox_largest_batch_ops";
        *now = if high_water { b.max(n) } else { b + n }.into();
    }
    if *before == Stats::default() {
        return *now;
    }
    let before = serde_json::to_value(before).expect("counters");
    let mut sum = serde_json::to_value(now).expect("counters");
    for (name, now) in sum.as_object_mut().expect("a struct") {
        if !LAST.contains(&name.as_str()) {
            join(name, &before[name], now);
        }
    }
    serde_json::from_value(sum).expect("counters")
}

#[test]
fn incarnations_add_up_by_the_kind_of_counter() {
    let of = |n: u64| {
        let mut s = Stats {
            segments_shipped: n,
            settle_dur_ms_max: n,
            inbox_largest_batch_ops: n,
            deps_cap_open: n,
            ..Stats::default()
        };
        s.ack_classes[2] = n;
        s
    };
    for (before, now) in [(5, 3), (3, 5), (5, 0), (0, 5)] {
        let want = {
            let mut s = of(before + now);
            s.settle_dur_ms_max = before.max(now);
            s.inbox_largest_batch_ops = before.max(now);
            s.deps_cap_open = now;
            s
        };
        assert_eq!(add_incarnation(&of(before), &of(now)), want);
    }
    let names = serde_json::to_value(Stats::default()).unwrap();
    for name in LAST {
        assert!(names.get(name).is_some(), "{name}");
    }
}

/// W6: what the sealed-tail gates of one node did, summed over its
/// incarnations (a restart builds a new core whose `Stats` start at zero, and
/// the re-ship that counted a cut cleared the tail in its own transaction:
/// nothing recounts it, so the end verdict must not read the last
/// incarnation's stats alone).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct GateCounts {
    /// `Stats::tail_beyond_gap_cut`.
    pub cut: u64,
    /// `Stats::tail_claim_short`.
    pub claim_short: u64,
    /// `Stats::tail_beyond_gap_abandoned`.
    pub abandoned: u64,
    /// `Stats::tail_own_gated_beyond_gap`.
    pub own_gated: u64,
    /// `Stats::tail_diverged`.
    pub diverged: u64,
    /// `Stats::beyond_gap_notes_lost`.
    pub notes_lost: u64,
}

impl GateCounts {
    pub fn of(s: &Stats) -> Self {
        GateCounts {
            cut: s.tail_beyond_gap_cut,
            claim_short: s.tail_claim_short,
            abandoned: s.tail_beyond_gap_abandoned,
            own_gated: s.tail_own_gated_beyond_gap,
            diverged: s.tail_diverged,
            notes_lost: s.beyond_gap_notes_lost,
        }
    }

    fn since(self, seen: GateCounts) -> GateCounts {
        GateCounts {
            cut: self.cut.saturating_sub(seen.cut),
            claim_short: self.claim_short.saturating_sub(seen.claim_short),
            abandoned: self.abandoned.saturating_sub(seen.abandoned),
            own_gated: self.own_gated.saturating_sub(seen.own_gated),
            diverged: self.diverged.saturating_sub(seen.diverged),
            notes_lost: self.notes_lost.saturating_sub(seen.notes_lost),
        }
    }

    fn add(&mut self, d: GateCounts) {
        self.cut += d.cut;
        self.claim_short += d.claim_short;
        self.abandoned += d.abandoned;
        self.own_gated += d.own_gated;
        self.diverged += d.diverged;
        self.notes_lost += d.notes_lost;
    }
}

/// W6: a row of a sealed tail a gate dropped as never acknowledged
/// (unacked) or given up by the operator (abandoned), with the journal seq
/// its epoch's holder had released when the gate judged it.
#[derive(Clone, Debug)]
pub struct BeyondNote {
    pub note: BeyondGapNote,
    /// The highest journal seq of `note.epoch` that any holder's answers
    /// rested on at that moment (`Core::released_through`), 0 when none.
    pub released: u64,
}

/// W6: the sim's side of the kept-gate oracle: per-node counters across
/// restarts, the holders' released high-water per epoch, and the rows the
/// gates dropped as unacked or abandoned.
#[derive(Default)]
pub struct GateOracle {
    counts: std::sync::Mutex<BTreeMap<u64, GateCounts>>,
    released: std::sync::Mutex<BTreeMap<u64, u64>>,
    notes: std::sync::Mutex<Vec<BeyondNote>>,
}

impl GateOracle {
    /// After one core step of `node`: the stats counted since `seen` (the
    /// incarnation's last look), the epoch and journal seq its answers rest
    /// on, and the rows its gates judged this step.
    pub fn note_step(
        &self,
        node: u64,
        now: GateCounts,
        seen: &mut GateCounts,
        released: Option<(u64, u64)>,
        notes: Vec<BeyondGapNote>,
    ) {
        let d = now.since(*seen);
        *seen = now;
        if d != GateCounts::default() {
            self.counts.lock().unwrap().entry(node).or_default().add(d);
        }
        let mut hw = self.released.lock().unwrap();
        if let Some((epoch, jseq)) = released {
            let e = hw.entry(epoch).or_insert(0);
            *e = (*e).max(jseq);
        }
        if !notes.is_empty() {
            let mut out = self.notes.lock().unwrap();
            out.extend(notes.into_iter().map(|note| BeyondNote {
                released: hw.get(&note.epoch).copied().unwrap_or(0),
                note,
            }));
        }
    }

    pub fn verdict(
        &self,
        log_carries: impl Fn(u64, u64, u64) -> bool,
        rid_in_log: impl Fn(Rid) -> bool,
        operator_abandon: bool,
    ) -> Result<(), String> {
        gate_verdict(
            &self.counts.lock().unwrap(),
            &self.notes.lock().unwrap(),
            &self.released.lock().unwrap(),
            log_carries,
            rid_in_log,
            operator_abandon,
        )
    }
}

/// W6: the end verdict on the sealed-tail gates (the same function the sim
/// run calls; the unit tests below call it too). Every case here fails the
/// seed in every configuration and for every kind of gate:
/// - a committed row the gate's own claim covered and did not re-ship
///   (`cut`), and a claimed extent no row backs (`claim_short`);
/// - an own committed row or a diverged tail, of any incarnation;
/// - a row judged unacked or abandoned whose holder had released it and
///   whose identity the log does not carry: the gate's knowledge was wrong;
/// - an abandoned row where the configuration issues no operator abandon.
pub fn gate_verdict(
    counts: &BTreeMap<u64, GateCounts>,
    notes: &[BeyondNote],
    released_final: &BTreeMap<u64, u64>,
    log_carries: impl Fn(u64, u64, u64) -> bool,
    rid_in_log: impl Fn(Rid) -> bool,
    operator_abandon: bool,
) -> Result<(), String> {
    for (id, c) in counts {
        if c.cut > 0 {
            return Err(format!(
                "node {id}: {} committed row(s) of a sealed tail cut at the gate (tail_beyond_gap_cut): \
                 a row its own claim covers lies past the gate's through and was not re-shipped",
                c.cut
            ));
        }
        if c.claim_short > 0 {
            return Err(format!(
                "node {id}: {} claimed extent(s) of a sealed tail that no stored row or log row backs \
                 (tail_claim_short)",
                c.claim_short
            ));
        }
        if c.own_gated > 0 {
            return Err(format!(
                "node {id}: {} own committed row(s) of a self-reclaimed tail lay past the sealed hold \
                 in an earlier incarnation or this one (tail_own_gated_beyond_gap)",
                c.own_gated
            ));
        }
        if c.diverged > 0 {
            return Err(format!(
                "node {id}: the sealed tail did not apply in an earlier incarnation or this one \
                 ({} gate pass(es), TailDiverged)",
                c.diverged
            ));
        }
        if c.notes_lost > 0 {
            return Err(format!(
                "node {id}: {} judged row(s) of a sealed tail lost before the oracle saw them \
                 (beyond_gap_notes_lost)",
                c.notes_lost
            ));
        }
        if c.abandoned > 0 && !operator_abandon {
            return Err(format!(
                "node {id}: {} row(s) of a sealed tail counted abandoned in a configuration that \
                 issues no operator abandon (tail_beyond_gap_abandoned)",
                c.abandoned
            ));
        }
    }
    for n in notes {
        let r = &n.note;
        match r.class {
            BeyondGapClass::Replayed => {
                // The excuse holds only if it is proven by the end of the
                // run: the log carries the replay's outcome, or the row.
                let carried =
                    r.rid.is_some_and(&rid_in_log) || log_carries(r.epoch, r.first, r.last);
                if !carried {
                    return Err(format!(
                        "node {}: row {}..{} of epoch {} was queued for replay at its gate (rid {:?}), \
                         but the log never carried its outcome or the row",
                        r.node, r.first, r.last, r.epoch, r.rid
                    ));
                }
            }
            BeyondGapClass::Unacked | BeyondGapClass::Abandoned | BeyondGapClass::Cut => {
                // What the holder had released when the gate judged the row,
                // or by the end of the run, whichever is more: a release after
                // the drop is itself the loss.
                let released = n
                    .released
                    .max(released_final.get(&r.epoch).copied().unwrap_or(0));
                if released >= r.last && !log_carries(r.epoch, r.first, r.last) {
                    return Err(format!(
                        "node {}: row {}..{} of epoch {} counted {:?} at its gate, but its holder had released \
                         through {} and the log does not carry it (rid {:?})",
                        r.node, r.first, r.last, r.epoch, r.class, released, r.rid
                    ));
                }
            }
        }
    }
    Ok(())
}

/// W6: whether the applied log carries the row `first..=last` of `epoch`'s
/// journal: a segment of that epoch lists one of its seqs, or a re-ship names
/// the row's first seq (`TailOf`).
pub fn log_carries_row(oracle: &Oracle, epoch: u64, first: u64, last: u64) -> bool {
    (oracle.unfenced.values()).any(|seg| names_row(seg, epoch, first, last))
}

fn names_row(seg: &Segment, epoch: u64, first: u64, last: u64) -> bool {
    (seg.epoch == epoch && seg.rows.iter().any(|r| (first..=last).contains(r)))
        || seg.records.iter().any(|rec| {
            matches!(rec, LogRecord::TailOf { epoch: e, jseq, .. }
                if *e == epoch && (first..=last).contains(jseq))
        })
}

/// Whether `seg` has the very change of `row`, a row of `epoch`'s tail, and
/// not only its number, which a holder without its journal's end can have
/// given to another one: the row's changes and outcomes, one after the other.
fn has_change(seg: &Segment, epoch: u64, row: &BackupTx) -> bool {
    fn told(records: &[LogRecord]) -> Vec<&LogRecord> {
        let kept = |r: &&LogRecord| {
            !matches!(
                r,
                LogRecord::TailOf { .. } | LogRecord::InboxAck { .. } | LogRecord::Atime { .. }
            )
        };
        records.iter().filter(kept).collect()
    }
    let change = told(&row.records);
    names_row(seg, epoch, row.first, row.last)
        && !change.is_empty()
        && told(&seg.records)
            .windows(change.len())
            .any(|w| w == change)
}

/// The rows a mark hides on `node` at the end of a run. A living node has read
/// the log past each and judged it. One that is dead for good stopped before
/// that: the holder's word must have been true, so the log has each change.
pub fn check_hidden_rows(
    node: u64,
    alive: bool,
    rows: &[(u64, BackupTx)],
    log: &BTreeMap<Seq, Arc<Segment>>,
) -> Result<(), String> {
    if alive && !rows.is_empty() {
        return Err(format!(
            "node {node} still hides {} row(s) of its tail below a mark, never judged",
            rows.len()
        ));
    }
    let lacks =
        |(epoch, row): &&(u64, BackupTx)| !log.values().any(|seg| has_change(seg, *epoch, row));
    match rows.iter().find(lacks) {
        Some((epoch, row)) => Err(format!(
            "node {node}, dead, hides a row that its holder called shipped and that the log \
             does not have: epoch {epoch}, {row:?}"
        )),
        None => Ok(()),
    }
}

#[cfg(test)]
mod inode_unique_tests {
    use super::*;

    fn create(ino: u64, name: &str) -> LogRecord {
        LogRecord::Create {
            parent: 1,
            name: name.into(),
            ino,
            mode: 0o644,
            uid: 0,
            gid: 0,
            time_ns: 0,
        }
    }
    fn done(seq: u64) -> LogRecord {
        LogRecord::Completed {
            rid: Rid {
                node: 3,
                incarnation: 1,
                seq,
            },
        }
    }

    /// B0 fail-before (295's shape): two creates of one number fail the run,
    /// both rids named; distinct numbers pass.
    #[test]
    fn two_creates_of_one_inode_number_fail() {
        let ok = [create(10, "a"), done(1), create(11, "b"), done(2)];
        assert!(inode_numbers_unique([(1u64, &ok[..])]).is_ok());
        let first = [create(10, "a"), done(14)];
        let second = [create(10, "b"), done(17)];
        let err = inode_numbers_unique([(1u64, &first[..]), (2u64, &second[..])]).unwrap_err();
        assert!(err.contains("seq: 14") && err.contains("seq: 17"), "{err}");
    }
}

#[cfg(test)]
mod exactly_once_erofs_tests {
    use super::*;

    fn oracle(completed: &[(Rid, usize)]) -> Oracle {
        Oracle {
            head: 0,
            final_dump: Vec::new(),
            at: BTreeMap::new(),
            completed: completed.iter().copied().collect(),
            completed_at: HashMap::new(),
            refused_at: HashMap::new(),
            segments: 0,
            fenced: 0,
            unfenced: BTreeMap::new(),
            describe: Vec::new(),
        }
    }

    fn rid(seq: u64) -> Rid {
        Rid {
            node: 1,
            incarnation: 1,
            seq,
        }
    }

    /// A call refused `EROFS` never ran: absent from the log passes; a
    /// completion in the log fails (the negative control), naming the rid
    /// and the answer.
    #[test]
    fn an_erofs_refusal_that_completed_in_the_log_fails() {
        let returned = [(rid(1), NsRet::Erofs)];
        let none = std::collections::HashSet::new();
        assert!(check_exactly_once(&returned, &none, &none, &oracle(&[]), true).is_ok());
        let err = check_exactly_once(&returned, &none, &none, &oracle(&[(rid(1), 1)]), true)
            .expect_err("the refused rid ran");
        assert!(err.contains("Erofs") && err.contains("seq: 1"), "{err}");
    }

    /// A success whose row a power loss took (the node's own client, answered
    /// from the OS buffers) may be absent from the log; the same success of a
    /// rid the loss did not take, or one that completed twice, still fails.
    #[test]
    fn a_success_lost_on_a_power_loss_may_be_absent_from_the_log() {
        let returned = [(rid(1), NsRet::Ok), (rid(2), NsRet::Ok)];
        let none = std::collections::HashSet::new();
        let lost: std::collections::HashSet<Rid> = [rid(1)].into_iter().collect();
        let err = check_exactly_once(&returned, &none, &lost, &oracle(&[]), true)
            .expect_err("rid 2 was not lost");
        assert!(err.contains("seq: 2") && err.contains("0 times"), "{err}");
        assert!(check_exactly_once(&returned, &none, &lost, &oracle(&[(rid(2), 1)]), true).is_ok());
        let err = check_exactly_once(
            &returned,
            &none,
            &lost,
            &oracle(&[(rid(1), 2), (rid(2), 1)]),
            true,
        )
        .expect_err("rid 1 ran twice");
        assert!(err.contains("2 times"), "{err}");
    }
}

#[cfg(test)]
mod gate_verdict_tests {
    use super::*;

    fn note(class: BeyondGapClass, last: u64, released: u64) -> BeyondNote {
        BeyondNote {
            note: BeyondGapNote {
                node: 2,
                epoch: 1,
                first: last,
                last,
                rid: None,
                class,
            },
            released,
        }
    }

    fn one(c: GateCounts) -> BTreeMap<u64, GateCounts> {
        BTreeMap::from([(2, c)])
    }

    fn carries_none(_: u64, _: u64, _: u64) -> bool {
        false
    }

    /// `gate_verdict` with no release after the notes and no rid in the log.
    fn gate_verdict(
        counts: &BTreeMap<u64, GateCounts>,
        notes: &[BeyondNote],
        log_carries: impl Fn(u64, u64, u64) -> bool,
        operator_abandon: bool,
    ) -> Result<(), String> {
        super::gate_verdict(
            counts,
            notes,
            &BTreeMap::new(),
            log_carries,
            |_| false,
            operator_abandon,
        )
    }

    /// W6 (M5, lib level): the verdict `run_seed` calls. A cut fails in every
    /// configuration; the empty run passes.
    #[test]
    fn a_cut_fails_the_seed_and_nothing_passes() {
        assert!(gate_verdict(&BTreeMap::new(), &[], carries_none, false).is_ok());
        let cut = GateCounts {
            cut: 1,
            ..Default::default()
        };
        let err = gate_verdict(&one(cut), &[], carries_none, true).expect_err("a cut");
        assert!(err.contains("tail_beyond_gap_cut"), "{err}");
    }

    /// The other counters a restart must not lose, and a claimed extent no
    /// row backs.
    #[test]
    fn a_short_claim_an_own_row_and_a_diverged_tail_fail() {
        for (c, what) in [
            (
                GateCounts {
                    claim_short: 1,
                    ..Default::default()
                },
                "tail_claim_short",
            ),
            (
                GateCounts {
                    own_gated: 1,
                    ..Default::default()
                },
                "tail_own_gated_beyond_gap",
            ),
            (
                GateCounts {
                    diverged: 1,
                    ..Default::default()
                },
                "TailDiverged",
            ),
        ] {
            let err = gate_verdict(&one(c), &[], carries_none, true).expect_err(what);
            assert!(err.contains(what), "{what}: {err}");
        }
    }

    /// An abandoned row is an excuse only where an operator abandons.
    #[test]
    fn an_abandoned_row_fails_where_no_operator_abandons() {
        let c = GateCounts {
            abandoned: 1,
            ..Default::default()
        };
        assert!(gate_verdict(&one(c), &[], carries_none, true).is_ok());
        assert!(gate_verdict(&one(c), &[], carries_none, false).is_err());
    }

    /// The witness: a row the gate called unacked or abandoned that its
    /// holder had released fails unless the log carries it.
    #[test]
    fn an_unacked_row_its_holder_released_fails_unless_the_log_carries_it() {
        for class in [BeyondGapClass::Unacked, BeyondGapClass::Abandoned] {
            let released = [note(class, 58, 58)];
            let err = gate_verdict(&BTreeMap::new(), &released, carries_none, true)
                .expect_err("released");
            assert!(err.contains("holder had released"), "{err}");
            assert!(gate_verdict(
                &BTreeMap::new(),
                &released,
                |e, f, l| (e, f, l) == (1, 58, 58),
                true
            )
            .is_ok());
            let held_back = [note(class, 58, 49)];
            assert!(gate_verdict(&BTreeMap::new(), &held_back, carries_none, true).is_ok());
        }
    }

    /// Opus review MUST-2: a holder that releases the row after the gate
    /// dropped it (its high-water by the end of the run) fails the seed
    /// though the snapshot at the gate was below the row.
    #[test]
    fn a_release_after_the_drop_fails_the_seed() {
        let notes = [note(BeyondGapClass::Unacked, 58, 49)];
        let later = BTreeMap::from([(1, 58)]);
        let err = super::gate_verdict(
            &BTreeMap::new(),
            &notes,
            &later,
            carries_none,
            |_| false,
            true,
        )
        .expect_err("released later");
        assert!(err.contains("holder had released"), "{err}");
        // Another epoch's high-water is no witness.
        let other = BTreeMap::from([(2, 90)]);
        assert!(super::gate_verdict(
            &BTreeMap::new(),
            &notes,
            &other,
            carries_none,
            |_| false,
            true
        )
        .is_ok());
    }

    /// A row the strand queued for replay is excused only if the log ends up
    /// carrying its rid's outcome or the row; the twin where the replay never
    /// lands fails; a lost note fails.
    #[test]
    fn a_replayed_row_must_land_in_the_log_by_the_end() {
        let rid = Rid {
            node: 1,
            incarnation: 1,
            seq: 14,
        };
        let mut n = note(BeyondGapClass::Replayed, 3, 0);
        n.note.rid = Some(rid);
        let run = |in_log: bool, row: bool| {
            super::gate_verdict(
                &BTreeMap::new(),
                std::slice::from_ref(&n),
                &BTreeMap::new(),
                |_, _, _| row,
                |r| in_log && r == rid,
                true,
            )
        };
        assert!(run(true, false).is_ok());
        assert!(run(false, true).is_ok());
        let err = run(false, false).expect_err("never landed");
        assert!(err.contains("queued for replay"), "{err}");
        let lost = GateCounts {
            notes_lost: 1,
            ..Default::default()
        };
        assert!(gate_verdict(&one(lost), &[], carries_none, true).is_err());
    }

    /// The counters are carried across an incarnation: a new core's stats
    /// start at zero, and what the first one counted stays.
    #[test]
    fn counts_survive_a_restart() {
        let o = GateOracle::default();
        let mut seen = GateCounts::default();
        let cut = GateCounts {
            cut: 1,
            ..Default::default()
        };
        o.note_step(2, cut, &mut seen, None, Vec::new());
        // The node restarts: a fresh core, a fresh `seen`, stats at zero.
        let mut seen = GateCounts::default();
        o.note_step(2, GateCounts::default(), &mut seen, None, Vec::new());
        assert!(o.verdict(|_, _, _| false, |_| false, true).is_err());
    }

    #[test]
    fn the_applied_log_carries_a_row_by_its_seq_or_its_re_ship() {
        let seg = |epoch, rows: Vec<u64>, records| {
            Arc::new(Segment {
                node: 1,
                epoch,
                records,
                through: 0,
                rows,
                origins: Vec::new(),
            })
        };
        let mut o = Oracle {
            head: 0,
            final_dump: Vec::new(),
            at: BTreeMap::new(),
            completed: HashMap::new(),
            completed_at: HashMap::new(),
            refused_at: HashMap::new(),
            segments: 0,
            fenced: 0,
            unfenced: BTreeMap::new(),
            describe: Vec::new(),
        };
        assert!(!log_carries_row(&o, 1, 25, 26));
        o.unfenced.insert(1, seg(1, vec![24, 26], Vec::new()));
        assert!(log_carries_row(&o, 1, 25, 26));
        assert!(!log_carries_row(&o, 2, 25, 26));
        o.unfenced.clear();
        o.unfenced.insert(
            2,
            seg(
                2,
                vec![],
                vec![LogRecord::TailOf {
                    epoch: 1,
                    jseq: 25,
                    last: 25,
                }],
            ),
        );
        assert!(log_carries_row(&o, 1, 25, 26));
    }
}

#[cfg(test)]
mod hidden_row_tests {
    use super::*;

    fn change(name: &str, seq: u64) -> Vec<LogRecord> {
        let rid = Rid {
            node: 3,
            incarnation: 1,
            seq,
        };
        let made = LogRecord::Unlink {
            parent: 1,
            name: name.into(),
            time_ns: 0,
        };
        vec![made, LogRecord::Completed { rid }]
    }

    fn log(epoch: u64, rows: Vec<u64>, records: Vec<LogRecord>) -> BTreeMap<Seq, Arc<Segment>> {
        let seg = Segment {
            node: 1,
            epoch,
            records,
            through: 0,
            rows,
            origins: Vec::new(),
        };
        BTreeMap::from([(1, Arc::new(seg))])
    }

    #[test]
    fn only_a_dead_node_may_hide_a_row_and_only_one_the_log_has() {
        let row = BackupTx {
            first: 4,
            last: 5,
            records: change("a", 1),
            origin: (0, 0),
        };
        let rows = [(1, row)];
        let check = |alive, log| check_hidden_rows(2, alive, &rows, &log).is_ok();
        let there = || [change("b", 9), change("a", 1)].concat();
        assert!(check(false, log(1, vec![3, 5], there())));
        assert!(!check(true, log(1, vec![3, 5], there())));
        assert!(check_hidden_rows(2, true, &[], &log(1, vec![], vec![])).is_ok());
        // Sent again by a later holder, under a number of its own.
        let mut again = vec![LogRecord::TailOf {
            epoch: 1,
            jseq: 4,
            last: 5,
        }];
        again.extend(change("a", 1));
        assert!(check(false, log(2, vec![7], again)));
        // The number alone is not the change, nor is the change of another request.
        assert!(!check(false, log(1, vec![5], change("b", 9))));
        assert!(!check(false, log(1, vec![5], change("a", 9))));
        assert!(!check(false, log(1, vec![5], change("b", 1))));
        assert!(!check(false, log(1, vec![6], change("b", 9))));
        assert!(!check(false, BTreeMap::new()));
    }
}

/// An op that was answered and then stood in the log behind ops that
/// were invoked after its answer changed nothing that they had put at its
/// names. Judged from the log's own rows and the clients' history, by inode.
pub fn no_op_reaches_a_later_one(
    oracle: &Oracle,
    events: &[HistEvt],
    ticks: &[u64],
) -> Vec<String> {
    let mut invoked: HashMap<Rid, u64> = HashMap::new();
    let mut answered: HashMap<Rid, u64> = HashMap::new();
    for (event, tick) in events.iter().zip(ticks) {
        match event {
            HistEvt::Invoke { rid, .. } => {
                invoked.entry(*rid).or_insert(*tick);
            }
            HistEvt::Return {
                rid,
                ret: NsRet::Ok,
                ..
            } => {
                answered.entry(*rid).or_insert(*tick);
            }
            HistEvt::Return { .. } => {}
        }
    }
    type Name = (Ino, String);
    // What is at each name, and the op that put it there.
    let mut names: HashMap<Name, (Ino, Option<Rid>)> = HashMap::new();
    let mut found = Vec::new();
    let mut open: Vec<&LogRecord> = Vec::new();
    for rec in oracle.unfenced.values().flat_map(|seg| &seg.records) {
        let rid = match rec {
            LogRecord::Completed { rid } => *rid,
            LogRecord::Refused { .. } => {
                open.clear();
                continue;
            }
            rec => {
                open.push(rec);
                continue;
            }
        };
        for rec in open.drain(..) {
            let mut take = |names: &mut HashMap<Name, _>, name: Name| {
                let (ino, put_by): (Ino, Option<Rid>) = names.remove(&name)?;
                let later = put_by.filter(|by| {
                    matches!((answered.get(&rid), invoked.get(by)), (Some(a), Some(i)) if a < i)
                });
                if let Some(by) = later {
                    found.push(format!(
                        "{rid:?} changed {name:?}, inode {ino}, which {by:?} had put there: \
                         that op was invoked after the answer to the first"
                    ));
                }
                Some(ino)
            };
            match rec {
                LogRecord::Create {
                    parent, name, ino, ..
                }
                | LogRecord::Mkdir {
                    parent, name, ino, ..
                }
                | LogRecord::Link {
                    parent, name, ino, ..
                } => {
                    names.insert((*parent, name.clone()), (*ino, Some(rid)));
                }
                LogRecord::Unlink { parent, name, .. } | LogRecord::Rmdir { parent, name, .. } => {
                    take(&mut names, (*parent, name.clone()));
                }
                LogRecord::Rename {
                    parent,
                    name,
                    new_parent,
                    new_name,
                    ..
                } => {
                    let (from, to) = ((*parent, name.clone()), (*new_parent, new_name.clone()));
                    if let Some(ino) = take(&mut names, from) {
                        take(&mut names, to.clone());
                        names.insert(to, (ino, Some(rid)));
                    }
                }
                LogRecord::Exchange {
                    parent,
                    name,
                    new_parent,
                    new_name,
                    ..
                } => {
                    let (a, b) = ((*parent, name.clone()), (*new_parent, new_name.clone()));
                    if let (Some(at_a), Some(at_b)) =
                        (take(&mut names, a.clone()), take(&mut names, b.clone()))
                    {
                        names.insert(a, (at_b, Some(rid)));
                        names.insert(b, (at_a, Some(rid)));
                    }
                }
                _ => {}
            }
        }
    }
    found
}
