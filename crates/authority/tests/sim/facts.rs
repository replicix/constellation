//! A node that starts from the newest commit, as a new mount or a rebuild
//! does: the namespace of the commit and what the commit says of the log
//! (`Meta::load_log_facts`), and nothing else.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use constellation_authority::NodeId;
use constellation_meta::{FloorPins, LoadedFacts, LogFacts, LogRecord, Meta, MetaError};
use constellation_store_s3::LogStore;

use super::node::{CommitRecord, NodeEnv};

/// The entries of a commit's facts tree.
pub type Facts = Vec<(Vec<u8>, Vec<u8>)>;

/// `facts` as the entries of the tree a commit carries.
pub fn entries(facts: LogFacts) -> Facts {
    let outcomes = facts.outcomes.into_iter();
    let outcomes = outcomes.filter_map(|(k, v)| Some((k, v?)));
    facts.small.into_iter().chain(outcomes).collect()
}

/// Whether applying `record` leaves the namespace as it is, and only what the
/// store says beside it changes.
fn is_fact(record: &LogRecord) -> bool {
    matches!(
        record,
        LogRecord::Completed { .. }
            | LogRecord::Refused { .. }
            | LogRecord::InboxAck { .. }
            | LogRecord::RequesterFloor { .. }
            | LogRecord::Unvouched { .. }
            | LogRecord::TailFollows { .. }
            | LogRecord::TailFollowsThrough { .. }
            | LogRecord::TailOf { .. }
            | LogRecord::GroupAbandoned { .. }
            | LogRecord::DropHeld { .. }
            | LogRecord::DropHeldSpans { .. }
    )
}

/// The replica a new node `id` starts on: loaded from the newest commit.
/// `None`: there is no commit yet, so it starts from the log's first segment.
/// With `without_facts` the commit's facts are left out, as before ADR-97.
pub async fn replica_from_newest_commit(
    env: &NodeEnv,
    id: NodeId,
    without_facts: bool,
) -> Option<Arc<Meta>> {
    let commit = {
        let commits = env.commits.lock().unwrap();
        commits.iter().max_by_key(|c| c.seq).cloned()?
    };
    let meta = Meta::open_in_memory().expect("meta");
    meta.set_node_prefix(id).expect("prefix");
    meta.set_deleg_append_replay((env.config)(id, 0).deleg_append_replay);
    let drops = env.recall_drops.clone();
    meta.set_recall_drop_hook(Box::new(move |gen, idx, rid| {
        drops.lock().unwrap().push((id, gen, idx, rid));
    }));
    meta.set_parent_taint_conservative(env.parent_taint_conservative);
    // The namespace alone, with the rows a load derives from it. It is the
    // commit's (`check_commits`).
    let (mut next, mut max_epoch) = (1, 0);
    let log = LogStore::new(env.bucket.raw());
    while next <= commit.applied {
        let run = log.get_run(next, 8).await.expect("the log");
        assert!(!run.is_empty(), "the log ends below commit {}", commit.seq);
        for (seq, payload) in run {
            next = seq + 1;
            let seg = constellation_authority::segment::decode(&payload).expect("segment");
            if seq > commit.applied || (seg.epoch > 0 && seg.epoch < max_epoch) {
                continue;
            }
            max_epoch = max_epoch.max(seg.epoch);
            let mut namespace = seg.records;
            namespace.retain(|r| !is_fact(r));
            meta.apply_records(&namespace).expect("apply");
        }
    }
    meta.begin_bootstrap().expect("begin");
    let facts = (!without_facts)
        .then(|| LoadedFacts::parse(commit.applied, commit.facts).expect("the commit's facts"));
    let whole = meta.load_log_facts(commit.applied, facts).expect("facts");
    assert_eq!(whole, !without_facts, "the facts of commit {}", commit.seq);
    meta.set_applied_seq(commit.applied).expect("position");
    meta.finish_bootstrap().expect("finish");
    Some(Arc::new(meta))
}

/// Without the newest time in each block of outcomes: each replica records
/// an outcome by its own clock.
fn timeless(facts: &Facts) -> BTreeMap<Vec<u8>, Vec<u8>> {
    let without_time = |(k, v): &(Vec<u8>, Vec<u8>)| {
        let skip = match k.first() {
            Some(b'o') => v.iter().position(|b| b & 0x80 == 0).map_or(0, |i| i + 1),
            _ => 0,
        };
        (k.clone(), v[skip..].to_vec())
    };
    facts.iter().map(without_time).collect()
}

/// Whether `k` is a requester's floor and `said` is at least `log`'s: the
/// holder may know a floor it has still to ship, and what a requester has
/// decided it has decided whatever the log holds.
fn floor_ahead(k: &[u8], said: &[u8], log: Option<&Vec<u8>>) -> bool {
    let floor = |v: &[u8]| std::str::from_utf8(v).ok().and_then(FloorPins::decode);
    let Some(said) = floor(said).filter(|_| k.starts_with(b"kreq_floor:")) else {
        return false;
    };
    log.is_none_or(|log| floor(log).is_some_and(|log| said.merge(&log) == said))
}

/// The inbox positions the log's segments answer: the segment, then the epoch
/// and the requester, then the position.
type Acks = Vec<(u64, (u64, u64), (u64, u32))>;

/// Whether `k` is an inbox position, and `said` the end of a batch ahead of
/// `log`'s position in it: the batches between are over (answered to their
/// end, or withdrawn), so no segment after `applied` answers one of them.
fn end_of_batch(k: &[u8], said: &[u8], log: Option<&Vec<u8>>, applied: u64, acks: &Acks) -> bool {
    let pair = |v: &[u8], radix| {
        let (a, b) = std::str::from_utf8(v).ok()?.split_once(':')?;
        let number = |s| u64::from_str_radix(s, radix).ok();
        Some((number(a)?, number(b)?))
    };
    let Some(of) = k.strip_prefix(b"kinbox_ack:").and_then(|k| pair(k, 16)) else {
        return false;
    };
    let Some(said) = pair(said, 10) else {
        return false;
    };
    said.1 == u64::from(u32::MAX)
        && log.is_none_or(|log| pair(log, 10).is_some_and(|log| log < said))
        && acks
            .iter()
            .filter(|(seq, who, _)| *seq > applied && *who == of)
            .all(|(_, _, (n, i))| (*n, u64::from(*i)) > said)
}

/// Whether `k` is the end of a delegation the log never grants: a node ends
/// it once the log proves that (ADR-43), if it had heard of the grant.
fn never_granted(k: &[u8], said: &[u8], log: Option<&Vec<u8>>, granted: &BTreeSet<u64>) -> bool {
    let gen = k.strip_prefix(b"kdeleg_void_cut:");
    let gen = gen.and_then(|k| std::str::from_utf8(k).ok()?.parse().ok());
    gen.is_some_and(|gen| !granted.contains(&gen)) && said == b"0" && log.is_none()
}

/// The inbox positions of the whole log, and the delegations it grants.
async fn read_log(log_store: &LogStore) -> Result<(Acks, BTreeSet<u64>), String> {
    let (mut acks, mut granted) = (Acks::new(), BTreeSet::new());
    let (mut next, mut max_epoch) = (1, 0);
    loop {
        let run = log_store
            .get_run(next, 8)
            .await
            .map_err(|e| e.to_string())?;
        if run.is_empty() {
            return Ok((acks, granted));
        }
        for (seq, payload) in run {
            next = seq + 1;
            let seg = constellation_authority::segment::decode(&payload)
                .map_err(|e| format!("segment {seq}: {e}"))?;
            if seg.epoch > 0 && seg.epoch < max_epoch {
                continue;
            }
            max_epoch = max_epoch.max(seg.epoch);
            granted.extend(seg.records.iter().filter_map(|r| match r {
                LogRecord::DelegateNode { gen, .. } => Some(*gen),
                _ => None,
            }));
            acks.extend(seg.records.iter().filter_map(|r| match *r {
                LogRecord::InboxAck { epoch, node, n, i } => Some((seq, (epoch, node), (n, i))),
                _ => None,
            }));
        }
    }
}

/// Whether `k` is a block of outcomes in which `commit` and `log` differ only
/// in outcomes that a node loaded from the commit knows to be trimmed (ADR-88).
fn trimmed_only(commit: &CommitRecord, log: &Meta, k: &[u8]) -> Result<bool, MetaError> {
    let Some((node, incarnation, block)) = (k.len() == 21 && k[0] == b'o').then(|| {
        let number =
            |at: std::ops::Range<usize>| k[at].iter().fold(0u64, |n, b| (n << 8) | u64::from(*b));
        (number(1..9), number(9..13) as u32, number(13..21))
    }) else {
        return Ok(false);
    };
    let said = Meta::open_in_memory()?;
    said.begin_bootstrap()?;
    let facts = LoadedFacts::parse(commit.applied, commit.facts.clone())?;
    said.load_log_facts(commit.applied, Some(facts))?;
    for seq in block * 256..(block + 1) * 256 {
        let rid = constellation_meta::Rid {
            node,
            incarnation,
            seq,
        };
        // (Ran or refused, and how: not where its row was.)
        let outcome = |m: &Meta| -> Result<_, MetaError> {
            Ok((m.completed_outcome(rid)?.is_some(), m.refused_code(rid)?))
        };
        let (here, there) = (outcome(&said)?, outcome(log)?);
        if here != there && (here.0 || !said.outcome_trimmed(rid)?) {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Every commit says of the log what a node says that applied every segment
/// up to the commit's position.
pub async fn check(log_store: LogStore, commits: &[CommitRecord]) -> Result<(), String> {
    use constellation_authority::Replica;
    let mut commits: Vec<&CommitRecord> = commits.iter().collect();
    commits.sort_by_key(|c| c.applied);
    // (`JoinFrom::NamespaceOnly`: who knows only a part says so.)
    let whole = (b"klog_facts".to_vec(), b"whole".to_vec());
    commits.retain(|c| c.facts.contains(&whole));
    let (acks, granted) = read_log(&log_store).await?;
    let meta = Meta::open_in_memory().map_err(|e| e.to_string())?;
    let (mut at, mut max_epoch) = (0, 0);
    for commit in commits {
        while at < commit.applied {
            let seq = at + 1;
            let payload = log_store
                .get_segment(seq)
                .await
                .map_err(|e| e.to_string())?;
            let seg = constellation_authority::segment::decode(&payload)
                .map_err(|e| format!("segment {seq}: {e}"))?;
            if seg.epoch > 0 && seg.epoch < max_epoch {
                Replica::skip_segment(&meta, seq).map_err(|e| e.to_string())?;
            } else {
                Replica::apply_segment(
                    &meta,
                    seq,
                    seg.epoch,
                    seg.through,
                    &seg.rows,
                    &seg.origins,
                    &seg.records,
                )
                .map_err(|e| format!("segment {seq}: {e}"))?;
                max_epoch = max_epoch.max(seg.epoch);
            }
            at = seq;
        }
        let log = meta
            .read_for_publish(|snap, changed| meta.log_facts_at(snap, changed, true))
            .map_err(|e: MetaError| e.to_string())?
            .ok_or("the replayed log has something to wait for")?;
        let (said, log) = (timeless(&commit.facts), timeless(&entries(log)));
        let differs = |(k, v): &(&Vec<u8>, &Vec<u8>)| {
            let log = log.get(*k);
            log != Some(*v)
                && !floor_ahead(k, v, log)
                && !end_of_batch(k, v, log, commit.applied, &acks)
                && !never_granted(k, v, log, &granted)
        };
        // Which outcomes a holder has trimmed is its own, and the commit says
        // it: `trimmed_only`.
        let own = |k: &Vec<u8>| k.starts_with(b"ktrim_mark:");
        let trimmed = |k: &Vec<u8>| trimmed_only(commit, &meta, k).expect("the commit's facts");
        let wrong = said
            .iter()
            .filter(|(k, _)| !own(k))
            .filter(differs)
            .map(|(k, _)| k)
            .find(|k| !trimmed(k));
        let missing = log
            .keys()
            .filter(|k| !said.contains_key(*k))
            .find(|k| !trimmed(k));
        if let Some(key) = wrong.or(missing) {
            return Err(format!(
                "commit {} by node {} at {}: its fact {} is {:?}, the log's is {:?}",
                commit.seq,
                commit.node,
                commit.applied,
                key.escape_ascii(),
                said.get(key),
                log.get(key),
            ));
        }
    }
    Ok(())
}

/// The control of [`never_granted`]: a commit that ends a delegation at 0 of
/// which the log says nothing passes only if no segment grants it, also none
/// after the commit.
#[tokio::test]
async fn an_end_the_log_does_not_have_fails_if_it_grants_the_delegation() {
    use constellation_authority::segment::encode;
    const GEN: u64 = (1 << 32) | 5;
    let grant = LogRecord::delegate_one(2, GEN, 9, constellation_meta::SubtreeKind::Placed);
    let other = LogRecord::delegate_one(2, GEN + 1, 9, constellation_meta::SubtreeKind::Placed);
    for (at, grant) in [
        (None, &grant),
        (Some(1), &grant),
        (Some(2), &grant),
        (Some(2), &other),
    ] {
        let log = LogStore::new(Arc::new(object_store::memory::InMemory::new()));
        let meta = Meta::open_in_memory().expect("meta");
        for seq in 1..=2 {
            let rid = constellation_meta::Rid {
                node: 1,
                incarnation: 1,
                seq,
            };
            let mut records = vec![LogRecord::Completed { rid }];
            if at == Some(seq) {
                records.push(grant.clone());
            }
            let segment = encode(1, 1, seq, &[], &[], &records).expect("encode");
            log.put_segment(seq, &segment).await.expect("segment");
            if seq == 1 {
                let row: &[(u64, u64)] = &[];
                constellation_authority::Replica::apply_segment(
                    &meta,
                    seq,
                    1,
                    seq,
                    &[],
                    row,
                    &records,
                )
                .expect("apply");
            }
        }
        let facts = meta.read_for_publish(|snap, changed| meta.log_facts_at(snap, changed, true));
        let facts: Result<_, MetaError> = facts;
        let mut commit = CommitRecord {
            node: 1,
            seq: 1,
            applied: 1,
            dump: Vec::new(),
            facts: entries(facts.expect("facts").expect("facts")),
        };
        check(log.clone(), std::slice::from_ref(&commit))
            .await
            .expect("setup: the log's own facts");
        let end = format!("kdeleg_void_cut:{GEN}").into_bytes();
        commit.facts.push((end, b"0".to_vec()));
        commit.facts.sort();
        let passes = check(log, &[commit]).await.is_ok();
        let granted = at.is_some() && *grant != other;
        assert_eq!(passes, !granted, "granted in segment {at:?}: {granted}");
    }
}
