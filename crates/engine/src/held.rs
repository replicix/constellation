//! Plan 30 §M4 item 2: the control-plane side of poison-record isolation
//! — `status`'s `held` section and `constellation repair drop-held <ino>`.
//! The mechanism itself is `constellation_meta::store::held`.

use crate::recovery::{content_left, copy_path, look_for_chunks};
use anyhow::Context as _;
use constellation_control::proto::types::{
    ByteRange, CopyWithZerosStatus, DropHeldChange, DropHeldEnd, DropHeldParams, DropHeldPreview,
    DropHeldWriter, HeldFileStatus, WaitingEndStatus,
};
use constellation_fs_core::cache::DiskCache;
use constellation_meta::{
    DropEnd, DropPreview, Meta, MetaError, PowerCut, RemoteChunk, WaitingEnd,
};
use constellation_store_s3::{registry_scan, ChunkStore};
use object_store::ObjectStore;
use std::collections::{BTreeMap, BTreeSet};

/// `status.held.unread_lists`.
pub(crate) fn unread_lists(
    meta: &Meta,
    upload: &crate::upload::UploadRuntime,
) -> Vec<constellation_control::proto::types::UnreadListStatus> {
    let lists = upload.unread_lists.lock().unwrap().clone().into_iter();
    lists
        .map(
            |list| constellation_control::proto::types::UnreadListStatus {
                ino: list.ino,
                path: meta.path_of(list.ino).ok(),
                damaged: list.damaged,
                error: list.to_string(),
            },
        )
        .collect()
}

/// What was read, or nothing and an entry in `status.held.not_read`: an empty list
/// must not pass for "there is none".
fn read_or_say<T: Default>(
    what: &str,
    read: Result<T, MetaError>,
    not_read: &mut Vec<String>,
) -> T {
    read_or_none(what, read, not_read).unwrap_or_default()
}

/// The same for a number: `null` in the report, never 0.
pub(crate) fn read_or_none<T>(
    what: &str,
    read: Result<T, MetaError>,
    not_read: &mut Vec<String>,
) -> Option<T> {
    read.inspect_err(|error| not_read.push(format!("{what}: {error}")))
        .ok()
}

/// A count for a text or a log line, never 0 if it could not be read.
pub fn count_or_unread(read: Result<u64, MetaError>) -> String {
    match read {
        Ok(count) => count.to_string(),
        Err(error) => format!("an unreadable number of ({error})"),
    }
}

/// `status.held.waiting`: the `ops` operations that wait for a change that is
/// not in the log, the oldest such change, and what repairs it.
pub fn waiting(
    meta: &Meta,
    ops: u64,
    oldest_ms: u64,
    not_read: &mut Vec<String>,
) -> Option<constellation_control::proto::types::WaitingOpsStatus> {
    if ops == 0 {
        return None;
    }
    let mut unknown = Vec::new();
    let row = read_or_say("waiting", meta.oldest_cause(), &mut unknown);
    let inos = row.as_ref().map(|r| r.inos.clone()).unwrap_or_default();
    let remote = read_or_say("remote", meta.remote_chunks(), &mut unknown);
    let lost = read_or_say("inodes", meta.unrecoverable_chunks(), &mut unknown);
    let repair = if let Some(chunk) = remote.iter().find(|c| inos.contains(&c.ino)) {
        format!(
            "waits for node {} to upload a chunk: start that node with its data folder. Only if it \
             is gone for good: `constellation repair drop-held <fs> {} --remote`: {}",
            chunk.node,
            chunk.ino,
            constellation_fs_core::DROP_HELD_FIRST
        )
    } else if let Some((_, ino)) = lost.iter().find(|(_, ino)| inos.contains(ino)) {
        format!(
            "a chunk is lost. If the node that wrote it is away, start it with its data folder. \
             Only if it is gone for good, or has not got it: `constellation repair drop-held <fs> \
             {ino}`: {}",
            constellation_fs_core::DROP_HELD_FIRST
        )
    } else if unknown.is_empty() {
        "none: it goes on when the change is in S3".to_string()
    } else {
        format!("not known: {}", unknown.join("; "))
    };
    not_read.extend(unknown);
    let rid = row.as_ref().and_then(|r| r.rid);
    Some(constellation_control::proto::types::WaitingOpsStatus {
        ops,
        oldest_ms,
        row: row.as_ref().map(|r| r.seq),
        node: rid.map(|r| r.node),
        rid: rid.map(|r| format!("{}.{}.{}", r.node, r.incarnation, r.seq)),
        paths: inos
            .iter()
            .map(|ino| {
                meta.path_of(*ino)
                    .unwrap_or_else(|_| format!("inode {ino}"))
            })
            .collect(),
        repair,
    })
}

/// `status.held.copies_with_zeros`.
fn copies_with_zeros(meta: &Meta, not_read: &mut Vec<String>) -> Vec<CopyWithZerosStatus> {
    read_or_say("copies_with_zeros", meta.copies_with_zeros(), not_read)
        .into_iter()
        .map(|copy| CopyWithZerosStatus {
            path: meta
                .path_of(copy.ino)
                .unwrap_or_else(|_| format!("inode {}", copy.ino)),
            zeros: ranges(copy.zeros),
        })
        .collect()
}

/// `status.held.numbers_reused`.
fn numbers_reused(
    changes: std::collections::BTreeMap<u64, constellation_meta::NumberReused>,
) -> Vec<constellation_control::proto::types::NumberReusedStatus> {
    changes
        .into_iter()
        .map(
            |(row, change)| constellation_control::proto::types::NumberReusedStatus {
                row,
                rid: change.rid.map(request),
                changes: change.changes,
            },
        )
        .collect()
}

/// A request's name, for a person.
fn request(rid: constellation_meta::Rid) -> String {
    format!("{}.{}.{}", rid.node, rid.incarnation, rid.seq)
}

fn ranges(zeros: Vec<(u64, u64)>) -> Vec<ByteRange> {
    zeros
        .into_iter()
        .map(|(offset, len)| ByteRange { offset, len })
        .collect()
}

/// What a look before a `repair drop-held` needs.
pub(crate) struct DropLook<'a> {
    pub meta: &'a Meta,
    pub cache: &'a DiskCache,
    pub store: &'a ChunkStore,
    pub objects: &'a dyn ObjectStore,
    pub node_id: u64,
    /// The other nodes as this one's connections show them.
    pub peers: Vec<PeerSeen>,
    pub around: Around,
}

/// What makes a `repair drop-held` unsafe, as far as this node sees it. A drop is safe
/// only if every node that has a copy of the changes gets to know of it before that copy
/// can go into the log again, and if this node lives to run again what the drop takes along.
#[derive(Clone, Debug)]
pub(crate) struct Around {
    pub power_cut: PowerCut,
    /// The nodes that work without S3 now.
    pub epoch_without_s3: bool,
    /// This node does not reach S3, and others do.
    pub own_s3_outage: bool,
    pub last_ship_error: Option<String>,
    /// The nodes that keep copies of this node's changes until S3 has them. `None`: this node
    /// does not order the changes, so it does not know.
    pub backups: Option<Vec<u64>>,
}

impl Around {
    /// The risks that are there, and those that nobody can tell from here.
    fn risks(&self, peers: &[PeerSeen]) -> (Vec<String>, Vec<String>) {
        let (mut there, mut not_known) = (Vec::new(), Vec::new());
        match self.power_cut {
            PowerCut::No => {}
            PowerCut::Yes => there.push(
                "this node's machine went down while the file system was mounted, and the node \
                 has not been stopped and started cleanly since, with S3 and all nodes there"
                    .to_owned(),
            ),
            PowerCut::Unknown => not_known.push(
                "whether this node's machine went down while the file system was mounted"
                    .to_owned(),
            ),
        }
        not_known.push("whether another node's machine did".to_owned());
        if self.epoch_without_s3 {
            there.push("the nodes work without S3 now".to_owned());
        }
        if self.own_s3_outage {
            there.push("this node does not reach S3".to_owned());
        }
        if let Some(error) = &self.last_ship_error {
            there.push(format!("the last upload of changes to S3 failed: {error}"));
        }
        not_known.push(
            "whether S3 was away for a while before, also when a node was stopped cleanly: other \
             nodes can then have older copies"
                .to_owned(),
        );
        let connected = |node: &u64| peers.iter().any(|p| p.node == *node && p.connected);
        match &self.backups {
            Some(backups) => {
                there.extend(backups.iter().filter(|node| !connected(node)).map(|node| {
                    format!("node {node}, which keeps copies of the changes, is not connected")
                }))
            }
            None => not_known.push(
                "whether every node that keeps copies of the changes is reachable (this node \
                 does not order them)"
                    .to_owned(),
            ),
        }
        (there, not_known)
    }
}

/// Whether `p` allows the drop that `preview` shows. An error says why not.
pub(crate) fn may_drop(p: &DropHeldParams, preview: &DropHeldPreview) -> Result<(), String> {
    if let Some(why) = &preview.refused {
        return Err(format!("nothing was dropped: {why}"));
    }
    let file = constellation_control::shell_word(&preview.file);
    if p.confirm.as_ref() != Some(&preview.file) {
        return Err(format!(
            "nothing was dropped: content of {file} would be lost. `constellation repair \
             drop-held <fs> {} --confirm {file} --may-lose-other-changes` drops it",
            p.ino,
        ));
    }
    if p.may_lose_other_changes {
        return Ok(());
    }
    let mut why = "nothing was dropped: this is not safe in every case, other changes can be \
                   lost or old content can come back"
        .to_owned();
    for risk in &preview.risks {
        why += &format!(". Now: {risk}");
    }
    for unknown in &preview.not_known {
        why += &format!(". Not known: {unknown}");
    }
    Err(why + ". To drop it all the same: --may-lose-other-changes")
}

impl DropLook<'_> {
    /// What a drop of `ino` at `at_unix` would make, and why it must not be
    /// made now. `gone`: the nodes the operator says are gone for good. An
    /// error where that cannot be told. Also what was looked at, for the drop to
    /// compare.
    pub(crate) async fn preview(
        &self,
        ino: u64,
        remote: bool,
        at_unix: i64,
        gone: &[u64],
    ) -> anyhow::Result<(DropHeldPreview, DropPreview)> {
        const UNKNOWN: &str = "whether the content is really gone is not known now";
        let seen = self.meta.drop_held_preview(ino, remote)?;
        let (found, gone_chunks) = look_for_chunks(self.cache, self.store, &seen.lost)
            .await
            .context(UNKNOWN)?;
        let mut copies = Vec::new();
        for (rid, manifest) in &seen.copies {
            let left = content_left(self.cache, self.store, manifest, &gone_chunks)
                .await
                .context(UNKNOWN)?;
            let incomplete = !left.zeros.is_empty();
            copies.push(CopyWithZerosStatus {
                path: copy_path(self.meta, self.node_id, ino, *rid, at_unix, incomplete)?,
                zeros: ranges(left.zeros),
            });
        }
        let writers = self.writers(&seen.writers).await?;
        let refused = if found.is_empty() {
            writers.iter().find_map(|w| writer_speaks_against(w, gone))
        } else {
            Some(format!(
                "{} of the lost chunk(s) are there after all: the change goes to S3 by itself soon",
                found.len()
            ))
        };
        let file = match self.meta.path_of(ino)? {
            // (What a file without a name has for a path, too.)
            path if path == "/" => format!("inode {ino}"),
            path => path,
        };
        let takes = self.meta.changes_a_drop_takes(ino, remote)?.into_iter();
        let (risks, not_known) = self.around.risks(&self.peers);
        let shown = DropHeldPreview {
            changes: takes
                .map(|change| DropHeldChange {
                    rid: change.rid.map(request),
                    changes: change.changes,
                    end: match change.end {
                        DropEnd::GivenUp => DropHeldEnd::GivenUp,
                        DropEnd::TriedAgain => DropHeldEnd::TriedAgain,
                        DropEnd::Stays => DropHeldEnd::Stays,
                    },
                    asker: (change.rid.map(|rid| rid.node)).filter(|node| *node != self.node_id),
                })
                .collect(),
            risks,
            not_known,
            file,
            writers,
            at_unix,
            copies,
            refused,
        };
        Ok((shown, seen))
    }

    /// The other nodes that wrote the content: each may still have it, and
    /// uploads it by itself when it runs.
    async fn writers(&self, writers: &BTreeSet<u64>) -> anyhow::Result<Vec<DropHeldWriter>> {
        let mut others = writers.clone();
        others.remove(&self.node_id);
        if others.is_empty() {
            return Ok(Vec::new());
        }
        let scan = registry_scan(self.objects)
            .await
            .context("which nodes are registered is not known now")?;
        anyhow::ensure!(
            scan.is_complete(),
            "a node's record in S3 cannot be read, so which nodes are registered is not known"
        );
        let live = scan.live();
        Ok(others
            .into_iter()
            .map(|node| {
                let record = live.iter().find(|record| record.node_id == node);
                let peer = self.peers.iter().find(|peer| peer.node == node);
                DropHeldWriter {
                    node,
                    registered: record.is_some(),
                    connected: peer.is_some_and(|peer| peer.connected),
                    // (Its record is written when it starts and when its address
                    // changes: an old date does not say that it is gone.)
                    last_seen_unix: peer
                        .and_then(|peer| peer.last_seen_unix)
                        .or(record.map(|r| r.p2p_updated_unix.unwrap_or(r.created_unix))),
                }
            })
            .collect())
    }
}

/// What this node's connections say of another one.
pub(crate) struct PeerSeen {
    pub node: u64,
    pub connected: bool,
    pub last_seen_unix: Option<i64>,
}

/// Why nothing is dropped because of `writer`, unless `gone` names it.
fn writer_speaks_against(writer: &DropHeldWriter, gone: &[u64]) -> Option<String> {
    let node = writer.node;
    if writer.registered && writer.connected {
        return Some(format!(
            "node {node} wrote the content and is running: it may still have it, and then uploads \
             it by itself. If it does not (see `status` there), unmount it and run this again"
        ));
    }
    if !writer.registered || gone.contains(&node) {
        return None;
    }
    Some(format!(
        "node {node} wrote the content and may still have it. It is registered, and whether it runs \
         is not known here. Start it again with its data folder, and it uploads the \
         content by itself. Only if it is gone for good: --writer-gone {node}"
    ))
}

/// `status.held.waiting_ends`; `remote` has the nodes that still upload.
fn waiting_ends(
    meta: &Meta,
    ends: &BTreeMap<u64, WaitingEnd>,
    remote: &Result<Vec<RemoteChunk>, MetaError>,
    now_ms: i64,
) -> Vec<WaitingEndStatus> {
    let uploaders = |files: &BTreeSet<constellation_fs_core::Ino>| {
        let theirs = (remote.iter().flatten()).filter(|chunk| files.contains(&chunk.ino));
        let nodes: BTreeSet<u64> = theirs.map(|chunk| chunk.node).collect();
        nodes.into_iter().collect()
    };
    ends.iter()
        .map(|(&gen, end)| WaitingEndStatus {
            gen: constellation_meta::delegation::GenLabel::of(gen).to_string(),
            node: end.node,
            dirs: end.dirs.iter().map(|ino| with_path(meta, *ino)).collect(),
            files: end.files.iter().map(|ino| with_path(meta, *ino)).collect(),
            uploaders: uploaders(&end.files),
            uploaders_error: remote.as_ref().err().map(ToString::to_string),
            age_s: (now_ms - end.since_ms).max(0).unsigned_abs() / 1000,
        })
        .collect()
}

/// `status.held`: what the last ship round held back, per poisoned inode.
pub fn status(meta: &Meta) -> constellation_control::proto::types::HeldStatus {
    let summary = meta.held_summary();
    // A poisoned inode with nothing journaled for it (its manifest shipped
    // before the chunk went missing, or was already dropped) still shows,
    // so the lost chunk is visible; the summary is only refreshed by a
    // ship round, so read the recorded marks directly too.
    let mut inodes = summary.inodes.clone();
    let mut not_read = Vec::new();
    for (hash, ino) in read_or_say("inodes", meta.unrecoverable_chunks(), &mut not_read) {
        let entry = inodes.entry(ino).or_default();
        if !entry.missing.contains(&hash) {
            entry.missing.push(hash);
        }
    }
    let now_ms = replicix_objcas::lease::now_unix_ms();
    let remote = meta.remote_chunks();
    let waiting_ends = waiting_ends(meta, &summary.ends, &remote, now_ms);
    let remote = read_or_say("remote", remote, &mut not_read);
    let remote = remote
        .into_iter()
        .map(|r| constellation_control::proto::types::RemoteChunkStatus {
            ino: r.ino,
            path: meta.path_of(r.ino).ok(),
            node: r.node,
            chunk: r.hash.to_hex(),
            age_s: (now_ms - r.enrolled_ms).max(0) as u64 / 1000,
        })
        .collect();
    let awaiting = read_or_say("awaiting", meta.pending_replays(), &mut not_read)
        .into_iter()
        .filter_map(|q| {
            let placeholder = q.await_retry?;
            Some(constellation_control::proto::types::AwaitingRetryStatus {
                node: q.rid.node,
                rid: format!("{}.{}.{}", q.rid.node, q.rid.incarnation, q.rid.seq),
                age_s: (now_ms - placeholder.since_ms).max(0) as u64 / 1000,
                keys: (placeholder.keys.dentries.len()
                    + placeholder.keys.inos.len()
                    + placeholder.keys.shared.len()) as u64,
            })
        })
        .collect();
    let unconfirmed = meta
        .ship_gate()
        .map(|gate| gate.waiting())
        .unwrap_or_default()
        .into_iter()
        .map(
            |w| constellation_control::proto::types::UnconfirmedFileStatus {
                ino: w.ino,
                path: meta.path_of(w.ino).ok(),
                chunks: w.chunks,
                age_s: w.since.elapsed().as_secs(),
            },
        )
        .collect();
    let (set_aside, set_aside_error) = match meta.replays_set_aside() {
        Ok(rows) => (rows, None),
        Err(error) => {
            not_read.push(format!("set_aside: {error}"));
            (Vec::new(), Some(error.to_string()))
        }
    };
    let copies_with_zeros = copies_with_zeros(meta, &mut not_read);
    let set_aside = set_aside
        .into_iter()
        .map(
            |(rid, op, refusal)| constellation_control::proto::types::SetAsideStatus {
                rid: format!("{}.{}.{}", rid.node, rid.incarnation, rid.seq),
                op: described(&op),
                reason: refusal.reason,
                age_s: (now_ms / 1_000 - refusal.ts_unix).max(0).unsigned_abs(),
            },
        )
        .collect();
    constellation_control::proto::types::HeldStatus {
        waiting: None,
        unread_lists: Vec::new(),
        unconfirmed,
        transactions: summary.transactions,
        records: summary.records,
        oldest_seq: summary.oldest_seq,
        opaque: summary.opaque,
        deferred: summary.deferred,
        behind_inbox: summary
            .behind_inbox
            .iter()
            .map(
                |(&node, &transactions)| constellation_control::proto::types::BehindInboxStatus {
                    node,
                    transactions,
                },
            )
            .collect(),
        drop_sessions_deferred: 0,
        publish_waits_drop: meta.publish_waits_for_drop(),
        log_facts_unknown: !meta.log_facts_whole().unwrap_or(false),
        log_facts_unreadable: meta.facts_unreadable(),
        control_rows_again: meta.control_rows_again(),
        acked_lost_total: summary.acked_lost_total,
        remote,
        awaiting,
        set_aside,
        set_aside_error,
        copies_with_zeros,
        not_read,
        numbers_reused: numbers_reused(summary.numbers_reused),
        scratch_in_doubt: meta
            .scratch_all_in_doubt()
            .into_iter()
            .map(
                |(ino, parent, name)| constellation_control::proto::types::ScratchFileStatus {
                    ino,
                    parent,
                    name,
                },
            )
            .collect(),
        waiting_ends,
        inodes: inodes
            .into_iter()
            .map(
                |(ino, held)| constellation_control::proto::types::HeldInodeStatus {
                    ino,
                    path: meta.path_of(ino).ok(),
                    missing_chunks: held.missing.iter().map(|h| h.to_hex()).collect(),
                    seeds: held.seeds,
                    written_by: held.writers.iter().copied().collect(),
                },
            )
            .collect(),
    }
}

fn with_path(meta: &Meta, ino: constellation_fs_core::Ino) -> HeldFileStatus {
    HeldFileStatus {
        ino,
        path: meta.path_of(ino).ok(),
    }
}

/// `op` for a person, without the bytes of a value it writes.
fn described(op: &constellation_meta::MutateOp) -> String {
    use constellation_meta::MutateOp;
    match op {
        MutateOp::SetXattr {
            ino, name, value, ..
        } => format!(
            "SetXattr {{ ino: {ino}, name: {name:?}, {} bytes }}",
            value.len()
        ),
        MutateOp::Records { records } => format!("Records {{ {} records }}", records.len()),
        op => format!("{op:?}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use constellation_meta::MetaStore;

    fn around() -> Around {
        Around {
            power_cut: PowerCut::No,
            epoch_without_s3: false,
            own_s3_outage: false,
            last_ship_error: None,
            backups: Some(vec![2, 3]),
        }
    }

    /// Each risk that this node sees is named, and what it cannot tell is not left out.
    #[test]
    fn a_drop_names_its_risks_and_what_is_not_known() {
        let peers = |connected: &[u64]| -> Vec<PeerSeen> {
            let seen = |node| PeerSeen {
                node,
                connected: connected.contains(&node),
                last_seen_unix: None,
            };
            [2, 3].map(seen).into()
        };
        let (there, not_known) = around().risks(&peers(&[2, 3]));
        assert!(there.is_empty(), "{there:?}");
        assert_eq!(not_known.len(), 2, "{not_known:?}");
        for (around, connected, risk) in [
            (around(), &[2][..], "node 3"),
            (
                Around {
                    power_cut: PowerCut::Yes,
                    ..around()
                },
                &[2, 3],
                "went down",
            ),
            (
                Around {
                    epoch_without_s3: true,
                    ..around()
                },
                &[2, 3],
                "without S3",
            ),
            (
                Around {
                    own_s3_outage: true,
                    ..around()
                },
                &[2, 3],
                "does not reach S3",
            ),
            (
                Around {
                    last_ship_error: Some("no".into()),
                    ..around()
                },
                &[2, 3],
                "failed: no",
            ),
        ] {
            let (there, _) = around.risks(&peers(connected));
            assert_eq!(there.len(), 1, "{there:?}");
            assert!(there[0].contains(risk), "{there:?}");
        }
        for (around, what) in [
            (
                Around {
                    power_cut: PowerCut::Unknown,
                    ..around()
                },
                "this node's machine",
            ),
            (
                Around {
                    backups: None,
                    ..around()
                },
                "does not order",
            ),
        ] {
            let (there, not_known) = around.risks(&peers(&[]));
            assert!(
                there.iter().all(|risk| risk.starts_with("node")),
                "{there:?}"
            );
            assert!(
                not_known.iter().any(|known| known.contains(what)),
                "{not_known:?}"
            );
        }
    }

    /// A drop needs the file's name and the word that it is not safe, and says what it sees.
    #[test]
    fn a_drop_needs_both_words() {
        let preview = DropHeldPreview {
            file: "/f".into(),
            risks: vec!["S3 is away".into()],
            not_known: vec!["the weather".into()],
            ..Default::default()
        };
        let ask = |confirm: Option<&str>, may_lose_other_changes| DropHeldParams {
            ino: 7,
            confirm: confirm.map(str::to_owned),
            may_lose_other_changes,
            ..Default::default()
        };
        assert_eq!(may_drop(&ask(Some("/f"), true), &preview), Ok(()));
        assert!(may_drop(&ask(None, true), &preview).is_err());
        let refused = may_drop(&ask(Some("/f"), false), &preview).unwrap_err();
        for part in [
            "--may-lose-other-changes",
            "Now: S3 is away",
            "Not known: the weather",
        ] {
            assert!(refused.contains(part), "{part}: {refused}");
        }
        let there = DropHeldPreview {
            refused: Some("it is there".into()),
            ..preview
        };
        assert!(may_drop(&ask(Some("/f"), true), &there).is_err());
    }

    /// A waiting end whose uploaders cannot be read says so, not "none is known".
    #[test]
    fn a_waiting_end_says_that_its_uploaders_could_not_be_read() {
        let meta = Meta::open_in_memory().unwrap();
        let hash = replicix_chunkfmt::ChunkHash::of(b"never uploaded");
        meta.enroll_remote_chunks(7, &[hash], 2).unwrap();
        let end = WaitingEnd {
            node: 3,
            dirs: BTreeSet::new(),
            files: [7].into(),
            since_ms: 0,
        };
        let ends = BTreeMap::from([(1, end)]);
        let seen = |remote| {
            let end = waiting_ends(&meta, &ends, &remote, 1_000).remove(0);
            (end.uploaders, end.uploaders_error.is_some())
        };
        assert_eq!(seen(meta.remote_chunks()), (vec![2], false));
        constellation_meta::fail_reads_on_this_thread_for_tests("remote chunks", 0, 1);
        assert_eq!(seen(meta.remote_chunks()), (vec![], true));
    }

    /// `status` names the change the waiting operations need, and the repair.
    #[test]
    fn waiting_names_the_change_and_its_repair() {
        let meta = Meta::open_in_memory().unwrap();
        meta.set_holder_epoch(1);
        meta.mkdir(constellation_fs_core::types::ROOT_INO, "cause", 0o755, 0, 0)
            .unwrap();
        assert!(
            waiting(&meta, 0, 0, &mut Vec::new()).is_none(),
            "nothing waits"
        );
        let status = waiting(&meta, 2, 40, &mut Vec::new()).expect("two wait");
        assert_eq!((status.ops, status.oldest_ms), (2, 40));
        let row = status.row.expect("named");
        assert!(
            (1..=meta.journal_tip().unwrap()).contains(&row),
            "{status:?}"
        );
        assert!(
            status.paths.iter().any(|p| p.contains("cause")),
            "{status:?}"
        );
        assert!(status.repair.starts_with("none"), "{status:?}");
        let ino = meta
            .lookup(constellation_fs_core::types::ROOT_INO, "cause")
            .unwrap()
            .unwrap()
            .ino;
        let hash = replicix_chunkfmt::ChunkHash::of(b"never uploaded");
        meta.enroll_remote_chunks(ino, &[hash], 2).unwrap();
        let status = waiting(&meta, 2, 40, &mut Vec::new()).unwrap();
        assert!(status.repair.contains("node 2"), "{status:?}");
        assert!(
            status.repair.contains(&format!("{ino} --remote")),
            "{status:?}"
        );
    }
}
