//! What a store holds that exists nowhere else: asked before a state
//! directory is removed (`constellation export`, the CSI plugin's retired
//! node identities). A directory is removed only when this shows that
//! nothing is lost with it; every error means "keep it".

use super::spec::FwdKind;
use super::Meta;
use crate::error::MetaError;
use crate::MetaStore as _;
use fjall::Readable;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

/// fjall's version marker: without it an open makes a new, empty database
/// where the old one was, so a directory with files and no marker is never
/// opened.
const VERSION_MARKER: &str = "version";

/// Set, on stable storage, before a self-leave's retirement is sent, and
/// cleared once its outcome is known: while it is set the node may be retired
/// already.
pub const LEAVE_UNSETTLED: &str = "leave_unsettled";

/// The lease epochs, comma-separated, whose streamed rows this node
/// acknowledged ([`Meta::note_stream_acked`]).
const STREAM_ACKED: &str = "stream_acked";

/// What a store holds that the log does not carry yet.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Unshipped {
    /// Journal rows.
    pub journal: u64,
    /// Chunks owed to the bucket.
    pub uploads: u64,
    /// Stranded operations waiting to be run again.
    pub replays: u64,
    /// Transactions held for other nodes (backup tails, member copies, streams
    /// acknowledged in a continuation epoch).
    /// Not counted once the node has left: nobody can ask it for them.
    pub held_for_others: u64,
    /// Operations another node answered that the log does not show yet
    /// ([`Meta::forwarded_awaiting_log`], without the replays). Not counted
    /// once the node has left.
    pub awaiting_log: u64,
}

impl Unshipped {
    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }
}

impl std::fmt::Display for Unshipped {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} journal rows, {} chunks not uploaded, {} operations to run again, {} \
             transactions held for other nodes, {} answered operations not in the log yet",
            self.journal, self.uploads, self.replays, self.held_for_others, self.awaiting_log
        )
    }
}

/// The rows a node holds for other nodes that the log does not carry yet
/// ([`Meta::held_for_others`]). It acknowledged them, so their owners answered
/// clients on them: their loss with this node can be the loss of the last copy.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HeldForOthers {
    /// As the root's backup.
    pub root: u64,
    /// As a member of an earlier root's group, by lease epoch.
    pub epochs: BTreeMap<u64, u64>,
    /// As a delegate's backup, by generation.
    pub streams: BTreeMap<u64, u64>,
}

impl HeldForOthers {
    pub fn total(&self) -> u64 {
        self.root + self.epochs.values().sum::<u64>() + self.streams.values().sum::<u64>()
    }
}

/// What a node held at one moment of the rows other nodes streamed to it
/// ([`Meta::streamed_extent`]): the last journal seq, by lease epoch.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StreamedExtent(BTreeMap<u64, u64>);

/// What [`inspect_store`] read.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StoreSummary {
    /// The node id the store claimed, as recorded.
    pub node_id: Option<String>,
    /// The node left the cluster (or was retired).
    pub left: bool,
    pub unshipped: Unshipped,
}

/// Why a store could not be read: nothing about it is known.
#[derive(Debug, thiserror::Error)]
pub enum InspectError {
    #[error("cannot look at {}: {source}", path.display())]
    Io {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("{} has files but no {VERSION_MARKER} file: a damaged store", path.display())]
    Damaged { path: PathBuf },
    #[error("cannot read the store {}: {source}", path.display())]
    Store { path: PathBuf, source: MetaError },
}

impl InspectError {
    /// The store stands refused for a fault: its directory is not removed,
    /// forced or not.
    pub fn is_store_fault(&self) -> bool {
        matches!(
            self,
            Self::Store {
                source: MetaError::StoreFault(_),
                ..
            }
        )
    }
}

/// Read the store at `db`. `Ok(None)`: there is no store (nothing at `db`,
/// or an empty directory). Every doubt is an error.
pub fn inspect_store(db: &Path) -> Result<Option<StoreSummary>, InspectError> {
    let io = |path: &Path, source| InspectError::Io {
        path: path.to_path_buf(),
        source,
    };
    match std::fs::symlink_metadata(db) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(io(db, e)),
        Ok(_) => {}
    }
    // A link that leads nowhere fails here: what it named may come back.
    let mut entries = std::fs::read_dir(db).map_err(|e| io(db, e))?;
    match entries.next() {
        None => return Ok(None),
        Some(Err(e)) => return Err(io(db, e)),
        Some(Ok(_)) => {}
    }
    let marker = db.join(VERSION_MARKER);
    if !marker.try_exists().map_err(|e| io(&marker, e))? {
        return Err(InspectError::Damaged {
            path: db.to_path_buf(),
        });
    }
    let failed = |source| InspectError::Store {
        path: db.to_path_buf(),
        source,
    };
    match Meta::open(db) {
        Ok(meta) => meta.summary().map(Some).map_err(failed),
        // A first load from the bucket that never finished: the node never
        // served, so all of it is the bucket's.
        Err(MetaError::BootstrapInterrupted) => Ok(Some(StoreSummary::default())),
        Err(e) => Err(failed(e)),
    }
}

impl Meta {
    /// What this store holds that the log does not carry yet.
    pub fn unshipped(&self) -> Result<Unshipped, MetaError> {
        let mut held_for_others = 0;
        let mut awaiting_log = 0;
        if !self.left()? {
            // (First: a takeover makes these copies part of a tail, and a tail
            // part of the journal. Counted twice on their way, never not.)
            let streamed = self.streamed_left(&self.streamed_extent()?)?;
            held_for_others += streamed.values().sum::<u64>();
            awaiting_log = self
                .forwarded_awaiting_log()?
                .iter()
                .filter(|(_, kind)| matches!(kind, FwdKind::Shadow | FwdKind::StreamedOwn))
                .count() as u64;
            let r = self.db.read_tx();
            for guard in r.iter(&self.backup_tail) {
                let (key, value) = guard.into_inner()?;
                if !super::backup::is_hole(&key, &value)? {
                    held_for_others += 1;
                }
            }
            drop(r);
        }
        Ok(Unshipped {
            journal: self.journal_len()?,
            uploads: self.pending_upload_count()?,
            replays: self.pending_replays()?.len() as u64,
            held_for_others,
            awaiting_log,
        })
    }

    /// The rows this node holds for other nodes that the log does not carry
    /// yet, by kind, all from one snapshot.
    pub fn held_for_others(&self) -> Result<HeldForOthers, MetaError> {
        #[cfg(any(test, feature = "test-util"))]
        super::backup::injected_read_fault()?;
        let r = self.db.read_tx();
        let mut held = HeldForOthers::default();
        let mut logged = (0, 0);
        for guard in r.iter(&self.backup_tail) {
            let (key, value) = guard.into_inner()?;
            let (slot, idx) = super::backup::decode_tail_key(&key)?;
            if let Some(gen) = super::backup::gen_of_deleg_slot(slot) {
                // (Kept until the generation ends, in the log or not.)
                if logged.0 != gen {
                    let key = super::local::deleg_log_idx_key(gen);
                    logged = (
                        gen,
                        super::kv_number_tx(&r, &self.local, &key)?.unwrap_or(0),
                    );
                }
                if idx > logged.1 {
                    *held.streams.entry(gen).or_default() += 1;
                }
            } else if slot >= super::member::MEMBER_COPY_BASE {
                if !super::member::is_hole(&value)? {
                    *held
                        .epochs
                        .entry(slot - super::member::MEMBER_COPY_BASE)
                        .or_default() += 1;
                }
            } else if !super::backup::is_hole(&key, &value)? {
                held.root += 1;
            }
        }
        Ok(held)
    }

    /// Record, on disk, that this node acknowledges rows streamed to it under
    /// lease `epoch` (as a member of a continuation epoch). Before the first
    /// such acknowledgement: what it holds of that epoch counts from then on.
    pub fn note_stream_acked(&self, epoch: u64) -> Result<(), MetaError> {
        let mut acked = self.stream_acked()?;
        if acked.contains(&epoch) {
            // (By an earlier call whose sync failed, or before a restart.)
            return self.sync();
        }
        // (An epoch of which nothing is left here is done with.)
        let held = self.committed_streamed()?;
        acked.retain(|e| held.iter().any(|(of, _)| of == e));
        acked.insert(epoch);
        let list: Vec<String> = acked.iter().map(u64::to_string).collect();
        self.kv_set_durable(STREAM_ACKED, &list.join(","))
    }

    fn stream_acked(&self) -> Result<BTreeSet<u64>, MetaError> {
        let Some(list) = self.kv_get(STREAM_ACKED)? else {
            return Ok(BTreeSet::new());
        };
        let bad = |_| MetaError::Invalid(format!("{STREAM_ACKED} is not a list of epochs: {list}"));
        list.split(',').map(|e| e.parse().map_err(bad)).collect()
    }

    /// How far this node's copies of the rows streamed to it as committed reach
    /// now, by lease epoch: of the epochs it acknowledged rows of
    /// ([`Self::note_stream_acked`]). Any other copy is one more reader's, on
    /// which nobody was answered.
    pub fn streamed_extent(&self) -> Result<StreamedExtent, MetaError> {
        let acked = self.stream_acked()?;
        let mut through = BTreeMap::new();
        for (epoch, last) in self.committed_streamed()? {
            if acked.contains(&epoch) {
                let to = through.entry(epoch).or_insert(0);
                *to = last.max(*to);
            }
        }
        Ok(StreamedExtent(through))
    }

    /// The copies of `extent` the log does not carry yet, by lease epoch. (What
    /// a busy node streamed since is not counted: the count reaches 0.)
    pub fn streamed_left(&self, extent: &StreamedExtent) -> Result<BTreeMap<u64, u64>, MetaError> {
        let mut left = BTreeMap::new();
        for (epoch, last) in self.committed_streamed()? {
            if extent.0.get(&epoch).is_some_and(|through| last <= *through) {
                *left.entry(epoch).or_default() += 1;
            }
        }
        Ok(left)
    }

    /// Whether this node may be retired in the registry: it has left, or a
    /// retirement of it was sent and S3 has not told how it ended
    /// ([`LEAVE_UNSETTLED`]). Such a node vouches for nothing.
    pub fn may_be_retired(&self) -> Result<bool, MetaError> {
        Ok(self.left()? || self.kv_get(LEAVE_UNSETTLED)?.is_some())
    }

    fn left(&self) -> Result<bool, MetaError> {
        Ok(self.kv_get("left")?.as_deref() == Some("1"))
    }

    /// [`inspect_store`]'s reading of an open store.
    fn summary(&self) -> Result<StoreSummary, MetaError> {
        Ok(StoreSummary {
            node_id: self.kv_get("node_id")?,
            left: self.left()?,
            unshipped: self.unshipped()?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MetaStore;
    use constellation_fs_core::types::ROOT_INO;

    fn read(db: &Path) -> StoreSummary {
        inspect_store(db).expect("read").expect("a store")
    }

    #[test]
    fn no_store_is_nothing_there_or_an_empty_directory() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("meta.db");
        assert_eq!(inspect_store(&db).unwrap(), None);
        std::fs::create_dir(&db).unwrap();
        assert_eq!(inspect_store(&db).unwrap(), None);
    }

    /// Copies count only of the lease epochs this node acknowledged rows of,
    /// after a restart too; an epoch nothing is left of is forgotten.
    #[test]
    fn a_streamed_copy_counts_once_its_epoch_is_acknowledged() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("meta.db");
        let meta = Meta::open(&db).unwrap();
        let stream = |meta: &Meta, epoch: u64, jseq: u64, committed: bool| {
            let rid = crate::Rid {
                node: 2,
                incarnation: 1,
                seq: epoch * 10 + jseq,
            };
            let records = [crate::LogRecord::Completed { rid }];
            meta.install_streamed_committed(epoch, 2, jseq, jseq, &records, committed, (0, 0))
                .unwrap();
        };
        meta.note_stream_acked(1).unwrap();
        stream(&meta, 2, 1, true);
        stream(&meta, 3, 1, true);
        stream(&meta, 3, 2, false);
        assert_eq!(meta.streamed_extent().unwrap(), StreamedExtent::default());
        meta.note_stream_acked(2).unwrap();
        assert_eq!(meta.stream_acked().unwrap(), BTreeSet::from([2]));
        meta.note_stream_acked(3).unwrap();
        drop(meta);

        let meta = Meta::open(&db).unwrap();
        let extent = meta.streamed_extent().unwrap();
        assert_eq!(extent, StreamedExtent(BTreeMap::from([(2, 1), (3, 1)])));
        // (A state directory is deleted, and its node retired, on this count.)
        assert_eq!(meta.unshipped().unwrap().held_for_others, 2);
        assert!(meta.unshipped_work().unwrap().is_some());
        stream(&meta, 3, 3, true);
        let left = meta.streamed_left(&extent).unwrap();
        assert_eq!(
            left,
            BTreeMap::from([(2, 1), (3, 1)]),
            "not what came since"
        );
        meta.kv_set(STREAM_ACKED, "3,x").unwrap();
        assert!(meta.streamed_extent().is_err());
        assert!(meta.unshipped().is_err());
        meta.kv_set("left", "1").unwrap();
        assert_eq!(meta.unshipped().unwrap().held_for_others, 0);
    }

    /// An epoch that is in the list without a sync of its own (that sync failed,
    /// or the process ended before it) is acknowledged on after a sync only.
    #[test]
    fn a_note_that_was_not_synced_is_synced_when_asked_again() {
        let meta = Meta::open_in_memory().unwrap();
        meta.kv_set(STREAM_ACKED, "4").unwrap();
        let synced = meta.sync_count();
        meta.note_stream_acked(4).unwrap();
        assert_eq!(meta.sync_count(), synced + 1);
    }

    #[test]
    fn a_fresh_store_holds_nothing_and_a_write_is_counted() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("meta.db");
        drop(Meta::open(&db).unwrap());
        assert!(read(&db).unshipped.is_empty());
        let meta = Meta::open(&db).unwrap();
        meta.kv_set("node_id", "7").unwrap();
        MetaStore::mkdir(&meta, ROOT_INO, "d", 0o755, 0, 0).unwrap();
        drop(meta);
        let s = read(&db);
        assert_eq!(s.node_id.as_deref(), Some("7"));
        assert!(s.unshipped.journal > 0, "{s:?}");
        assert!(!s.unshipped.is_empty());
    }

    /// Fails before: a delegate's rows are kept until the generation ends, so
    /// the ones the log has kept a leaving node for as long as the stream.
    #[test]
    fn rows_held_for_other_nodes_are_counted_by_kind_and_not_once_logged() {
        use crate::{BackupTx, DelegateTx, LogRecord};
        let meta = Meta::open_in_memory().unwrap();
        assert_eq!(meta.held_for_others().unwrap(), HeldForOthers::default());
        let tx = |n: u64, records: Vec<LogRecord>| BackupTx {
            first: n,
            last: n,
            records,
            origin: (0, 0),
        };
        let row = || {
            vec![LogRecord::Completed {
                rid: crate::Rid {
                    node: 1,
                    incarnation: 1,
                    seq: 1,
                },
            }]
        };
        meta.backup_append(4, &[tx(1, row()), tx(2, Vec::new())])
            .unwrap();
        meta.member_copy_put(3, 1, &[tx(1, row()), tx(2, Vec::new())])
            .unwrap();
        let stream: Vec<_> = (1..=3)
            .map(|idx| DelegateTx {
                idx,
                rid: None,
                records: row(),
                deps: Default::default(),
            })
            .collect();
        meta.deleg_backup_append(7, 0, &stream).unwrap();
        meta.deleg_backup_append(8, 0, &stream[..1]).unwrap();
        let mut held = HeldForOthers {
            root: 1,
            epochs: [(3, 1)].into(),
            streams: [(7, 3), (8, 1)].into(),
        };
        assert_eq!(meta.held_for_others().unwrap(), held);
        assert_eq!(held.total(), 6);
        let key = crate::store::local::deleg_log_idx_key(7);
        for logged in [2, 3] {
            meta.kv_set(&key, &logged.to_string()).unwrap();
            held.streams.insert(7, 3 - logged);
            held.streams.retain(|_, rows| *rows > 0);
            assert_eq!(meta.held_for_others().unwrap(), held);
        }
        meta.kv_set(&key, "three").unwrap();
        meta.held_for_others().unwrap_err();
    }

    #[test]
    fn a_chunk_owed_to_the_bucket_is_counted() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("meta.db");
        let meta = Meta::open(&db).unwrap();
        meta.add_pending_upload(&replicix_chunkfmt::ChunkHash([1; 32]), 2)
            .unwrap();
        drop(meta);
        assert_eq!(read(&db).unshipped.uploads, 1);
    }

    #[test]
    fn an_operation_to_run_again_is_counted() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("meta.db");
        let meta = Meta::open(&db).unwrap();
        let rid = crate::rid::Rid {
            node: 1,
            incarnation: 1,
            seq: 1,
        };
        let op = crate::mutate::MutateOp::Rmdir {
            parent: ROOT_INO,
            name: "d".into(),
        };
        meta.queue_replay(rid, &op, &Default::default()).unwrap();
        drop(meta);
        assert_eq!(read(&db).unshipped.replays, 1);
    }

    /// A backup's tail is another node's data until the log carries it; a
    /// node that left can no longer be asked for it.
    #[test]
    fn rows_held_for_another_node_count_until_the_node_has_left() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("meta.db");
        let meta = Meta::open(&db).unwrap();
        let tx = crate::BackupTx {
            first: 1,
            last: 1,
            records: vec![crate::record::LogRecord::Mkdir {
                parent: ROOT_INO,
                name: "d".into(),
                ino: 2,
                mode: 0o755,
                uid: 0,
                gid: 0,
                time_ns: 0,
            }],
            origin: (0, 0),
        };
        meta.backup_append(1, std::slice::from_ref(&tx)).unwrap();
        drop(meta);
        assert_eq!(read(&db).unshipped.held_for_others, 1);
        Meta::open(&db).unwrap().kv_set("left", "1").unwrap();
        let s = read(&db);
        assert!(s.left && s.unshipped.is_empty(), "{s:?}");
    }

    #[test]
    fn a_store_that_cannot_be_opened_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("meta.db");
        let held = Meta::open(&db).unwrap();
        assert!(inspect_store(&db).is_err(), "held by another");
        drop(held);
        assert!(inspect_store(&db).is_ok());

        // Without the marker fjall would make a new, empty database.
        let marker = db.join(VERSION_MARKER);
        let kept = std::fs::read(&marker).unwrap();
        std::fs::remove_file(&marker).unwrap();
        assert!(matches!(
            inspect_store(&db),
            Err(InspectError::Damaged { .. })
        ));
        assert!(!marker.exists(), "nothing was made anew");

        // A newer format.
        std::fs::write(&marker, b"no such format").unwrap();
        assert!(matches!(
            inspect_store(&db),
            Err(InspectError::Store { .. })
        ));
        std::fs::write(&marker, kept).unwrap();

        std::fs::write(db.join("store-fault.json"), b"{").unwrap();
        assert!(inspect_store(&db).unwrap_err().is_store_fault());
    }

    #[test]
    fn a_link_that_leads_nowhere_is_not_an_absent_store() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("meta.db");
        std::os::unix::fs::symlink(dir.path().join("unmounted"), &db).unwrap();
        assert!(inspect_store(&db).is_err());
        std::fs::remove_file(&db).unwrap();
        std::fs::write(&db, b"not a directory").unwrap();
        assert!(inspect_store(&db).is_err());
    }

    #[test]
    fn an_answered_operation_not_in_the_log_is_counted_until_the_node_has_left() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("meta.db");
        let meta = Meta::open(&db).unwrap();
        let rid = crate::rid::Rid {
            node: 2,
            incarnation: 1,
            seq: 1,
        };
        let ino = (7 << 40) | 1;
        let records = [
            crate::LogRecord::Create {
                parent: ROOT_INO,
                name: "f".into(),
                ino,
                mode: 0o644,
                uid: 0,
                gid: 0,
                time_ns: 1,
            },
            crate::LogRecord::Completed { rid },
        ];
        let op = crate::mutate::MutateOp::Create {
            parent: ROOT_INO,
            name: "f".into(),
            ino,
            mode: 0o644,
            uid: 0,
            gid: 0,
        };
        assert!(meta
            .install_shadow(rid, 1, &op, &records)
            .unwrap()
            .installed());
        assert_eq!(meta.unshipped().unwrap().awaiting_log, 1);
        meta.kv_set("left", "1").unwrap();
        assert_eq!(meta.unshipped().unwrap().awaiting_log, 0);
    }

    /// An answered operation whose record cannot be read is an error, not
    /// "nothing is waiting": the state directory goes on that word.
    #[test]
    fn an_unreadable_answered_operation_is_an_error_not_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("meta.db");
        let meta = Meta::open(&db).unwrap();
        let rid = crate::rid::Rid {
            node: 2,
            incarnation: 1,
            seq: 1,
        };
        let op = crate::mutate::MutateOp::Create {
            parent: ROOT_INO,
            name: "f".into(),
            ino: (7 << 40) | 1,
            mode: 0o644,
            uid: 0,
            gid: 0,
        };
        let records = [
            crate::LogRecord::Create {
                parent: ROOT_INO,
                name: "f".into(),
                ino: (7 << 40) | 1,
                mode: 0o644,
                uid: 0,
                gid: 0,
                time_ns: 1,
            },
            crate::LogRecord::Completed { rid },
        ];
        assert!(meta
            .install_shadow(rid, 1, &op, &records)
            .unwrap()
            .installed());
        assert_eq!(meta.unshipped().unwrap().awaiting_log, 1, "setup");
        let mut tx = meta.db.write_tx();
        let keys: Vec<_> = tx
            .iter(&meta.spec_live)
            .map(|guard| guard.key().unwrap())
            .collect();
        assert_eq!(keys.len(), 1, "setup: one live entry");
        tx.insert(&meta.spec_live, keys[0].clone(), [0xff; 3]);
        tx.commit().unwrap();
        assert!(meta.unshipped().is_err());
        drop(meta);
        assert!(inspect_store(&db).is_err());
    }
}
