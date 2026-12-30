//! Take a kept change off the lists once an operator has it in a file: a row
//! kept aside ([`super::aside`]) or an operation of the queue that is not run any
//! more ([`Meta::set_replay_aside`]).
//!
//! Only what was saved goes: the stored bytes are compared with their
//! fingerprint in the transaction that removes them.

use super::aside::{self, Entry};
use super::spec::{QueuedReplay, SET_ASIDE_PREFIX};
use super::Meta;
use crate::error::MetaError;
use crate::mutate::MutateOp;
use crate::readdeleg::{recall_inos, recall_inos_of_op};
use crate::record::{LogRecord, NamedManifest};
use constellation_fs_core::types::Ino;
use fjall::Readable;
use serde_json::{json, Value};

/// A kept change as it is stored: everything that goes by its id.
#[derive(Clone, Debug)]
pub struct StoredChange {
    pub id: String,
    rows: Vec<Row>,
}

#[derive(Clone, Debug)]
struct Row {
    key: Vec<u8>,
    stored: Vec<u8>,
    what: What,
}

#[derive(Clone, Debug)]
enum What {
    Kept(Box<Entry>),
    SetAside(Box<QueuedReplay>),
    /// A row of the queue that can't be decoded, and why. It is shown, and stays: what
    /// goes with it can't be told.
    Unreadable(String),
}

impl Row {
    fn manifests(&self) -> Vec<NamedManifest<'_>> {
        match &self.what {
            What::Kept(entry) => (entry.row.tx.records.iter())
                .flat_map(LogRecord::manifests)
                .collect(),
            What::SetAside(row) => row.op.manifests().collect(),
            What::Unreadable(_) => Vec::new(),
        }
    }
}

/// Why nothing was removed.
#[derive(Debug, thiserror::Error)]
pub enum NotSettled {
    #[error("there is no kept change {0}")]
    NoSuch(String),
    #[error("kept change {0} is not what was saved any more")]
    Changed(String),
    #[error("kept change {id} makes inode {ino}, and a write to it is still queued on this node")]
    Needed { id: String, ino: Ino },
    #[error(
        "kept change {id} makes a file or directory that other kept changes are about: name \
         {others:?} too"
    )]
    Together { id: String, others: Vec<String> },
    #[error("kept change {0} can't be read")]
    Unreadable(String),
    #[error(transparent)]
    Store(#[from] MetaError),
}

impl StoredChange {
    /// Of the stored bytes: another one as soon as anything in them changes.
    pub fn fingerprint(&self) -> String {
        let mut hash = blake3::Hasher::new();
        for part in self.rows.iter().flat_map(|row| [&row.key, &row.stored]) {
            hash.update(&(part.len() as u64).to_le_bytes());
            hash.update(part);
        }
        hash.finalize().to_hex().to_string()
    }

    /// Every content the change writes, in its order.
    pub fn manifests(&self) -> Vec<NamedManifest<'_>> {
        self.rows.iter().flat_map(Row::manifests).collect()
    }

    /// Why each operation of the queue is not run: what it did and what is left
    /// to do. Empty for a row kept aside.
    pub fn reasons(&self) -> Vec<String> {
        let reasons = self.rows.iter().filter_map(|row| match &row.what {
            What::SetAside(row) => row.refused.as_ref().map(|refusal| refusal.reason.clone()),
            What::Unreadable(why) => Some(format!("an operation that can't be read: {why}")),
            What::Kept(_) => None,
        });
        reasons.collect()
    }

    /// The node whose program made it, where the change says.
    pub fn origin(&self) -> Option<u64> {
        self.rows.iter().find_map(|row| match &row.what {
            What::Kept(entry) => aside::rids(&entry.row).next().map(|rid| rid.node),
            What::SetAside(row) => Some(row.rid.node),
            What::Unreadable(_) => None,
        })
    }

    /// When the last of them was put here, in seconds.
    pub fn since(&self) -> i64 {
        let at = self.rows.iter().map(|row| match &row.what {
            What::Kept(entry) => entry.at_ms / 1000,
            What::SetAside(row) => row.refused.as_ref().map_or(0, |refusal| refusal.ts_unix),
            What::Unreadable(_) => 0,
        });
        at.max().unwrap_or(0)
    }

    /// The change in full: as it is stored, and readable.
    pub fn in_full(&self) -> Result<Value, MetaError> {
        let hex = |bytes: &[u8]| -> String { bytes.iter().map(|b| format!("{b:02x}")).collect() };
        let rows = self.rows.iter().map(|row| {
            let readable = match &row.what {
                What::Kept(entry) => serde_json::to_value(&entry.row.tx.records)
                    .map(|records| json!({ "records": records })),
                What::SetAside(row) => {
                    serde_json::to_value(&row.op).map(|op| json!({ "operation": op }))
                }
                What::Unreadable(why) => Ok(json!({ "unreadable": why })),
            };
            let readable = readable
                .map_err(|e| MetaError::Invalid(format!("kept change {}: {e}", self.id)))?;
            Ok(json!({
                "change": readable,
                "stored_key": hex(&row.key),
                "stored": hex(&row.stored),
            }))
        });
        rows.collect::<Result<Vec<_>, MetaError>>().map(Value::from)
    }

    /// The files and directories that it makes.
    fn makes(&self) -> Vec<Ino> {
        let of = |row: &Row| -> Vec<Ino> {
            match &row.what {
                What::Kept(entry) => aside::made_by(&entry.row.tx.records).into_keys().collect(),
                What::SetAside(row) => match &row.op {
                    MutateOp::Create { ino, .. }
                    | MutateOp::Mkdir { ino, .. }
                    | MutateOp::Mknod { ino, .. }
                    | MutateOp::Symlink { ino, .. }
                    | MutateOp::Publish { ino, .. } => vec![*ino],
                    MutateOp::Records { records } => aside::made_by(records).into_keys().collect(),
                    _ => Vec::new(),
                },
                What::Unreadable(_) => Vec::new(),
            }
        };
        self.rows.iter().flat_map(of).collect()
    }

    /// Whether it says something of `ino`.
    fn is_about(&self, ino: Ino) -> bool {
        self.rows.iter().any(|row| match &row.what {
            What::Kept(entry) => recall_inos(&entry.row.tx.records).contains(&ino),
            What::SetAside(row) => recall_inos_of_op(&row.op).contains(&ino),
            What::Unreadable(_) => false,
        })
    }
}

/// The operations of the queue that are not run any more, by their id.
fn set_aside_at(r: &impl Readable, meta: &Meta) -> Result<Vec<StoredChange>, MetaError> {
    let mut out: Vec<StoredChange> = Vec::new();
    for guard in r.prefix(&meta.local, SET_ASIDE_PREFIX.as_bytes()) {
        let (key, stored) = guard.into_inner()?;
        let (id, what) = match crate::record::from_bytes_exact::<QueuedReplay>(&stored) {
            Ok(queued) => {
                let rid = queued.rid;
                let id = format!("{}.{}.{}", rid.node, rid.incarnation, rid.seq);
                (id, What::SetAside(Box::new(queued)))
            }
            Err(e) => (
                String::from_utf8_lossy(&key).into_owned(),
                What::Unreadable(e.to_string()),
            ),
        };
        let row = Row {
            key: key.to_vec(),
            stored: stored.to_vec(),
            what,
        };
        match out.iter_mut().find(|change| change.id == id) {
            Some(change) => change.rows.push(row),
            None => out.push(StoredChange {
                id,
                rows: vec![row],
            }),
        }
    }
    Ok(out)
}

fn stored_at(r: &impl Readable, meta: &Meta, id: &str) -> Result<Option<StoredChange>, MetaError> {
    let Some(key) = aside::key_of(id) else {
        let set_aside = set_aside_at(r, meta)?;
        return Ok(set_aside.into_iter().find(|change| change.id == id));
    };
    let Some(stored) = r.get(&meta.kept_aside, &key)? else {
        return Ok(None);
    };
    let entry: Entry = crate::record::from_bytes_exact(&stored)?;
    let row = Row {
        key,
        stored: stored.to_vec(),
        what: What::Kept(Box::new(entry)),
    };
    Ok(Some(StoredChange {
        id: id.to_owned(),
        rows: vec![row],
    }))
}

impl Meta {
    /// The kept change `id` names.
    pub fn stored_change(&self, id: &str) -> Result<Option<StoredChange>, MetaError> {
        stored_at(&self.db.read_tx(), self, id)
    }

    /// The operations of the queue that are not run any more.
    pub fn stored_set_aside(&self) -> Result<Vec<StoredChange>, MetaError> {
        set_aside_at(&self.db.read_tx(), self)
    }

    /// [`Self::settle`] for every change on the lists.
    #[cfg(any(test, feature = "test-util"))]
    pub fn settle_all_for_tests(&self) -> Result<Vec<String>, NotSettled> {
        let mut all = self.stored_set_aside()?;
        for kept in self.kept_aside()? {
            all.extend(self.stored_change(&kept.id)?);
        }
        let saved: Vec<_> = (all.iter())
            .map(|change| (change.id.clone(), change.fingerprint()))
            .collect();
        self.settle(&saved)
    }

    /// The changes `saved` names, if [`Self::settle`] would remove them now.
    pub fn to_settle(&self, saved: &[(String, String)]) -> Result<Vec<StoredChange>, NotSettled> {
        self.to_settle_at(&self.db.read_tx(), saved)
    }

    fn to_settle_at(
        &self,
        r: &impl Readable,
        saved: &[(String, String)],
    ) -> Result<Vec<StoredChange>, NotSettled> {
        let mut changes = Vec::new();
        for (id, fingerprint) in saved {
            let change = stored_at(r, self, id)?.ok_or_else(|| NotSettled::NoSuch(id.clone()))?;
            if change.fingerprint() != *fingerprint {
                return Err(NotSettled::Changed(id.clone()));
            }
            if change
                .rows
                .iter()
                .any(|row| matches!(row.what, What::Unreadable(_)))
            {
                return Err(NotSettled::Unreadable(id.clone()));
            }
            changes.push(change);
        }
        let queued = self.pending_replays()?;
        for change in &changes {
            for ino in change.makes() {
                // (Such a write that ends as a conflict copy takes its name from here.)
                let of_it =
                    |op: &MutateOp| matches!(op, MutateOp::SetManifest { ino: i, .. } if *i == ino);
                if queued.iter().any(|q| of_it(&q.op)) {
                    return Err(NotSettled::Needed {
                        id: change.id.clone(),
                        ino,
                    });
                }
            }
        }
        self.name_together(r, &changes)?;
        Ok(changes)
    }

    /// Refused where a change that stays would lose the only name of its file: the
    /// one in `changes` that makes it.
    fn name_together(&self, r: &impl Readable, changes: &[StoredChange]) -> Result<(), NotSettled> {
        let mut others = set_aside_at(r, self)?;
        for guard in r.iter(&self.kept_aside) {
            let (key, _) = guard.into_inner().map_err(MetaError::from)?;
            others.extend(stored_at(r, self, &aside::id_of(&key))?);
        }
        others.retain(|other| !changes.iter().any(|change| change.id == other.id));
        for change in changes {
            let mut needed = Vec::new();
            let mut makes = change.makes();
            while let Some(ino) = makes.pop() {
                // (One that is there has its name there. A deleted one that something
                // still holds has none.)
                if (self.attr_and_manifest(ino)?).is_some_and(|(attr, _)| attr.nlink > 0) {
                    continue;
                }
                let (about, rest): (Vec<_>, _) = others.into_iter().partition(|o| o.is_about(ino));
                others = rest;
                makes.extend(about.iter().flat_map(StoredChange::makes));
                needed.extend(about.into_iter().map(|other| other.id));
            }
            if !needed.is_empty() {
                return Err(NotSettled::Together {
                    id: change.id.clone(),
                    others: needed,
                });
            }
        }
        Ok(())
    }

    /// Remove the changes `saved` names, each with the fingerprint it was saved
    /// with: all of them, or none. Says what each of them was.
    pub fn settle(&self, saved: &[(String, String)]) -> Result<Vec<String>, NotSettled> {
        let mut tx = self.db.write_tx();
        let changes = self.to_settle_at(&tx, saved)?;
        let mut said = Vec::new();
        for change in &changes {
            for row in &change.rows {
                let what = match &row.what {
                    What::Kept(entry) => {
                        let size = row.stored.len() as u64;
                        aside::remove_entry_tx(&mut tx, self, &row.key, entry, size)?;
                        self.changes_named(entry).join(", ")
                    }
                    What::SetAside(queued) => {
                        tx.remove(&self.local, row.key.clone());
                        self.op_named(queued.rid, &queued.op)
                    }
                    What::Unreadable(_) => continue,
                };
                said.push(format!("{}: {what}", change.id));
            }
        }
        tx.commit().map_err(MetaError::from)?;
        for what in &said {
            tracing::warn!(
                change = %what,
                "a kept change was removed from this node by `kept-aside --settled`: it is in the \
                 file that the operator named"
            );
        }
        Ok(said)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Refusal, Rid};

    /// A file's queued writes take their place from the change that makes it: that
    /// one stays until they are done.
    #[test]
    fn a_change_that_a_queued_write_needs_stays() {
        let meta = Meta::open_in_memory().unwrap();
        let queue = |seq: u64, op: MutateOp| {
            let rid = Rid {
                node: 9,
                incarnation: 1,
                seq,
            };
            meta.queue_replay(rid, &op, &Default::default()).unwrap();
            let queued = meta.pending_replays().unwrap();
            queued.iter().find(|q| q.rid == rid).unwrap().queue_seq
        };
        let makes = queue(
            1,
            MutateOp::Create {
                parent: 1,
                name: "f".into(),
                mode: 0o600,
                uid: 0,
                gid: 0,
                ino: 77,
            },
        );
        let writes = queue(
            2,
            MutateOp::SetManifest {
                ino: 77,
                base_manifest: None,
                manifest: vec![1],
                size: 1,
                mtime_ns: None,
                ctime_ns: None,
            },
        );
        let why = Refusal {
            reason: "late".into(),
            ts_unix: 1,
        };
        meta.set_replay_aside(makes, why).unwrap();
        let change = meta.stored_change("9.1.1").unwrap().unwrap();
        let saved = [(change.id.clone(), change.fingerprint())];
        let refused = meta.settle(&saved).unwrap_err();
        assert!(
            matches!(refused, NotSettled::Needed { ino: 77, .. }),
            "{refused}"
        );
        assert_eq!(meta.set_aside_count().unwrap(), 1);
        assert!(meta.to_settle(&saved).is_err());
        meta.forget_replay(writes).unwrap();
        meta.settle(&saved).unwrap();
        assert_eq!(meta.set_aside_count().unwrap(), 0);
    }

    /// Without the change that makes a file, another one that is about it could name
    /// it by a number only.
    #[test]
    fn a_change_that_another_ones_name_rests_on_goes_with_it() {
        let meta = Meta::open_in_memory().unwrap();
        let aside = |seq: u64, op: MutateOp| {
            let rid = Rid {
                node: 9,
                incarnation: 1,
                seq,
            };
            meta.queue_replay(rid, &op, &Default::default()).unwrap();
            let why = Refusal {
                reason: "late".into(),
                ts_unix: 1,
            };
            let queued = meta.pending_replays().unwrap()[0].queue_seq;
            meta.set_replay_aside(queued, why).unwrap();
        };
        let mkdir = |parent, ino| MutateOp::Mkdir {
            parent,
            name: format!("d{ino}"),
            mode: 0o700,
            uid: 0,
            gid: 0,
            ino,
        };
        aside(1, mkdir(1, 71));
        aside(2, mkdir(71, 72));
        aside(
            3,
            MutateOp::Unlink {
                parent: 72,
                name: "f".into(),
            },
        );
        aside(4, mkdir(1, 74));
        let saved = |ids: &[&str]| -> Vec<(String, String)> {
            let of = |id: &&str| {
                let change = meta.stored_change(id).unwrap().unwrap();
                (change.id.clone(), change.fingerprint())
            };
            ids.iter().map(of).collect()
        };
        let Err(NotSettled::Together { id, others }) = meta.settle(&saved(&["9.1.1"])) else {
            panic!("it went alone");
        };
        assert_eq!(
            (id.as_str(), others),
            ("9.1.1", vec!["9.1.2".into(), "9.1.3".into()])
        );
        assert_eq!(meta.set_aside_count().unwrap(), 4);
        // The other way round nothing is lost.
        meta.settle(&saved(&["9.1.3", "9.1.4"])).unwrap();
        meta.settle(&saved(&["9.1.1", "9.1.2"])).unwrap();
        assert_eq!(meta.set_aside_count().unwrap(), 0);
    }

    /// A file that is there gives the others its name. A deleted one that something
    /// still holds is there too, by its number only.
    #[test]
    fn a_deleted_file_that_is_still_held_names_nothing() {
        use crate::MetaStore;
        use constellation_fs_core::types::ROOT_INO;
        let meta = Meta::open_in_memory().unwrap();
        let ino = meta.create(ROOT_INO, "f", 0o600, 0, 0).unwrap().ino;
        let ops = [
            MutateOp::Create {
                parent: ROOT_INO,
                name: "f".into(),
                ino,
                mode: 0o600,
                uid: 0,
                gid: 0,
            },
            MutateOp::Setattr {
                ino,
                mode: Some(0o644),
                uid: None,
                gid: None,
                size: None,
                atime_ns: None,
                mtime_ns: None,
            },
        ];
        for (seq, op) in (1..).zip(&ops) {
            let rid = Rid {
                node: 9,
                incarnation: 1,
                seq,
            };
            meta.queue_replay(rid, op, &Default::default()).unwrap();
            let why = Refusal {
                reason: "late".into(),
                ts_unix: 1,
            };
            let queued = meta.pending_replays().unwrap()[0].queue_seq;
            meta.set_replay_aside(queued, why).unwrap();
        }
        let made = meta.stored_change("9.1.1").unwrap().unwrap();
        let alone = [(made.id.clone(), made.fingerprint())];
        meta.to_settle(&alone).unwrap();
        meta.unlink(ROOT_INO, "f").unwrap();
        assert_eq!(meta.orphans().unwrap(), [ino]);
        assert!(matches!(
            meta.settle(&alone),
            Err(NotSettled::Together { others, .. }) if others == ["9.1.2"]
        ));
    }

    /// A row that can't be decoded is shown, and holds up none of the others.
    #[test]
    fn a_change_that_cannot_be_read_stays_and_holds_up_no_other() {
        let meta = Meta::open_in_memory().unwrap();
        meta.set_an_operation_aside_for_tests().unwrap();
        let mut tx = meta.db.write_tx();
        tx.insert(&meta.local, format!("{SET_ASIDE_PREFIX}ff"), vec![0xff; 3]);
        tx.commit().unwrap();
        let all = meta.stored_set_aside().unwrap();
        let named = |change: &StoredChange| (change.id.clone(), change.fingerprint());
        let [good, bad] = all.as_slice() else {
            panic!("{all:?}");
        };
        assert!(bad.reasons()[0].contains("can't be read"), "{bad:?}");
        for saved in [vec![named(bad)], vec![named(good), named(bad)]] {
            let refused = meta.settle(&saved).unwrap_err();
            assert!(matches!(refused, NotSettled::Unreadable(_)), "{refused}");
            assert_eq!(meta.set_aside_count().unwrap(), 2);
        }
        meta.settle(&[named(good)]).unwrap();
        assert_eq!(meta.set_aside_count().unwrap(), 1);
    }
}
