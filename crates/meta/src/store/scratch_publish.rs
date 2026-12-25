//! The state of a scratch file that a rename is publishing.
//!
//! Most scratch files have none: they are private. The rename that publishes
//! one stores a [`Publish`] record beside it, together with the inode number
//! the file gets if the publish ends in doubt, and reads what goes out in the
//! same transaction. While the record is there the file does not change: every
//! transaction that would change it asks for the record first
//! ([`Meta::scratch_not_publishing`]) and is refused with
//! [`MetaError::ScratchPublishing`]. So nothing can be acknowledged that the
//! publish did not take along and its end would drop.
//!
//! The record goes with the rename's end, in one transaction: the file stays
//! private ([`ScratchPublish::withdraw`]), or its private row goes too
//! ([`ScratchPublish::done`]). A record without a running rename is in doubt,
//! whatever the reason: no answer, a failed transaction, a panic. The private
//! file then moves to its new number ([`Meta::scratch_move_apart`]), so that it
//! and the file the publish made, or still makes, are two.
//!
//! In memory there is only what the record cannot say: whether its rename still
//! runs, and which numbers were given up a moment ago. A mount drops the
//! records with the scratch files.

use super::{ns, Meta};
use crate::MetaError;
use constellation_fs_core::{FileAttr, Ino};
use constellation_mtree::keys::{names_of, Key};
use fjall::{Readable, SingleWriterWriteTx};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant};

/// Beside the ranges of [`constellation_mtree::keys`], and none of them.
const PUBLISH: &[u8] = b"\xffpublish";

fn key(ino: Ino) -> Vec<u8> {
    [PUBLISH, &ino.to_be_bytes()].concat()
}

#[derive(Debug, Serialize, Deserialize)]
struct Publish {
    parent: Ino,
    name: String,
    /// The private file's number if the publish ends in doubt.
    to: Ino,
}

/// Where the publish of a scratch file is.
#[derive(Debug, Clone)]
pub enum ScratchStage {
    /// Its rename runs.
    Running,
    /// The number is that of two files: the private one, with this directory
    /// and name, and one that the publish made or may still make.
    InDoubt { parent: Ino, name: String },
    /// The number is the published file's alone, since then
    /// ([`Meta::scratch_move_apart`]). Kept for [`SCRATCH_NAME_KNOWN`].
    Apart(Instant),
}

use ScratchStage as Stage;

/// How long a kernel may still take a name of a scratch directory for the inode
/// number that it led to.
pub const SCRATCH_NAME_KNOWN: Duration = Duration::from_secs(2);

impl ScratchStage {
    fn over(&self) -> bool {
        matches!(self, Stage::Apart(since) if since.elapsed() >= SCRATCH_NAME_KNOWN)
    }
}

#[derive(Default)]
pub(crate) struct Publishes {
    /// As many as `by_ino` holds, for the calls that find none.
    count: AtomicUsize,
    /// (Taken after the store's write transaction, never before it.)
    by_ino: Mutex<BTreeMap<Ino, Stage>>,
    ended: Condvar,
}

impl Publishes {
    fn get(&self, ino: Ino) -> Option<Stage> {
        if self.count.load(Ordering::Acquire) == 0 {
            return None;
        }
        let mut by_ino = self.by_ino.lock().unwrap();
        by_ino.retain(|_, stage| !stage.over());
        self.count.store(by_ino.len(), Ordering::Release);
        by_ino.get(&ino).cloned()
    }

    fn set(&self, ino: Ino, stage: Option<Stage>) {
        let mut by_ino = self.by_ino.lock().unwrap();
        match stage {
            Some(stage) => by_ino.insert(ino, stage),
            None => by_ino.remove(&ino),
        };
        by_ino.retain(|_, stage| !stage.over());
        self.count.store(by_ino.len(), Ordering::Release);
        self.ended.notify_all();
    }
}

/// What a publish sends: the private file as it stays until the end.
#[derive(Debug)]
pub struct ScratchFrozen {
    pub attr: FileAttr,
    pub manifest: Option<Vec<u8>>,
    pub xattrs: Vec<(String, Vec<u8>)>,
}

/// A publish that runs. Dropped without another end, it is in doubt.
pub struct ScratchPublish<'a> {
    meta: &'a Meta,
    ino: Ino,
    file: Publish,
    ended: bool,
}

impl ScratchPublish<'_> {
    /// Nothing was sent, or it was refused: the file is private as before.
    pub fn withdraw(self) -> Result<(), MetaError> {
        self.end(|_| Ok(()))
    }

    /// It ran: the file is the shared namespace's.
    pub fn done(self) -> Result<(), MetaError> {
        let (meta, ino) = (self.meta, self.ino);
        let (parent, name) = (self.file.parent, self.file.name.clone());
        self.end(|tx| meta.scratch_unlink_tx(tx, parent, &name, ino))
    }

    fn end(
        mut self,
        then: impl FnOnce(&mut SingleWriterWriteTx) -> Result<(), MetaError>,
    ) -> Result<(), MetaError> {
        super::read_faults::check("scratch publish end")?;
        let mut tx = self.meta.db.write_tx();
        then(&mut tx)?;
        tx.remove(&self.meta.scratch, key(self.ino));
        // While this is the only writer: another rename of the file can begin
        // right after the commit. (That failing, it is in doubt.)
        self.meta.scratch_publishes.set(self.ino, None);
        tx.commit()?;
        self.ended = true;
        Ok(())
    }
}

impl Drop for ScratchPublish<'_> {
    fn drop(&mut self) {
        if !self.ended {
            let stage = Stage::InDoubt {
                parent: self.file.parent,
                name: std::mem::take(&mut self.file.name),
            };
            self.meta.scratch_publishes.set(self.ino, Some(stage));
        }
    }
}

impl Meta {
    /// Begin to publish the scratch file `name` (`ino`) under `parent`: from
    /// here until the end it stays as it is returned. `None`: the name leads to
    /// another file by now. `to`: its number if nobody can say whether the
    /// publish ran.
    pub fn scratch_publish_begin(
        &self,
        parent: Ino,
        name: &str,
        ino: Ino,
        to: Ino,
    ) -> Result<Option<(ScratchFrozen, ScratchPublish<'_>)>, MetaError> {
        let mut tx = self.db.write_tx();
        let entry = ns::get_dentry_record(&tx, &self.scratch, parent, name)?;
        if entry.is_none_or(|entry| entry.ino != ino) {
            return Ok(None);
        }
        self.scratch_not_publishing(&tx, ino)?;
        let Some(rec) = self.scratch_record(&tx, ino)? else {
            return Ok(None);
        };
        let at = self.scratch_atime(&tx, ino, &rec.attrs)?;
        let frozen = ScratchFrozen {
            attr: ns::attrs_to_fileattr(ino, &rec.attrs, at),
            manifest: self.scratch_manifest_of(&tx, &rec)?,
            xattrs: ns::all_xattrs(&tx, &self.scratch, &self.blobs, &rec, ino)?,
        };
        let file = Publish {
            parent,
            name: name.to_owned(),
            to,
        };
        tx.insert(&self.scratch, key(ino), postcard::to_allocvec(&file)?);
        // Before anybody can read the record: without a running rename it is
        // one in doubt.
        self.scratch_publishes.set(ino, Some(Stage::Running));
        if let Err(error) = tx.commit() {
            // (Unless another rename has begun since.)
            let tx = self.db.write_tx();
            if self.scratch_not_publishing(&tx, ino).is_ok() {
                self.scratch_publishes.set(ino, None);
            }
            return Err(error.into());
        }
        let publish = ScratchPublish {
            meta: self,
            ino,
            file,
            ended: false,
        };
        Ok(Some((frozen, publish)))
    }

    /// Refuse a change of the scratch file `ino` that is being published. In
    /// the transaction that makes the change.
    pub(super) fn scratch_not_publishing(
        &self,
        tx: &impl Readable,
        ino: Ino,
    ) -> Result<(), MetaError> {
        match tx.get(&self.scratch, key(ino))? {
            None => Ok(()),
            Some(_) => Err(MetaError::ScratchPublishing(ino)),
        }
    }

    /// Whether the rename that publishes the scratch file `ino` still runs.
    pub fn scratch_publish_runs(&self, ino: Ino) -> bool {
        matches!(self.scratch_publishes.get(ino), Some(Stage::Running))
    }

    /// Wait until it does not: `false` if it still does at `until`.
    pub fn scratch_publish_wait(&self, ino: Ino, until: Instant) -> bool {
        let publishes = &self.scratch_publishes;
        let mut by_ino = publishes.by_ino.lock().unwrap();
        while matches!(by_ino.get(&ino), Some(Stage::Running)) {
            let left = until.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return false;
            }
            by_ino = publishes.ended.wait_timeout(by_ino, left).unwrap().0;
        }
        true
    }

    /// Whether `ino` is the number of two files: a private one, and one that
    /// its publish made or may still make.
    pub fn scratch_in_doubt(&self, ino: Ino) -> bool {
        matches!(self.scratch_publishes.get(ino), Some(Stage::InDoubt { .. }))
    }

    /// Every such file: its number, its directory and its name.
    pub fn scratch_all_in_doubt(&self) -> Vec<(Ino, Ino, String)> {
        let by_ino = self.scratch_publishes.by_ino.lock().unwrap();
        by_ino
            .iter()
            .filter_map(|(ino, stage)| match stage {
                Stage::InDoubt { parent, name } => Some((*ino, *parent, name.clone())),
                Stage::Running | Stage::Apart(_) => None,
            })
            .collect()
    }

    pub fn scratch_publish_stage(&self, ino: Ino) -> Option<ScratchStage> {
        self.scratch_publishes.get(ino)
    }

    /// Whether any file is at any stage.
    pub fn scratch_any_publish(&self) -> bool {
        self.scratch_publishes.count.load(Ordering::Acquire) > 0
    }

    /// Give the private file of the publish in doubt `ino` the number that was
    /// set aside for it, and answer its directory and its name. `None`: that is
    /// done.
    pub fn scratch_move_apart(&self, ino: Ino) -> Result<Option<(Ino, String)>, MetaError> {
        super::read_faults::check("scratch move apart")?;
        let mut tx = self.db.write_tx();
        let Some(file) = tx.get(&self.scratch, key(ino))? else {
            return Ok(None);
        };
        let Publish { parent, name, to } = postcard::from_bytes(&file)?;
        self.scratch_renumber_tx(&mut tx, parent, &name, (ino, to))?;
        tx.remove(&self.scratch, key(ino));
        // (Before the commit: whoever finds no record finds this.)
        let apart = Stage::Apart(Instant::now());
        self.scratch_publishes.set(ino, Some(apart));
        if let Err(error) = tx.commit() {
            let stage = Stage::InDoubt { parent, name };
            self.scratch_publishes.set(ino, Some(stage));
            return Err(error.into());
        }
        Ok(Some((parent, name)))
    }

    /// The files, by their paths, that a rename was publishing when the node
    /// stopped. Such a publish is in doubt, like any without a rename that runs,
    /// and what it left private goes with the scratch area.
    /// What cannot be read is named by what can: only a log line needs it.
    pub(super) fn scratch_interrupted(&self) -> Vec<String> {
        let r = self.db.read_tx();
        let named = |key: &[u8], record: &[u8]| {
            let Publish { parent, name, .. } = match postcard::from_bytes(record) {
                Ok(publish) => publish,
                Err(error) => return format!("scratch record {key:02x?} ({error})"),
            };
            match self.scratch_path(&r, parent, name.clone()) {
                Ok(path) => path,
                Err(error) => format!("{name} in inode {parent} ({error})"),
            }
        };
        r.prefix(&self.scratch, PUBLISH)
            .map(|entry| match entry.into_inner() {
                Ok((key, record)) => named(&key, &record),
                Err(error) => format!("a scratch file ({error})"),
            })
            .collect()
    }

    /// `name` in the directory `dir`, which may be a scratch one.
    fn scratch_path(
        &self,
        r: &impl Readable,
        mut dir: Ino,
        name: String,
    ) -> Result<String, MetaError> {
        let mut path = name;
        loop {
            let names = ns::key_range_bounds(&names_of(dir));
            let Some(entry) = r.range(&self.scratch, names).next() else {
                break;
            };
            let (key, _) = entry.into_inner()?;
            let Key::RDentry {
                parent_ino, name, ..
            } = Key::parse(&key)?
            else {
                break;
            };
            path = format!("{}/{path}", String::from_utf8_lossy(name));
            dir = parent_ino;
        }
        Ok(match self.path_of(dir) {
            Ok(shared) => format!("{}/{path}", shared.trim_end_matches('/')),
            Err(_) => format!("inode {dir}/{path}"),
        })
    }

    /// Whether `key` is a record of this module, not of the scratch area.
    pub(super) fn is_scratch_publish(key: &[u8]) -> bool {
        key.starts_with(PUBLISH)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MetaStore;
    use constellation_fs_core::types::ROOT_INO;

    /// The node stops while a rename publishes a file: the next start can say
    /// which file, by its path, and nothing is left of it.
    #[test]
    fn an_interrupted_publish_is_named_at_the_start() {
        let dir = tempfile::TempDir::new().unwrap();
        {
            let meta = Meta::open(dir.path()).unwrap();
            meta.set_node_prefix(1).unwrap();
            let tmp = meta.mkdir(ROOT_INO, "tmp", 0o755, 0, 0).unwrap().ino;
            let ino = || meta.allocate_ino(tmp).unwrap();
            let (sub, f, to) = (ino(), ino(), ino());
            meta.scratch_mkdir(tmp, "sub", sub, 0o755, 0, 0).unwrap();
            meta.scratch_create(sub, "f", f, 0o644, 0, 0).unwrap();
            let begun = meta.scratch_publish_begin(sub, "f", f, to).unwrap();
            std::mem::forget(begun.expect("the file is there").1);
        }
        let meta = Meta::open(dir.path()).unwrap();
        let mut broken = meta.db.write_tx();
        broken.insert(&meta.scratch, key(7), vec![0xff]);
        broken.commit().unwrap();
        let named = meta.scratch_interrupted();
        assert_eq!(named.len(), 2);
        assert!(named[0].starts_with("scratch record"), "{named:?}");
        assert_eq!(named[1], "/tmp/sub/f");
        meta.scratch_purge_all().unwrap();
        assert!(meta.scratch_interrupted().is_empty());
        assert_eq!(meta.db.read_tx().iter(&meta.scratch).count(), 0);
    }
    /// One rename after the other, and a number given up is forgotten: what an
    /// ordinary write looks at first is empty again.
    #[test]
    fn nothing_is_left_of_a_publish() {
        let meta = Meta::open_in_memory().unwrap();
        meta.set_node_prefix(1).unwrap();
        let ino = || meta.allocate_ino(ROOT_INO).unwrap();
        let (f, to) = (ino(), ino());
        meta.scratch_create(ROOT_INO, "f", f, 0o644, 0, 0).unwrap();
        let begin = |ino, to| {
            let begun = meta.scratch_publish_begin(ROOT_INO, "f", ino, to).unwrap();
            begun.expect("the file is there").1
        };
        begin(f, to).withdraw().unwrap();
        assert!(!meta.scratch_any_publish());
        drop(begin(f, to));
        assert!(meta.scratch_in_doubt(f));
        meta.scratch_move_apart(f).unwrap().unwrap();
        assert!(meta.scratch_any_publish());
        std::thread::sleep(SCRATCH_NAME_KNOWN);
        assert!(meta.scratch_publish_stage(ino()).is_none());
        assert!(!meta.scratch_any_publish(), "kept for ever");
        begin(to, ino()).done().unwrap();
        assert!(!meta.scratch_any_publish());
    }
}
