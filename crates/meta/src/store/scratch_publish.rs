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
//! runs, and which numbers were given up, and when. A mount drops the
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

/// The file that the publish record under `key` is of; `None`: another key.
pub(super) fn published_ino(key: &[u8]) -> Option<Ino> {
    let ino = key.strip_prefix(PUBLISH)?.try_into().ok()?;
    Some(u64::from_be_bytes(ino))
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
}

use ScratchStage as Stage;

/// How long a kernel may still take a name of a scratch directory for the inode
/// number that it led to.
pub const SCRATCH_NAME_KNOWN: Duration = Duration::from_secs(2);

/// As many numbers that were given up are remembered one by one.
const GIVEN_UP_MAX: usize = 4096;

#[derive(Default)]
pub(crate) struct Publishes {
    /// How many numbers `state` knows of: none on a node whose scratch
    /// directories are not used, and an open or a flush does not lock then.
    count: AtomicUsize,
    /// (Taken after the store's write transaction, never before it.)
    state: Mutex<State>,
    ended: Condvar,
}

#[derive(Default)]
struct State {
    stages: BTreeMap<Ino, Stage>,
    /// The numbers that are the published file's alone, and since when
    /// ([`Meta::scratch_move_apart`]). For as long as the node runs: a request
    /// that had the number before can wait for any time.
    given_up: BTreeMap<Ino, Instant>,
    /// The latest of those that did not fit. A request from before it may have
    /// any of them.
    forgotten: Option<Instant>,
}

impl State {
    fn give_up(&mut self, ino: Ino, at: Instant) {
        self.given_up.insert(ino, at);
        if self.given_up.len() > GIVEN_UP_MAX {
            let oldest = self.given_up.iter().min_by_key(|(_, at)| **at);
            if let Some((ino, at)) = oldest.map(|(ino, at)| (*ino, *at)) {
                self.given_up.remove(&ino);
                self.forgotten = self.forgotten.max(Some(at));
            }
        }
    }

    fn given_up_at(&self, ino: Ino) -> Option<Instant> {
        self.given_up.get(&ino).copied().or(self.forgotten)
    }
}

impl Publishes {
    fn get(&self, ino: Ino) -> Option<Stage> {
        self.stage_and_given_up(ino).0
    }

    fn stage_and_given_up(&self, ino: Ino) -> (Option<Stage>, Option<Instant>) {
        if self.count.load(Ordering::Acquire) == 0 {
            return (None, None);
        }
        let state = self.state.lock().unwrap();
        (state.stages.get(&ino).cloned(), state.given_up_at(ino))
    }

    fn set(&self, ino: Ino, stage: Option<Stage>) {
        self.change(|state| {
            match stage {
                Some(stage) => state.stages.insert(ino, stage),
                None => state.stages.remove(&ino),
            };
        });
    }

    fn change(&self, change: impl FnOnce(&mut State)) {
        let mut state = self.state.lock().unwrap();
        change(&mut state);
        let known = state.stages.len() + state.given_up.len();
        self.count.store(known, Ordering::Release);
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
        let stored = postcard::to_allocvec(&file)?;
        tx.insert(&self.scratch, key(ino), stored.clone());
        // Before anybody can read the record: without a running rename it is
        // one in doubt.
        self.scratch_publishes.set(ino, Some(Stage::Running));
        if let Err(error) = tx.commit() {
            // As the only writer again: another rename may have begun since,
            // and has a record then.
            let tx = self.db.write_tx();
            let stage = match tx.get(&self.scratch, key(ino)) {
                Ok(None) => None,
                Ok(Some(record)) if record != stored => return Err(error.into()),
                // It is there after all, or may be.
                Ok(Some(_)) | Err(_) => Some(Stage::InDoubt {
                    parent,
                    name: name.to_owned(),
                }),
            };
            self.scratch_publishes.set(ino, stage);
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
        let mut state = publishes.state.lock().unwrap();
        while matches!(state.stages.get(&ino), Some(Stage::Running)) {
            let left = until.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return false;
            }
            state = publishes.ended.wait_timeout(state, left).unwrap().0;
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
        let state = self.scratch_publishes.state.lock().unwrap();
        (state.stages.iter())
            .filter_map(|(ino, stage)| match stage {
                Stage::InDoubt { parent, name } => Some((*ino, *parent, name.clone())),
                Stage::Running => None,
            })
            .collect()
    }

    /// Where the publish of `ino` is, and when that number was given up, if
    /// ever. For a number that is not remembered any more, the latest time it
    /// can have been.
    pub fn scratch_publish_stage(&self, ino: Ino) -> (Option<ScratchStage>, Option<Instant>) {
        self.scratch_publishes.stage_and_given_up(ino)
    }

    /// Give the private file of the publish in doubt `ino` the number that was
    /// set aside for it, and answer its directory and its name. `None`: that is
    /// done.
    pub fn scratch_move_apart(&self, ino: Ino) -> Result<Option<(Ino, String)>, MetaError> {
        super::read_faults::check("scratch move apart")?;
        let mut tx = self.db.write_tx();
        let Some(file) = tx.get(&self.scratch, key(ino))? else {
            // (Nor in doubt, whatever was noted: no rename begins meanwhile.)
            self.scratch_publishes.set(ino, None);
            return Ok(None);
        };
        let Publish { parent, name, to } = postcard::from_bytes(&file)?;
        self.scratch_renumber_tx(&mut tx, parent, &name, (ino, to))?;
        tx.remove(&self.scratch, key(ino));
        // Before the commit: whoever finds the private row gone finds this. (If
        // the commit fails, a request by name looks its file up again for
        // nothing.)
        let given_up = |state: &mut State| state.give_up(ino, Instant::now());
        self.scratch_publishes.change(given_up);
        tx.commit()?;
        self.scratch_publishes.set(ino, None);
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

    /// The path of a file, shared or private.
    pub fn file_path(&self, ino: Ino) -> Result<String, MetaError> {
        let path = self.scratch_path(&self.db.read_tx(), ino, String::new())?;
        Ok(path.trim_end_matches('/').to_string())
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

    /// One rename after the other: nothing is known of any number after each
    /// (what an open or a flush looks at first), only that one was given up.
    #[test]
    fn what_is_left_of_a_publish() {
        let meta = Meta::open_in_memory().unwrap();
        meta.set_node_prefix(1).unwrap();
        let ino = || meta.allocate_ino(ROOT_INO).unwrap();
        let (f, to) = (ino(), ino());
        meta.scratch_create(ROOT_INO, "f", f, 0o644, 0, 0).unwrap();
        let begin = |ino, to| {
            let begun = meta.scratch_publish_begin(ROOT_INO, "f", ino, to).unwrap();
            begun.expect("the file is there").1
        };
        let known = || meta.scratch_publishes.count.load(Ordering::Acquire);
        begin(f, to).withdraw().unwrap();
        assert_eq!(known(), 0);
        drop(begin(f, to));
        assert!(meta.scratch_in_doubt(f));
        let before = Instant::now();
        meta.scratch_move_apart(f).unwrap().unwrap();
        assert_eq!(known(), 1);
        let (stage, given_up) = meta.scratch_publish_stage(f);
        assert!(stage.is_none() && given_up.is_some_and(|at| at >= before));
        assert_eq!(meta.scratch_publish_stage(to).1, None);
        begin(to, ino()).done().unwrap();
        assert_eq!(known(), 1);
        // In doubt without a record: over, and nobody waits for it.
        let (parent, name) = (ROOT_INO, "f".to_owned());
        let stage = Stage::InDoubt { parent, name };
        meta.scratch_publishes.set(to, Some(stage));
        assert!(meta.scratch_move_apart(to).unwrap().is_none());
        assert_eq!(known(), 1);
    }

    /// More numbers were given up than are remembered: every other number may be
    /// one of those, for a request from that time.
    #[test]
    fn a_number_that_is_not_remembered_may_have_been_given_up() {
        let mut state = State::default();
        let start = Instant::now();
        let at = |n: u64| start + Duration::from_secs(n);
        let max = u64::try_from(GIVEN_UP_MAX).unwrap();
        for n in 0..max {
            state.give_up(n, at(n));
        }
        assert_eq!(state.given_up_at(max + 7), None);
        for n in max..max + 3 {
            state.give_up(n, at(n));
        }
        assert_eq!(state.given_up.len(), GIVEN_UP_MAX);
        // 0, 1 and 2 are forgotten.
        for ino in [0, 2, max + 7] {
            assert_eq!(state.given_up_at(ino), Some(at(2)));
        }
        assert_eq!(state.given_up_at(3), Some(at(3)));
    }
}
