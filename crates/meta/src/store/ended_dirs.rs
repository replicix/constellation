//! What the root does in a directory whose stream has ended, but whose end has
//! not shipped, waits for that end (ADR-109).
//!
//! In the log the stream is live until then, so after a failover its holder may
//! go on with it: its next rows would come after what the root did there, and
//! nothing checks them against that.
//!
//! A transaction of the root below the directory records the row of the
//! delegation table as observed (`JournalTx::observed`), and the ship plan
//! (`store::held`) keeps it behind the end as it keeps any other behind what it
//! observed. (The table is one row, so it waits for every record about a
//! delegation that is kept back before it.) Whether an inode is below is decided
//! when the transaction runs, by the walk that decides ownership, and not in the
//! plan: later the inode may have moved or gone. What names only inodes without a
//! place in the tree waits for every such end.
//!
//! Below means below in the log when the transaction ships: until a move has
//! shipped, what it moved is still where it was. So the walk goes up from there too.
//!
//! `local` has a row for each directory with such an end, `ended_dir/ | directory`,
//! and one for each move while there are any, `moved_from/ | inode | first`, with
//! the parent that it left. `first` is the first journal seq of the transaction,
//! the end's or the move's; both rows count until that has shipped. They are
//! written in the transaction itself. (A move made before there was such an end is
//! ahead in the log of every later grant: it waits for no end, and a grant waits
//! for each that is kept back.)

use super::{ns, Meta};
use crate::delegation::{read_table_tx, table_key, DelegationTable};
use crate::error::MetaError;
use crate::record::LogRecord;
use crate::replay::TouchSet;
use constellation_fs_core::types::ROOT_INO;
use constellation_fs_core::Ino;
use fjall::{Readable, SingleWriterWriteTx};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering;

const ENDED: &[u8] = b"ended_dir/";
const MOVED: &[u8] = b"moved_from/";

fn ended_key(dir: Ino) -> Vec<u8> {
    [ENDED, &dir.to_be_bytes()].concat()
}

fn moved_prefix(ino: Ino) -> Vec<u8> {
    [MOVED, &ino.to_be_bytes()].concat()
}

fn number(bytes: &[u8]) -> Result<u64, MetaError> {
    let bytes = bytes.try_into();
    let bytes = bytes.map_err(|_| MetaError::Invalid("a row of an ended directory".into()))?;
    Ok(u64::from_be_bytes(bytes))
}

impl Meta {
    /// The transaction with the first journal seq `first` wrote the delegation table,
    /// which was `before`: note the directories that it takes from their stream.
    pub(super) fn note_ended_dirs(
        &self,
        tx: &mut SingleWriterWriteTx,
        first: u64,
        before: Option<Vec<u8>>,
    ) -> Result<(), MetaError> {
        let Some(before) = before else {
            return Ok(());
        };
        let held = read_table_tx(&*tx, self)?.dirs();
        for dir in DelegationTable::decode(&before)?.dirs() {
            if !held.contains(&dir) {
                self.ended_dirs_any.store(true, Ordering::Release);
                tx.insert(&self.local, ended_key(dir), first.to_be_bytes());
            }
        }
        Ok(())
    }

    /// The keys that a transaction of the root with the journal rows `records`
    /// observes besides `observed`: the delegation table, if it works in an ended
    /// directory. `written`: the keys it wrote. They tell what a record does not: the
    /// directory that a `rmdir` removed, or the file whose other name went.
    pub(super) fn observe_ended_dirs(
        &self,
        tx: &mut SingleWriterWriteTx,
        records: &[LogRecord],
        observed: &[Vec<u8>],
        written: &[Vec<u8>],
    ) -> Result<Vec<Vec<u8>>, MetaError> {
        let ended = self.ended_dirs(tx)?;
        if ended.is_empty() {
            return Ok(Vec::new());
        }
        let mut touched = TouchSet::from_records(records.iter());
        super::local::add_observed_keys(&mut touched, observed);
        super::local::add_observed_keys(&mut touched, written);
        let mut inos: BTreeSet<Ino> = touched.inos;
        inos.extend(touched.shared);
        inos.extend(touched.dentries.into_iter().map(|(parent, _)| parent));
        let mut placed = inos.is_empty();
        let mut above = BTreeSet::new();
        for ino in inos {
            let paths = self.paths_in_log(tx, ino)?;
            placed |= paths.contains(&ROOT_INO);
            above.extend(paths);
        }
        // It names only files that are gone here, or never came: any of the
        // streams may have them.
        let waits = !placed || !ended.is_disjoint(&above);
        Ok(waits.then(table_key).into_iter().collect())
    }

    /// The same for a refusal whose op is not known: the holder of any of the streams
    /// may have run it.
    pub(super) fn every_ended_dir(
        &self,
        tx: &mut SingleWriterWriteTx,
    ) -> Result<Vec<Vec<u8>>, MetaError> {
        let waits = !self.ended_dirs(tx)?.is_empty();
        Ok(waits.then(table_key).into_iter().collect())
    }

    /// `records` are of the transaction with the first journal seq `first`, done in
    /// `tx`: note where what it moved is until it ships.
    pub(super) fn note_moves(
        &self,
        tx: &mut SingleWriterWriteTx,
        first: u64,
        records: &[LogRecord],
    ) -> Result<(), MetaError> {
        for rec in records {
            let (there, back) = match rec {
                LogRecord::Rename {
                    parent,
                    new_parent,
                    new_name,
                    ..
                } => ((new_parent, new_name, parent), None),
                LogRecord::Exchange {
                    parent,
                    name,
                    new_parent,
                    new_name,
                    ..
                } => (
                    (new_parent, new_name, parent),
                    Some((parent, name, new_parent)),
                ),
                _ => continue,
            };
            for (parent, name, left) in std::iter::once(there).chain(back) {
                if let Some(moved) = ns::child_ino(&*tx, &self.ns, *parent, name)? {
                    let key = [moved_prefix(moved), first.to_be_bytes().to_vec()].concat();
                    tx.insert(&self.local, key, left.to_be_bytes());
                }
            }
        }
        Ok(())
    }

    /// `ino` and every directory that is above it here, or is in the log before all
    /// moves have shipped. (By primary names.)
    fn paths_in_log(&self, r: &impl Readable, ino: Ino) -> Result<BTreeSet<Ino>, MetaError> {
        let mut paths = BTreeSet::new();
        let mut next = vec![ino];
        while let Some(at) = next.pop() {
            if paths.insert(at) {
                next.extend(ns::parent_of(r, &self.ns, Some(&self.primaries), at)?);
                for guard in r.prefix(&self.local, moved_prefix(at)) {
                    let (row, left) = guard.into_inner()?;
                    let first = number(&row[MOVED.len() + 8..])?;
                    if self.tx_unshipped(r, first)? {
                        next.push(number(&left)?);
                    }
                }
            }
        }
        Ok(paths)
    }

    fn tx_unshipped(&self, r: &impl Readable, first: u64) -> Result<bool, MetaError> {
        Ok(r.contains_key(&self.journal_tx, super::local::tx_key(first))?)
    }

    /// The directories whose end has not shipped. Once there are none, all rows
    /// go.
    fn ended_dirs(&self, tx: &mut SingleWriterWriteTx) -> Result<BTreeSet<Ino>, MetaError> {
        let mut ended = BTreeSet::new();
        if !self.ended_dirs_any.load(Ordering::Acquire) {
            return Ok(ended);
        }
        for (dir, first) in self.ends(&*tx)? {
            if self.tx_unshipped(&*tx, first)? {
                ended.insert(dir);
            } else {
                tx.remove(&self.local, ended_key(dir));
            }
        }
        if ended.is_empty() {
            let moves: Result<Vec<_>, _> = tx.prefix(&self.local, MOVED).map(|m| m.key()).collect();
            for row in moves? {
                tx.remove(&self.local, row);
            }
            // (Not while the rows are only gone in this transaction: it may be given
            // up, and one that counts be back.)
            if self.ends(&self.db.read_tx())?.is_empty() {
                self.ended_dirs_any.store(false, Ordering::Release);
            }
        }
        Ok(ended)
    }

    /// The directories that have ended, with the first journal seq of the end. It
    /// may have shipped.
    fn ends(&self, r: &impl Readable) -> Result<BTreeMap<Ino, u64>, MetaError> {
        let mut ends = BTreeMap::new();
        for guard in r.prefix(&self.local, ENDED) {
            let (row, first) = guard.into_inner()?;
            ends.insert(number(&row[ENDED.len()..])?, number(&first)?);
        }
        Ok(ends)
    }

    /// The directories that each end takes, by its first journal seq.
    pub(super) fn ended_by(&self, r: &impl Readable) -> Result<BTreeMap<u64, Vec<Ino>>, MetaError> {
        let mut dirs: BTreeMap<u64, Vec<Ino>> = BTreeMap::new();
        for (dir, first) in self.ends(r)? {
            dirs.entry(first).or_default().push(dir);
        }
        Ok(dirs)
    }

    /// At open: whether an earlier process left such rows.
    pub(super) fn load_ended_dirs_flag(&self) -> Result<(), MetaError> {
        let r = self.db.read_tx();
        let any = r.prefix(&self.local, ENDED).next().is_some();
        self.ended_dirs_any.store(any, Ordering::Release);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::record::SubtreeKind;
    use crate::MetaStore;

    /// A move counts from its own transaction on until that has shipped or is
    /// rolled back; one that is refused never does.
    #[test]
    fn a_move_counts_while_it_is_in_the_journal() {
        let meta = Meta::open_in_memory().unwrap();
        meta.set_holder_epoch(1);
        let mkdir = |parent, name| meta.mkdir(parent, name, 0o755, 0, 0).unwrap().ino;
        let [ended, from, to] = ["ended", "from", "to"].map(|name| mkdir(ROOT_INO, name));
        let (moved, below) = (mkdir(from, "moved"), mkdir(to, "taken"));
        mkdir(below, "full");
        let ship = || {
            let rows = meta.take_journal_grouped(usize::MAX).unwrap();
            let seqs: Vec<u64> = (rows.iter().flat_map(|(_, rows)| rows))
                .map(|(seq, _)| *seq)
                .collect();
            meta.ack_journal_rows_at(&seqs, 1).unwrap();
        };
        let grant = LogRecord::delegate_one(2, 5, ended, SubtreeKind::Placed);
        meta.apply_records_journaled(&[grant]).unwrap();
        ship();
        let end = LogRecord::DelegateNodeEnded {
            node: 2,
            gen: 5,
            through: 0,
        };
        meta.apply_records_journaled(&[end]).unwrap();
        let paths = || meta.paths_in_log(&meta.db.read_tx(), moved).unwrap();
        let here = BTreeSet::from([moved, from, ROOT_INO]);

        assert!(meta.rename(from, "moved", to, "taken").is_err());
        assert_eq!(meta.db.read_tx().prefix(&meta.local, MOVED).count(), 0);
        meta.rename(from, "moved", to, "moved").unwrap();
        assert_eq!(paths(), BTreeSet::from([moved, from, to, ROOT_INO]));
        meta.strand_deposed(2).unwrap();
        assert_eq!(paths(), here);

        meta.set_holder_epoch(2);
        meta.rename(from, "moved", to, "moved").unwrap();
        ship();
        assert_eq!(paths(), BTreeSet::from([moved, to, ROOT_INO]));
    }
}
