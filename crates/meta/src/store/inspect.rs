//! What a store holds that exists nowhere else: asked before a state
//! directory is removed (`constellation export`, the CSI plugin's retired
//! node identities). A directory is removed only when this shows that
//! nothing is lost with it; every error means "keep it".

use super::local::{decode_tx_key, read_journal_txs, sticky_released_tx, tx_key, JournalTx};
use super::spec::{self, SpecKind};
use super::{counter_get, read_faults, Meta, KV_PENDING_REPLAY_GEN};
use crate::delegation::DelegationTable;
use crate::error::MetaError;
use crate::record::{LogRecord, SubtreeKind};
use crate::rid::{Rid, SYSTEM_RID_FLAG};
use constellation_fs_core::Ino;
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
    /// Those of them that only end a delegation of this node's
    /// ([`Meta::journal_releases_at`]).
    pub releases: u64,
    /// Chunks owed to the bucket.
    pub uploads: u64,
    /// Stranded operations waiting to be run again.
    pub replays: u64,
    /// Transactions held for other nodes (backup tails, member copies, streams
    /// acknowledged in a continuation epoch).
    pub held_for_others: u64,
    /// Those of them that only end a delegation ([`HeldForOthers::placed_ends`]
    /// and [`HeldForOthers::sticky_ends`]).
    pub held_releases: u64,
    /// Operations another node answered that the log does not show yet
    /// ([`Meta::forwarded_awaiting_log`], without the replays).
    pub awaiting_log: u64,
    /// Changes kept on this node that are not in the log and that nobody
    /// ships (`aside`): deleting the store deletes them.
    pub kept: u64,
    /// Operations taken out of the replay queue that may never have run and
    /// that nobody runs again ([`Meta::set_replay_aside`]).
    pub set_aside: u64,
    /// Rows that the sequencer says it shipped and that this node has not read in the
    /// log yet ([`Meta::kept_aside_waiting`]). A healthy backup has some while it is a
    /// little behind. Judged as it reads on: they go, or are kept.
    pub not_yet_judged: u64,
}

/// Where a store stood as a start of the node began ([`Meta::start_mark`]).
#[derive(Debug, Clone, Copy)]
pub struct StartMark {
    /// The journal's last row.
    tip: u64,
    /// `KV_PENDING_REPLAY_GEN`, which every change of the replay queue moves.
    queue: u64,
}

impl Unshipped {
    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }

    /// Nothing is here but rows that this node will find in the log, or keep, as it
    /// reads on.
    pub fn only_not_yet_judged(&self) -> bool {
        let not_yet_judged = self.not_yet_judged;
        not_yet_judged > 0
            && *self
                == Self {
                    not_yet_judged,
                    ..Self::default()
                }
    }

    /// The transactions held for other nodes without the ends of delegations: no
    /// program was answered for one of those.
    pub fn held_changes(&self) -> u64 {
        self.held_for_others.saturating_sub(self.held_releases)
    }

    /// The changes made on this node that only it has (without the chunks,
    /// which belong to them).
    pub fn own_changes(&self) -> u64 {
        self.journal + self.replays
    }

    /// Those of them that change a file: without the ends of its delegations.
    pub fn own_file_changes(&self) -> u64 {
        self.own_changes().saturating_sub(self.releases)
    }

    /// Nothing of this node's own is left that only it has.
    pub fn own_is_empty(&self) -> bool {
        self.own_changes() == 0 && self.uploads == 0
    }

    /// Nothing of this node's own is left but ends of its delegations. They hold
    /// no change of anybody's: a file system without them has every file as it
    /// is, and each one names a generation, which no later grant shares.
    pub fn only_releases(&self) -> bool {
        self.journal == self.releases && self.replays == 0 && self.uploads == 0
    }
}

impl std::fmt::Display for Unshipped {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} journal rows, {} chunks not uploaded, {} operations to run again, {} \
             transactions held for other nodes, {} answered operations not in the log yet",
            self.journal, self.uploads, self.replays, self.held_for_others, self.awaiting_log
        )?;
        if self.kept > 0 {
            write!(
                f,
                ", {} kept change(s), which nobody ships: do not delete the state directory \
                 (see `constellation kept-aside`; they cannot be cleared yet)",
                self.kept
            )?;
        }
        if self.set_aside > 0 {
            write!(
                f,
                ", {} operation(s) set aside, which may not have run and which nobody runs \
                 again: do not delete the state directory before each was compared with the \
                 file system (`constellation status` lists them in `held.set_aside` while the \
                 node runs; the daemon's log named each as it was set aside)",
                self.set_aside
            )?;
        }
        if self.not_yet_judged > 0 {
            write!(
                f,
                ", {} change(s) that another node says are in the log, where this node has not \
                 read them yet",
                self.not_yet_judged
            )?;
        }
        Ok(())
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
    /// Of [`Self::streams`], those that only end placed grants. Nothing is lost
    /// with the last copy of one: the grant ends by itself.
    pub placed_ends: u64,
    /// Of [`Self::streams`], those that only end grants, a sticky one or a
    /// designation among them, by the delegate: only the row ends that. The
    /// delegate keeps it until the log has it.
    pub sticky_ends: BTreeMap<u64, u64>,
    /// Copies of changes that a `repair drop-held` took out, and which the log does not show
    /// as run again yet, by the lease epoch whose root is to run them. (Each was one of the
    /// rows above until then.)
    pub taken_out: BTreeMap<u64, u64>,
    /// The same of those that the holder of a stream is to run again, by generation.
    pub taken_out_of_streams: BTreeMap<u64, u64>,
}

impl HeldForOthers {
    pub fn total(&self) -> u64 {
        self.root
            + self.epochs.values().sum::<u64>()
            + self.streams.values().sum::<u64>()
            + self.taken_out_total()
    }

    pub fn taken_out_total(&self) -> u64 {
        self.taken_out.values().sum::<u64>() + self.taken_out_of_streams.values().sum::<u64>()
    }
}

/// Whose grants the release-class `records` of stream `gen` end, and whether one
/// of them does not end by itself, by the `table` of a node that has not applied
/// them. `None`: it does not list one of them, so what they end is unknown.
fn only_ends(table: &DelegationTable, gen: u64, records: &[LogRecord]) -> Option<(u64, bool)> {
    let node = table.node_of_gen(gen)?;
    let kinds: BTreeMap<Ino, SubtreeKind> = table.stream(node, gen)?.subtrees.into_iter().collect();
    let mut stays = false;
    for record in records {
        let dirs: Vec<Ino> = match record {
            LogRecord::SubtreeReleased { dir, .. } => vec![*dir],
            LogRecord::ReleaseCut { dirs, .. } => dirs.clone(),
            LogRecord::StreamReleased { .. } => kinds.keys().copied().collect(),
            _ => return None,
        };
        for dir in dirs {
            stays |= *kinds.get(&dir)? != SubtreeKind::Placed;
        }
    }
    (!records.is_empty()).then_some((node, stays))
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
    /// It left, or how its leave ended is not known ([`Meta::may_be_retired`]).
    pub may_be_retired: bool,
    pub unshipped: Unshipped,
}

impl StoreSummary {
    /// What may be lost with this store, for a message. `None`: nothing.
    pub fn would_lose(&self) -> Option<String> {
        if self.unshipped.is_empty() {
            return None;
        }
        // Kept changes and operations set aside are on no way to the bucket, whoever
        // ended the node. (Of the rest, a leave of its own leaves nothing.)
        let on_its_way = Unshipped {
            kept: 0,
            set_aside: 0,
            ..self.unshipped
        };
        Some(if self.left && !on_its_way.is_empty() {
            format!(
                "its node was retired by others, so it can't be told whether these reached the \
                 bucket: {}",
                self.unshipped
            )
        } else {
            format!("not in the bucket: {}", self.unshipped)
        })
    }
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
    /// The store stands refused for a fault, or for a record of an older version
    /// ([`MetaError::UnreadableRecord`]), which can still read what only this
    /// store may hold: its directory is not removed, forced or not.
    pub fn keeps_directory(&self) -> bool {
        matches!(
            self,
            Self::Store {
                source: MetaError::StoreFault(_) | MetaError::UnreadableRecord(_),
                ..
            }
        )
    }
}

/// How many of a kind [`name_losses`] names.
const NAMED: usize = 20;

/// What goes with the store at `db`, by name: kept changes, operations set aside or
/// to run again, and journal rows, each with its total and the first of them. A list
/// that can't be read says so in its place. The rest has a line that says that it is
/// only counted. For a store that [`inspect_store`] has read: where there is none, this
/// would make one.
pub fn name_losses(db: &Path) -> Vec<String> {
    match Meta::open(db) {
        Ok(meta) => meta.losses_named(),
        Err(e) => vec![format!("what it holds can't be listed: {e}")],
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

/// `text` for a terminal: a file name may hold line ends and escape sequences.
fn one_line(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        if c.is_control() {
            out.extend(c.escape_default());
        } else {
            out.push(c);
        }
    }
    out
}

impl Meta {
    /// What this store holds that the log, as far as this store knows it, does
    /// not carry yet: also of a node that has left, for it goes with the store.
    /// After a leave of its own nothing is left ([`Self::note_left`]). A node
    /// retired by others may count rows that reached the log since: its store
    /// cannot tell.
    ///
    /// All of it from one snapshot: a change goes from one kind to another and
    /// back (queued, answered by another node, queued again, journaled), so
    /// between two readings, in any order, it could be in neither.
    pub fn unshipped(&self) -> Result<Unshipped, MetaError> {
        Ok(self.unshipped_and_ends()?.0)
    }

    fn losses_named(&self) -> Vec<String> {
        // (Name, how many there are, how many of them the lines stand for, the lines.)
        type Named = Result<(u64, u64, Vec<String>), MetaError>;
        let kept = || -> Named {
            let (total, lines) = self.kept_named(NAMED)?;
            Ok((total, lines.len() as u64, lines))
        };
        let set_aside = || -> Named {
            let lines = self.set_aside_named(NAMED)?;
            Ok((self.set_aside_count()?, lines.len() as u64, lines))
        };
        let replays = || -> Named {
            let queued = self.pending_replays()?;
            let first = queued.iter().take(NAMED);
            let lines: Vec<_> = first.map(|q| self.op_named(q.rid, &q.op)).collect();
            Ok((queued.len() as u64, lines.len() as u64, lines))
        };
        let journal = || -> Named {
            let (rows, lines) = self.journal_named(NAMED)?;
            Ok((self.journal_len_at(&self.db.read_tx())?, rows, lines))
        };
        let waiting = || -> Named {
            let (total, lines) = self.waiting_named(NAMED)?;
            Ok((total, lines.len() as u64, lines))
        };
        let kinds: [(&str, Named); 5] = [
            ("kept change(s)", kept()),
            ("operation(s) set aside", set_aside()),
            ("operation(s) to run again", replays()),
            ("journal row(s)", journal()),
            ("change(s) not read in the log yet", waiting()),
        ];
        let mut out = Vec::new();
        for (kind, named) in kinds {
            let (total, shown, lines) = match named {
                Ok((0, ..)) => continue,
                Ok(named) => named,
                Err(e) => {
                    out.push(format!("{kind}: can't be listed: {e}"));
                    continue;
                }
            };
            out.push(format!("{total} {kind}:"));
            out.extend(lines.iter().map(|line| format!("  {}", one_line(line))));
            if total > shown {
                out.push(format!("  and {} more", total - shown));
            }
        }
        match self.unshipped() {
            Ok(held) if held.uploads + held.held_for_others + held.awaiting_log > 0 => {
                out.push(format!(
                    "only counted, without names: {} chunk(s) not uploaded, {} transaction(s) \
                     held for other nodes, {} operation(s) another node answered",
                    held.uploads, held.held_for_others, held.awaiting_log
                ));
            }
            Ok(_) => {}
            Err(e) => out.push(format!("the rest can't be counted: {e}")),
        }
        out
    }

    /// The same, and [`HeldForOthers::sticky_ends`] of the same snapshot.
    pub fn unshipped_and_ends(&self) -> Result<(Unshipped, BTreeMap<u64, u64>), MetaError> {
        let r = self.db.read_tx();
        let acked = self.stream_acked_at(&r)?;
        let streamed = self.committed_streamed_at(&r)?;
        let streamed = streamed.iter().filter(|(epoch, _)| acked.contains(epoch));
        spec::fwd_read_fault()?;
        let mut answered = Vec::new();
        self.forwarded_live(&r, 0, &mut answered)?;
        read_faults::check("replay queue")?;
        let replays = spec::read_pending_replays(&r, self)?;
        let held = self.held_for_others_at(&r)?;
        let unshipped = Unshipped {
            journal: self.journal_len_at(&r)?,
            releases: self.journal_releases_at(&r)?,
            uploads: self.pending_upload_count_at(&r)?,
            replays: replays.len() as u64,
            held_for_others: streamed.count() as u64 + held.total(),
            held_releases: held.placed_ends + held.sticky_ends.values().sum::<u64>(),
            awaiting_log: answered
                .iter()
                .filter(|(_, kind)| kind.awaits_log())
                .count() as u64,
            kept: self.kept_aside_count_at(&r)?,
            set_aside: self.set_aside_count_at(&r)?,
            not_yet_judged: self.kept_aside_waiting_at(&r)?.0,
        };
        Ok((unshipped, held.sticky_ends))
    }

    /// The journal rows of transactions that are releases or cuts of a delegation
    /// and nothing else. Judged by the records themselves. (This node's own, or
    /// as the root its append of a delegate's, which still has it.)
    fn journal_releases_at(&self, r: &impl Readable) -> Result<u64, MetaError> {
        let mut n = 0;
        for (first, tx) in read_journal_txs(r, self)? {
            n += self.tx_only_releases(r, first, &tx)?;
        }
        Ok(n)
    }

    /// The rows of one transaction if they are all releases or cuts, else 0.
    fn tx_only_releases(
        &self,
        r: &impl Readable,
        first: u64,
        tx: &JournalTx,
    ) -> Result<u64, MetaError> {
        let rows = super::local::journal_records(r, self, first, tx.last)?;
        let all = rows.iter().all(|(_, record)| record.is_release_class());
        Ok(if all { rows.len() as u64 } else { 0 })
    }

    /// For [`Self::unsent_from_before`], before this start of the node writes.
    pub fn start_mark(&self) -> Result<StartMark, MetaError> {
        let r = self.db.read_tx();
        Ok(StartMark {
            tip: super::journal::peek_next_seq(&r, &self.local)?.saturating_sub(1),
            queue: counter_get(&r, &self.local, KV_PENDING_REPLAY_GEN)?,
        })
    }

    /// Whether the log lacks something that was here when this start of the node
    /// began. Such a change can leave its row, be answered by another node or be
    /// journaled again behind `start.tip`: all of that under its rid, which an
    /// earlier mount allocated. Or it is refused and goes on in a conflict copy,
    /// which the daemon makes under rids of this start: once the replay queue has
    /// moved, everything the daemon did itself counts. (An operation of this start
    /// that waits to run again counts until it has run.)
    pub fn unsent_from_before(&self, start: StartMark) -> Result<bool, MetaError> {
        let r = self.db.read_tx();
        if !spec::read_pending_replays(&r, self)?.is_empty() {
            return Ok(true);
        }
        let from = super::journal::acked_watermark(&r, &self.local)?.saturating_add(1);
        if let Some(first) = r.range(&self.journal_tx, tx_key(from)..).next() {
            if decode_tx_key(&first.into_inner()?.0)? <= start.tip {
                return Ok(true);
            }
        }
        let node = super::prefix_of(&r, &self.local)?;
        let mount = super::mount::incarnation_at(&r, self)?;
        let copies = counter_get(&r, &self.local, KV_PENDING_REPLAY_GEN)? != start.queue;
        let counts = |rid: &Rid| {
            let system = rid.incarnation & SYSTEM_RID_FLAG != 0;
            rid.node == node && (rid.mount() < mount || copies && system)
        };
        let mut answered = Vec::new();
        self.forwarded_live(&r, 0, &mut answered)?;
        let rows = super::local::read_journal_tx_rids(&r, self, 0)?;
        Ok(rows.iter().any(counts)
            || (answered.iter()).any(|(rid, kind)| kind.awaits_log() && counts(rid)))
    }

    /// Whether the journal holds the end of a delegation of this node's that the
    /// log lacks ([`Unshipped::releases`]). From the newest row back: a release
    /// ends the writing in its subtree, so few rows come after it, and only the
    /// answer "none" reads the whole journal.
    pub fn release_unlogged(&self) -> Result<bool, MetaError> {
        let r = self.db.read_tx();
        let from = super::journal::acked_watermark(&r, &self.local)?.saturating_add(1);
        for guard in r.range(&self.journal_tx, tx_key(from)..).rev() {
            let (k, v) = guard.into_inner()?;
            let tx: JournalTx = crate::record::from_bytes_exact(&v)?;
            if self.tx_only_releases(&r, decode_tx_key(&k)?, &tx)? > 0 {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// The sticky subtrees this node released and whose release the log lacks:
    /// for everybody else they are still its own, and nothing but the row ends
    /// that. (Its own table forgot them with the row, see
    /// [`super::local::StickyReleased`].)
    pub fn sticky_releases_unlogged(&self) -> Result<BTreeSet<Ino>, MetaError> {
        let r = self.db.read_tx();
        let mut dirs = BTreeSet::new();
        for (first, tx) in read_journal_txs(&r, self)? {
            if tx.appended {
                // Another node's: that node has the row as well.
                continue;
            }
            for (_, record) in super::local::journal_records(&r, self, first, tx.last)? {
                match record {
                    LogRecord::SubtreeReleased { gen, dir, .. } => {
                        let sticky = sticky_released_tx(&r, &self.local, gen)?;
                        dirs.extend(sticky.single.get(&dir));
                    }
                    LogRecord::StreamReleased { gen, .. } => {
                        dirs.extend(sticky_released_tx(&r, &self.local, gen)?.whole);
                    }
                    _ => {}
                }
            }
        }
        Ok(dirs)
    }

    /// The nodes that answered the [`Unshipped::awaiting_log`] operations, as
    /// far as this node can tell: `root` is the lease it knows, `(epoch,
    /// holder)`.
    pub fn answered_by(&self, root: (u64, u64)) -> Result<BTreeSet<u64>, MetaError> {
        let table = self.delegation_table();
        let r = self.db.read_tx();
        let mut nodes = BTreeSet::new();
        for guard in r.iter(&self.spec) {
            let (_, v) = guard.into_inner()?;
            let row: super::spec::SpecRow = crate::record::from_bytes_exact(&v)?;
            nodes.extend(match row.kind {
                SpecKind::Shadow { gen: 0, epoch, .. } => (epoch == root.0).then_some(root.1),
                SpecKind::Shadow { gen, .. } => table.node_of_gen(gen),
                SpecKind::Streamed {
                    own: Some(_),
                    source,
                    ..
                } => Some(source),
                _ => None,
            });
        }
        Ok(nodes)
    }

    /// The rows this node holds for other nodes that the log does not carry
    /// yet, by kind, all from one snapshot.
    pub fn held_for_others(&self) -> Result<HeldForOthers, MetaError> {
        self.held_for_others_at(&self.db.read_tx())
    }

    fn held_for_others_at(&self, r: &impl Readable) -> Result<HeldForOthers, MetaError> {
        #[cfg(any(test, feature = "test-util"))]
        super::backup::injected_read_fault()?;
        let mut held = HeldForOthers::default();
        for epoch in super::dropped::copies_that_wait(r, self)? {
            let of = match super::backup::gen_of_deleg_slot(epoch) {
                Some(gen) => held.taken_out_of_streams.entry(gen),
                None => held.taken_out.entry(epoch),
            };
            *of.or_default() += 1;
        }
        let mut logged = (0, 0);
        let mut table = None;
        // (A tail is trimmed after its segment is applied, not with it.)
        let applied = super::applied_pos_at(r, &self.local)?;
        let in_log = |epoch, last| applied.is_some_and(|p| p.epoch == epoch && last <= p.jseq);
        for guard in r.iter(&self.backup_tail) {
            let (key, value) = guard.into_inner()?;
            let (slot, idx) = super::backup::decode_tail_key(&key)?;
            if idx < self.tail_from(slot) {
                continue;
            }
            if let Some(gen) = super::backup::gen_of_deleg_slot(slot) {
                // (Kept until the generation ends, in the log or not.)
                if logged.0 != gen {
                    let key = super::local::deleg_log_idx_key(gen);
                    logged = (gen, super::kv_number_tx(r, &self.local, &key)?.unwrap_or(0));
                }
                if idx > logged.1 {
                    *held.streams.entry(gen).or_default() += 1;
                    let tx: crate::DelegateTx = crate::record::from_bytes_exact(&value)?;
                    if tx.records.iter().all(LogRecord::is_release_class) {
                        if table.is_none() {
                            table = Some(crate::delegation::read_table_tx(r, self)?);
                        }
                        match table.as_ref().and_then(|t| only_ends(t, gen, &tx.records)) {
                            Some((node, true)) => *held.sticky_ends.entry(node).or_default() += 1,
                            Some((_, false)) => held.placed_ends += 1,
                            None => {}
                        }
                    }
                }
            } else if slot >= super::member::MEMBER_COPY_BASE {
                if !super::member::is_hole(&value)? {
                    *held
                        .epochs
                        .entry(slot - super::member::MEMBER_COPY_BASE)
                        .or_default() += 1;
                }
            } else {
                // (No records: a row a `drop-held` or a trim made a hole.)
                let tx: crate::BackupTx = crate::record::from_bytes_exact(&value)?;
                if !tx.records.is_empty() && !in_log(slot, tx.last) {
                    held.root += 1;
                }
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

    pub(super) fn stream_acked(&self) -> Result<BTreeSet<u64>, MetaError> {
        self.stream_acked_at(&self.db.read_tx())
    }

    fn stream_acked_at(&self, r: &impl Readable) -> Result<BTreeSet<u64>, MetaError> {
        read_faults::check("kv_get")?;
        let Some(list) = super::kv_get_tx(r, &self.local, STREAM_ACKED)? else {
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

    /// This node's own leave has retired it. The leave waited until the log had
    /// every row it had acknowledged, and it acknowledged none since: copies
    /// that were streamed to it meanwhile are one more reader's again.
    pub fn note_left(&self) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        super::kv_set_tx(&mut tx, &self.local, "left", "1");
        tx.remove(&self.local, STREAM_ACKED.as_bytes());
        tx.commit()?;
        self.sync()?;
        // (Last: until then a restart asks again how the leave ended.)
        self.kv_del(LEAVE_UNSETTLED)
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
            may_be_retired: self.may_be_retired()?,
            unshipped: self.unshipped()?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{MetaStore, MutateOp};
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

    /// A queued operation that goes on between two of the counts, answered by
    /// another node or run here, is in one of them. (Fails with a snapshot for
    /// each: it had been in none when the first were read, and had left the
    /// queue when that was.)
    #[test]
    fn a_replay_that_goes_on_while_they_are_read_is_counted() {
        for answered in [true, false] {
            let meta = std::sync::Arc::new(Meta::open_in_memory().unwrap());
            meta.set_node_prefix(1).unwrap();
            let rid = crate::Rid {
                node: 1,
                incarnation: 1,
                seq: 1,
            };
            let ino = (7 << 40) | 1;
            let (parent, name) = (ROOT_INO, "f".to_string());
            let (mode, uid, gid) = (0o644, 0, 0);
            let op = crate::MutateOp::Create {
                parent,
                name: name.clone(),
                ino,
                mode,
                uid,
                gid,
            };
            meta.queue_replay(rid, &op, &Default::default()).unwrap();
            let queue_seq = meta.pending_replays().unwrap()[0].queue_seq;
            let queued = Unshipped {
                replays: 1,
                ..Default::default()
            };
            assert_eq!(meta.unshipped().unwrap(), queued);

            let store = meta.clone();
            let goes_on = move || {
                if answered {
                    let records = [
                        crate::LogRecord::Create {
                            parent,
                            name,
                            ino,
                            mode,
                            uid,
                            gid,
                            time_ns: 1,
                        },
                        crate::LogRecord::Completed { rid },
                    ];
                    let shadow = store.install_shadow(rid, 1, &op, &records);
                    assert!(shadow.unwrap().installed());
                } else {
                    crate::execute_mutate(&store, &op, Some(rid)).unwrap();
                }
                store.forget_replay(queue_seq).unwrap();
            };
            read_faults::run_before_read_on_this_thread_for_tests(
                "replay queue",
                Box::new(goes_on),
            );
            assert_eq!(meta.unshipped().unwrap(), queued, "answered: {answered}");
            assert!(meta.pending_replays().unwrap().is_empty(), "it went on");
            let after = meta.unshipped().unwrap();
            assert_eq!(after.awaiting_log > 0, answered, "{after:?}");
            assert_eq!(after.journal > 0, !answered, "{after:?}");
        }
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
    }

    /// After a node's own leave its store holds nothing, whatever was streamed
    /// to it while it left; a node that others retired still holds what it
    /// acknowledged. (Counted wrongly, a pod is kept for ever, or its volume
    /// deleted with the last copy.)
    #[test]
    fn what_was_streamed_during_a_nodes_own_leave_is_not_held() {
        for own in [true, false] {
            let meta = Meta::open_in_memory().unwrap();
            meta.note_stream_acked(1).unwrap();
            let rid = crate::Rid {
                node: 2,
                incarnation: 1,
                seq: 1,
            };
            let records = [crate::LogRecord::Completed { rid }];
            meta.install_streamed_committed(1, 2, 1, 1, &records, true, (0, 0))
                .unwrap();
            assert_eq!(meta.unshipped().unwrap().held_for_others, 1);
            meta.kv_set(LEAVE_UNSETTLED, "1").unwrap();
            if own {
                meta.note_left().unwrap();
                assert!(meta.kv_get(LEAVE_UNSETTLED).unwrap().is_none());
            } else {
                meta.kv_set("left", "1").unwrap();
            }
            assert!(meta.left().unwrap());
            assert_eq!(meta.unshipped().unwrap().held_for_others, u64::from(!own));
        }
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
            ..Default::default()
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

    /// A copy of a delegate's row that only ends grants is told apart by what it
    /// ends, as far as this node's table says, and a row with a change in it, or a
    /// change before or after the end, counts as ever.
    #[test]
    fn a_held_end_of_a_delegation_is_told_by_its_kind() {
        use crate::record::SubtreeGrant;
        use crate::DelegateTx;
        let (placed, sticky) = (5, 6);
        let grant = |node, gen, dirs: &[(u64, SubtreeKind)]| LogRecord::DelegateNode {
            node,
            gen,
            dirs: (dirs.iter())
                .map(|(dir, kind)| SubtreeGrant {
                    dir: *dir,
                    kind: *kind,
                })
                .collect(),
        };
        let one = |dir| LogRecord::SubtreeReleased {
            node: 2,
            gen: 8,
            dir,
            at: 1,
        };
        let cut = |dirs: &[u64]| LogRecord::ReleaseCut {
            node: 2,
            gen: 8,
            dirs: dirs.to_vec(),
            at: 1,
        };
        let all = |node, gen| LogRecord::StreamReleased {
            node,
            gen,
            through: 1,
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
        let change = || row().remove(0);
        // What the rows of the stream are, and then: held in all, ends of placed
        // grants, ends of others.
        type Case = (u64, Vec<Vec<LogRecord>>, (u64, u64, u64));
        let cases: Vec<Case> = vec![
            (8, vec![vec![one(placed)]], (1, 1, 0)),
            (8, vec![vec![one(sticky)]], (1, 0, 1)),
            (8, vec![vec![cut(&[placed])], vec![one(placed)]], (2, 2, 0)),
            (8, vec![vec![cut(&[placed, sticky])]], (1, 0, 1)),
            (8, vec![vec![all(2, 8)]], (1, 0, 1)),
            (9, vec![vec![all(2, 9)]], (1, 1, 0)),
            (8, vec![vec![one(7)]], (1, 0, 0)),
            (10, vec![vec![all(2, 10)]], (1, 0, 0)),
            (8, vec![vec![one(placed), change()]], (1, 0, 0)),
            (8, vec![vec![change()], vec![one(placed)]], (2, 1, 0)),
            (8, vec![vec![one(placed)], vec![change()]], (2, 1, 0)),
        ];
        for (gen, rows, (total, placed_ends, sticky_ends)) in cases {
            let meta = Meta::open_in_memory().unwrap();
            meta.apply_records(&[
                grant(
                    2,
                    8,
                    &[(placed, SubtreeKind::Placed), (sticky, SubtreeKind::Sticky)],
                ),
                grant(2, 9, &[(11, SubtreeKind::Placed)]),
            ])
            .unwrap();
            let txs: Vec<DelegateTx> = (1..)
                .zip(&rows)
                .map(|(idx, records)| DelegateTx {
                    idx,
                    rid: None,
                    records: records.clone(),
                    deps: Default::default(),
                })
                .collect();
            meta.deleg_backup_append(gen, 0, &txs).unwrap();
            let held = meta.held_for_others().unwrap();
            assert_eq!(held.total(), total, "{rows:?}");
            assert_eq!(held.placed_ends, placed_ends, "{rows:?}");
            let by_node = BTreeMap::from_iter((sticky_ends > 0).then_some((2, sticky_ends)));
            assert_eq!(held.sticky_ends, by_node, "{rows:?}");
            let (unshipped, ends) = meta.unshipped_and_ends().unwrap();
            assert_eq!(unshipped.held_for_others, total, "{rows:?}");
            assert_eq!(
                unshipped.held_changes(),
                total - placed_ends - sticky_ends,
                "{rows:?}"
            );
            assert_eq!(ends, by_node);
        }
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

    fn mkdir(meta: &Meta, name: &str) -> MutateOp {
        MutateOp::Mkdir {
            parent: ROOT_INO,
            name: name.into(),
            ino: meta.allocate_ino(ROOT_INO).unwrap(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        }
    }

    /// Another node answered `op`, whose outcome is not in the log.
    fn answered_elsewhere(meta: &Meta, op: &MutateOp, rid: Rid) {
        let MutateOp::Mkdir { name, ino, .. } = op else {
            unreachable!()
        };
        let records = [
            LogRecord::Mkdir {
                parent: ROOT_INO,
                name: name.clone(),
                ino: *ino,
                mode: 0o755,
                uid: 0,
                gid: 0,
                time_ns: 1,
            },
            LogRecord::Completed { rid },
        ];
        let shadow = meta.install_shadow(rid, 1, op, &records).unwrap();
        assert!(shadow.installed());
    }

    /// The second start of node 3.
    fn second_start() -> (Meta, StartMark) {
        let meta = Meta::open_in_memory().unwrap();
        meta.set_node_prefix(3).unwrap();
        meta.kv_set(super::super::KV_INCARNATION, "2").unwrap();
        let start = meta.start_mark().unwrap();
        (meta, start)
    }

    fn rid(node: u64, incarnation: u32, seq: u64) -> Rid {
        Rid {
            node,
            incarnation,
            seq,
        }
    }

    /// A row from before the start counts, whatever its rid says.
    #[test]
    fn a_row_from_before_the_start_is_unsent_until_the_log_has_it() {
        let meta = Meta::open_in_memory().unwrap();
        meta.mkdir(ROOT_INO, "a", 0o755, 0, 0).unwrap();
        let start = meta.start_mark().unwrap();
        assert!(meta.unsent_from_before(start).unwrap());
        meta.ack_journal(u64::MAX).unwrap();
        meta.mkdir(ROOT_INO, "b", 0o755, 0, 0).unwrap();
        assert!(!meta.unsent_from_before(start).unwrap());
    }

    /// A change from before the start is told by its rid, journaled again or
    /// answered by another node, from what this start did and from another
    /// node's: also under the rids that the node makes up itself.
    #[test]
    fn what_was_here_before_the_start_is_found_wherever_it_went() {
        for flag in [0, crate::LOCAL_REPLAY_FLAG, SYSTEM_RID_FLAG] {
            for (node, mount, counts) in [(3, 2, false), (4, 1, false), (3, 1, true)] {
                let rid = rid(node, flag | mount, 7);
                let (meta, start) = second_start();
                let op = mkdir(&meta, "row");
                crate::mutate::execute(&meta, &op, Some(rid)).unwrap();
                assert_eq!(meta.unsent_from_before(start).unwrap(), counts, "{rid:?}");
                meta.ack_journal(u64::MAX).unwrap();
                assert!(!meta.unsent_from_before(start).unwrap(), "{rid:?}");
                if node == 3 {
                    let (meta, start) = second_start();
                    answered_elsewhere(&meta, &mkdir(&meta, "answered"), rid);
                    assert_eq!(meta.unsent_from_before(start).unwrap(), counts, "{rid:?}");
                }
            }
        }
    }

    /// A change from before the start is refused, and the daemon has made its
    /// conflict copy under a rid of this start: the copy counts, a program's
    /// operation of this start does not.
    #[test]
    fn a_conflict_copy_of_what_was_here_before_the_start_counts() {
        for elsewhere in [false, true] {
            for (flag, counts) in [(0, false), (SYSTEM_RID_FLAG, true)] {
                let (meta, start) = second_start();
                let old = rid(3, 1, 1);
                meta.queue_replay(old, &mkdir(&meta, "f"), &Default::default())
                    .unwrap();
                assert!(meta.unsent_from_before(start).unwrap(), "queued");
                let (op, copy) = (mkdir(&meta, "copy"), rid(3, flag | 2, 1));
                if elsewhere {
                    answered_elsewhere(&meta, &op, copy);
                } else {
                    crate::mutate::execute(&meta, &op, Some(copy)).unwrap();
                }
                let queued = meta.pending_replays().unwrap();
                meta.forget_replay(queued[0].queue_seq).unwrap();
                let left = meta.unsent_from_before(start).unwrap();
                assert_eq!(left, counts, "{copy:?} elsewhere {elsewhere}");
            }
        }
    }

    #[test]
    fn the_ends_of_delegations_change_no_file() {
        let held = Unshipped {
            journal: 3,
            releases: 3,
            ..Default::default()
        };
        assert_eq!(held.own_file_changes(), 0);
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

    /// An operation set aside is in no queue and in no log. The store that holds
    /// it is not an empty one, whether or not its node has left.
    #[test]
    fn an_operation_set_aside_is_counted() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("meta.db");
        let meta = Meta::open(&db).unwrap();
        meta.set_an_operation_aside_for_tests().unwrap();
        assert!(meta.pending_replays().unwrap().is_empty());
        drop(meta);
        for left in [false, true] {
            if left {
                Meta::open(&db).unwrap().note_left().unwrap();
            }
            let held = read(&db);
            assert_eq!(held.left, left);
            assert!(!held.unshipped.is_empty(), "left {left}");
            assert!(held.unshipped.own_is_empty(), "it holds no leave up");
            let lost = held.would_lose().expect("something");
            assert!(lost.contains("1 operation(s) set aside"), "{lost}");
            assert!(lost.starts_with("not in the bucket"), "{lost}");
        }
        // One that cannot be decoded counts too, and fails no reading.
        let meta = Meta::open(&db).unwrap();
        meta.kv_set("set_aside:00000000000000ff", "x").unwrap();
        assert!(meta.replays_set_aside().is_err());
        assert_eq!(meta.unshipped().unwrap().set_aside, 2);
    }

    /// Each kind has its total and the first of it by name, on one line each. A row
    /// that cannot be read has its line, and hides no other.
    #[test]
    fn what_goes_with_a_store_is_named() {
        use crate::MetaStore as _;
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("meta.db");
        let meta = Meta::open(&db).unwrap();
        assert!(meta.losses_named().is_empty());
        meta.keep_a_change_for_tests().unwrap();
        meta.set_an_operation_aside_for_tests().unwrap();
        meta.kv_set("set_aside:00000000000000ff", "x").unwrap();
        let root = constellation_fs_core::types::ROOT_INO;
        meta.mkdir(root, "a\nb\u{1b}[2J", 0o755, 0, 0).unwrap();
        for i in 0..NAMED {
            meta.mkdir(root, &format!("d{i}"), 0o755, 0, 0).unwrap();
        }
        let rows = meta.journal_len().unwrap();
        assert!(!meta.losses_named().join("|").contains("only counted"));
        let chunk = replicix_chunkfmt::ChunkHash([1; 32]);
        meta.add_pending_upload(&chunk, 2).unwrap();
        drop(meta);
        let mut said = name_losses(&db);
        let counted = said.pop().unwrap();
        assert!(
            counted.starts_with("only counted, without names: 1 chunk(s)"),
            "{counted}"
        );
        let text = said.join("|");
        for want in [
            "1 kept change(s):|  ",
            ": create /kept",
            "2 operation(s) set aside:|  1.1.1: Rmdir",
            "(at /)",
            "|  an operation that can't be read: ",
            &format!("|{rows} journal row(s):|  mkdir /a\\nb\\u{{1b}}[2J|  mkdir /d0|"),
        ] {
            assert!(text.contains(want), "{want}: {said:#?}");
        }
        let last = said.last().unwrap();
        assert!(
            last.starts_with("  and ") && last.ends_with(" more"),
            "{last}"
        );
        assert!(!text.contains("/d19"), "{said:#?}");
        // (What is there is no store.)
        let file = dir.path().join("file");
        std::fs::write(&file, "x").unwrap();
        let said = name_losses(&file);
        assert!(said[0].contains("can't be listed"), "{said:#?}");
    }

    /// What a backup has not read in the log yet is counted apart from kept changes, in
    /// the counts and in the list, and is gone once it has read it. (Fails before: it
    /// counted as kept, and the list did not have it.)
    #[test]
    fn rows_not_read_in_the_log_yet_are_no_kept_changes() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("meta.db");
        let meta = Meta::open(&db).unwrap();
        meta.wait_for_the_log_for_tests().unwrap();
        let held = meta.unshipped().unwrap();
        assert_eq!((held.kept, held.not_yet_judged), (0, 1), "{held}");
        assert!(held.only_not_yet_judged() && !held.is_empty());
        assert!(!held.to_string().contains("do not delete"), "{held}");
        let said = meta.losses_named();
        assert_eq!(said.len(), 2, "{said:?}");
        assert_eq!(said[0], "1 change(s) not read in the log yet:");
        assert!(said[1].contains("shipped"), "{said:?}");
        meta.keep_a_change_for_tests().unwrap();
        let held = meta.unshipped().unwrap();
        assert_eq!((held.kept, held.not_yet_judged), (1, 1), "{held}");
        assert!(!held.only_not_yet_judged());
        assert_eq!(meta.losses_named()[0], "1 kept change(s):");

        let shipped = [LogRecord::Rmdir {
            parent: 1,
            name: "shipped".into(),
            time_ns: 1,
        }];
        meta.apply_segment_rows(1, 1, 1, &[1], &[(0, 0)], &shipped, &Default::default())
            .unwrap();
        let held = meta.unshipped().unwrap();
        assert_eq!((held.kept, held.not_yet_judged), (1, 0), "{held}");
    }

    /// A backup's tail is another node's data until the log carries it, whether
    /// or not the node has left. A row the store knows to be in the log does not
    /// count, though it is not trimmed yet.
    #[test]
    fn rows_held_for_another_node_count_until_they_are_in_the_log() {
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
        assert!(s.left && s.unshipped.held_for_others == 1, "{s:?}");
        let why = s.would_lose().unwrap();
        assert!(why.contains("can't be told whether"), "{why}");
        assert!(why.contains("1 transactions held for other nodes"), "{why}");
        let meta = Meta::open(&db).unwrap();
        for (epoch, jseq, held) in [(1, 0, 1), (1, 1, 0), (2, 1, 1)] {
            let pos = crate::JournalPos { epoch, jseq };
            meta.note_applied_pos(pos).unwrap();
            assert_eq!(meta.backup_tail(1).unwrap().len(), 1);
            let unshipped = meta.unshipped().unwrap();
            assert_eq!(unshipped.held_for_others, held, "{epoch}:{jseq}");
        }
    }

    /// A delegate's stream is kept until its generation ends: only what the
    /// log does not carry yet is held for it.
    #[test]
    fn a_delegates_rows_the_log_carries_are_not_held_for_it() {
        let dir = tempfile::tempdir().unwrap();
        let meta = Meta::open(dir.path().join("meta.db")).unwrap();
        let gen = (3 << 32) | 1;
        let tx = |idx| crate::DelegateTx {
            idx,
            rid: None,
            records: Vec::new(),
            deps: Default::default(),
        };
        meta.deleg_backup_append(gen, 0, &[tx(1), tx(2)]).unwrap();
        assert_eq!(meta.unshipped().unwrap().held_for_others, 2);
        meta.kv_set(&crate::store::local::deleg_log_idx_key(gen), "1")
            .unwrap();
        assert_eq!(meta.unshipped().unwrap().held_for_others, 1);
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
        assert!(inspect_store(&db).unwrap_err().keeps_directory());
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
    fn an_answered_operation_not_in_the_log_is_counted_left_or_not() {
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
        assert_eq!(meta.answered_by((1, 9)).unwrap(), BTreeSet::from([9]));
        // (Another tenure's holder did not answer it.)
        assert!(meta.answered_by((2, 9)).unwrap().is_empty());
        // Having left changes nothing about what the store holds.
        meta.kv_set("left", "1").unwrap();
        assert_eq!(meta.unshipped().unwrap().awaiting_log, 1);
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
