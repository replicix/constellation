//! What `heal keep` reads from a copy of a node's store: every change that the
//! rows hold, as log records, and every row that it can't read, as it is.
//!
//! Every table is accounted for by [`Table`], and every key of `local` by
//! [`local_class`]. What neither knows, and every row that does not decode, is
//! returned raw ([`Unreadable`]): never skipped without a word.

use super::aside::{changes_something, Entry};
use super::backup::{decode_tail_key, BackupTx, DELEG_BACKUP_BASE};
use super::local::{DelegateTx, JournalTx};
use super::member::{MemberTx, MEMBER_COPY_BASE};
use super::spec::{LiveEntry, QueuedReplay, SpecKind, SpecRow};
use super::Meta;
use crate::mutate::MutateOp;
use crate::record::{from_bytes_exact, LogRecord};
use crate::rid::Rid;
use crate::MetaError;
use constellation_fs_core::types::Ino;
use constellation_mtree::keys::Key;
use constellation_mtree::record::{DentryRecord, InodeRecord, Payload};
use fjall::{KeyspaceCreateOptions, Readable};
use std::collections::{BTreeMap, BTreeSet};

/// The tables of the store.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Table {
    Ns,
    Atime,
    Orphans,
    Journal,
    AtimeJournal,
    Local,
    PendingUpload,
    PendingUploadByIno,
    ChunkRef,
    ChunkRefByIno,
    XattrByName,
    Primaries,
    Scratch,
    Dirty,
    Pins,
    Epochs,
    Reintegration,
    Spec,
    SpecLive,
    PendingReplay,
    JournalTx,
    JournalOrigin,
    Blobs,
    InoAlloc,
    Completed,
    BackupTail,
    KeptAside,
}

/// What `heal keep` does with a table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Class {
    /// Its rows are read here.
    Read,
    /// Made from tables that are read.
    Derived,
    /// Holds no change of a file or a name.
    Nothing,
}

impl Table {
    pub const ALL: [Table; 27] = [
        Table::Ns,
        Table::Atime,
        Table::Orphans,
        Table::Journal,
        Table::AtimeJournal,
        Table::Local,
        Table::PendingUpload,
        Table::PendingUploadByIno,
        Table::ChunkRef,
        Table::ChunkRefByIno,
        Table::XattrByName,
        Table::Primaries,
        Table::Scratch,
        Table::Dirty,
        Table::Pins,
        Table::Epochs,
        Table::Reintegration,
        Table::Spec,
        Table::SpecLive,
        Table::PendingReplay,
        Table::JournalTx,
        Table::JournalOrigin,
        Table::Blobs,
        Table::InoAlloc,
        Table::Completed,
        Table::BackupTail,
        Table::KeptAside,
    ];

    /// The name of the keyspace.
    pub fn name(self) -> &'static str {
        match self {
            Table::Ns => "ns",
            Table::Atime => "atime",
            Table::Orphans => "orphans",
            Table::Journal => "journal",
            Table::AtimeJournal => "atime_journal",
            Table::Local => "local",
            Table::PendingUpload => "pending_upload",
            Table::PendingUploadByIno => "pending_upload_by_ino",
            Table::ChunkRef => "chunk_ref",
            Table::ChunkRefByIno => "chunk_ref_by_ino",
            Table::XattrByName => "xattr_by_name",
            Table::Primaries => "primaries",
            Table::Scratch => "scratch",
            Table::Dirty => "dirty",
            Table::Pins => "pins",
            Table::Epochs => "epochs",
            Table::Reintegration => "reintegration",
            Table::Spec => "spec",
            Table::SpecLive => "spec_live",
            Table::PendingReplay => "pending_replay",
            Table::JournalTx => "journal_tx",
            Table::JournalOrigin => "journal_origin",
            Table::Blobs => "blobs",
            Table::InoAlloc => "ino_alloc",
            Table::Completed => "completed",
            Table::BackupTail => "backup_tail",
            Table::KeptAside => "kept_aside",
        }
    }

    pub fn class(self) -> Class {
        match self {
            // The view; unlinked files still open; spilled values of both.
            Table::Ns | Table::Orphans | Table::Blobs => Class::Read,
            // Changes not shipped, rolled back, held for others, or set aside.
            Table::Journal
            | Table::JournalTx
            | Table::Spec
            | Table::SpecLive
            | Table::PendingReplay
            | Table::BackupTail
            | Table::KeptAside => Class::Read,
            // Answers; chunks to send; private files; pins; this node's keys.
            Table::Completed
            | Table::PendingUpload
            | Table::Scratch
            | Table::Pins
            | Table::Local => Class::Read,
            // Access times, counted only. A mark that nothing writes, counted.
            Table::AtimeJournal | Table::Reintegration => Class::Read,
            // `dirty`: keys of `ns` to publish (all of `ns` is compared).
            // `journal_origin`: says what its `journal_tx` row says.
            // The rest are indexes of the tables above.
            Table::Dirty
            | Table::JournalOrigin
            | Table::PendingUploadByIno
            | Table::ChunkRef
            | Table::ChunkRefByIno
            | Table::XattrByName
            | Table::Primaries => Class::Derived,
            // `atime`: access times. `epochs`: members and positions of an
            // epoch (its copies are in `backup_tail`). `ino_alloc`: cursors.
            Table::Atime | Table::Epochs | Table::InoAlloc => Class::Nothing,
        }
    }
}

/// What a key of `local` holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LocalClass {
    /// A change that is nowhere else in the store.
    SetAside,
    /// Said about a change, or about this node.
    Read,
    /// A counter or index over tables that are read.
    Derived,
    /// A mark, a position, bookkeeping: no name and no content of a change.
    Nothing,
}

/// Keys that end in what they are about.
const LOCAL_PREFIXES: &[(&str, LocalClass)] = &[
    ("set_aside:", LocalClass::SetAside),
    ("replay_dest/", LocalClass::Read),
    ("replay_given_up/", LocalClass::Read),
    ("replay_origin/", LocalClass::Read),
    ("copy_zeros/", LocalClass::Read),
    ("dropped_at/", LocalClass::Nothing),
    ("dropped_rid/", LocalClass::Nothing),
    ("dropped_kept/", LocalClass::Nothing),
    ("dropped_along/", LocalClass::Read),
    ("poisoned/", LocalClass::Read),
    ("member_copy:", LocalClass::Read),
    ("queue_place/", LocalClass::Derived),
    ("aside_request/", LocalClass::Derived),
    ("remote_marks/", LocalClass::Derived),
    ("fwd_diverged/", LocalClass::Read),
    ("own_marker:", LocalClass::Nothing),
    ("drop_plan:", LocalClass::Nothing),
    ("drop_row:", LocalClass::Nothing),
    ("drop_unshipped:", LocalClass::Nothing),
    ("adopted-spill/", LocalClass::Nothing),
    ("remote-chunk/", LocalClass::Nothing),
    ("tail_unnoted:", LocalClass::Nothing),
    ("refused_again:", LocalClass::Nothing),
    ("ended_dir/", LocalClass::Nothing),
    ("moved_from/", LocalClass::Nothing),
    ("read_hold:", LocalClass::Nothing),
    ("retired:", LocalClass::Nothing),
    ("member_shipped:", LocalClass::Nothing),
    ("member_reship:", LocalClass::Nothing),
    ("member_through:", LocalClass::Nothing),
    ("member_reshipped:", LocalClass::Nothing),
    ("member_named:", LocalClass::Nothing),
    ("member_extent:", LocalClass::Nothing),
    ("member_ahead:", LocalClass::Nothing),
    ("member_ahead_row:", LocalClass::Nothing),
    ("deleg_idx:", LocalClass::Nothing),
    ("deleg_log_idx:", LocalClass::Nothing),
    ("deleg_void_cut:", LocalClass::Nothing),
    ("deleg_own_cut:", LocalClass::Nothing),
    ("deleg_released_whole:", LocalClass::Nothing),
    ("deleg_released_sticky:", LocalClass::Nothing),
    ("deleg_streamed:", LocalClass::Nothing),
    ("deleg_held_boot:", LocalClass::Nothing),
    ("deleg_backed:", LocalClass::Nothing),
    ("deleg_ended_at_gate:", LocalClass::Nothing),
    ("deleg_claim_replayed:", LocalClass::Nothing),
    ("deleg_prev_roots:", LocalClass::Nothing),
    ("deleg_backup_sealed:", LocalClass::Nothing),
    ("deleg_fill:", LocalClass::Nothing),
    ("backup_mark:", LocalClass::Nothing),
    ("trims_upto:", LocalClass::Nothing),
    ("trim_mark:", LocalClass::Nothing),
    ("unvouched:", LocalClass::Nothing),
    ("req_floor:", LocalClass::Nothing),
    ("inbox_ack:", LocalClass::Nothing),
];

/// Keys that are themselves.
const LOCAL_KEYS: &[(LocalClass, &str)] = &[
    // (Of a branch that is not landed yet: known here, so that it does not make
    // a run incomplete. Its value is printed as stored.)
    (LocalClass::Read, "given_again_note"),
    // (Of later versions: notes and counters with no change in them.)
    (LocalClass::Nothing, "listed_as own_tenures power_note"),
    (
        LocalClass::Read,
        "applied_seq applied_pos journal_acked next_journal_seq fs_uuid node_id node_prefix \
         incarnation left leave_unsettled read_only_member stream_acked",
    ),
    (
        LocalClass::Derived,
        "spec_live_count spec_floor pending_replay_count pending_replay_gen undecided_replay_count \
         local_spec_count uncaptured_tx_count deleg_spec_count poisoned_count \
         delegate_ends_unacked inbox_acks_unshipped unvouched_unshipped usage_bytes usage_files \
         changed_seq next_dirty_seq next_spec_seq pending_upload_by_ino_built primaries_index",
    ),
    (
        LocalClass::Nothing,
        "tails_carried member_settled_below next_deleg_gen backup_role backup_sealed \
         deposed_seal_mark sealed_tenures trims log_facts read_grant_horizon_ms \
         deleg_read_grant_horizon_ms lock_grant_horizon_ms takeover_floor_horizon_ms \
         takeover_floor_pending epoch_carrier epoch_hold_rec epoch_promise_issued_ms \
         epoch_promise_joining epoch_owes_move claim_tail gate_marker gate_orphan_proof \
         takeover_gate_pending lease_lost lease_released registry_claim whose mount_nonce \
         mount_nonce_pending mount_nonce_recent file_tokens_since retire_after_reenroll \
         ino_reserved_hi next_ino acked_lost_total format bootstrapping quota_max_bytes \
         quota_creation_bytes mtree/root mtree/commit_seq mtree/applied_vector gc/status \
         mtree_gc/cursor/dead mtree_gc/cursor/compact",
    ),
];

/// What the `local` row under `key` holds; `None`: a key that is not known.
pub fn local_class(key: &[u8]) -> Option<LocalClass> {
    // (By bytes: after many of the beginnings come numbers, not text.)
    let prefix = LOCAL_PREFIXES
        .iter()
        .find(|(p, _)| key.starts_with(p.as_bytes()));
    prefix.map(|(_, class)| *class).or_else(|| {
        let listed = |names: &str| {
            let mut names = names.split_ascii_whitespace();
            names.any(|name| name.as_bytes() == key)
        };
        let found = LOCAL_KEYS.iter().find(|(_, names)| listed(names));
        found.map(|(class, _)| *class)
    })
}

/// Where a change was found.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Source {
    /// The journal of this node: not shipped. `gen` 0: its own tenure, else
    /// its stream as a delegate.
    Unshipped { gen: u64 },
    /// Rolled back, waiting to run again.
    ReplayQueue,
    /// Taken out of the replay queue after a refusal.
    SetAside,
    /// Answered by another node, held until the log has it.
    Shadow,
    /// A streamed copy. `acked`: this node confirmed it.
    Streamed { acked: bool },
    /// The tail kept as a backup of the sequencer.
    RootTail { epoch: u64 },
    /// A copy kept as a member of an epoch.
    MemberCopy { epoch: u64 },
    /// A copy kept as a backup of a delegate.
    DelegateBackup { gen: u64 },
    /// Kept aside.
    KeptAside,
    /// Taken out by a `repair drop-held`, this node's copy of it kept until
    /// the log has an outcome.
    DroppedAlong,
}

impl std::fmt::Display for Source {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Source::Unshipped { gen: 0 } => write!(f, "not shipped"),
            Source::Unshipped { gen } => write!(f, "not shipped, delegation {gen}"),
            Source::ReplayQueue => write!(f, "waiting to run again"),
            Source::SetAside => write!(f, "kept aside from the replay queue, may have run or not"),
            Source::Shadow => write!(f, "answered by another node"),
            Source::Streamed { acked: true } => write!(f, "streamed copy, confirmed"),
            Source::Streamed { acked: false } => write!(f, "streamed copy, not confirmed"),
            Source::RootTail { epoch } => write!(f, "backup of the sequencer, epoch {epoch}"),
            Source::MemberCopy { epoch } => write!(f, "member copy, epoch {epoch}"),
            Source::DelegateBackup { gen } => write!(f, "backup of delegation {gen}"),
            Source::KeptAside => write!(f, "kept aside"),
            Source::DroppedAlong => write!(f, "taken out by a drop, not run again yet"),
        }
    }
}

/// One transaction that a row holds.
#[derive(Clone, Debug)]
pub struct KeptRow {
    pub source: Source,
    pub rid: Option<Rid>,
    pub records: Vec<LogRecord>,
    /// The refusal it met.
    pub refusal: Option<String>,
    /// The operation that the records were made from, where the row holds one:
    /// run again it follows the rules of the file system, which the records
    /// don't say.
    pub op: Option<MutateOp>,
}

/// A row, or a whole table, that is not known or does not decode.
#[derive(Clone, Debug)]
pub struct Unreadable {
    pub table: String,
    pub key: Vec<u8>,
    pub value: Vec<u8>,
    pub why: String,
}

/// A private file of a scratch folder.
#[derive(Clone, Debug)]
pub struct ScratchFile {
    pub ino: Ino,
    pub name: String,
    pub size: u64,
    pub manifest: Option<Vec<u8>>,
    /// A rename was publishing it: whether that happened is not known.
    pub publishing: bool,
}

/// What [`Meta::keep_read`] found.
#[derive(Debug, Default)]
pub struct KeepRead {
    pub rows: Vec<KeptRow>,
    pub unreadable: Vec<Unreadable>,
    /// Keys of `ns` of what can't be read: the comparison leaves them out.
    pub bad_ns: BTreeSet<Vec<u8>>,
    /// Chunks noted as not yet sent to the bucket.
    pub pending: BTreeSet<[u8; 32]>,
    pub scratch: Vec<ScratchFile>,
    /// Unlinked files still open: inode and its record.
    pub orphans: Vec<(Ino, InodeRecord)>,
    pub pins: Vec<(String, Ino)>,
    /// Requests noted as executed, with their position (0: from the log).
    pub answered: Vec<(Rid, u64)>,
    /// Every request that a row names, with a change or without.
    pub named: BTreeSet<Rid>,
    /// Requests of changes that a drop took out or the log went on without, of
    /// which the row that says so holds nothing but the request.
    pub request_only: Vec<Rid>,
    /// Inodes that this node noticed to differ.
    pub diverged: Vec<Ino>,
    /// Other notes of the node, key and value as stored: where the conflict
    /// copy of a queued change goes, chunks known gone from the cache, and
    /// copies kept for another member.
    pub notes: Vec<(Vec<u8>, Vec<u8>)>,
    pub counts: BTreeMap<&'static str, u64>,
}

impl MutateOp {
    /// What the operation does, as log records without times. Access times
    /// are left out.
    pub fn as_records(&self) -> Vec<LogRecord> {
        use LogRecord as R;
        use MutateOp as O;
        let time_ns = 0;
        match self.clone() {
            O::Mkdir {
                parent,
                name,
                ino,
                mode,
                uid,
                gid,
            } => vec![R::Mkdir {
                parent,
                name,
                ino,
                mode,
                uid,
                gid,
                time_ns,
            }],
            O::Create {
                parent,
                name,
                ino,
                mode,
                uid,
                gid,
            } => vec![R::Create {
                parent,
                name,
                ino,
                mode,
                uid,
                gid,
                time_ns,
            }],
            O::Symlink {
                parent,
                name,
                ino,
                target,
                uid,
                gid,
            } => vec![R::Symlink {
                parent,
                name,
                ino,
                target,
                uid,
                gid,
                time_ns,
            }],
            O::Mknod {
                parent,
                name,
                ino,
                kind,
                mode,
                uid,
                gid,
                rdev,
            } => vec![R::Mknod {
                parent,
                name,
                ino,
                kind,
                mode,
                uid,
                gid,
                rdev,
                time_ns,
            }],
            O::Link { ino, parent, name } => vec![R::Link {
                ino,
                parent,
                name,
                time_ns,
            }],
            O::Unlink { parent, name } => vec![R::Unlink {
                parent,
                name,
                time_ns,
            }],
            O::Rmdir { parent, name } => vec![R::Rmdir {
                parent,
                name,
                time_ns,
            }],
            O::Rename {
                parent,
                name,
                new_parent,
                new_name,
                noreplace: _,
            } => vec![R::Rename {
                parent,
                name,
                new_parent,
                new_name,
                time_ns,
            }],
            O::Exchange {
                parent,
                name,
                new_parent,
                new_name,
            } => vec![R::Exchange {
                parent,
                name,
                new_parent,
                new_name,
                time_ns,
                ino: 0,
                new_ino: 0,
            }],
            O::Setattr {
                ino,
                mode,
                uid,
                gid,
                size,
                atime_ns,
                mtime_ns,
            } => vec![R::Setattr {
                ino,
                mode,
                uid,
                gid,
                size,
                atime_ns,
                mtime_ns,
                time_ns,
            }],
            O::SetManifest {
                ino,
                base_manifest,
                manifest,
                size,
                mtime_ns,
                ctime_ns: _,
            } => vec![R::WriteManifest {
                ino,
                base_manifest,
                manifest,
                size,
                time_ns,
                mtime_ns: mtime_ns.unwrap_or(0),
            }],
            O::SetXattr {
                ino,
                name,
                value,
                mode: _,
            } => vec![R::SetXattr {
                ino,
                name,
                value,
                time_ns,
            }],
            O::RemoveXattr { ino, name } => vec![R::RemoveXattr { ino, name, time_ns }],
            O::AtimeBatch { entries: _ } => Vec::new(),
            O::Publish {
                ino,
                parent,
                name,
                mode,
                uid,
                gid,
                mtime_ns,
                manifest,
                size,
                xattrs,
                noreplace: _,
            } => {
                let create = R::Create {
                    parent,
                    name,
                    ino,
                    mode,
                    uid,
                    gid,
                    time_ns,
                };
                let write = R::WriteManifest {
                    ino,
                    base_manifest: None,
                    manifest,
                    size,
                    time_ns,
                    mtime_ns,
                };
                let xattrs = xattrs.into_iter().map(|(name, value)| R::SetXattr {
                    ino,
                    name,
                    value,
                    time_ns,
                });
                [create, write].into_iter().chain(xattrs).collect()
            }
            O::Records { records } => records,
        }
    }
}

/// Rows of one table, decoded one by one.
struct Rows<'a> {
    table: &'static str,
    out: &'a mut KeepRead,
}

impl Rows<'_> {
    fn bad(&mut self, key: &[u8], value: &[u8], why: String) {
        self.out.unreadable.push(Unreadable {
            table: self.table.to_string(),
            key: key.to_vec(),
            value: value.to_vec(),
            why,
        });
    }

    fn decoded<T, E: std::fmt::Display>(
        &mut self,
        key: &[u8],
        value: &[u8],
        decoded: Result<T, E>,
    ) -> Option<T> {
        decoded
            .map_err(|e| self.bad(key, value, e.to_string()))
            .ok()
    }

    fn row(&mut self, source: Source, rid: Option<Rid>, records: Vec<LogRecord>) {
        self.refused(source, rid, records, None, None);
    }

    fn refused(
        &mut self,
        source: Source,
        rid: Option<Rid>,
        records: Vec<LogRecord>,
        refusal: Option<String>,
        op: Option<MutateOp>,
    ) {
        self.out.named.extend(rid);
        for record in &records {
            if let LogRecord::Completed { rid } | LogRecord::Refused { rid, .. } = record {
                self.out.named.insert(*rid);
            }
        }
        if changes_something(&records) {
            self.out.rows.push(KeptRow {
                source,
                rid,
                records,
                refusal,
                op,
            });
        }
    }
}

fn number(key: &[u8]) -> Result<u64, String> {
    let bytes = key.try_into().map_err(|_| "a key that is no number")?;
    Ok(u64::from_be_bytes(bytes))
}

impl Meta {
    /// Everything `heal keep` takes from the rows of this store. It is meant
    /// for a copy: nothing here writes, and opening the store did.
    ///
    /// # Errors
    /// A table can't be read: then nobody knows what is missing.
    pub fn keep_read(&self) -> Result<KeepRead, MetaError> {
        let r = self.db.read_tx();
        let mut out = KeepRead::default();
        let names = self.db.inner().list_keyspace_names();
        for name in names {
            let known = Table::ALL.iter().any(|table| table.name() == &*name);
            if known {
                continue;
            }
            let keyspace = self.db.keyspace(&name, KeyspaceCreateOptions::default)?;
            let mut any = false;
            for guard in r.iter(&keyspace) {
                let (key, value) = guard.into_inner()?;
                any = true;
                out.unreadable.push(Unreadable {
                    table: name.to_string(),
                    key: key.to_vec(),
                    value: value.to_vec(),
                    why: "a table that is not known".into(),
                });
            }
            if !any {
                out.unreadable.push(Unreadable {
                    table: name.to_string(),
                    key: Vec::new(),
                    value: Vec::new(),
                    why: "a table that is not known, with no rows".into(),
                });
            }
        }
        for table in Table::ALL {
            let keyspace = match table {
                Table::Ns => &self.ns,
                Table::Atime => &self.atime,
                Table::Orphans => &self.orphans,
                Table::Journal => &self.journal_ks,
                Table::AtimeJournal => &self.atime_journal,
                Table::Local => &self.local,
                Table::PendingUpload => &self.pending_upload,
                Table::PendingUploadByIno => &self.pending_upload_by_ino,
                Table::ChunkRef => &self.chunk_ref,
                Table::ChunkRefByIno => &self.chunk_ref_by_ino,
                Table::XattrByName => &self.xattr_by_name,
                Table::Primaries => &self.primaries,
                Table::Scratch => &self.scratch,
                Table::Dirty => &self.dirty,
                Table::Pins => &self.pins,
                Table::Epochs => &self.epochs,
                Table::Reintegration => &self.reintegration,
                Table::Spec => &self.spec,
                Table::SpecLive => &self.spec_live,
                Table::PendingReplay => &self.pending_replay,
                Table::JournalTx => &self.journal_tx,
                Table::JournalOrigin => &self.journal_origin,
                Table::Blobs => &self.blobs,
                Table::InoAlloc => &self.ino_alloc,
                // (Its keyspace is behind a type of its own.)
                Table::Completed => &self
                    .db
                    .keyspace(table.name(), KeyspaceCreateOptions::default)?,
                Table::BackupTail => &self.backup_tail,
                Table::KeptAside => &self.kept_aside,
            };
            // (`ns` can be large, and only what can't be read of it is kept.)
            let count = match table {
                Table::Ns => self.keep_ns(&mut out)?,
                _ if table.class() != Class::Read => r.iter(keyspace).count() as u64,
                _ => {
                    let mut rows = Vec::new();
                    for guard in r.iter(keyspace) {
                        let (key, value) = guard.into_inner()?;
                        rows.push((key.to_vec(), value.to_vec()));
                    }
                    let count = rows.len() as u64;
                    self.keep_table(table, rows, &mut out)?;
                    count
                }
            };
            *out.counts.entry(table.name()).or_default() = count;
        }
        Ok(out)
    }

    fn keep_table(
        &self,
        table: Table,
        rows: Vec<(Vec<u8>, Vec<u8>)>,
        out: &mut KeepRead,
    ) -> Result<(), MetaError> {
        let at = &mut Rows {
            table: table.name(),
            out,
        };
        match table {
            Table::Orphans => {
                // (Longer keys are their xattrs.)
                for (key, value) in rows.iter().filter(|(k, _)| k.len() == 8) {
                    let ino = at.decoded(key, value, number(key));
                    let record = at.decoded(key, value, InodeRecord::decode(value));
                    if let Some((ino, record)) = ino.zip(record) {
                        at.out.orphans.push((ino, record));
                    }
                }
            }
            Table::Journal => self.keep_journal(rows, at)?,
            Table::JournalTx => {
                for (key, value) in rows {
                    let decoded = from_bytes_exact::<JournalTx>(&value);
                    at.decoded(&key, &value, decoded);
                }
            }
            Table::Spec => {
                // (A value that does not decode: then no stream is known as
                // acknowledged, and its rows are listed like the others.)
                let acked = match self.stream_acked() {
                    Ok(acked) => acked,
                    Err(e @ (MetaError::Fjall(_) | MetaError::Io(_))) => return Err(e),
                    Err(e) => {
                        at.out.unreadable.push(Unreadable {
                            table: "local".into(),
                            key: b"stream_acked".to_vec(),
                            value: Vec::new(),
                            why: e.to_string(),
                        });
                        BTreeSet::new()
                    }
                };
                for (key, value) in rows {
                    let decoded = from_bytes_exact::<SpecRow>(&value);
                    let Some(row) = at.decoded(&key, &value, decoded) else {
                        continue;
                    };
                    let (source, rid, records, op) = match &row.kind {
                        SpecKind::Shadow { rid, op, .. } => (
                            Source::Shadow,
                            Some(*rid),
                            records_or(&row, Some(op)),
                            row.records.is_empty().then(|| op.clone()),
                        ),
                        SpecKind::Streamed { epoch, own, .. } => {
                            let source = Source::Streamed {
                                acked: acked.contains(epoch),
                            };
                            let rid = own.as_ref().map(|(rid, ..)| *rid);
                            let op = own.as_ref().map(|(_, op, _)| op);
                            let records = records_or(&row, op);
                            let op = op.filter(|_| row.records.is_empty()).cloned();
                            (source, rid, records, op)
                        }
                        // Its records are its journal rows; a segment of the
                        // log; an early install, no change of its own.
                        SpecKind::Local { .. }
                        | SpecKind::Foreign { .. }
                        | SpecKind::Hint { .. } => continue,
                    };
                    at.refused(source, rid, records, None, op);
                }
            }
            Table::SpecLive => {
                for (key, value) in rows {
                    let decoded = from_bytes_exact::<LiveEntry>(&value);
                    at.decoded(&key, &value, decoded);
                }
            }
            Table::PendingReplay => {
                for (key, value) in rows {
                    let decoded = from_bytes_exact::<QueuedReplay>(&value);
                    if let Some(row) = at.decoded(&key, &value, decoded) {
                        queued(Source::ReplayQueue, row, at);
                    }
                }
            }
            Table::BackupTail => {
                for (key, value) in rows {
                    keep_tail(&key, &value, at);
                }
            }
            Table::KeptAside => {
                for (key, value) in rows {
                    let decoded = from_bytes_exact::<Entry>(&value);
                    if let Some(entry) = at.decoded(&key, &value, decoded) {
                        let row = entry.into_row();
                        if !changes_something(&row.tx.records) {
                            let requests = row.tx.records.iter().filter_map(|r| match r {
                                LogRecord::Completed { rid } => Some(*rid),
                                _ => None,
                            });
                            at.out.request_only.extend(requests);
                        }
                        at.row(Source::KeptAside, row.rid, row.tx.records);
                    }
                }
            }
            Table::Completed => {
                for (key, value) in rows {
                    // 16 or 24 bytes: executed; 19 or 27: refused.
                    let position = value.get(..8).and_then(|b| b.try_into().ok());
                    match (Rid::from_key(&key), position, value.len()) {
                        (Some(rid), Some(position), 16 | 24) => {
                            at.out.answered.push((rid, u64::from_be_bytes(position)));
                        }
                        (Some(_), Some(_), 19 | 27) => {}
                        _ => at.bad(&key, &value, "no answer's form".into()),
                    }
                }
            }
            Table::Scratch => {
                let spilled = keep_scratch(rows, at);
                let r = self.db.read_tx();
                for (ino, payload) in spilled {
                    match self.resolve_local_payload_at(&r, &payload) {
                        Ok(bytes) => {
                            let file = at.out.scratch.iter_mut().find(|f| f.ino == ino);
                            if let Some(file) = file {
                                file.manifest = Some(bytes);
                            }
                        }
                        // (The file is listed, without contents.)
                        Err(e) => at.bad(&ino.to_be_bytes(), &[], e.to_string()),
                    }
                }
            }
            Table::Pins => match self.pins() {
                Ok(pins) => at.out.pins = pins,
                Err(MetaError::Postcard(e)) => {
                    for (key, value) in rows {
                        at.bad(&key, &value, e.to_string());
                    }
                }
                Err(e) => return Err(e),
            },
            Table::Local => self.keep_local(rows, at),
            Table::PendingUpload => {
                for (key, value) in rows {
                    match key.get(..32).and_then(|hash| hash.try_into().ok()) {
                        Some(hash) => drop(at.out.pending.insert(hash)),
                        None => at.bad(&key, &value, "no chunk's name".into()),
                    }
                }
            }
            // Counted (above); `ns` is read by itself.
            Table::Ns | Table::AtimeJournal | Table::Reintegration | Table::Blobs => {}
            // Derived, or no change in it.
            Table::Atime
            | Table::PendingUploadByIno
            | Table::ChunkRef
            | Table::ChunkRefByIno
            | Table::XattrByName
            | Table::Primaries
            | Table::Dirty
            | Table::Epochs
            | Table::JournalOrigin
            | Table::InoAlloc => {}
        }
        Ok(())
    }

    /// Which rows of `ns` can't be read: they don't decode, or a value that
    /// is stored apart is gone. An inode of which one row is like that is left
    /// out as a whole. Returns the number of rows.
    fn keep_ns(&self, out: &mut KeepRead) -> Result<u64, MetaError> {
        let r = self.db.read_tx();
        let mut bad_inodes = BTreeSet::new();
        let mut count = 0;
        for guard in r.iter(&self.ns) {
            let (key, value) = guard.into_inner()?;
            count += 1;
            let mut payloads = Vec::new();
            let (ino, wrong) = match Key::parse(&key) {
                Err(e) => (None, Some(e.to_string())),
                Ok(Key::Inode { ino }) => match InodeRecord::decode(&value) {
                    Ok(record) => {
                        payloads.extend(record.manifest);
                        payloads.extend(record.symlink_target);
                        (Some(ino), None)
                    }
                    Err(e) => (Some(ino), Some(e.to_string())),
                },
                Ok(Key::Dentry { .. }) => (
                    None,
                    DentryRecord::decode(&value).err().map(|e| e.to_string()),
                ),
                Ok(Key::Xattr { ino, .. }) => match Payload::decode(&value) {
                    Ok(payload) => {
                        payloads.push(payload);
                        (Some(ino), None)
                    }
                    Err(e) => (Some(ino), Some(e.to_string())),
                },
                Ok(Key::RDentry { .. } | Key::Subsystem { .. }) => (None, None),
            };
            let mut wrong = wrong;
            for payload in &payloads {
                match self.resolve_local_payload_at(&r, payload) {
                    Ok(_) => {}
                    Err(e @ (MetaError::Fjall(_) | MetaError::Io(_))) => return Err(e),
                    Err(e) => wrong = Some(e.to_string()),
                }
            }
            if let Some(why) = wrong {
                let at = &mut Rows { table: "ns", out };
                at.bad(&key, &value, why);
                out.bad_ns.insert(key.to_vec());
                bad_inodes.extend(ino);
            }
        }
        for ino in bad_inodes {
            out.bad_ns.insert(constellation_mtree::keys::inode(ino));
            for guard in r.prefix(&self.ns, constellation_mtree::keys::xattrs_of(ino).prefix()) {
                out.bad_ns.insert(guard.key()?.to_vec());
            }
        }
        Ok(count)
    }

    /// The journal, one row a transaction.
    fn keep_journal(
        &self,
        rows: Vec<(Vec<u8>, Vec<u8>)>,
        at: &mut Rows<'_>,
    ) -> Result<(), MetaError> {
        let r = self.db.read_tx();
        let mut heads = BTreeMap::new();
        for guard in r.iter(&self.journal_tx) {
            let (key, value) = guard.into_inner()?;
            // (A row that does not decode is named under its own table.)
            if let (Ok(first), Ok(head)) = (number(&key), from_bytes_exact::<JournalTx>(&value)) {
                heads.insert(first, head);
            }
        }
        let mut tx: Option<(u64, u64, Option<Rid>, Vec<LogRecord>)> = None;
        for (key, value) in rows {
            let decoded = super::journal::decode_row(&key, &value);
            let Some((seq, record)) = at.decoded(&key, &value, decoded) else {
                continue;
            };
            if tx.as_ref().is_some_and(|(last, ..)| seq > *last) {
                if let Some((_, gen, rid, records)) = tx.take() {
                    at.row(Source::Unshipped { gen }, rid, records);
                }
            }
            let (_, _, _, records) = tx.get_or_insert_with(|| {
                let head = heads.get(&seq);
                let last = head.map_or(seq, |h| h.last);
                let gen = head.map_or(0, |h| h.gen);
                (last, gen, head.and_then(|h| h.rid), Vec::new())
            });
            records.push(record);
        }
        if let Some((_, gen, rid, records)) = tx {
            at.row(Source::Unshipped { gen }, rid, records);
        }
        Ok(())
    }

    fn keep_local(&self, rows: Vec<(Vec<u8>, Vec<u8>)>, at: &mut Rows<'_>) {
        for (key, value) in rows {
            let text = std::str::from_utf8(&key).ok();
            match local_class(&key) {
                None => at.bad(&key, &value, "a key of `local` that is not known".into()),
                Some(LocalClass::SetAside) => {
                    let decoded = from_bytes_exact::<QueuedReplay>(&value);
                    if let Some(row) = at.decoded(&key, &value, decoded) {
                        queued(Source::SetAside, row, at);
                    }
                }
                Some(LocalClass::Read | LocalClass::Derived | LocalClass::Nothing) => {
                    let noted = key.starts_with(b"dropped_along/");
                    if noted
                        || text.is_some_and(|t| {
                            [
                                "replay_dest/",
                                "replay_given_up/",
                                "replay_origin/",
                                "copy_zeros/",
                                "poisoned/",
                                "member_copy:",
                                "given_again_note",
                            ]
                            .iter()
                            .any(|p| t.starts_with(p))
                        })
                    {
                        at.out.notes.push((key.clone(), value.clone()));
                    }
                    // (The rest of the key is bytes.)
                    if let Some(request) = key.strip_prefix(b"dropped_along/") {
                        let copy = super::dropped::copy_along(&value);
                        match (at.decoded(&key, &value, copy), Rid::from_key(request)) {
                            (Some(_), None) => at.bad(&key, &value, "no request's key".into()),
                            (Some((Some(row), _)), rid) => {
                                at.row(Source::DroppedAlong, rid, row.tx.records);
                            }
                            // (Kept aside since: listed there, or settled.)
                            (Some((None, false)), Some(rid)) => at.out.request_only.push(rid),
                            (Some((None, true)), _) | (None, _) => {}
                        }
                    }
                    let ino = text.and_then(|t| t.strip_prefix("fwd_diverged/"));
                    match ino.map(|i| u64::from_str_radix(i, 16)) {
                        Some(Ok(ino)) => at.out.diverged.push(ino),
                        Some(Err(_)) => at.bad(&key, &value, "no inode's number".into()),
                        None => {}
                    }
                }
            }
        }
    }
}

/// What a spec row applied, or else what its operation does.
fn records_or(row: &SpecRow, op: Option<&MutateOp>) -> Vec<LogRecord> {
    match (row.records.is_empty(), op) {
        (true, Some(op)) => op.as_records(),
        _ => row.records.clone(),
    }
}

fn queued(source: Source, row: QueuedReplay, at: &mut Rows<'_>) {
    let refusal = row.refused.map(|refusal| refusal.reason);
    let records = row.op.as_records();
    at.refused(source, Some(row.rid), records, refusal, Some(row.op));
}

fn keep_tail(key: &[u8], value: &[u8], at: &mut Rows<'_>) {
    let Some((epoch, _)) = at.decoded(key, value, decode_tail_key(key)) else {
        return;
    };
    if epoch >= DELEG_BACKUP_BASE {
        let decoded = from_bytes_exact::<DelegateTx>(value);
        if let Some(tx) = at.decoded(key, value, decoded) {
            let gen = epoch - DELEG_BACKUP_BASE;
            at.row(Source::DelegateBackup { gen }, tx.rid, tx.records);
        }
    } else if epoch >= MEMBER_COPY_BASE {
        let decoded = from_bytes_exact::<MemberTx>(value);
        if let Some(row) = at.decoded(key, value, decoded) {
            let epoch = epoch - MEMBER_COPY_BASE;
            at.row(Source::MemberCopy { epoch }, row.rid, row.tx.records);
        }
    } else {
        let decoded = from_bytes_exact::<BackupTx>(value);
        if let Some(tx) = at.decoded(key, value, decoded) {
            at.row(Source::RootTail { epoch }, None, tx.records);
        }
    }
}

/// The private files of scratch folders. Returns the chunk lists that are
/// stored apart.
fn keep_scratch(rows: Vec<(Vec<u8>, Vec<u8>)>, at: &mut Rows<'_>) -> Vec<(Ino, Payload)> {
    let mut names = BTreeMap::new();
    let mut publishing = BTreeSet::new();
    let mut inodes = Vec::new();
    for (key, value) in rows {
        if let Some(ino) = super::scratch_publish::published_ino(&key) {
            publishing.insert(ino);
            continue;
        }
        match Key::parse(&key) {
            Ok(Key::Inode { ino }) => {
                let decoded = InodeRecord::decode(&value);
                if let Some(record) = at.decoded(&key, &value, decoded) {
                    inodes.push((ino, record));
                }
            }
            Ok(Key::Dentry { name, .. }) => {
                let decoded = DentryRecord::decode(&value);
                if let Some(record) = at.decoded(&key, &value, decoded) {
                    names.insert(record.ino, String::from_utf8_lossy(name).into_owned());
                }
            }
            Ok(Key::Xattr { .. } | Key::RDentry { .. } | Key::Subsystem { .. }) => {}
            Err(e) => at.bad(&key, &value, e.to_string()),
        }
    }
    let mut spilled = Vec::new();
    for (ino, record) in inodes {
        if record.attrs.kind == constellation_mtree::record::Kind::Dir {
            continue;
        }
        at.out.scratch.push(ScratchFile {
            ino,
            name: names.remove(&ino).unwrap_or_default(),
            size: record.attrs.size,
            manifest: match record.manifest {
                Some(Payload::Inline(bytes)) => Some(bytes),
                Some(payload @ Payload::Spilled(_)) => {
                    spilled.push((ino, payload));
                    None
                }
                None => None,
            },
            publishing: publishing.contains(&ino),
        });
    }
    spilled
}

#[cfg(test)]
mod tests;
