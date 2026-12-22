//! A read ownership is decided on, and what a failed one does (ADR-65,
//! "Ownership reads"): the delegation table, and the namespace rows that
//! place an op's keys under a subtree. No default is safe for them: "empty"
//! says the root owns what another node sequences.
//!
//! - A caller with a safe answer takes it: [`Meta::ownership_read`] returns
//!   the error, and the caller refuses (the fast paths, the cut fence).
//! - A caller without one (the core's step) uses [`Meta::must_read`]: a
//!   transient I/O error is read again for a bounded time; anything else, or
//!   the bound passed, is a **store fault**. The store is fenced (no
//!   admission, no journaled row, no sync succeeds), the fault is recorded
//!   beside the store ([`FAULT_FILE`]) and the process aborts, as it does
//!   for a panicked authority driver: nothing the step decided leaves it.
//! - [`Meta::open`] reads a recorded fault's row again and refuses the store
//!   while it cannot be read.
//!
//! Never wait (`must_read`) under `Meta::deleg_gate`, another lock, a
//! snapshot or a write transaction.

use super::Meta;
use crate::MetaError;
use constellation_fs_core::types::Ino;
use serde::{Deserialize, Serialize};
use std::cell::Cell;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock, PoisonError};
use std::time::{Duration, Instant};

/// The recorded fault, inside the store's own directory: it goes when the
/// store is removed.
pub const FAULT_FILE: &str = "store-fault.json";

/// The pause before the first re-read, doubled up to [`REREAD_PAUSE_MAX`].
const REREAD_PAUSE_FIRST: Duration = Duration::from_millis(1);
const REREAD_PAUSE_MAX: Duration = Duration::from_millis(50);
/// The bound of a wait outside a [`StepWaits`] scope: half the default
/// expiry margin, as the core gives its step.
const DEFAULT_WAIT: Duration = Duration::from_millis(500);
/// How long the abort waits for the fault's record: a disk that takes longer
/// may never answer, and the lanes beside the core (renewals, heartbeats)
/// stop only with the process.
const RECORD_WAIT: Duration = Duration::from_secs(1);
/// The failed reads are logged at most this often (each fault is logged).
const LOG_EVERY: Duration = Duration::from_secs(1);

/// What could not be read: enough to read it again at the next open.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "snake_case")]
pub enum FaultRow {
    /// The delegation table's row.
    DelegationTable,
    /// The dentry `name` of `parent`.
    Dentry { parent: Ino, name: String },
    /// The dentry `name` of `parent` and its inode's attributes.
    Entry { parent: Ino, name: String },
    /// The primary row of `ino` (its parent).
    Parent { ino: Ino },
    /// The names of `ino`.
    Names { ino: Ino },
    /// The manifest of `ino`.
    Manifest { ino: Ino },
    /// The value of `key` in the store's key-value rows (a promise, a mark).
    Value { key: String },
    /// How far the log is applied here.
    Applied,
    /// The epoch this node promised to.
    OpenEpoch,
    /// The outcome of an op, and its row in this node's journal.
    Outcome { rid: crate::Rid },
    /// This node's unshipped journal.
    Journal,
    /// The last index this node assigned in a delegated stream.
    StreamIndex { gen: u64 },
    /// The delegated generations the log ended or carries rows of.
    Generations,
    /// The member copies this node keeps.
    MemberCopies,
    /// The stranded ops queued for replay.
    ReplayQueue,
    /// The transactions held ahead of the log.
    Speculation,
    /// The drops decided and not applied yet.
    DropPlans,
    /// How far an inbox is drained.
    InboxAck { epoch: u64, node: u64 },
    /// The chunks not uploaded yet.
    PendingUploads,
    /// A read the open cannot repeat: its record stands until an operator
    /// removes it.
    Other { what: String },
}

impl std::fmt::Display for FaultRow {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::DelegationTable => write!(f, "the delegation table"),
            Self::Dentry { parent, name } => write!(f, "the dentry {name:?} of inode {parent}"),
            Self::Entry { parent, name } => write!(f, "the entry {name:?} of inode {parent}"),
            Self::Parent { ino } => write!(f, "the parent of inode {ino}"),
            Self::Names { ino } => write!(f, "the names of inode {ino}"),
            Self::Manifest { ino } => write!(f, "the manifest of inode {ino}"),
            Self::Value { key } => write!(f, "the value {key:?}"),
            Self::Applied => write!(f, "the applied log position"),
            Self::OpenEpoch => write!(f, "the open epoch"),
            Self::Outcome { rid } => write!(f, "the outcome of {rid:?}"),
            Self::Journal => write!(f, "the unshipped journal"),
            Self::StreamIndex { gen } => write!(f, "the last index of stream {gen}"),
            Self::Generations => write!(f, "the delegated generations"),
            Self::MemberCopies => write!(f, "the member copies"),
            Self::ReplayQueue => write!(f, "the replay queue"),
            Self::Speculation => write!(f, "the transactions ahead of the log"),
            Self::DropPlans => write!(f, "the decided drops"),
            Self::InboxAck { epoch, node } => {
                write!(f, "the inbox position of node {node} in epoch {epoch}")
            }
            Self::PendingUploads => write!(f, "the pending uploads"),
            Self::Other { what } => write!(f, "{what}"),
        }
    }
}

/// A failed read: which row, and why.
#[derive(Debug, thiserror::Error)]
#[error("reading {row}: {error}")]
pub struct ReadFault {
    pub row: FaultRow,
    #[source]
    pub error: MetaError,
}

/// [`FAULT_FILE`]'s content.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    row: FaultRow,
    error: String,
}

/// The failed ownership reads of a store, for `status`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReadFaultStats {
    /// Reads that failed since the open.
    pub errors: u64,
    /// How long the wait in progress has lasted (`None`: nobody waits).
    pub waiting: Option<Duration>,
    /// The last failure: what was read, and the error.
    pub last: Option<String>,
}

#[derive(Default)]
pub(crate) struct FaultState {
    fenced: AtomicBool,
    errors: AtomicU64,
    noted: Mutex<Noted>,
    #[cfg(any(test, feature = "test-util"))]
    inject: Mutex<(u32, u32)>,
}

#[derive(Default)]
struct Noted {
    last: Option<String>,
    logged: Option<Instant>,
    waiting: Option<Instant>,
}

impl MetaError {
    /// Whether the same read may succeed when it is only repeated: an I/O
    /// error of the device or of a resource limit. Everything else fails the
    /// same way in this process: a row or block that does not decode, a
    /// missing or truncated file, a store that only a reopen clears.
    pub fn is_transient_io(&self) -> bool {
        use std::io::ErrorKind as Kind;
        let io = match self {
            MetaError::Io(e)
            | MetaError::Fjall(fjall::Error::Io(e))
            | MetaError::Fjall(fjall::Error::Storage(fjall::LsmError::Io(e))) => e,
            _ => return false,
        };
        !matches!(
            io.kind(),
            Kind::NotFound
                | Kind::PermissionDenied
                | Kind::InvalidData
                | Kind::InvalidInput
                | Kind::UnexpectedEof
                | Kind::Unsupported
        )
    }
}

// ------------------------------------------------------ the step's bound

thread_local! {
    /// The step's bound and what its waits have used of it.
    static STEP: Cell<Option<(Duration, Duration)>> = const { Cell::new(None) };
}

/// While it lives, every [`Meta::must_read`] of this thread draws on one
/// bound. A step decides on the clock it read when it began, so all its
/// waits together must stay inside what its deadlines leave for a late step;
/// past it the process aborts and none of the step's actions is dispatched.
#[must_use = "the bound holds while the guard lives"]
pub struct StepWaits {
    outer: Option<(Duration, Duration)>,
    _not_send: std::marker::PhantomData<*const ()>,
}

impl StepWaits {
    pub fn bounded(limit: Duration) -> Self {
        Self {
            outer: STEP.replace(Some((limit, Duration::ZERO))),
            _not_send: std::marker::PhantomData,
        }
    }
}

impl Drop for StepWaits {
    fn drop(&mut self) {
        STEP.set(self.outer);
    }
}

pub(crate) fn wait_left() -> Duration {
    STEP.get()
        .map_or(DEFAULT_WAIT, |(limit, spent)| limit.saturating_sub(spent))
}

fn spend(waited: Duration) {
    if let Some((limit, spent)) = STEP.get() {
        STEP.set(Some((limit, spent.saturating_add(waited))));
    }
}

/// How long a row whose readers hold may stay unreadable.
pub(super) fn held_read_limit() -> Duration {
    DEFAULT_WAIT
}

// ------------------------------------------------------------- the abort

static BEFORE_ABORT: OnceLock<fn()> = OnceLock::new();

/// What the process does right before the abort of a store fault (the
/// daemon flushes its log). The first registration wins.
pub fn set_before_abort(hook: fn()) {
    let _ = BEFORE_ABORT.set(hook);
}

#[cfg(any(test, feature = "test-util"))]
static ABORT_IN_TESTS: AtomicBool = AtomicBool::new(false);

/// Tests only (`test-util`): a store fault aborts the process as in
/// production, instead of panicking on the thread that met it.
#[cfg(any(test, feature = "test-util"))]
pub fn abort_on_store_fault_for_tests() {
    ABORT_IN_TESTS.store(true, Ordering::SeqCst);
}

fn die(why: &str) -> ! {
    #[cfg(any(test, feature = "test-util"))]
    if !ABORT_IN_TESTS.load(Ordering::SeqCst) {
        panic!("store fault: {why}");
    }
    tracing::error!(why, "store fault: aborting");
    if let Some(hook) = BEFORE_ABORT.get() {
        hook();
    }
    std::process::abort();
}

// ------------------------------------------------------------- the reads

impl Meta {
    /// Whether a store fault fenced this store: nothing is admitted,
    /// journaled or synced any more, and the process is about to abort.
    pub fn store_fenced(&self) -> bool {
        self.fault.fenced.load(Ordering::Acquire)
    }

    /// Refuses once the store is fenced.
    pub(crate) fn check_fence(&self) -> Result<(), MetaError> {
        if self.store_fenced() {
            return Err(MetaError::StoreFault(
                "the store is fenced after an ownership read failed for good".into(),
            ));
        }
        Ok(())
    }

    pub fn read_fault_stats(&self) -> ReadFaultStats {
        let noted = self.fault.noted.lock();
        let noted = noted.unwrap_or_else(PoisonError::into_inner);
        ReadFaultStats {
            errors: self.fault.errors.load(Ordering::Relaxed),
            waiting: noted.waiting.map(|since| since.elapsed()),
            last: noted.last.clone(),
        }
    }

    /// Count, remember and (at most every [`LOG_EVERY`]) log a failed read.
    pub(crate) fn note_read_fault(&self, fault: &ReadFault) {
        let errors = self.fault.errors.fetch_add(1, Ordering::Relaxed) + 1;
        let mut noted = self
            .fault
            .noted
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        noted.last = Some(fault.to_string());
        if noted.logged.is_some_and(|at| at.elapsed() < LOG_EVERY) {
            return;
        }
        noted.logged = Some(Instant::now());
        drop(noted);
        tracing::error!(row = %fault.row, error = %fault.error, errors, "an ownership read failed");
    }

    /// `read` until it answers, for a caller with no safe answer to a
    /// failure (see the module doc). Returns only what was read; a failure
    /// that lasts is a store fault and does not return. `read` takes its own
    /// snapshot, and nothing may be held across this call.
    pub(crate) fn must_read<T>(&self, mut read: impl FnMut() -> Result<T, ReadFault>) -> T {
        match read() {
            Ok(v) => v,
            Err(fault) => self.read_again(fault, read),
        }
    }

    /// [`Self::must_read`] of `row`.
    pub fn must_read_as<T>(
        &self,
        row: &FaultRow,
        mut read: impl FnMut() -> Result<T, MetaError>,
    ) -> T {
        self.must_read(|| {
            read().map_err(|error| ReadFault {
                row: row.clone(),
                error,
            })
        })
    }

    /// The value of `key` as `decode` reads it, for a caller that cannot take
    /// it as unset. An empty value is an unset one. One that does not decode is
    /// a fault too, which stands until an operator clears it: the open reads
    /// rows, not what they mean.
    pub fn must_kv_decode<T>(
        &self,
        key: &'static str,
        decode: impl Fn(&str) -> Option<T>,
    ) -> Option<T> {
        let v = self.must_kv_get(key).filter(|v| !v.is_empty())?;
        let undecodable = FaultRow::Other {
            what: format!("the value {key:?}, which does not decode"),
        };
        Some(self.must_read_as(&undecodable, || {
            decode(&v).ok_or_else(|| MetaError::Invalid(format!("{v:?}")))
        }))
    }

    /// The value of `key`, for a caller that cannot take it as unset
    /// ([`Self::must_read`]).
    pub fn must_kv_get(&self, key: &str) -> Option<String> {
        self.must_read(|| {
            self.kv_get(key).map_err(|error| ReadFault {
                row: FaultRow::Value { key: key.into() },
                error,
            })
        })
    }

    /// The applied log sequence and position ([`Self::must_read`]): from "none"
    /// the log would be applied again over itself.
    pub fn must_applied(&self) -> (u64, Option<crate::session::JournalPos>) {
        self.must_read(|| {
            let applied = self
                .applied_seq()
                .and_then(|seq| Ok((seq, self.applied_pos()?)));
            applied.map_err(|error| ReadFault {
                row: FaultRow::Applied,
                error,
            })
        })
    }

    /// The applied log position alone ([`Self::must_applied`]).
    pub fn must_applied_pos(&self) -> Option<crate::session::JournalPos> {
        self.must_read_as(&FaultRow::Applied, || self.applied_pos())
    }

    /// The applied log sequence alone ([`Self::must_applied`]).
    pub fn must_applied_seq(&self) -> u64 {
        self.must_read_as(&FaultRow::Applied, || self.applied_seq())
    }

    /// The epoch this node promised to ([`Self::must_read`]).
    pub fn must_open_epoch(&self) -> Option<super::EpochRow> {
        self.must_read(|| {
            self.load_open_epoch().map_err(|error| ReadFault {
                row: FaultRow::OpenEpoch,
                error,
            })
        })
    }

    /// [`Self::must_read`] for a read the open cannot repeat: `what` names it
    /// in the log and in the recorded fault, which then stands until an
    /// operator removes it. A read that places keys or names an owner has a
    /// [`FaultRow`] of its own instead.
    pub fn must_read_row<T>(
        &self,
        what: &'static str,
        mut read: impl FnMut() -> Result<T, MetaError>,
    ) -> T {
        self.must_read(|| {
            read().map_err(|error| ReadFault {
                row: FaultRow::Other {
                    what: what.to_string(),
                },
                error,
            })
        })
    }

    #[cold]
    fn read_again<T>(
        &self,
        mut fault: ReadFault,
        mut read: impl FnMut() -> Result<T, ReadFault>,
    ) -> T {
        let limit = wait_left();
        let started = Instant::now();
        let clock = self.wait_clock_ms();
        // (The protocol's wait clock too: it counts a suspend of the host.)
        let waited = || {
            let on_clock = self.wait_clock_ms().saturating_sub(clock);
            started
                .elapsed()
                .max(Duration::from_millis(u64::try_from(on_clock).unwrap_or(0)))
        };
        self.set_waiting(Some(started));
        let mut pause = REREAD_PAUSE_FIRST;
        loop {
            self.note_read_fault(&fault);
            if self.store_fenced() || !fault.error.is_transient_io() {
                break;
            }
            let left = limit.saturating_sub(waited());
            if left.is_zero() {
                break;
            }
            std::thread::sleep(pause.min(left));
            pause = pause.saturating_mul(2).min(REREAD_PAUSE_MAX);
            match read() {
                // (An answer past the bound is no answer: the step's clock
                // is too old to decide on it.)
                Ok(v) if waited() <= limit => {
                    let waited = waited();
                    spend(waited);
                    self.set_waiting(None);
                    tracing::warn!(row = %fault.row, ?waited, "the ownership read succeeds again");
                    return v;
                }
                Ok(_) => break,
                Err(e) => fault = e,
            }
        }
        self.give_up(&fault, limit)
    }

    fn set_waiting(&self, since: Option<Instant>) {
        self.fault
            .noted
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .waiting = since;
    }

    /// Fence the store, record the fault, abort.
    pub(super) fn give_up(&self, fault: &ReadFault, limit: Duration) -> ! {
        if self.fault.fenced.swap(true, Ordering::SeqCst) {
            // Another thread is recording its fault, and aborts.
            #[cfg(any(test, feature = "test-util"))]
            if !ABORT_IN_TESTS.load(Ordering::SeqCst) {
                die(&fault.to_string());
            }
            std::thread::sleep(RECORD_WAIT.saturating_mul(2));
            die(&fault.to_string());
        }
        let path = self.dir.join(FAULT_FILE);
        let record = Record {
            row: fault.row.clone(),
            error: fault.error.to_string(),
        };
        // On a thread of its own: a disk that does not answer must not keep
        // the process.
        let (tx, rx) = std::sync::mpsc::channel();
        let to = path.clone();
        let spawned = std::thread::Builder::new()
            .name("cst-store-fault".into())
            .spawn(move || {
                let _ = tx.send(write_record(&to, &record));
            });
        let recorded = match spawned {
            Ok(_) => match rx.recv_timeout(RECORD_WAIT) {
                Ok(Ok(())) => true,
                Ok(Err(error)) => {
                    tracing::error!(%error, path = %path.display(), "the store fault could not be recorded");
                    false
                }
                Err(_) => {
                    tracing::error!(path = %path.display(), "recording the store fault takes too long");
                    false
                }
            },
            Err(error) => {
                tracing::error!(%error, "no thread to record the store fault");
                false
            }
        };
        die(&format!(
            "{fault} (a wait's bound here: {limit:?}); the store is fenced (recorded: {recorded}). {}",
            advice(&self.dir)
        ))
    }

    /// At open: the fault an earlier process recorded, or `None`.
    ///
    /// # Errors
    /// A record that cannot be read: it is no evidence that nothing stands.
    pub(crate) fn recorded_fault(dir: &Path) -> Result<Option<RecordedFault>, MetaError> {
        let path = dir.join(FAULT_FILE);
        let refuse = |error: String| {
            MetaError::StoreFault(format!(
                "the store fault recorded in {} cannot be read ({error}). {}",
                path.display(),
                advice(dir)
            ))
        };
        let bytes = match std::fs::read(&path) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(refuse(e.to_string())),
        };
        let record = serde_json::from_slice(&bytes).map_err(|e| refuse(e.to_string()))?;
        Ok(Some(RecordedFault { path, record }))
    }

    /// At open, once the store is: refuse it while the recorded fault's row
    /// cannot be read; a row that reads again (the disk was repaired, or
    /// only a reopen was missing) clears the record.
    pub(crate) fn settle_recorded_fault(&self, fault: RecordedFault) -> Result<(), MetaError> {
        let RecordedFault { path, record } = fault;
        if let Err(error) = self.probe(&record.row) {
            return Err(MetaError::StoreFault(format!(
                "an earlier run stopped on reading {} ({}), and it still fails: {error}. {}",
                record.row,
                record.error,
                advice(&self.dir)
            )));
        }
        std::fs::remove_file(&path)?;
        tracing::warn!(
            row = %record.row,
            error = %record.error,
            "the row an earlier run stopped on can be read again: its recorded fault is cleared"
        );
        Ok(())
    }

    /// Read `row` once, as the code that met the fault does.
    pub(super) fn probe(&self, row: &FaultRow) -> Result<(), MetaError> {
        match row {
            FaultRow::DelegationTable => {
                crate::delegation::read_table_tx(&self.db.read_tx(), self).map(drop)
            }
            FaultRow::Dentry { parent, name } => self.child_ino(*parent, name).map(drop),
            FaultRow::Entry { parent, name } => self.entry_or_absent(*parent, name).map(drop),
            FaultRow::Parent { ino } => {
                super::ns::parent_of(&self.db.read_tx(), &self.ns, Some(&self.primaries), *ino)
                    .map(drop)
            }
            FaultRow::Names { ino } => self
                .names_prefix_at(&self.db.read_tx(), *ino, usize::MAX)
                .map(drop),
            FaultRow::Manifest { ino } => crate::MetaStore::manifest(self, *ino).map(drop),
            FaultRow::Value { key } => self.kv_get(key).map(drop),
            FaultRow::Applied => self.applied_seq().and(self.applied_pos()).map(drop),
            FaultRow::OpenEpoch => self.load_open_epoch().map(drop),
            FaultRow::Outcome { rid } => self
                .completed_entry(*rid)
                .and(self.outcome_row(*rid))
                .map(drop),
            FaultRow::Journal => super::local::read_journal_txs(&self.db.read_tx(), self)
                .and(self.journal_txs_from(0, usize::MAX))
                .map(drop),
            FaultRow::StreamIndex { gen } => self.delegate_idx(*gen).map(drop),
            FaultRow::Generations => {
                for gen in self.persisted_generations()? {
                    self.log_stream_idx(gen).and(self.void_cut(gen))?;
                }
                self.speculatively_ended_generations().map(drop)
            }
            FaultRow::MemberCopies => self.member_copy_rows_total().map(drop),
            FaultRow::ReplayQueue => {
                self.pending_replays()?;
                super::counter_get(
                    &self.db.read_tx(),
                    &self.local,
                    super::KV_PENDING_REPLAY_COUNT,
                )
                .map(drop)
            }
            FaultRow::Speculation => super::spec::probe_live(&self.db.read_tx(), self),
            FaultRow::DropPlans => self.drop_plans().map(drop),
            FaultRow::InboxAck { epoch, node } => self.inbox_ack(*epoch, *node).map(drop),
            FaultRow::PendingUploads => self.pending_uploads().map(drop),
            FaultRow::Other { .. } => Err(MetaError::Invalid(
                "the open cannot repeat this read".into(),
            )),
        }
    }
}

/// A fault read from [`FAULT_FILE`] at open.
pub(crate) struct RecordedFault {
    path: PathBuf,
    record: Record,
}

/// What an operator can do. There is no repair command.
pub(crate) fn advice(dir: &Path) -> String {
    format!(
        "Repair the disk or restore its data and start again: the row is read again at every \
         start. If the store is lost, no command repairs it: removing {} rebuilds it from the \
         log at the next start, and loses the changes and file contents this node has not \
         shipped yet. (A fault the start cannot check again is cleared by removing {FAULT_FILE} \
         there once the disk is repaired.)",
        dir.display()
    )
}

/// The record, durable: a file of its own renamed into place, and the
/// directory synced.
fn write_record(path: &Path, record: &Record) -> std::io::Result<()> {
    use std::io::Write;
    let tmp = path.with_extension("json.tmp");
    let mut file = std::fs::File::create(&tmp)?;
    file.write_all(&serde_json::to_vec_pretty(record).map_err(std::io::Error::other)?)?;
    file.sync_all()?;
    std::fs::rename(&tmp, path)?;
    if let Some(dir) = path.parent() {
        std::fs::File::open(dir)?.sync_all()?;
    }
    Ok(())
}

#[cfg(any(test, feature = "test-util"))]
impl Meta {
    /// Tests only (`test-util`): after `skip` more ownership reads of this
    /// store, on any thread, the next `n` fail with a transient I/O error
    /// (`(0, 0)`: the disk is healed).
    pub fn fail_ownership_reads_for_tests(&self, skip: u32, n: u32) {
        *self
            .fault
            .inject
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = (skip, n);
    }

    pub(crate) fn injected_ownership_fault(&self) -> Result<(), MetaError> {
        let mut armed = self
            .fault
            .inject
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let (skip, n) = &mut *armed;
        if *skip > 0 {
            *skip -= 1;
            return Ok(());
        }
        if *n == 0 {
            return Ok(());
        }
        *n -= 1;
        Err(MetaError::Io(std::io::Error::other(
            "injected ownership read fault (testing only)",
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::LogRecord;
    use constellation_fs_core::types::ROOT_INO;

    const BAD: &[u8] = &[0xff; 3];

    /// `/d`, delegated to node 3 as generation 5.
    fn delegated(meta: &Meta) -> Ino {
        let d = meta.allocate_ino(ROOT_INO).unwrap();
        meta.apply_records(&[
            LogRecord::Mkdir {
                parent: ROOT_INO,
                name: "d".into(),
                ino: d,
                mode: 0o755,
                uid: 0,
                gid: 0,
                time_ns: 1,
            },
            LogRecord::delegate_one(3, 5, d, crate::SubtreeKind::Placed),
        ])
        .unwrap();
        d
    }

    fn refused(dir: &Path) -> String {
        match Meta::open(dir) {
            Err(MetaError::StoreFault(why)) => why,
            Err(e) => panic!("refused, but not for the fault: {e}"),
            Ok(_) => panic!("opened over a standing fault"),
        }
    }

    #[test]
    fn only_device_errors_are_read_again() {
        use std::io::{Error, ErrorKind};
        let io = |e: Error| MetaError::Io(e);
        // EIO, EAGAIN, ENOMEM, ENFILE, EMFILE, ETIMEDOUT.
        for errno in [5, 11, 12, 23, 24, 110] {
            let e = io(Error::from_raw_os_error(errno));
            assert!(e.is_transient_io(), "{e}");
        }
        assert!(MetaError::Fjall(fjall::Error::Io(Error::other("x"))).is_transient_io());
        let lsm = fjall::LsmError::Io(Error::other("x"));
        assert!(MetaError::Fjall(fjall::Error::Storage(lsm)).is_transient_io());
        for e in [
            MetaError::Fjall(fjall::Error::Poisoned),
            MetaError::Fjall(fjall::Error::Storage(fjall::LsmError::InvalidTrailer)),
            MetaError::Fjall(fjall::Error::Storage(fjall::LsmError::Unrecoverable)),
            io(ErrorKind::NotFound.into()),
            io(ErrorKind::UnexpectedEof.into()),
            io(ErrorKind::InvalidData.into()),
            MetaError::Invalid("a row".into()),
        ] {
            assert!(!e.is_transient_io(), "{e}");
        }
    }

    /// The daemon's end: the process aborts with the fault recorded, and
    /// every start refuses the store until the row reads again.
    #[test]
    fn a_store_fault_aborts_and_the_next_opens_refuse() {
        const CHILD: &str = "CONSTELLATION_STORE_FAULT_CHILD";
        const NAME: &str =
            "store::store_fault::tests::a_store_fault_aborts_and_the_next_opens_refuse";
        if let Some(dir) = std::env::var_os(CHILD) {
            abort_on_store_fault_for_tests();
            let meta = Meta::open(dir).unwrap();
            let _ = meta.owned_child_ino(ROOT_INO, "d");
            // Answered: the parent sees a clean exit and fails.
            std::process::exit(0);
        }
        let dir = tempfile::tempdir().unwrap();
        let (d, row) = {
            let meta = Meta::open(dir.path()).unwrap();
            let d = delegated(&meta);
            (d, meta.swap_dentry_row_for_tests(ROOT_INO, "d", BAD))
        };
        // Nothing is recorded yet, and the open reads no dentry.
        drop(Meta::open(dir.path()).expect("no fault recorded"));
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", NAME, "--nocapture"])
            .env(CHILD, dir.path())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap();
        let until = Instant::now() + Duration::from_secs(60);
        let status = loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }
            if Instant::now() > until {
                let _ = child.kill();
                panic!("the child neither answered nor aborted");
            }
            std::thread::sleep(Duration::from_millis(20));
        };
        {
            use std::os::unix::process::ExitStatusExt;
            assert_eq!(status.signal(), Some(6), "{status:?}");
        }
        assert!(dir.path().join(FAULT_FILE).exists());
        for _ in 0..2 {
            let why = refused(dir.path());
            assert!(
                why.contains("the dentry \"d\" of inode 1")
                    && why.contains("it still fails")
                    && why.contains("no command repairs it"),
                "{why}"
            );
        }
        // The disk is repaired: the row reads again, so the fault is over.
        let recorded = std::fs::read(dir.path().join(FAULT_FILE)).unwrap();
        std::fs::remove_file(dir.path().join(FAULT_FILE)).unwrap();
        Meta::open(dir.path())
            .unwrap()
            .swap_dentry_row_for_tests(ROOT_INO, "d", &row);
        std::fs::write(dir.path().join(FAULT_FILE), recorded).unwrap();
        let meta = Meta::open(dir.path()).expect("the row reads again");
        assert!(!dir.path().join(FAULT_FILE).exists());
        assert_eq!(meta.owned_child_ino(ROOT_INO, "d"), Some(d));
    }

    /// A record that cannot be read, or whose read the open cannot repeat,
    /// stands.
    #[test]
    fn a_record_the_open_cannot_check_stands() {
        let dir = tempfile::tempdir().unwrap();
        drop(Meta::open(dir.path()).unwrap());
        let file = dir.path().join(FAULT_FILE);
        std::fs::write(&file, b"{").unwrap();
        assert!(refused(dir.path()).contains("cannot be read"));
        let record = Record {
            row: FaultRow::Other {
                what: "the journal's position".into(),
            },
            error: "x".into(),
        };
        write_record(&file, &record).unwrap();
        assert!(refused(dir.path()).contains("the journal's position"));
        assert!(file.exists());
        std::fs::remove_file(&file).unwrap();
        drop(Meta::open(dir.path()).expect("cleared by the operator"));
    }

    /// An answer that comes after the bound is none: the step's clock is too
    /// old to decide on it.
    #[test]
    fn an_answer_past_the_bound_is_not_taken() {
        let meta = Meta::open_in_memory().unwrap();
        let _step = StepWaits::bounded(Duration::from_millis(5));
        let mut reads = 0;
        let end = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            meta.must_read_row("a slow row", || {
                reads += 1;
                if reads == 1 {
                    return Err(MetaError::Io(std::io::Error::other("x")));
                }
                std::thread::sleep(Duration::from_millis(20));
                Ok(())
            })
        }));
        assert!(end.is_err(), "decided on an old clock");
        assert_eq!(reads, 2);
    }

    /// A shutdown beside a wait is not held up by it, and the wait ends.
    #[test]
    fn a_shutdown_beside_a_wait_ends() {
        let meta = Meta::open_in_memory().unwrap();
        delegated(&meta);
        meta.fail_ownership_reads_for_tests(0, u32::MAX);
        std::thread::scope(|scope| {
            let (tx, rx) = std::sync::mpsc::channel();
            let store = &meta;
            scope.spawn(move || {
                let end = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    store.delegation_table()
                }));
                let _ = tx.send(end.is_err());
            });
            let until = Instant::now() + Duration::from_secs(60);
            while meta.read_fault_stats().waiting.is_none() {
                assert!(Instant::now() < until, "nobody waits");
                std::thread::yield_now();
            }
            meta.close().unwrap();
            let gave_up = rx.recv_timeout(Duration::from_secs(60));
            assert!(gave_up.expect("the wait outlives the shutdown"));
        });
        assert!(meta.store_fenced());
    }
}
