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
//!   while it cannot be read, and for a while after faults that repeat. A
//!   cleared record stays as history.
//!
//! Never wait (`must_read`) under `Meta::deleg_gate`, another lock, a
//! snapshot or a write transaction ([`NoWait`]).

use super::Meta;
use crate::MetaError;
use constellation_fs_core::types::Ino;
use serde::{Deserialize, Serialize};
use std::cell::RefCell;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

/// The recorded fault, inside the store's own directory: it goes when the
/// store is removed.
pub const FAULT_FILE: &str = "store-fault.json";

/// The pause before the first re-read, doubled up to [`REREAD_PAUSE_MAX`].
const REREAD_PAUSE_FIRST: Duration = Duration::from_millis(1);
const REREAD_PAUSE_MAX: Duration = Duration::from_millis(50);
/// The bound of a wait outside a [`StepWaits`] scope until the core has set
/// the configured one ([`Meta::set_ownership_wait`]): half the default expiry
/// margin.
const DEFAULT_WAIT: Duration = Duration::from_millis(500);
/// How long the abort waits for the fault's record: a disk that takes longer
/// may never answer, and the lanes beside the core (renewals, heartbeats)
/// stop only with the process.
const RECORD_WAIT: Duration = Duration::from_secs(1);
/// A store fault counts as repeated while it is this young.
const REPEAT_WINDOW_MS: i64 = 3_600_000;
/// Faults of [`REPEAT_WINDOW_MS`] after which the next start is not delayed.
const FREE_RESTARTS: usize = 2;
/// The first delay of a start after that, doubled per fault up to the last.
const BACK_OFF_FIRST_MS: i64 = 30_000;
const BACK_OFF_MAX_MS: i64 = 600_000;
/// The times of faults the record keeps: enough to reach the longest delay.
const RECENT_KEPT: usize = 8;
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
    /// The subtrees this node's own streams cut.
    OwnCuts,
    /// Any row: a write or a sync of the store failed, and only a reopen
    /// clears that (a full disk, a broken one).
    Store {
        /// The disk or the quota was full.
        full: bool,
    },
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
            Self::OwnCuts => write!(f, "the own-cut keys"),
            Self::Store { .. } => write!(f, "the store"),
            Self::Other { what } => write!(f, "{what}"),
        }
    }
}

impl FaultRow {
    /// What an operator can do.
    fn advice(&self, dir: &Path) -> String {
        match self {
            Self::Store { full } => write_advice(*full),
            _ => advice(dir),
        }
    }

    /// What failed.
    fn doing(&self) -> String {
        match self {
            Self::Store { .. } => "writing the store".into(),
            row => format!("reading {row}"),
        }
    }
}

/// A failed read (or write, [`FaultRow::Store`]): which row, and why.
#[derive(Debug, thiserror::Error)]
#[error("{}: {error}", .row.doing())]
pub struct ReadFault {
    pub row: FaultRow,
    #[source]
    pub error: MetaError,
}

/// [`FAULT_FILE`]'s content: the last fault, and how often there was one.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    row: FaultRow,
    error: String,
    /// The row was not read again since: the store is refused until it is.
    standing: bool,
    /// The store faults of this store so far.
    count: u64,
    /// The wall clock at the latest of them (ms, the last one at the end).
    recent_ms: Vec<i64>,
    /// When a start read the row again.
    cleared_ms: Option<i64>,
}

impl Record {
    /// The record of `fault` at `now_ms`, after the ones in `earlier`.
    fn of(fault: &ReadFault, earlier: Option<&Self>, now_ms: i64) -> Self {
        let mut recent_ms = earlier.map(|r| r.recent_ms.clone()).unwrap_or_default();
        recent_ms.push(now_ms);
        let drop = recent_ms.len().saturating_sub(RECENT_KEPT);
        recent_ms.drain(..drop);
        Self {
            row: fault.row.clone(),
            error: fault.error.to_string(),
            standing: true,
            count: earlier.map_or(0, |r| r.count).saturating_add(1),
            recent_ms,
            cleared_ms: None,
        }
    }

    /// How long a start at `now_ms` is still refused for faults that repeat
    /// although the row reads again (a disk that fails now and then). A clock
    /// set back since the last fault delays nothing.
    fn back_off_ms(&self, now_ms: i64) -> Option<i64> {
        let last = *self.recent_ms.last()?;
        let young = |at: &&i64| last.saturating_sub(**at) < REPEAT_WINDOW_MS;
        let repeats = self.recent_ms.iter().filter(young).count();
        let over = repeats.checked_sub(FREE_RESTARTS + 1)?;
        let delay = (0..over).fold(BACK_OFF_FIRST_MS, |d, _| {
            d.saturating_mul(2).min(BACK_OFF_MAX_MS)
        });
        let since = now_ms.checked_sub(last).filter(|since| *since >= 0)?;
        (since < delay).then(|| delay - since)
    }
}

/// The last store fault of a store, for `status`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoreFaultStatus {
    /// The store faults so far; each stopped the daemon.
    pub count: u64,
    /// What could not be read, and the error.
    pub what: String,
    /// The wall clock then (ms).
    pub at_ms: i64,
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
    /// The last failure that stopped a daemon on this store.
    pub store_fault: Option<StoreFaultStatus>,
}

#[derive(Default)]
pub(crate) struct FaultState {
    /// The store's own directory.
    dir: PathBuf,
    fenced: AtomicBool,
    /// [`Meta::close`] has begun.
    pub(crate) closing: AtomicBool,
    errors: AtomicU64,
    noted: Mutex<Noted>,
    /// The record as the open found or left it.
    record: Mutex<Option<Record>>,
    /// The kept changes (`super::aside`): how many, and their bytes on
    /// disk. A full disk is told with them.
    pub(crate) aside: (AtomicU64, AtomicU64),
    /// The bytes of them past which a warning is due (0: the default).
    pub(crate) aside_warn_at: AtomicU64,
    /// The bound of a wait outside a step, ms plus one (0: not set).
    wait_ms: AtomicU64,
    #[cfg(any(test, feature = "test-util"))]
    inject: Mutex<Injected>,
    #[cfg(any(test, feature = "test-util"))]
    panics: AtomicBool,
}

/// Tests only: the ownership reads to let pass, then to fail, each failure
/// taking this long.
#[cfg(any(test, feature = "test-util"))]
#[derive(Default)]
struct Injected {
    skip: u32,
    fail: u32,
    slow: Duration,
}

#[derive(Default)]
struct Noted {
    last: Option<String>,
    logged: Option<Instant>,
    waiting: Option<Instant>,
}

impl FaultState {
    pub(crate) fn new(dir: PathBuf) -> Self {
        Self {
            dir,
            ..Self::default()
        }
    }

    fn record(&self) -> std::sync::MutexGuard<'_, Option<Record>> {
        self.record.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether a test asked for a panic on the thread that met a store fault
    /// ([`Meta::panic_on_store_fault_for_tests`]); every other build and test
    /// aborts.
    fn panics_in_tests(&self) -> bool {
        #[cfg(any(test, feature = "test-util"))]
        let panics = self.panics.load(Ordering::SeqCst);
        #[cfg(not(any(test, feature = "test-util")))]
        let panics = false;
        panics
    }

    /// Fence the store, record the fault, abort.
    fn stop(&self, fault: &ReadFault, more: &str) -> ! {
        if self.fenced.swap(true, Ordering::SeqCst) {
            // Another thread is recording its fault, and aborts.
            if !self.panics_in_tests() {
                std::thread::sleep(RECORD_WAIT.saturating_mul(2));
            }
            self.die(&fault.to_string());
        }
        let path = self.dir.join(FAULT_FILE);
        let record = Record::of(fault, self.record().as_ref(), wall_ms());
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
        let (kept, bytes) = (&self.aside.0, &self.aside.1);
        let (kept, bytes) = (kept.load(Ordering::Relaxed), bytes.load(Ordering::Relaxed));
        let aside = match kept {
            0 => String::new(),
            n => format!(
                " {n} kept changes take {bytes} bytes in {}; nothing deletes them to make \
                 room. Free space on that disk and change nothing inside that folder.",
                self.dir.display()
            ),
        };
        self.die(&format!(
            "{fault}{more}; the store is fenced (recorded: {recorded}).{aside} {}",
            fault.row.advice(&self.dir)
        ))
    }

    fn die(&self, why: &str) -> ! {
        assert!(!self.panics_in_tests(), "store fault: {why}");
        tracing::error!(why, "store fault: aborting");
        let hooks = BEFORE_ABORT.lock().unwrap_or_else(PoisonError::into_inner);
        for hook in hooks.iter().rev() {
            hook();
        }
        std::process::abort();
    }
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

/// The step this thread runs.
#[derive(Clone)]
struct Step {
    limit: Duration,
    /// The protocol's wait clock (ms) in the `now` the step decides on.
    read_at: i64,
    /// When the scope began: the age where the store has no protocol clock.
    started: Instant,
    /// The first ownership read of the step that failed.
    failed: Option<(FaultRow, String)>,
}

thread_local! {
    static STEP: RefCell<Option<Step>> = const { RefCell::new(None) };
}

/// While it lives, this thread runs a step that decides on one reading of the
/// clock. Once an ownership read of the step failed, the step may finish only
/// while that reading is younger than the bound: its deadlines leave no more
/// for a late step. The age counts from the reading, so a read that hung
/// before it failed counts too, and steps on one reading share the bound.
/// [`Meta::must_read`] checks it before it answers and [`Meta::end_step`]
/// before the step's actions leave; past it the process aborts.
#[must_use = "the bound holds while the guard lives"]
pub struct StepWaits {
    outer: Option<Step>,
    _not_send: std::marker::PhantomData<*const ()>,
}

impl StepWaits {
    /// A step that decides on a clock reading whose wait clock was `read_at`
    /// (ms, `Now::wait`).
    pub fn begin(limit: Duration, read_at: i64) -> Self {
        let step = Step {
            limit,
            read_at,
            started: Instant::now(),
            failed: None,
        };
        Self {
            outer: STEP.replace(Some(step)),
            _not_send: std::marker::PhantomData,
        }
    }
}

impl Drop for StepWaits {
    fn drop(&mut self) {
        STEP.replace(self.outer.take());
    }
}

#[cfg(debug_assertions)]
thread_local! {
    static NO_WAIT: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
}

/// Marks what a wait would hold up or make stale (the delegation gate, a
/// local write transaction, a snapshot being decided on, the open): in debug
/// builds [`Meta::must_read`] panics on this thread while one lives.
#[must_use = "the mark holds while the guard lives"]
pub struct NoWait(std::marker::PhantomData<*const ()>);

impl NoWait {
    pub fn enter() -> Self {
        #[cfg(debug_assertions)]
        NO_WAIT.set(NO_WAIT.get() + 1);
        Self(std::marker::PhantomData)
    }
}

impl Drop for NoWait {
    fn drop(&mut self) {
        #[cfg(debug_assertions)]
        NO_WAIT.set(NO_WAIT.get() - 1);
    }
}

fn assert_may_wait() {
    #[cfg(debug_assertions)]
    assert_eq!(
        NO_WAIT.get(),
        0,
        "an ownership read that may wait, under the delegation gate, a local write \
         transaction or a snapshot being decided on"
    );
}

// ------------------------------------------------------------- the abort

static BEFORE_ABORT: Mutex<Vec<fn()>> = Mutex::new(Vec::new());

/// What the process also does right before the abort of a store fault (the
/// daemon tells its reaper and flushes its log): the one added last comes first.
pub fn add_before_abort(hook: fn()) {
    let mut hooks = BEFORE_ABORT.lock().unwrap_or_else(PoisonError::into_inner);
    hooks.push(hook);
}

// ------------------------------------------------------------- the reads

impl Meta {
    /// Whether a store fault fenced this store: nothing is admitted,
    /// journaled or synced any more, and the process is about to abort.
    pub fn store_fenced(&self) -> bool {
        self.fault.fenced.load(Ordering::Acquire)
    }

    /// Once the store is fenced, waits for the abort, which comes within
    /// seconds: a caller that got an error could go on without the store. (An
    /// error only where a test has the fault panic instead.)
    pub(crate) fn check_fence(&self) -> Result<(), MetaError> {
        if self.store_fenced() {
            while !self.fault.panics_in_tests() {
                std::thread::sleep(RECORD_WAIT);
            }
            return Err(MetaError::StoreFault(
                "the store is fenced after a read or a write failed for good".into(),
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
            store_fault: self.fault_record().as_ref().and_then(|r| {
                Some(StoreFaultStatus {
                    count: r.count,
                    what: format!("{}: {}", r.row.doing(), r.error),
                    at_ms: *r.recent_ms.last()?,
                })
            }),
        }
    }

    fn fault_record(&self) -> std::sync::MutexGuard<'_, Option<Record>> {
        self.fault.record()
    }

    /// The bound of a wait outside a step: what the configured expiry margin
    /// leaves (the core sets it at its start).
    pub fn set_ownership_wait(&self, limit: Duration) {
        let ms = u64::try_from(limit.as_millis()).unwrap_or(u64::MAX);
        self.fault
            .wait_ms
            .store(ms.saturating_add(1), Ordering::Relaxed);
    }

    /// See [`Self::set_ownership_wait`].
    pub fn ownership_wait(&self) -> Duration {
        let set = self.fault.wait_ms.load(Ordering::Relaxed);
        set.checked_sub(1)
            .map_or(DEFAULT_WAIT, Duration::from_millis)
    }

    /// How old the reading of the clock is that this thread's step decides
    /// on, and its bound.
    fn step_age(&self) -> Option<(Duration, Duration)> {
        let (limit, read_at, started) =
            STEP.with_borrow(|s| s.as_ref().map(|s| (s.limit, s.read_at, s.started)))?;
        let on_clock = self
            .locks()
            .clock_now()
            .map_or(0, |now| now.wait.0.saturating_sub(read_at));
        let on_clock = Duration::from_millis(u64::try_from(on_clock).unwrap_or(0));
        Some((started.elapsed().max(on_clock), limit))
    }

    /// The end of a step, before its actions leave: a step one of whose
    /// ownership reads failed must not finish on a clock older than its bound
    /// ([`StepWaits`]).
    pub fn end_step(&self, step: StepWaits) {
        let failed = STEP.with_borrow_mut(|s| s.as_mut().and_then(|s| s.failed.take()));
        if let (Some((row, error)), Some((age, limit))) = (failed, self.step_age()) {
            if age > limit {
                let error = MetaError::Invalid(format!("{error}; the step took {age:?}"));
                self.give_up(&ReadFault { row, error }, limit);
            }
        }
        drop(step);
    }

    /// Count, remember and (at most every [`LOG_EVERY`]) log a failed read.
    pub(crate) fn note_read_fault(&self, fault: &ReadFault) {
        let errors = self.fault.errors.fetch_add(1, Ordering::Relaxed) + 1;
        STEP.with_borrow_mut(|s| {
            if let Some(step) = s {
                step.failed
                    .get_or_insert_with(|| (fault.row.clone(), fault.error.to_string()));
            }
        });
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
        assert_may_wait();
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
        let started = Instant::now();
        let clock = self.wait_clock_ms();
        // Outside a step, from the first failure. (The protocol's wait clock
        // too: it counts a suspend of the host.)
        let age_and_limit = || {
            self.step_age().unwrap_or_else(|| {
                let on_clock = self.wait_clock_ms().saturating_sub(clock);
                let on_clock = Duration::from_millis(u64::try_from(on_clock).unwrap_or(0));
                (started.elapsed().max(on_clock), self.ownership_wait())
            })
        };
        self.set_waiting(Some(started));
        let mut pause = REREAD_PAUSE_FIRST;
        loop {
            self.note_read_fault(&fault);
            if self.store_fenced() || !fault.error.is_transient_io() {
                break;
            }
            let (age, limit) = age_and_limit();
            let left = limit.saturating_sub(age);
            if left.is_zero() {
                break;
            }
            std::thread::sleep(pause.min(left));
            pause = pause.saturating_mul(2).min(REREAD_PAUSE_MAX);
            let again = read();
            let (age, limit) = age_and_limit();
            match again {
                // (An answer past the bound is no answer: the step's clock
                // is too old to decide on it.)
                Ok(v) if age <= limit => {
                    self.set_waiting(None);
                    let waited = started.elapsed();
                    tracing::warn!(row = %fault.row, ?waited, "the ownership read succeeds again");
                    return v;
                }
                Ok(_) => break,
                Err(e) => fault = e,
            }
        }
        self.give_up(&fault, age_and_limit().1)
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
        self.fault
            .stop(fault, &format!(" (a wait's bound here: {limit:?})"))
    }

    /// From now on a write of the store that fails for good is a store fault:
    /// without its writes a node keeps to what it had, and gives old contents,
    /// leases and locks for current ones. ([`Self::close`] ends this: the node
    /// serves nothing any more, and the next open replays what is left.)
    ///
    /// # Errors
    /// A write failed already, during the open.
    pub(crate) fn stop_when_unwritable(&self) -> Result<(), MetaError> {
        let fault = std::sync::Arc::clone(&self.fault);
        self.db.inner().on_poison(move |failed| {
            if !fault.closing.load(Ordering::Acquire) {
                let failed = ReadFault {
                    row: FaultRow::Store {
                        full: is_full(failed.kind),
                    },
                    error: MetaError::StoreFault(failed.text.clone()),
                };
                fault.stop(&failed, "");
            }
        });
        self.db.inner().poison_cause().map_or(Ok(()), |failed| {
            Err(unwritable(&failed.text, is_full(failed.kind)))
        })
    }

    /// At open: the record of the store faults of earlier runs, or `None`.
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

    /// At open, before anything else is read: refuse the store while the
    /// recorded fault's row cannot be read, and for a while when faults
    /// repeat although it can. A row that reads again (the disk was repaired,
    /// or only a reopen was missing) ends the fault; its record stays.
    pub(crate) fn settle_recorded_fault(&self, fault: RecordedFault) -> Result<(), MetaError> {
        let RecordedFault { path, mut record } = fault;
        if record.standing {
            if let Err(error) = self.probe(&record.row) {
                return Err(MetaError::StoreFault(format!(
                    "an earlier run stopped on {} ({}), and it still fails: {error}. {}",
                    record.row.doing(),
                    record.error,
                    record.row.advice(&self.dir)
                )));
            }
            let now_ms = wall_ms();
            if let Some(left) = record.back_off_ms(now_ms) {
                return Err(MetaError::StoreFault(format!(
                    "{} store faults on this store, the last on {} ({}). That works again, but \
                     the disk keeps failing: the store opens again in {} s. {}",
                    record.count,
                    record.row.doing(),
                    record.error,
                    left / 1_000 + 1,
                    record.row.advice(&self.dir)
                )));
            }
            record.standing = false;
            record.cleared_ms = Some(now_ms);
            write_record(&path, &record).map_err(|error| {
                MetaError::StoreFault(format!(
                    "the cleared store fault cannot be recorded in {}: {error}. {}",
                    path.display(),
                    advice(&self.dir)
                ))
            })?;
            tracing::warn!(
                row = %record.row,
                error = %record.error,
                faults = record.count,
                "what an earlier run stopped on works again: its recorded fault is cleared"
            );
        }
        *self.fault_record() = Some(record);
        Ok(())
    }

    /// Read `row` once, as the code that met the fault does.
    pub(super) fn probe(&self, row: &FaultRow) -> Result<(), MetaError> {
        match row {
            FaultRow::DelegationTable => {
                crate::delegation::read_table_tx(&self.db.read_tx(), self).map(drop)
            }
            FaultRow::Dentry { parent, name } => self.child_ino(*parent, name).map(drop),
            FaultRow::Entry { parent, name } => self.entry_or_none(*parent, name).map(drop),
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
            FaultRow::OwnCuts => self.own_cuts_tx(&self.db.read_tx()).map(drop),
            // (Settled after the open has begun a new journal, which proves it.)
            FaultRow::Store { .. } => Ok(()),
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

impl RecordedFault {
    /// Whether the store took no writes ([`FaultRow::Store`]).
    pub(crate) fn is_a_write(&self) -> bool {
        matches!(self.record.row, FaultRow::Store { .. })
    }
}

/// Whether a write failed because the disk or the quota was full.
pub(crate) fn is_full(kind: Option<std::io::ErrorKind>) -> bool {
    use std::io::ErrorKind::{QuotaExceeded, StorageFull};
    matches!(kind, Some(StorageFull | QuotaExceeded))
}

/// The open's error for a store that takes no writes.
pub(crate) fn unwritable(why: &str, full: bool) -> MetaError {
    MetaError::StoreFault(format!(
        "the store cannot be written: {why}. {}",
        write_advice(full)
    ))
}

/// What an operator can do about a store that takes no writes.
pub(crate) fn write_advice(full: bool) -> String {
    let first = if full {
        "Free space on the disk of the state directory"
    } else {
        "Check the disk of the state directory"
    };
    format!(
        "{first}, and start again with the same directory. Delete nothing in it: it holds the \
         changes and file contents this node has not shipped yet"
    )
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

fn wall_ms() -> i64 {
    constellation_fs_core::types::now_ns() / 1_000_000
}

/// The room a record is written into: made at the open, since the disk may be
/// full when it is needed. (A file system that copies on write needs new
/// blocks even so.)
fn spare_of(path: &Path) -> PathBuf {
    path.with_extension("json.spare")
}

const SPARE_BYTES: usize = 4_096;

/// Make the room for the next record.
pub(crate) fn reserve_record(dir: &Path) -> std::io::Result<()> {
    let spare = spare_of(&dir.join(FAULT_FILE));
    if std::fs::metadata(&spare).is_ok_and(|m| m.len() >= SPARE_BYTES as u64) {
        return Ok(());
    }
    std::fs::write(&spare, [b' '; SPARE_BYTES])?;
    std::fs::File::open(&spare)?.sync_all()
}

/// Why the last daemon of the store in `dir` stopped, and what to do, if that was
/// a store fault that no start has cleared since.
pub fn standing_fault(dir: &Path) -> Option<String> {
    let bytes = std::fs::read(dir.join(FAULT_FILE)).ok()?;
    let record: Record = serde_json::from_slice(&bytes).ok()?;
    record.standing.then(|| {
        let (doing, error) = (record.row.doing(), &record.error);
        format!(
            "the node stopped on {doing}: {error}. {}",
            record.row.advice(dir)
        )
    })
}

/// The record, durable: a file of its own renamed into place, and the
/// directory synced.
fn write_record(path: &Path, record: &Record) -> std::io::Result<()> {
    use std::io::Write;
    let mut text = serde_json::to_vec_pretty(record).map_err(std::io::Error::other)?;
    // (Blanks after the text do no harm.)
    text.resize(text.len().max(SPARE_BYTES), b' ');
    let spare = spare_of(path);
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .open(&spare)?;
    file.write_all(&text)?;
    file.set_len(text.len() as u64)?;
    file.sync_all()?;
    std::fs::rename(&spare, path)?;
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
        self.slow_ownership_faults_for_tests(skip, n, Duration::ZERO);
    }

    /// Tests only (`test-util`): [`Self::fail_ownership_reads_for_tests`],
    /// each failure after a hang of `slow`.
    pub fn slow_ownership_faults_for_tests(&self, skip: u32, n: u32, slow: Duration) {
        *self
            .fault
            .inject
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Injected {
            skip,
            fail: n,
            slow,
        };
    }

    /// Tests only (`test-util`): a store fault of this store panics on the
    /// thread that met it instead of aborting the process.
    pub fn panic_on_store_fault_for_tests(&self) {
        self.fault.panics.store(true, Ordering::SeqCst);
    }

    pub(crate) fn injected_ownership_fault(&self) -> Result<(), MetaError> {
        let slow = {
            let mut armed = self
                .fault
                .inject
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if armed.skip > 0 {
                armed.skip -= 1;
                return Ok(());
            }
            if armed.fail == 0 {
                return Ok(());
            }
            armed.fail -= 1;
            armed.slow
        };
        std::thread::sleep(slow);
        Err(MetaError::Io(std::io::Error::other(
            "injected ownership read fault (testing only)",
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{LogRecord, MetaStore};
    use constellation_fs_core::types::ROOT_INO;
    use std::io::ErrorKind;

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

    fn standing(row: FaultRow, recent_ms: Vec<i64>) -> Record {
        Record {
            row,
            error: "x".into(),
            standing: true,
            count: recent_ms.len() as u64,
            recent_ms,
            cleared_ms: None,
        }
    }

    fn record_in(dir: &Path) -> Record {
        serde_json::from_slice(&std::fs::read(dir.join(FAULT_FILE)).unwrap()).unwrap()
    }

    /// Whether `call` ended in a store fault of `meta`.
    fn faults<T>(meta: &Meta, call: impl FnOnce() -> T) -> bool {
        meta.panic_on_store_fault_for_tests();
        let end = std::panic::catch_unwind(std::panic::AssertUnwindSafe(call));
        assert_eq!(end.is_err(), meta.store_fenced());
        end.is_err()
    }

    const MS: fn(u64) -> Duration = Duration::from_millis;

    /// A read that hangs before it fails made the step's clock old, however
    /// fast the next one answers.
    #[test]
    fn the_first_failures_own_latency_counts() {
        let meta = Meta::open_in_memory().unwrap();
        let d = delegated(&meta);
        // Within the bound: waited out.
        let step = StepWaits::begin(MS(60_000), 0);
        meta.slow_ownership_faults_for_tests(0, 1, MS(2));
        assert_eq!(meta.owned_child_ino(ROOT_INO, "d"), Some(d));
        meta.end_step(step);
        let _step = StepWaits::begin(MS(20), 0);
        meta.slow_ownership_faults_for_tests(0, 1, MS(40));
        assert!(faults(&meta, || meta.owned_child_ino(ROOT_INO, "d")));
    }

    /// The bound is the age of the reading the step decides on: the steps on
    /// one reading share it.
    #[test]
    fn steps_on_one_reading_share_its_bound() {
        use constellation_types::clock::Now;
        let meta = Meta::open_in_memory().unwrap();
        let d = delegated(&meta);
        let clock = std::sync::Arc::new(std::sync::atomic::AtomicI64::new(1_000));
        let read = clock.clone();
        meta.locks().set_clock(std::sync::Arc::new(move || {
            Now::same(read.load(Ordering::SeqCst))
        }));
        let step = |at: i64| {
            clock.store(at, Ordering::SeqCst);
            let step = StepWaits::begin(MS(60_000), 1_000);
            meta.fail_ownership_reads_for_tests(0, 1);
            assert_eq!(meta.owned_child_ino(ROOT_INO, "d"), Some(d));
            meta.end_step(step);
        };
        step(40_000);
        step(60_900);
        assert!(faults(&meta, || step(61_001)));
    }

    /// A step one of whose reads failed does not finish past the bound, also
    /// when the failure was answered on the safe side; a slow step whose
    /// reads all succeeded does.
    #[test]
    fn a_step_with_a_failed_read_ends_within_its_bound() {
        for (fails, late) in [(true, true), (true, false), (false, true)] {
            let meta = Meta::open_in_memory().unwrap();
            delegated(&meta);
            let limit = if late { MS(5) } else { MS(60_000) };
            let step = StepWaits::begin(limit, 0);
            meta.fail_ownership_reads_for_tests(0, u32::from(fails));
            assert_eq!(meta.ownership_read(|v| v.table()).is_err(), fails);
            std::thread::sleep(MS(10));
            assert_eq!(
                faults(&meta, || meta.end_step(step)),
                fails && late,
                "fails {fails}, late {late}"
            );
        }
    }

    /// Outside a step the bound is the configured one, once the core set it.
    #[test]
    fn a_wait_outside_a_step_has_the_configured_bound() {
        let meta = Meta::open_in_memory().unwrap();
        delegated(&meta);
        assert_eq!(meta.ownership_wait(), DEFAULT_WAIT);
        meta.set_ownership_wait(Duration::ZERO);
        assert_eq!(meta.ownership_wait(), Duration::ZERO);
        meta.fail_ownership_reads_for_tests(0, 1);
        assert!(faults(&meta, || meta.owned_child_ino(ROOT_INO, "d")));
        assert_eq!(meta.read_fault_stats().errors, 1, "it read again");
    }

    #[cfg(debug_assertions)]
    #[test]
    fn a_read_that_may_wait_is_refused_where_nothing_may() {
        let meta = Meta::open_in_memory().unwrap();
        delegated(&meta);
        let trips = |call: &dyn Fn()| {
            let end = std::panic::catch_unwind(std::panic::AssertUnwindSafe(call));
            let panic = end.expect_err("not noticed");
            let why = panic.downcast_ref::<String>().expect("a message");
            assert!(why.contains("may wait, under"), "{why}");
        };
        let waits = || drop(meta.delegation_table());
        waits();
        trips(&|| {
            let _gate = meta.hold_deleg_gate();
            waits();
        });
        trips(&|| {
            let op = crate::mutate::MutateOp::Unlink {
                parent: ROOT_INO,
                name: "nothing".into(),
            };
            let _admitted = meta.root_fast_path(&op).expect("the root's own");
            waits();
        });
        trips(&|| drop(meta.ownership_read(|_| waits())));
        trips(&|| meta.must_own(|_| waits()));
        trips(&|| {
            let tx = meta.db.write_tx();
            let _local = meta.begin_local(&tx).unwrap();
            waits();
        });
        waits();
    }

    /// Faults that repeat although their row reads again (a disk that fails
    /// now and then) delay the next start, longer each time.
    #[test]
    fn repeated_faults_delay_the_start() {
        let dir = tempfile::tempdir().unwrap();
        drop(Meta::open(dir.path()).unwrap());
        let file = dir.path().join(FAULT_FILE);
        let now = wall_ms();
        let ago = |s: &[i64]| s.iter().map(|s| now - s * 1_000).collect::<Vec<_>>();
        let record = |s: &[i64]| standing(FaultRow::DelegationTable, ago(s));
        let delay = |s: &[i64]| record(s).back_off_ms(now);
        assert_eq!(delay(&[2, 1]), None);
        assert_eq!(delay(&[3, 2, 1]), Some(29_000));
        assert_eq!(delay(&[32, 31, 30]), None);
        assert_eq!(delay(&[4, 3, 2, 1]), Some(59_000));
        assert_eq!(delay(&[8, 7, 6, 5, 4, 3, 2, 1]), Some(599_000));
        assert_eq!(delay(&[9_000, 8_000, 1]), None, "long ago");
        assert_eq!(delay(&[3, 2, -5]), None, "a clock set back");
        write_record(&file, &record(&[3, 2, 1])).unwrap();
        let why = refused(dir.path());
        assert!(
            why.contains("3 store faults") && why.contains("opens again in"),
            "{why}"
        );
        assert!(record_in(dir.path()).standing);
        // Later it opens, and the next fault is counted on.
        write_record(&file, &record(&[62, 61, 60])).unwrap();
        let meta = Meta::open(dir.path()).unwrap();
        meta.fail_ownership_reads_for_tests(0, u32::MAX);
        meta.set_ownership_wait(Duration::ZERO);
        assert!(faults(&meta, || meta.delegation_table()));
        drop(meta);
        let kept = record_in(dir.path());
        assert_eq!((kept.standing, kept.count), (true, 4));
        assert_eq!(kept.recent_ms.len(), 4);
        assert!(refused(dir.path()).contains("4 store faults"));
    }

    /// The recorded row is read before anything else the open reads, so the
    /// refusal names the recorded fault.
    #[test]
    fn the_recorded_row_is_read_first() {
        let dir = tempfile::tempdir().unwrap();
        {
            let meta = Meta::open(dir.path()).unwrap();
            delegated(&meta);
            meta.swap_table_row_for_tests(BAD);
        }
        let record = standing(FaultRow::DelegationTable, vec![1]);
        write_record(&dir.path().join(FAULT_FILE), &record).unwrap();
        let why = refused(dir.path());
        assert!(why.contains("an earlier run stopped"), "{why}");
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

    /// Runs this very test again with `env` naming `dir`: that process must abort.
    fn aborted_child(test: &str, env: &str, dir: &Path) {
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", test, "--nocapture"])
            .env(env, dir)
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
        use std::os::unix::process::ExitStatusExt;
        assert_eq!(status.signal(), Some(6), "{status:?}");
    }

    /// The daemon's end: the process aborts with the fault recorded, and
    /// every start refuses the store until the row reads again.
    #[test]
    fn a_store_fault_aborts_and_the_next_opens_refuse() {
        const CHILD: &str = "CONSTELLATION_STORE_FAULT_CHILD";
        const NAME: &str =
            "store::store_fault::tests::a_store_fault_aborts_and_the_next_opens_refuse";
        if let Some(dir) = std::env::var_os(CHILD) {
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
        aborted_child(NAME, CHILD, dir.path());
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
        assert_eq!(meta.owned_child_ino(ROOT_INO, "d"), Some(d));
        // Its record stays as history, and `status` shows it.
        let kept = record_in(dir.path());
        assert_eq!((kept.standing, kept.count), (false, 1));
        assert!(kept.cleared_ms >= kept.recent_ms.last().copied());
        let shown = meta.read_fault_stats().store_fault.expect("shown");
        assert_eq!(shown.count, 1);
        assert!(shown.what.contains("the dentry \"d\""), "{shown:?}");
    }

    /// A store that takes no more writes: the process aborts, `status` says what to
    /// do, and the next start has every row that a sync had confirmed.
    #[test]
    fn a_failed_write_aborts_and_the_next_open_has_everything() {
        const CHILD: &str = "CONSTELLATION_FAILED_WRITE_CHILD";
        const NAME: &str =
            "store::store_fault::tests::a_failed_write_aborts_and_the_next_open_has_everything";
        if let Some(dir) = std::env::var_os(CHILD) {
            let meta = Meta::open(dir).unwrap();
            meta.serve_a_node().unwrap();
            meta.create(ROOT_INO, "confirmed", 0o644, 0, 0).unwrap();
            meta.sync().unwrap();
            meta.poison_for_tests();
            // Went on: the parent sees a clean exit and fails.
            std::process::exit(0);
        }
        let dir = tempfile::tempdir().unwrap();
        aborted_child(NAME, CHILD, dir.path());
        let why = standing_fault(dir.path()).expect("recorded");
        assert!(
            why.contains("writing the store: ")
                && why.contains("by a test")
                && why.contains("Delete nothing"),
            "{why}"
        );
        assert!(!why.contains("Free space"), "not a full disk: {why}");
        let meta = Meta::open(dir.path()).expect("it can be written again");
        assert!(meta.lookup(ROOT_INO, "confirmed").unwrap().is_some());
        assert_eq!(
            standing_fault(dir.path()),
            Some(why),
            "only a tool was there"
        );
        meta.serve_a_node().unwrap();
        assert_eq!(standing_fault(dir.path()), None);
        let kept = record_in(dir.path());
        assert_eq!((kept.standing, kept.count), (false, 1));
        assert!(write_advice(is_full(Some(ErrorKind::StorageFull))).contains("Free space"));
    }

    /// Until the process ends nobody gets an error it could go on with: neither a
    /// change, which asks the fence first, nor a sync, which asks the database.
    /// (Not a second change: it would wait for the first one's writer lock.)
    #[test]
    fn nobody_goes_on_between_a_failed_write_and_the_abort() {
        const CHILD: &str = "CONSTELLATION_WAIT_FOR_ABORT_CHILD";
        const NAME: &str =
            "store::store_fault::tests::nobody_goes_on_between_a_failed_write_and_the_abort";
        if let Some(dir) = std::env::var_os(CHILD) {
            let spare = spare_of(&Path::new(&dir).join(FAULT_FILE));
            let meta = std::sync::Arc::new(Meta::open(&dir).unwrap());
            meta.serve_a_node().unwrap();
            // Recording the fault hangs until its bound: nobody reads this pipe.
            std::fs::remove_file(&spare).unwrap();
            let made = std::process::Command::new("mkfifo").arg(&spare).status();
            assert!(made.unwrap().success());
            let failing = meta.clone();
            std::thread::spawn(move || failing.poison_for_tests());
            while !meta.store_fenced() {
                std::thread::yield_now();
            }
            let syncing = meta.clone();
            std::thread::spawn(move || {
                let _ = syncing.sync();
                std::process::exit(0);
            });
            let _ = meta.create(ROOT_INO, "f", 0o644, 0, 0);
            // Went on: the parent sees a clean exit and fails.
            std::process::exit(0);
        }
        aborted_child(NAME, CHILD, tempfile::tempdir().unwrap().path());
    }

    /// A start that still cannot write keeps the record, so `status` goes on saying
    /// why the node is down.
    #[test]
    fn a_failed_write_is_cleared_only_by_a_start_that_writes() {
        use crate::store::close_tests::{set_tree_read_only, writes_read_only_folders};
        let dir = tempfile::tempdir().unwrap();
        if writes_read_only_folders(dir.path()) {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let meta = Meta::open(dir.path()).unwrap();
        meta.create(ROOT_INO, "f", 0o644, 0, 0).unwrap();
        meta.drop_without_close_for_tests();
        let failed = ReadFault {
            row: FaultRow::Store { full: true },
            error: MetaError::StoreFault("no space".into()),
        };
        let record = Record::of(&failed, None, wall_ms());
        write_record(&dir.path().join(FAULT_FILE), &record).unwrap();
        // The folders of the tables: the open writes into the one above them first.
        let tables = |read_only| {
            for keyspace in std::fs::read_dir(dir.path().join("keyspaces")).unwrap() {
                set_tree_read_only(&keyspace.unwrap().path(), read_only);
            }
        };
        tables(true);
        let refused = Meta::open(dir.path()).err().map(|e| e.to_string());
        tables(false);
        let why = refused.expect("refused");
        assert!(why.contains("cannot be written"), "{why}");
        assert!(standing_fault(dir.path()).is_some_and(|w| w.contains("no space")));
        let meta = Meta::open(dir.path()).unwrap();
        meta.serve_a_node().unwrap();
        assert!(meta.lookup(ROOT_INO, "f").unwrap().is_some());
        assert_eq!(standing_fault(dir.path()), None);
    }

    /// The side store of a rebuild, or a tool's: its writes fail, and that is all.
    #[test]
    fn a_failed_write_of_another_store_only_fails() {
        let dir = tempfile::tempdir().unwrap();
        let own = Meta::open(dir.path().join("own")).unwrap();
        own.serve_a_node().unwrap();
        let side = Meta::open(dir.path().join("side")).unwrap();
        side.poison_for_tests();
        assert!(side.create(ROOT_INO, "f", 0o644, 0, 0).is_err());
        assert!(!side.store_fenced());
        drop(side);
        assert_eq!(standing_fault(&dir.path().join("side")), None);
        own.create(ROOT_INO, "f", 0o644, 0, 0).unwrap();
        own.sync().unwrap();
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
        let row = FaultRow::Other {
            what: "the journal's position".into(),
        };
        write_record(&file, &standing(row, vec![1])).unwrap();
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
        meta.panic_on_store_fault_for_tests();
        let _step = StepWaits::begin(Duration::from_millis(5), 0);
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
        meta.panic_on_store_fault_for_tests();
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
