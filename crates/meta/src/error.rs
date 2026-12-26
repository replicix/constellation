use constellation_types::Code;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum MetaError {
    #[error("no such inode {0}")]
    NoEnt(u64),

    #[error("no such entry")]
    NoEntry,

    #[error("entry already exists")]
    Exists,

    #[error("not a directory")]
    NotDir,

    #[error("is a directory")]
    IsDir,

    #[error("directory not empty")]
    NotEmpty,

    #[error("attribute does not exist")]
    NoData,

    #[error("invalid argument: {0}")]
    Invalid(String),

    /// The ino range this mount reserved in the registry
    /// ([`crate::store::Meta::adopt_mount`]) has no room for another block.
    /// Never an allocation outside the range: the caller extends the
    /// reservation (`Meta::allocate_ino` does) or the create fails.
    #[error("the reserved ino range is used up (reserved up to {hi})")]
    InoReserveExhausted { hi: u64 },

    /// The registry refused, or could not be asked for, a larger ino range.
    /// Nothing was allocated; the create fails and may be retried.
    #[error("could not reserve more inos: {0}")]
    InoExtension(String),

    /// Optimistic concurrency failure: the caller composed its update on
    /// a base that is no longer current, so applying it would silently
    /// drop whatever landed in between. The caller must rebase and retry.
    #[error("stale base: concurrent update")]
    Conflict,

    /// Plan 30 §M14 phase 2 (the fencing token): the op was issued under
    /// a lock grant that is no longer live — its holder's window passed
    /// on this executor's clock, or the sequencer that minted it saw it
    /// released or outwaited. Nothing was journaled; the caller answers
    /// `EIO` and never replays the op.
    #[error("the lock grant the op was issued under is no longer live")]
    LockLapsed,

    /// F1: the fast path's admission of the op (its lease, or the
    /// delegation it executes under) ran out while the op waited for the
    /// store's writer lock (`mutate::execute_admitted`). Nothing was
    /// journaled; the caller sends the op through the authority core, as
    /// one refused at admission. Never an answer to an application.
    #[error("the lease or delegation ended before the write; nothing was written")]
    NotAdmitted,

    /// ADR-88: a replay whose rid may have run already: its requester's floor
    /// killed the rid and its outcome may have been trimmed
    /// (`Meta::outcome_trimmed`). Nothing ran and nothing was journaled; the
    /// requester keeps the op aside.
    #[error("the operation may have run before; its outcome is no longer kept")]
    OutcomeTrimmed,

    /// ADR-55: the core's own execution in a stream it holds, refused under
    /// the writer lock because what the op rests on is not in the log
    /// (`Meta::stream_premise`). Nothing was journaled; the core parks the
    /// op. Never an answer to an application.
    #[error("the op rests on a row that is not in the log ({0:?})")]
    PremiseNotMet(crate::StreamPremise),

    /// Plan 46 M1.2 step 5 (c3-spec D3): a record of the predecessor's
    /// sealed tail that does not apply to the state the tail was built on.
    /// The takeover's re-ship is one store transaction (`Meta::
    /// reship_at_takeover`), so nothing of it changed: not the strand, not
    /// the tail's earlier rows, not the fence. The caller keeps the gate
    /// closed; a retry fails the same way until the premise (the archive
    /// prefix the tail extends) is repaired, which is an operator's
    /// decision, never a silent skip.
    #[error(
        "the sealed tail of epoch {prev} (journal rows {first}..={last}) does not apply: {why}"
    )]
    TailDiverged {
        prev: u64,
        first: u64,
        last: u64,
        why: String,
    },

    /// The log has the name of the change at journal rows `first..=last` of epoch `prev` with
    /// other records: the number was given out twice. This one's outcome may have been here and
    /// been trimmed, or it may never have shipped: written again it could take effect twice,
    /// left out it could be lost. As with [`Self::TailDiverged`], nothing changed and the gate
    /// stays closed.
    #[error(
        "the log has another change under the number of the sealed tail's change of epoch {prev}, \
         journal rows {first}..={last}, and this node cannot tell any more whether the log had this \
         one too: keep the nodes' data folders"
    )]
    TailRowUnproven { prev: u64, first: u64, last: u64 },

    /// The store was left half-loaded: a bootstrap from a commit began
    /// (`Meta::ns_ingest_page`) and never finished
    /// (`Meta::finish_bootstrap`). It may hold names but not the rows
    /// derived from them, or the log tail on top of them. The only repair is to remove the store and
    /// bootstrap it again.
    #[error("the store's bootstrap from a commit never finished: remove it and bootstrap again")]
    BootstrapInterrupted,

    /// A row ownership is decided on cannot be read (`store::store_fault`):
    /// the store is fenced, or refused at open while the recorded fault
    /// stands. The text says what, and what an operator can do.
    #[error("store fault: {0}")]
    StoreFault(String),

    /// The store holds a record that this version cannot read, and it cannot
    /// serve without (`Meta::check_records`). The open changed nothing.
    #[error("{0}")]
    UnreadableRecord(String),

    /// The private file with this inode number is being published, or nobody
    /// could say whether it was (`store::scratch_publish`): nothing changes it
    /// until that is over.
    #[error("the scratch file {0} is being published")]
    ScratchPublishing(u64),

    /// The store has lost a file and was refused; nothing may be removed.
    #[error(
        "{0}. Change or delete nothing in this folder; put the file back from a backup if there \
         is one. Other nodes go on"
    )]
    Damaged(String),

    #[error("fjall: {0}")]
    Fjall(#[from] fjall::Error),

    #[error("io: {0}")]
    Io(#[from] std::io::Error),

    #[error("json: {0}")]
    Json(#[from] serde_json::Error),

    #[error("postcard: {0}")]
    Postcard(#[from] postcard::Error),

    #[error("record: {0}")]
    Record(#[from] constellation_mtree::record::RecordError),

    #[error("key: {0}")]
    Key(#[from] constellation_mtree::keys::KeyError),
}

/// What a replay is refused with when its outcome may have been trimmed
/// ([`MetaError::OutcomeTrimmed`]): `EALREADY`, which no mutation refuses with
/// otherwise. No application sees it.
pub const OUTCOME_TRIMMED_CODE: Code = Code::Already;

impl MetaError {
    /// The portable errno a caller answers this error with (plan 31 §7).
    /// The one mapping every refusal site shares: the authority core's
    /// holder/delegate/inbox refusals, the FUSE boundary, and recovery.
    /// Storage and codec failures (`Fjall`, `Io`, ...) are all `EIO`: the
    /// caller could not have avoided them, and they are not a property of
    /// the name it asked about.
    pub fn code(&self) -> Code {
        use MetaError::*;
        match self {
            NoEnt(_) | NoEntry => Code::NotFound,
            Exists => Code::Exists,
            NotDir => Code::NotDir,
            IsDir => Code::IsDir,
            NotEmpty => Code::NotEmpty,
            NoData => Code::NoData,
            Invalid(_) => Code::Invalid,
            Conflict => Code::Again,
            OutcomeTrimmed => OUTCOME_TRIMMED_CODE,
            LockLapsed
            | NotAdmitted
            | PremiseNotMet(_)
            | BootstrapInterrupted
            | StoreFault(_)
            | UnreadableRecord(_)
            | InoReserveExhausted { .. }
            | InoExtension(_)
            | ScratchPublishing(_)
            | Damaged(_)
            | TailDiverged { .. }
            | TailRowUnproven { .. } => Code::Io,
            Fjall(_) | Io(_) | Record(_) | Key(_) | Json(_) | Postcard(_) => Code::Io,
        }
    }
}
