//! Plan 46 stage 2: the lone mark, the forced abandon and the export.
//!
//! A node that is alone may answer its clients from its own disk before the
//! change is in the bucket. While it has such changes its holder lease
//! carries a mark (`lone`), and no other node takes the file system over:
//! it waits for the node, or an operator forces the takeover (an *abandon*).
//! A node that returns puts its rows back in the journal (nobody held the
//! lease in between), or saves them as conflict copies. This model decides
//! whether an acknowledged change can get lost on the way, take effect twice,
//! or land on top of a later tenure's change.
//!
//! The short labels in this file (A-1 to A-14, E-1, E-2, 3a, 3.1) name the
//! rules of this design of plan 46 stage 2; what a rule requires is said where
//! the model implements it. [`Rules::R2`] to [`Rules::R4`] are earlier forms of
//! the design, each with counterexamples; [`Rules::FIXED`] is the rule as it
//! stands. [`Knobs`] are planted bugs. The base keeps the mark until the clean
//! unmount; [`LoneModel::idle_clear`] adds the clear of an idle node, and
//! [`LoneModel::idle_clear_needs_peer`] limits it to a node that knows of
//! another registered node: the only registered one keeps its mark, so it goes
//! on answering alone while S3 is unreachable.
//!
//! # What is modelled
//!
//! - **The lease object**: one register with a version (`tag`), written by
//!   conditional PUTs only. Node 0's PUTs are in flight for any time, land
//!   after their process died, or land with the reply lost ([`Action::Land`]).
//!   Up to [`LoneModel::max_net`] are in flight at once, so a renewal races the
//!   mark or its clearing. The other node's CAS is one step: its decision
//!   (one TTL on one tag) cannot become wrong while the tag stands.
//! - **Node 0**, the lone node: journals a row, reads the flag
//!   (`durable_lone_ok`), answers (three steps, as the fast path does), or does
//!   all of it in one step of its core; syncs, ships one row at a time, sets
//!   and clears the mark, stops cleanly, crashes, loses power (unsynced rows
//!   go), and mounts again as a new process (which claims at the next epoch:
//!   the seal at claim of the node lease).
//! - **An S3 outage of node 0** ([`LoneModel::cuts`]), in which it may open a
//!   continuation epoch of one member and answer on, whatever its lease (A-10).
//! - **Its state directory, and one copy of it**, taken while no process runs
//!   or, with [`Knobs::hot_copy`], while one does. The mount record of ADR-93
//!   is the flag [`Dir::current`]: the last process that mounted the node id
//!   ran on this directory, or on one this is a copy of. A directory behind the
//!   record is refused (A-14); the PUTs of the record, nonces and the counter
//!   test are in [`crate::admit`]. Two processes of the node id may be mounting
//!   at a time, one runs.
//! - **Node 1**: watches the lease, claims, runs the operator's abandon, writes
//!   (answered from the log, so never lone), releases, collects garbage. What a
//!   node that is there must acknowledge is one correct step here; its steps are
//!   in [`crate::gc_round`].
//! - **Clocks**: [`crate::clk`]; the holder honours its lease on HONOUR, the
//!   other node waits it out on WAIT.
//!
//! Every row writes the one key there is, so any two rows conflict and "over a
//! later change" is: a row's base (the row it was executed on) is not the row
//! before it in the log.
//!
//! # What is left out
//!
//! The tail to a backup and the end of the lone configuration by a peer; a
//! restart inside an outage (no mount without S3, and none resumes a
//! continuation epoch); delegated generations (A-11); the latch and `fsync` of
//! the exporting node (E-8 to E-10); forwards (E-11), with them requester
//! floors, hold members (H7) and waiters keyed by position (E-2); the steps
//! inside one export (E-4, E-6: the copy is named by its content, so
//! [`LoneState::copies`] is a set and the copy is one step) and the chunk holds
//! of E-4, which only matter once garbage collection no longer waits for the
//! exports (A-13). The gate's transaction and the strand's count as synced:
//! losing one is the state before it. The quiet renewal interval an idle clear
//! waits for is not modelled: it saves PUTs, and the model clears more often
//! without it. A tenure of node 1 has no lone rows.

use crate::clk::{initial_clocks, initial_rates, Clk, ClockSpec};
use stateright::{Model, Property};

/// A set of rows, by index.
pub type Rows = u8;

fn has(set: Rows, r: u8) -> bool {
    set & (1 << r) != 0
}

/// The lease body.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Body {
    /// The object's version.
    pub tag: u8,
    pub epoch: u8,
    pub holder: u8,
    /// The holder's process (the code's `holder_clock`).
    pub inc: u8,
    pub lone: bool,
    /// The highest position known synced on the holder's disk (0 if unmarked).
    pub through: u8,
    pub released: bool,
    /// Written by a version that has no mark.
    pub legacy: bool,
    /// An operator ended this marked tenure.
    pub abandoned: bool,
    /// HONOUR reading of the holder when it sent this body.
    pub stamp: i16,
}

impl Body {
    /// 3a: nobody but the holder may take this lease.
    fn blocks_others(&self) -> bool {
        self.lone || (self.legacy && !self.released && !self.abandoned)
    }
}

/// A conditional PUT of node 0 in flight.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Put {
    pub expect: u8,
    pub body: Body,
    /// What the sender takes the mark to be once it is confirmed (differs from
    /// the body under [`Knobs::renewal_drops_mark`] only).
    pub believes: bool,
    /// It takes the mark off a node that goes on running
    /// ([`LoneModel::peer_joins`] only).
    pub idle_clear: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum LogEnt {
    Marker {
        epoch: u8,
        node: u8,
    },
    /// `pos` is the row's position in node 0's journal, 0 for node 1's rows.
    Row {
        r: u8,
        epoch: u8,
        pos: u8,
    },
}

/// A journal row not known to be in the log.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Ent {
    pub r: u8,
    pub epoch: u8,
    pub pos: u8,
}

/// A state directory of node 0.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Dir {
    /// The mount record's nonce is one of this directory's (ADR-93).
    pub current: bool,
    /// The processes that ran on it, or on what it was copied from.
    pub ran: u8,
    pub journal: Vec<Ent>,
    /// The highest journal position, shipped rows included.
    pub tip: u8,
    pub synced: u8,
    /// Log entries applied.
    pub applied: u8,
    /// Rows to export, not yet copied.
    pub outbox: Rows,
    /// `lone_confirmed { epoch }`: every body S3 may hold for this tenure is
    /// marked (3.1).
    pub confirmed: Option<u8>,
    /// `(first, last)`: this node's own tenures in a row, up to the claim it
    /// sent last (E-2's own chain).
    pub chain: Option<(u8, u8)>,
}

impl Dir {
    fn unshipped(&self) -> Rows {
        self.journal.iter().fold(0, |acc, e| acc | 1 << e.r)
    }

    fn rows(&self) -> Rows {
        self.unshipped() | self.outbox
    }

    /// Journal row `r`.
    fn append(&mut self, r: u8, epoch: u8) {
        self.tip += 1;
        self.journal.push(Ent {
            r,
            epoch,
            pos: self.tip,
        });
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Phase {
    /// No lease (not claimed yet, or deposed).
    Idle,
    /// The claim is confirmed, the takeover gate has not run.
    Gate,
    Open,
}

/// Where the procedure that clears the mark stands (3.1).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Clear {
    No,
    /// Steps 1 and 2: closed, with the journal's tip read then.
    Closed(u8),
    /// [`Knobs::tip_before_flag`]: the tip was judged with the flag still up.
    JudgedEarly,
    /// Step 4: `confirmed` is deleted; the PUT may go out.
    Judged,
    /// Step 5.
    Sent,
}

/// A process of node 0 that has not written the mount record yet, or waits for
/// the one before it to end.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Mounting {
    pub dir: u8,
    pub inc: u8,
    pub recorded: bool,
}

/// The running process of node 0.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Proc {
    /// Which directory it runs on: 0 the original, 1 the copy.
    pub dir: u8,
    pub inc: u8,
    pub phase: Phase,
    /// The body it holds as last confirmed or read.
    pub tag: u8,
    pub epoch: u8,
    pub stamp: i16,
    pub lone: bool,
    pub clear: Clear,
    /// Rows with a thread of this process waiting to answer, and those of them
    /// whose thread has read the flag up.
    pub waiting: Rows,
    pub permits: Rows,
    /// In a continuation epoch of one member.
    pub epoch_of_one: bool,
    pub stopping: bool,
    /// It has read node 1's registration. A new process has not, and until it
    /// has it takes itself to be alone.
    pub sees_peer: bool,
}

impl Proc {
    fn idle(dir: u8, inc: u8, stopping: bool) -> Self {
        Self {
            dir,
            inc,
            phase: Phase::Idle,
            tag: 0,
            epoch: 0,
            stamp: 0,
            lone: false,
            clear: Clear::No,
            waiting: 0,
            permits: 0,
            epoch_of_one: false,
            stopping,
            sees_peer: false,
        }
    }

    fn depose(&mut self) {
        *self = Self::idle(self.dir, self.inc, self.stopping);
    }

    /// Take a body of its own in.
    fn learn(&mut self, b: &Body, lone: bool) {
        if b.released {
            self.depose();
            return;
        }
        if b.epoch != self.epoch {
            self.phase = Phase::Gate;
        }
        self.epoch = b.epoch;
        self.tag = b.tag;
        self.stamp = b.stamp;
        self.lone = lone;
    }
}

/// Node 1's watch of the lease: the tag, its WAIT reading at the first read
/// that showed it, and whether that body kept others out.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Watch {
    pub tag: u8,
    pub since: i16,
    pub blocked: bool,
}

/// What went wrong in the last step. No step follows one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Violation {
    /// Node 0 answered, outside a continuation epoch, after its lease was
    /// abandoned or taken over.
    AnswerAfterTenure,
    /// Another node's CAS replaced a marked body without an abandon.
    MarkedLeaseClaimed,
    /// Another node's tenure opened without a row that was acknowledged.
    TakeoverMissesAcked,
    /// Node 0's own tenure opened without a row it had acknowledged.
    ReturnMissesAcked,
    /// A-7 refused the directory that wrote the lease.
    OriginalRefused,
    /// The mark went while rows waited in the outbox.
    ClearedWithExports,
    /// The only registered node lost its mark while it went on running.
    ClearedAlone,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct LoneState {
    pub t: u8,
    pub clks: Vec<Clk>,
    pub reg: Body,
    pub net: Vec<Put>,
    /// Node 0 does not reach S3; `cuts_left`: it may still happen.
    pub cut: bool,
    pub cuts_left: bool,
    pub log: Vec<LogEnt>,
    /// Rids with a logged refusal (an export settles before it copies).
    pub settled: Rows,
    /// Conflict copies in the log.
    pub copies: Rows,
    /// Rows whose chunk was uploaded, and whose chunk was collected since.
    pub uploaded: Rows,
    pub deleted: Rows,
    /// The original, then its copies.
    pub dirs: Vec<Dir>,
    pub proc: Option<Proc>,
    pub mounting: Option<Mounting>,
    /// Processes of node 0 so far.
    pub incs: u8,
    pub b_phase: Phase,
    pub b_epoch: u8,
    pub b_seen: Option<Watch>,
    /// Per row: the row it was executed on (`None`: the empty state).
    pub base: Vec<Option<u8>>,
    pub acked: Rows,
    /// Acknowledged, never synced, and lost with the power.
    pub power_lost: Rows,
    /// Missing from the log when an operator abandoned the tenure, or answered
    /// in a continuation epoch of a tenure that was abandoned.
    pub abandoned: Rows,
    /// The epoch an operator abandoned last (0: none), whether a later tenure
    /// has logged the loss, and whether the node has come back and exported
    /// what it had.
    pub forced: u8,
    pub loss_logged: bool,
    pub resolved: bool,
    /// Node 0's marker for garbage collection (A-13): the process that set it
    /// `active`, 0 for `clean`.
    pub marker: u8,
    /// Rows answered in a continuation epoch after the tenure was abandoned.
    pub exposed: Rows,
    /// A row above the lease's `lone_through` was among the abandoned ones.
    pub uncounted: bool,
    pub copy_mounted: bool,
    pub rejournaled: bool,
    pub violation: Option<Violation>,
    /// Node 1 is in the registry.
    pub registered: bool,
    /// An idle clear landed ([`LoneModel::peer_joins`] only).
    pub idle_cleared: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Action {
    Tick,
    // Node 0.
    /// A mount on this directory reads the mount record and the lease, and
    /// judges; what it refuses changes nothing.
    MountCheck(u8),
    /// It writes the mount record.
    MountRecord,
    /// It starts, once the process before it has ended.
    MountStart,
    MountCrash,
    /// Copy this directory.
    Copy(u8),
    Claim,
    Gate,
    /// Journal a row.
    Exec,
    /// Journal a row and answer it, in one step of the core.
    CoreAnswer,
    Sync,
    /// Set the mark, or renew with it.
    PutLone,
    /// Renew without the mark, which clears it if it was set.
    PutPlain,
    PutRelease,
    /// Read the lease object.
    Read,
    /// 3.1, steps 1 and 2.
    ClearBegin,
    /// 3.1, steps 3 and 4.
    ClearJudge,
    /// The thread of a journaled row reads the flag up.
    Permit(u8),
    Answer(u8),
    Upload(u8),
    Ship,
    Tail,
    Strand,
    /// Settle and copy one outbox entry.
    Export(u8),
    /// A clean unmount begins, and ends.
    Stop,
    Unmount,
    Crash,
    PowerLoss,
    Cut,
    Heal,
    EpochOfOne,
    /// The PUT lands, or is refused; `reply`: its sender hears of it now.
    Land {
        put: u8,
        reply: bool,
    },
    // Node 1.
    Watch,
    ClaimB,
    Abandon,
    GateB,
    WriteB,
    ReleaseB,
    Gc,
    /// Node 1 registers ([`LoneModel::peer_joins`]).
    Register,
    /// Node 0 reads the registry and finds node 1 in it.
    SeePeer,
}

/// Deviations from the rules: each is a planted bug, or (`hot_copy`) an event
/// the documentation forbids.
#[derive(Clone, Debug, Default)]
pub struct Knobs {
    /// A-1: answer before the mark is confirmed.
    pub answer_unconfirmed: bool,
    /// 3.1: the journal tip is judged before the flag is withdrawn.
    pub tip_before_flag: bool,
    /// 3.1: `confirmed` is deleted when the clear is confirmed, not before it
    /// is sent, and the epoch of one goes by it.
    pub confirmed_deleted_late: bool,
    /// 3.1: a read that shows the marked body confirms the mark, though a clear
    /// may land later, on that same tag.
    pub read_confirms: bool,
    /// 3.1: clear with a chunk not uploaded.
    pub clear_without_chunks: bool,
    /// A renewal writes a body without the mark.
    pub renewal_drops_mark: bool,
    /// The node's own claim writes a body without the mark.
    pub own_claim_drops_mark: bool,
    /// Release with rows unshipped.
    pub release_with_work: bool,
    /// A-6, A-9: another node claims a marked lease once its TTL is over.
    pub foreign_ignores_mark: bool,
    /// A-6: the claim is not conditioned on the tag that was watched.
    pub claim_any_tag: bool,
    /// 3a: an unreleased legacy body is claimed like an unmarked one.
    pub legacy_unmarked: bool,
    /// 3a: `lone_through` is the journal's tip, synced or not.
    pub through_unsynced: bool,
    /// A-8: abandon without the TTL wait.
    pub abandon_without_wait: bool,
    /// A-8: the wait goes on over a renewal.
    pub abandon_any_tag: bool,
    /// The holder and the waiter use one raw clock each, no rate budget.
    pub single_clock: bool,
    /// E-1: the strand drops acknowledged rows.
    pub export_skipped: bool,
    /// E-1: rows the log already has are put back in the journal.
    pub rejournal_ignores_log: bool,
    /// E-2: no comparison of the before-images.
    pub no_base_check: bool,
    /// E-2: no lease chain.
    pub no_chain: bool,
    /// A-13: a clean unmount removes the marker with work left.
    pub marker_dropped_with_work: bool,
    /// ADR-93: a directory behind the mount record mounts with its work.
    pub no_restore_check: bool,
    /// A copy of a running directory.
    pub hot_copy: bool,
}

/// Whom a garbage collection round waits for (A-13).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GcRule {
    /// Nobody who is away (r2).
    Never,
    /// A marked node, and an abandoned one whose loss is in the log (r3).
    LoggedLoss,
    /// Every node whose marker stands. The acknowledgement of a node that is
    /// there is one step here, and right.
    Marker,
}

/// Where and how A-7 judges a directory.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum A7 {
    /// At the claim: its counter or the log reaches `lone_through` (r2 to r4).
    AtClaim,
    /// At the mount too, before anything is written, by its counter only, and
    /// whatever the lease says no directory behind the mount record is let in
    /// (A-14, see [`crate::admit`]).
    LastMounted,
}

/// The rules in which the revisions differ; `true` is the later one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Rules {
    /// 3.1: withdraw the flag, then judge the journal's tip, then clear. In r2
    /// the core judges the answered rows in one step, blind to threads that
    /// have read the flag.
    pub clear_procedure: bool,
    /// A-10: the epoch of one answers only while `confirmed` stands. In r2 it
    /// trusts the body it carries.
    pub epoch_needs_confirmed: bool,
    /// A-12: a lone answer checks the lease's end where it leaves.
    pub answers_check_expiry: bool,
    /// E-2: the chain spans the node's own tenures in a row. In r2 it is the
    /// last one only, so a crash in the gate breaks it.
    pub long_chain: bool,
    /// E-2: rows of an abandoned epoch are exported, also by a node that claims
    /// before anybody else did.
    /// (No run needs this one: a tenure in between ends the chain anyway.)
    pub abandoned_is_exported: bool,
    /// A-13: whom garbage collection waits for.
    pub gc: GcRule,
    /// r4: the clear closes, reads the tip and waits for the rows up to it. In
    /// r3 it begins with everything shipped and gives up over a later row.
    pub clear_waits: bool,
    /// r4: the core's answers go by the flag too. In r3 they go by the
    /// held body until the clear is sent.
    pub core_uses_flag: bool,
    /// r4: the clear waits for the outbox.
    pub clear_waits_for_exports: bool,
    /// r4: a claim of node 0 sets the mark, whatever it replaces, and never
    /// lowers `lone_through`. Before, it keeps the mark it finds.
    pub claim_marks: bool,
    pub a7: A7,
}

impl Rules {
    pub const R2: Self = Self {
        clear_procedure: false,
        epoch_needs_confirmed: false,
        answers_check_expiry: false,
        long_chain: false,
        abandoned_is_exported: false,
        gc: GcRule::Never,
        clear_waits: false,
        core_uses_flag: false,
        clear_waits_for_exports: false,
        claim_marks: false,
        a7: A7::AtClaim,
    };
    pub const R3: Self = Self {
        clear_procedure: true,
        epoch_needs_confirmed: true,
        answers_check_expiry: true,
        long_chain: true,
        abandoned_is_exported: true,
        gc: GcRule::LoggedLoss,
        ..Self::R2
    };
    pub const R4: Self = Self {
        clear_waits: true,
        core_uses_flag: true,
        clear_waits_for_exports: true,
        claim_marks: true,
        ..Self::R3
    };
    /// r4 after the first runs of this model: A-14 and A-13's marker.
    pub const FIXED: Self = Self {
        gc: GcRule::Marker,
        a7: A7::LastMounted,
        ..Self::R4
    };
}

/// How the clocks of the two nodes run, each within the rate budget.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Rates {
    Equal,
    /// Node 0's as slow and node 1's as fast as allowed: the worst case.
    SlowHolder,
    Every,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Start {
    /// Node 0 holds epoch 1, unmarked, its gate done, nothing written.
    Holding,
    /// Node 0 is down; the lease is a legacy body of its epoch 1, unreleased,
    /// and row 0 is acknowledged on its disk only.
    LegacyWork,
}

#[derive(Clone, Debug)]
pub struct LoneModel {
    pub start: Start,
    pub rules: Rules,
    /// The mark also goes when the node is idle and everything is in S3. Off
    /// (the base), it goes with the clean unmount only.
    pub idle_clear: bool,
    /// An idle clear also needs [`Proc::sees_peer`].
    pub idle_clear_needs_peer: bool,
    /// Node 1 is not registered at the start: it registers at any time, and
    /// only then watches, claims or abandons. Off, it is registered throughout.
    pub peer_joins: bool,
    pub knobs: Knobs,
    /// Rows node 0 may execute.
    pub max_rows: u8,
    /// Rows node 1 may write.
    pub max_b_rows: u8,
    pub max_t: u8,
    /// Lease versions in a run.
    pub max_tag: u8,
    pub max_net: usize,
    pub max_incs: u8,
    pub ttl: i16,
    pub margin: i16,
    pub rates: Rates,
    /// Copies of a directory that may be taken.
    pub max_copies: usize,
    /// A copy may mount while the original runs.
    pub live_mounts: bool,
    /// Rows name chunks that are uploaded apart, and may be collected.
    pub chunks: bool,
    /// Node 0 may lose S3, once.
    pub cuts: bool,
}

impl LoneModel {
    pub fn new(rules: Rules) -> Self {
        Self {
            start: Start::Holding,
            rules,
            idle_clear: false,
            idle_clear_needs_peer: false,
            peer_joins: false,
            knobs: Knobs::default(),
            max_rows: 2,
            max_b_rows: 0,
            max_t: 0,
            max_tag: 5,
            max_net: 2,
            max_incs: 2,
            ttl: 4,
            margin: 1,
            rates: Rates::Equal,
            max_copies: 0,
            live_mounts: false,
            chunks: false,
            cuts: false,
        }
    }

    fn clock(&self) -> ClockSpec {
        ClockSpec {
            rate_period: 4,
            rate_budget: 1,
            clock_split: !self.knobs.single_clock,
            wall_follows_rate: true,
        }
    }

    fn honour(&self, s: &LoneState) -> i16 {
        self.clock().honour(s.t, &s.clks[0])
    }

    fn wait_b(&self, s: &LoneState) -> i16 {
        self.clock().wait(s.t, &s.clks[1])
    }

    fn idle_clear_due(&self, p: &Proc) -> bool {
        self.idle_clear && (!self.idle_clear_needs_peer || p.sees_peer)
    }

    /// Node 0 may execute under its lease, or its continuation epoch, now.
    fn usable(&self, s: &LoneState, p: &Proc) -> bool {
        p.phase == Phase::Open
            && (p.epoch_of_one || self.honour(s) < p.stamp + self.ttl - self.margin)
    }

    /// Node 0 may let an answer out now, as far as time goes (A-12).
    fn in_time(&self, s: &LoneState, p: &Proc) -> bool {
        self.usable(s, p) || (!self.rules.answers_check_expiry && p.phase == Phase::Open)
    }

    /// `durable_lone_ok` (A-1, A-10, 3.1).
    fn flag(&self, p: &Proc, d: &Dir) -> bool {
        let confirmed = d.confirmed == Some(p.epoch);
        let up = matches!(p.clear, Clear::No | Clear::JudgedEarly);
        if self.knobs.answer_unconfirmed {
            return up;
        }
        if p.epoch_of_one {
            if !self.rules.epoch_needs_confirmed {
                return p.lone;
            }
            if self.knobs.confirmed_deleted_late {
                return confirmed;
            }
        }
        confirmed && up
    }

    /// What the core goes by for an answer of its own.
    fn core_flag(&self, p: &Proc, d: &Dir) -> bool {
        self.flag(p, d) || (!self.rules.core_uses_flag && p.lone && p.clear != Clear::Sent)
    }

    /// A-7: the directory's counter reaches what the lease says was on it.
    fn counter_reaches(&self, s: &LoneState, d: &Dir) -> bool {
        let log = match self.rules.a7 {
            A7::AtClaim => log_pos(&s.log, s.reg.epoch),
            A7::LastMounted => 0,
        };
        !s.reg.lone || d.tip.max(log) >= s.reg.through
    }

    /// What a mount judges before it writes anything.
    fn may_mount(&self, s: &LoneState, d: &Dir) -> bool {
        let counted = self.counter_reaches(s, d);
        match self.rules.a7 {
            // ADR-93: `RestoredWithWork`.
            A7::AtClaim => d.current || d.rows() == 0 || self.knobs.no_restore_check,
            A7::LastMounted => {
                let own = s.reg.holder == 0 && s.reg.lone;
                (d.current || self.knobs.no_restore_check) && (!own || counted)
            }
        }
    }

    /// 3.1, step 3: every row up to `tip` is shipped, its chunks too, and
    /// nothing waits to be exported.
    fn all_shipped(&self, s: &LoneState, d: &Dir, tip: u8) -> bool {
        let tip = if self.rules.clear_waits { tip } else { d.tip };
        let chunks = in_log(&s.log) & !s.uploaded == 0 || self.knobs.clear_without_chunks;
        let exports = d.outbox == 0 || !self.rules.clear_waits_for_exports;
        d.journal.iter().all(|e| e.pos > tip) && chunks && exports
    }

    /// Execute node 0's next row.
    fn exec(&self, s: &mut LoneState) -> Option<u8> {
        let p = s.proc.as_ref()?;
        (self.usable(s, p) && !p.stopping).then_some(())?;
        let ours = s.base.len() - rows_of_b(&s.log);
        (ours < self.max_rows as usize).then_some(())?;
        let r = s.base.len() as u8;
        let epoch = p.epoch;
        let d = s.dirs.get_mut(p.dir as usize)?;
        s.base
            .push(d.journal.last().map(|e| e.r).or(last_row(&s.log)));
        d.append(r, epoch);
        s.proc.as_mut()?.waiting |= 1 << r;
        Some(r)
    }

    /// Node 0's own claim, or its claim of a released lease.
    fn claim(&self, s: &mut LoneState) -> Option<()> {
        let honour = self.honour(s);
        let reg = s.reg;
        let p = s.proc.as_ref()?;
        (p.phase == Phase::Idle && !p.stopping).then_some(())?;
        (s.net.len() < self.max_net && reg.tag < self.max_tag).then_some(())?;
        let own = reg.holder == 0;
        (own || reg.released).then_some(())?;
        // Its own claim whose reply was lost is read, not claimed again.
        let inc = p.inc;
        let mine = own && reg.inc == inc && !reg.abandoned && !reg.released;
        let sent = |n: &Put| n.expect == reg.tag && n.body.inc == inc;
        (!mine && !s.net.iter().any(sent)).then_some(())?;
        let d = s.dirs.get(p.dir as usize)?;
        if own && !self.counter_reaches(s, d) {
            // Refused; right for a copy, or after one has run.
            (p.dir == 0 && !s.copy_mounted).then_some(())?;
            s.violation = Some(Violation::OriginalRefused);
            return Some(());
        }
        let d = s.dirs.get_mut(p.dir as usize)?;
        let ended = reg.abandoned && self.rules.abandoned_is_exported;
        let chained = own && !reg.released && !ended;
        d.chain = chained.then_some(match d.chain {
            Some((first, last)) if self.rules.long_chain && last == reg.epoch => {
                (first, reg.epoch + 1)
            }
            _ => (reg.epoch, reg.epoch + 1),
        });
        let marks = self.rules.claim_marks || (chained && reg.lone);
        let lone = marks && !self.knobs.own_claim_drops_mark;
        let floor = if self.rules.claim_marks {
            reg.through
        } else {
            0
        };
        let body = Body {
            tag: 0,
            epoch: reg.epoch + 1,
            holder: 0,
            inc,
            lone,
            through: if lone { d.synced.max(floor) } else { 0 },
            released: false,
            legacy: false,
            abandoned: false,
            stamp: honour,
        };
        s.net.push(Put {
            expect: reg.tag,
            body,
            believes: lone,
            idle_clear: false,
        });
        Some(())
    }

    /// A renewal, with or without the mark, or the release.
    fn put(&self, s: &mut LoneState, lone: bool, release: bool) -> Option<()> {
        let k = &self.knobs;
        let honour = self.honour(s);
        let p = s.proc.as_ref()?;
        (p.phase == Phase::Open && s.net.len() < self.max_net).then_some(())?;
        (p.tag < self.max_tag && (!release || p.stopping)).then_some(())?;
        let d = s.dirs.get(p.dir as usize)?;
        if !lone && !(release && k.release_with_work) {
            // r2: the core judges the answered rows in this step.
            let judged = !self.rules.clear_procedure
                && (p.stopping || self.idle_clear_due(p))
                && d.unshipped() & s.acked == 0
                && (in_log(&s.log) & !s.uploaded == 0 || k.clear_without_chunks);
            let cleared = matches!(p.clear, Clear::Judged | Clear::Sent) || judged;
            (cleared || (!p.lone && !release)).then_some(())?;
        }
        let d = s.dirs.get_mut(p.dir as usize)?;
        if lone && !k.through_unsynced {
            d.synced = d.tip;
        }
        let p = s.proc.as_mut()?;
        let put = Put {
            expect: p.tag,
            body: Body {
                tag: 0,
                epoch: p.epoch,
                holder: 0,
                inc: p.inc,
                lone: lone && !(k.renewal_drops_mark && p.lone),
                through: if lone { d.tip } else { 0 },
                released: release,
                legacy: false,
                abandoned: false,
                stamp: honour,
            },
            believes: lone,
            idle_clear: self.peer_joins && !lone && !release && !p.stopping,
        };
        (!s.net.contains(&put)).then_some(())?;
        if !lone {
            if !self.rules.clear_procedure {
                d.confirmed = None;
                p.clear = Clear::Sent;
            } else if p.clear == Clear::Judged {
                p.clear = Clear::Sent;
            }
        }
        s.net.push(put);
        Some(())
    }

    fn land(&self, s: &mut LoneState, i: usize, reply: bool) -> Option<()> {
        (i < s.net.len()).then_some(())?;
        let put = s.net.remove(i);
        let landed = put.expect == s.reg.tag;
        if landed {
            let was_marked = s.reg.lone;
            s.reg = put.body;
            s.reg.tag = put.expect + 1;
            if put.idle_clear && was_marked && !s.reg.lone {
                if s.registered {
                    s.idle_cleared = true;
                } else {
                    s.violation = Some(Violation::ClearedAlone);
                }
            }
            let exports = |d: &Dir| d.current && d.outbox != 0;
            if was_marked && !s.reg.lone && s.dirs.iter().any(exports) {
                s.violation = Some(Violation::ClearedWithExports);
            }
        }
        if !reply {
            return Some(());
        }
        let p = s.proc.as_mut().filter(|p| put.body.inc == p.inc)?;
        if landed {
            p.learn(&s.reg, put.believes);
            let d = s.dirs.get_mut(p.dir as usize)?;
            if put.believes {
                // The tag moved, so a clear still under way fails.
                d.confirmed = Some(p.epoch);
                if matches!(p.clear, Clear::Judged | Clear::Sent) {
                    p.clear = Clear::No;
                }
            } else if self.knobs.confirmed_deleted_late {
                d.confirmed = None;
            }
        }
        Some(())
    }

    /// The takeover gate of node 0: tail, marker, and E-2 for its own rows.
    fn gate(&self, s: &mut LoneState) -> Option<()> {
        let k = &self.knobs;
        let p = s.proc.as_mut()?;
        (p.phase == Phase::Gate).then_some(())?;
        if max_epoch(&s.log) >= p.epoch {
            p.depose();
            return Some(());
        }
        let d = s.dirs.get_mut(p.dir as usize)?;
        let logged = in_log(&s.log);
        let known = if k.rejournal_ignores_log {
            in_log(&s.log[..d.applied as usize])
        } else {
            logged
        };
        let mut last = last_row(&s.log);
        d.tip = d.tip.max(s.log.iter().map(pos_of).max().unwrap_or(0));
        s.log.push(LogEnt::Marker {
            epoch: p.epoch,
            node: 0,
        });
        d.applied = s.log.len() as u8;
        let first = d.chain.take().filter(|c| c.1 == p.epoch).map(|c| c.0);
        let mut run = true;
        let mut kept = 0;
        for e in std::mem::take(&mut d.journal) {
            if has(known, e.r) {
                continue;
            }
            run &= (k.no_chain || first.is_some_and(|f| e.epoch >= f))
                && (k.no_base_check || s.base[e.r as usize] == last)
                && !has(s.settled, e.r);
            if run {
                d.append(e.r, p.epoch);
                last = Some(e.r);
                kept |= 1 << e.r;
            } else if !k.export_skipped {
                d.outbox |= 1 << e.r;
            }
        }
        d.synced = d.tip;
        p.phase = Phase::Open;
        s.loss_logged |= s.forced != 0;
        s.resolved |= s.forced != 0 && d.outbox == 0;
        s.rejournaled |= kept & s.acked != 0;
        // The node is back with these: the abandon excuses them no more, unless
        // it hit this very tenure, before its gate.
        if s.forced != p.epoch {
            s.abandoned &= !kept;
        }
        if s.acked & !logged & !kept & !s.power_lost & !s.abandoned != 0 {
            s.violation = Some(Violation::ReturnMissesAcked);
        }
        Some(())
    }

    fn step(&self, s: &mut LoneState, a: Action) -> Option<()> {
        let k = &self.knobs;
        // What node 0 does with S3 waits for S3.
        if s.cut
            && matches!(
                a,
                Action::MountCheck(_)
                    | Action::MountRecord
                    | Action::Claim
                    | Action::Gate
                    | Action::PutLone
                    | Action::PutPlain
                    | Action::PutRelease
                    | Action::Read
                    | Action::Upload(_)
                    | Action::Ship
                    | Action::Tail
                    | Action::Strand
                    | Action::Export(_)
                    | Action::SeePeer
                    | Action::Land { reply: true, .. }
            )
        {
            return None;
        }
        match a {
            Action::Register => {
                (!s.registered).then_some(())?;
                s.registered = true;
            }
            Action::SeePeer => {
                let p = s.proc.as_mut()?;
                (self.idle_clear_needs_peer && s.registered && !p.sees_peer).then_some(())?;
                p.sees_peer = true;
            }
            Action::Tick => {
                (s.t < self.max_t).then_some(())?;
                s.t += 1;
                self.clock().follow_wall(s.t, &mut s.clks);
            }
            Action::Copy(i) => {
                (s.dirs.len() <= self.max_copies).then_some(())?;
                let runs = s.proc.as_ref().is_some_and(|p| p.dir == i)
                    || s.mounting.is_some_and(|m| m.dir == i);
                (!runs || k.hot_copy).then_some(())?;
                let d = s.dirs.get(i as usize)?.clone();
                s.dirs.push(d);
            }
            Action::MountCheck(i) => {
                (s.mounting.is_none() && s.incs < self.max_incs).then_some(())?;
                // One process per directory; two of one node id under a knob.
                if let Some(p) = &s.proc {
                    (self.live_mounts && p.dir != i).then_some(())?;
                }
                let d = s.dirs.get(i as usize)?;
                self.may_mount(s, d).then_some(())?;
                s.incs += 1;
                let inc = s.incs;
                // The nonce of the record write is on disk before the write.
                s.dirs.get_mut(i as usize)?.ran |= 1 << inc;
                s.mounting = Some(Mounting {
                    dir: i,
                    inc,
                    recorded: false,
                });
            }
            Action::MountRecord => {
                let m = s.mounting.as_mut().filter(|m| !m.recorded)?;
                m.recorded = true;
                let m = *m;
                for (j, d) in s.dirs.iter_mut().enumerate() {
                    // A copy made since the nonce was noted has it too.
                    d.current = j == m.dir as usize || has(d.ran, m.inc);
                }
                s.copy_mounted |= m.dir != 0;
                s.marker = m.inc;
            }
            Action::MountStart => {
                let m = s.mounting.filter(|m| m.recorded && s.proc.is_none())?;
                s.mounting = None;
                s.proc = Some(Proc::idle(m.dir, m.inc, false));
            }
            Action::MountCrash => {
                s.mounting.take()?;
            }
            Action::Stop => {
                let p = s.proc.as_mut()?;
                (p.phase == Phase::Open && !p.stopping).then_some(())?;
                p.stopping = true;
            }
            Action::Unmount => {
                let p = s.proc.take().filter(|p| p.stopping)?;
                let d = s.dirs.get(p.dir as usize)?;
                if (p.phase == Phase::Idle && d.rows() == 0) || k.marker_dropped_with_work {
                    s.marker = 0;
                }
            }
            Action::Crash => {
                s.proc.take()?;
            }
            Action::PowerLoss => {
                let p = s.proc.take()?;
                let d = s.dirs.get_mut(p.dir as usize)?;
                (d.tip > d.synced).then_some(())?;
                let before = d.unshipped();
                let synced = d.synced;
                d.journal.retain(|e| e.pos <= synced);
                d.tip = synced;
                s.power_lost |= before & !d.unshipped() & s.acked & !in_log(&s.log);
            }
            Action::Cut => {
                (s.cuts_left && s.proc.is_some()).then_some(())?;
                s.cuts_left = false;
                s.cut = true;
            }
            Action::Heal => {
                s.cut.then_some(())?;
                s.cut = false;
                if let Some(p) = s.proc.as_mut() {
                    p.epoch_of_one = false;
                }
            }
            Action::EpochOfOne => {
                let p = s.proc.as_mut()?;
                (s.cut && p.phase == Phase::Open && !p.epoch_of_one).then_some(())?;
                p.epoch_of_one = true;
            }
            Action::Land { put, reply } => self.land(s, put as usize, reply)?,
            Action::Read => {
                let reg = s.reg;
                let p = s.proc.as_mut()?;
                if reg.holder != 0 || reg.inc != p.inc || reg.abandoned {
                    (p.phase != Phase::Idle).then_some(())?;
                    p.depose();
                    return Some(());
                }
                let confirms = k.read_confirms && reg.lone && p.clear == Clear::Sent;
                (reg.tag != p.tag || confirms).then_some(())?;
                p.learn(&reg, reg.lone);
                if confirms {
                    p.clear = Clear::No;
                    s.dirs.get_mut(p.dir as usize)?.confirmed = Some(reg.epoch);
                }
            }
            Action::ClearBegin => {
                let p = s.proc.as_ref()?;
                (p.phase == Phase::Open && p.clear == Clear::No).then_some(())?;
                let d = s.dirs.get(p.dir as usize)?;
                let due = p.stopping || self.idle_clear_due(p);
                // r3 begins with everything shipped, later revisions wait for it.
                let ready = self.all_shipped(s, d, d.tip);
                let begins = ready || (self.rules.clear_waits && !k.tip_before_flag);
                (self.rules.clear_procedure && due && begins).then_some(())?;
                let next = if k.tip_before_flag {
                    Clear::JudgedEarly
                } else {
                    Clear::Closed(d.tip)
                };
                s.proc.as_mut()?.clear = next;
            }
            Action::ClearJudge => {
                let p = s.proc.as_ref()?;
                let early = p.clear == Clear::JudgedEarly;
                let tip = match p.clear {
                    Clear::Closed(tip) => tip,
                    Clear::JudgedEarly => 0,
                    Clear::No | Clear::Judged | Clear::Sent => return None,
                };
                let d = s.dirs.get(p.dir as usize)?;
                let ok = early || self.all_shipped(s, d, tip);
                (ok || !self.rules.clear_waits).then_some(())?;
                let p = s.proc.as_mut()?;
                p.clear = if ok { Clear::Judged } else { Clear::No };
                if ok && !k.confirmed_deleted_late {
                    s.dirs.get_mut(p.dir as usize)?.confirmed = None;
                }
            }
            Action::Claim => self.claim(s)?,
            Action::PutLone => self.put(s, true, false)?,
            Action::PutPlain => self.put(s, false, false)?,
            Action::PutRelease => self.put(s, false, true)?,
            Action::Gate => self.gate(s)?,
            Action::Exec => {
                self.exec(s)?;
            }
            Action::CoreAnswer => {
                let p = s.proc.as_ref()?;
                let d = s.dirs.get(p.dir as usize)?;
                self.core_flag(p, d).then_some(())?;
                let r = self.exec(s)?;
                answer(s, r)?;
            }
            Action::Sync => {
                let p = s.proc.as_ref()?;
                let d = s.dirs.get_mut(p.dir as usize)?;
                (d.synced < d.tip).then_some(())?;
                d.synced = d.tip;
            }
            Action::Permit(r) => {
                let p = s.proc.as_ref()?;
                let d = s.dirs.get(p.dir as usize)?;
                (self.in_time(s, p) && self.flag(p, d)).then_some(())?;
                has(p.waiting & !p.permits, r).then_some(())?;
                s.proc.as_mut()?.permits |= 1 << r;
            }
            Action::Answer(r) => {
                let p = s.proc.as_ref()?;
                (has(p.permits, r) && self.in_time(s, p)).then_some(())?;
                answer(s, r)?;
            }
            Action::Upload(r) => {
                let p = s.proc.as_ref()?;
                (p.dir == 0 && !has(s.uploaded, r)).then_some(())?;
                s.uploaded |= 1 << r;
            }
            Action::Ship => {
                let p = s.proc.as_ref()?;
                let d = s.dirs.get(p.dir as usize)?;
                (p.phase == Phase::Open && d.applied as usize == s.log.len()).then_some(())?;
                (max_epoch(&s.log) == p.epoch).then_some(())?;
                let e = d.journal.first()?;
                s.log.push(LogEnt::Row {
                    r: e.r,
                    epoch: p.epoch,
                    pos: e.pos,
                });
            }
            Action::Tail => {
                let p = s.proc.as_mut()?;
                let d = s.dirs.get_mut(p.dir as usize)?;
                ((d.applied as usize) < s.log.len()).then_some(())?;
                d.applied = s.log.len() as u8;
                let logged = in_log(&s.log);
                d.journal.retain(|e| !has(logged, e.r));
                // An answer whose row is in the log needs no permit.
                p.waiting &= !logged;
                p.permits &= !logged;
                if p.phase == Phase::Open && max_epoch(&s.log) > p.epoch {
                    p.depose();
                }
            }
            Action::Strand => {
                let p = s.proc.as_ref()?;
                let d = s.dirs.get_mut(p.dir as usize)?;
                (p.phase == Phase::Idle && d.applied as usize == s.log.len()).then_some(())?;
                let foreign = s
                    .log
                    .iter()
                    .filter_map(|e| match e {
                        LogEnt::Marker { epoch, node: 1 } => Some(*epoch),
                        LogEnt::Marker { .. } | LogEnt::Row { .. } => None,
                    })
                    .max()?;
                (d.journal.first()?.epoch < foreign).then_some(())?;
                if !k.export_skipped {
                    d.outbox = d.rows();
                }
                d.journal.clear();
                d.synced = d.tip;
            }
            Action::Export(r) => {
                let p = s.proc.as_ref()?;
                let d = s.dirs.get_mut(p.dir as usize)?;
                has(d.outbox, r).then_some(())?;
                d.outbox &= !(1 << r);
                if !has(in_log(&s.log), r) {
                    s.settled |= 1 << r;
                    s.copies |= 1 << r;
                }
                s.resolved |= s.forced != 0 && d.rows() == 0;
            }
            Action::Watch => {
                let seen = s.b_seen.is_some_and(|w| w.tag == s.reg.tag);
                (s.registered && s.reg.holder == 0 && !seen).then_some(())?;
                s.b_seen = Some(Watch {
                    tag: s.reg.tag,
                    since: self.wait_b(s),
                    blocked: s.reg.blocks_others(),
                });
            }
            Action::ClaimB => {
                let w = s.b_seen?;
                (s.reg.holder == 0 && s.reg.tag < self.max_tag).then_some(())?;
                (w.tag == s.reg.tag || k.claim_any_tag).then_some(())?;
                let free = s.reg.released || s.reg.abandoned;
                (free || self.wait_b(s) >= w.since + self.ttl).then_some(())?;
                let ignored = k.foreign_ignores_mark || (k.legacy_unmarked && s.reg.legacy);
                (!w.blocked || ignored).then_some(())?;
                if s.reg.lone {
                    s.violation = Some(Violation::MarkedLeaseClaimed);
                }
                let epoch = s.reg.epoch + 1;
                s.reg = Body {
                    tag: s.reg.tag + 1,
                    epoch,
                    holder: 1,
                    inc: 0,
                    lone: false,
                    through: 0,
                    released: false,
                    legacy: false,
                    abandoned: false,
                    stamp: 0,
                };
                s.b_phase = Phase::Gate;
                s.b_epoch = epoch;
                s.b_seen = None;
            }
            Action::Abandon => {
                let w = s.b_seen?;
                let b = s.reg;
                (b.holder == 0 && b.tag < self.max_tag && b.blocks_others()).then_some(())?;
                (w.tag == b.tag || k.abandon_any_tag).then_some(())?;
                (k.abandon_without_wait || self.wait_b(s) >= w.since + self.ttl).then_some(())?;
                s.abandoned |= s.acked & !(in_log(&s.log) & s.uploaded) & !s.power_lost;
                s.forced = b.epoch;
                s.loss_logged = false;
                s.resolved = false;
                s.uncounted |= s.dirs[0]
                    .journal
                    .iter()
                    .any(|e| has(s.abandoned, e.r) && e.pos > b.through);
                s.reg.tag += 1;
                s.reg.lone = false;
                s.reg.abandoned = true;
                s.b_seen = Some(Watch {
                    tag: s.reg.tag,
                    since: w.since,
                    blocked: false,
                });
            }
            Action::GateB => {
                (s.b_phase == Phase::Gate).then_some(())?;
                if max_epoch(&s.log) >= s.b_epoch {
                    s.b_phase = Phase::Idle;
                    return Some(());
                }
                let there = in_log(&s.log) & s.uploaded;
                s.log.push(LogEnt::Marker {
                    epoch: s.b_epoch,
                    node: 1,
                });
                s.b_phase = Phase::Open;
                s.loss_logged |= s.forced != 0;
                if s.acked & !there & !s.power_lost & !s.abandoned != 0 {
                    s.violation = Some(Violation::TakeoverMissesAcked);
                }
            }
            Action::WriteB => {
                (s.b_phase == Phase::Open && max_epoch(&s.log) == s.b_epoch).then_some(())?;
                (rows_of_b(&s.log) < self.max_b_rows as usize).then_some(())?;
                let r = s.base.len() as u8;
                s.base.push(last_row(&s.log));
                s.acked |= 1 << r;
                s.uploaded |= 1 << r;
                s.log.push(LogEnt::Row {
                    r,
                    epoch: s.b_epoch,
                    pos: 0,
                });
            }
            Action::ReleaseB => {
                (s.b_phase == Phase::Open && s.reg.holder == 1).then_some(())?;
                (!s.reg.released && s.reg.tag < self.max_tag).then_some(())?;
                s.reg.tag += 1;
                s.reg.released = true;
                s.b_phase = Phase::Idle;
            }
            Action::Gc => {
                self.chunks.then_some(())?;
                let away = s.proc.is_none() || s.cut;
                // A node that is there says what it still needs.
                let keep = s.proc.as_ref().filter(|_| !away);
                let keep = keep.map_or(0, |p| s.dirs[p.dir as usize].rows());
                let owed = match self.rules.gc {
                    GcRule::Never => !away,
                    GcRule::LoggedLoss => {
                        !away || s.reg.blocks_others() || (s.loss_logged && !s.resolved)
                    }
                    GcRule::Marker => {
                        let own = s.proc.as_ref().map_or(0, |p| p.inc);
                        s.marker != 0 && (away || s.marker != own)
                    }
                };
                (!owed).then_some(())?;
                let known = s.base.iter().fold(0, |acc: Rows, _| (acc << 1) | 1);
                let named = in_log(&s.log) | s.copies | keep;
                let dead = s.uploaded & known & !named & !s.deleted;
                (dead != 0).then_some(())?;
                s.deleted |= dead;
            }
        }
        Some(())
    }
}

/// The answer of row `r` leaves node 0.
fn answer(s: &mut LoneState, r: u8) -> Option<()> {
    let p = s.proc.as_mut()?;
    p.waiting &= !(1 << r);
    p.permits &= !(1 << r);
    s.acked |= 1 << r;
    if s.reg.holder != 0 || s.reg.epoch != p.epoch || s.reg.abandoned {
        if p.epoch_of_one && s.forced == p.epoch {
            s.exposed |= 1 << r;
            s.abandoned |= 1 << r;
        } else {
            s.violation = Some(Violation::AnswerAfterTenure);
        }
    }
    Some(())
}

fn in_log(log: &[LogEnt]) -> Rows {
    log.iter().fold(0, |acc, e| match e {
        LogEnt::Row { r, .. } => acc | 1 << r,
        LogEnt::Marker { .. } => acc,
    })
}

fn last_row(log: &[LogEnt]) -> Option<u8> {
    log.iter().rev().find_map(|e| match e {
        LogEnt::Row { r, .. } => Some(*r),
        LogEnt::Marker { .. } => None,
    })
}

fn rows_of_b(log: &[LogEnt]) -> usize {
    log.iter()
        .filter(|e| matches!(e, LogEnt::Row { pos: 0, .. }))
        .count()
}

fn pos_of(e: &LogEnt) -> u8 {
    match e {
        LogEnt::Row { pos, .. } => *pos,
        LogEnt::Marker { .. } => 0,
    }
}

/// The log's position for one epoch.
fn log_pos(log: &[LogEnt], epoch: u8) -> u8 {
    log.iter()
        .filter(|e| matches!(e, LogEnt::Row { epoch: x, .. } if *x == epoch))
        .map(pos_of)
        .max()
        .unwrap_or(0)
}

fn max_epoch(log: &[LogEnt]) -> u8 {
    log.iter()
        .map(|e| match e {
            LogEnt::Marker { epoch, .. } => *epoch,
            LogEnt::Row { .. } => 0,
        })
        .max()
        .unwrap_or(0)
}

/// The rows of `set` that are neither in the log, nor copied, nor in a
/// directory that is let in, now or once the lease is free.
fn homeless(m: &LoneModel, s: &LoneState, set: Rows) -> Rows {
    let kept = s
        .dirs
        .iter()
        .filter(|d| d.current || m.may_mount(s, d))
        .fold(0, |acc, d| acc | d.rows());
    set & !in_log(&s.log) & !s.copies & !kept & !s.power_lost
}

fn not(s: &LoneState, v: Violation) -> bool {
    s.violation != Some(v)
}

impl Model for LoneModel {
    type State = LoneState;
    type Action = Action;

    fn init_states(&self) -> Vec<LoneState> {
        let legacy = self.start == Start::LegacyWork;
        let reg = Body {
            tag: 1,
            epoch: 1,
            holder: 0,
            inc: 1,
            lone: false,
            through: 0,
            released: false,
            legacy,
            abandoned: false,
            stamp: 0,
        };
        let mut dir = Dir {
            current: true,
            ran: 1 << 1,
            journal: vec![],
            tip: 0,
            synced: 0,
            applied: 1,
            outbox: 0,
            confirmed: None,
            chain: None,
        };
        if legacy {
            dir.append(0, 1);
            dir.synced = dir.tip;
        }
        let proc = Proc {
            phase: Phase::Open,
            tag: 1,
            epoch: 1,
            ..Proc::idle(0, 1, false)
        };
        let slow_holder = (self.rates == Rates::SlowHolder).then(|| vec![-1, 1]);
        initial_rates(2, 1, self.rates == Rates::Every, &slow_holder)
            .into_iter()
            .map(|rates| LoneState {
                t: 0,
                clks: initial_clocks(&[0, 0], &rates),
                reg,
                net: vec![],
                cut: false,
                cuts_left: self.cuts,
                log: vec![LogEnt::Marker { epoch: 1, node: 0 }],
                settled: 0,
                copies: 0,
                uploaded: if self.chunks { 0 } else { Rows::MAX },
                deleted: 0,
                dirs: vec![dir.clone()],
                mounting: None,
                proc: (!legacy).then(|| proc.clone()),
                incs: 1,
                b_phase: Phase::Idle,
                b_epoch: 0,
                b_seen: None,
                base: vec![None; legacy.into()],
                acked: legacy.into(),
                power_lost: 0,
                abandoned: 0,
                forced: 0,
                loss_logged: false,
                resolved: false,
                marker: 1,
                exposed: 0,
                uncounted: false,
                copy_mounted: false,
                rejournaled: false,
                registered: !self.peer_joins,
                idle_cleared: false,
                violation: None,
            })
            .collect()
    }

    /// Candidates; [`Model::next_state`] is `None` for the disabled ones.
    fn actions(&self, s: &LoneState, out: &mut Vec<Action>) {
        if s.violation.is_some() {
            return;
        }
        out.extend([
            Action::Tick,
            Action::MountRecord,
            Action::MountStart,
            Action::MountCrash,
            Action::Claim,
            Action::Gate,
            Action::Exec,
            Action::CoreAnswer,
            Action::Sync,
            Action::PutLone,
            Action::PutPlain,
            Action::PutRelease,
            Action::Read,
            Action::ClearBegin,
            Action::ClearJudge,
            Action::Ship,
            Action::Tail,
            Action::Strand,
            Action::Stop,
            Action::Unmount,
            Action::Crash,
            Action::PowerLoss,
            Action::Cut,
            Action::Heal,
            Action::EpochOfOne,
            Action::Watch,
            Action::ClaimB,
            Action::Abandon,
            Action::GateB,
            Action::WriteB,
            Action::ReleaseB,
            Action::Gc,
            Action::Register,
            Action::SeePeer,
        ]);
        for i in 0..s.dirs.len() as u8 {
            out.extend([Action::MountCheck(i), Action::Copy(i)]);
        }
        for r in 0..s.base.len() as u8 {
            out.extend([
                Action::Permit(r),
                Action::Answer(r),
                Action::Upload(r),
                Action::Export(r),
            ]);
        }
        for put in 0..s.net.len() as u8 {
            out.extend([true, false].map(|reply| Action::Land { put, reply }));
        }
    }

    fn next_state(&self, last: &LoneState, a: Action) -> Option<LoneState> {
        let mut s = last.clone();
        self.step(&mut s, a)?;
        Some(s)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            // The mark's invariant: what only node 0 has, the lease says.
            Property::always("lone_answers_only_under_a_mark", |_, s: &LoneState| {
                let there = in_log(&s.log) & s.uploaded;
                s.acked & !there & !s.power_lost & !s.abandoned == 0 || s.reg.blocks_others()
            }),
            Property::always("no_answer_after_tenure", |_, s: &LoneState| {
                not(s, Violation::AnswerAfterTenure)
            }),
            // What an abandon of a live node without S3 exposes.
            Property::always("no_epoch_answer_after_abandon", |_, s: &LoneState| {
                s.exposed == 0
            }),
            Property::always("marked_lease_not_claimed", |_, s: &LoneState| {
                not(s, Violation::MarkedLeaseClaimed)
            }),
            Property::always("takeover_has_every_acked_row", |_, s: &LoneState| {
                not(s, Violation::TakeoverMissesAcked)
            }),
            Property::always("return_has_every_acked_row", |_, s: &LoneState| {
                not(s, Violation::ReturnMissesAcked)
            }),
            Property::always("original_directory_accepted", |_, s: &LoneState| {
                not(s, Violation::OriginalRefused)
            }),
            Property::always("mark_covers_the_outbox", |_, s: &LoneState| {
                not(s, Violation::ClearedWithExports)
            }),
            // Of the directories that hold the record's nonce one is let in,
            // whenever it asks.
            Property::always("last_mounted_can_mount", |m: &Self, s: &LoneState| {
                s.dirs.iter().any(|d| d.current && m.may_mount(s, d))
            }),
            // An acknowledged row no operator gave up can still come back.
            Property::always("acked_row_has_a_home", |m: &Self, s: &LoneState| {
                homeless(m, s, s.acked & !s.abandoned) == 0
            }),
            // So can one an operator did give up: it is there to be exported.
            Property::always("abandoned_row_has_a_home", |m: &Self, s: &LoneState| {
                homeless(m, s, s.acked & s.abandoned) == 0
            }),
            Property::always("row_takes_effect_once", |_, s: &LoneState| {
                let mut seen = s.copies;
                s.log.iter().all(|e| match e {
                    LogEnt::Row { r, .. } => {
                        let fresh = !has(seen, *r);
                        seen |= 1 << r;
                        fresh
                    }
                    LogEnt::Marker { .. } => true,
                })
            }),
            Property::always("no_row_over_a_later_change", |_, s: &LoneState| {
                let mut last = None;
                s.log.iter().all(|e| match e {
                    LogEnt::Row { r, .. } => {
                        let on = s.base[*r as usize] == last;
                        last = Some(*r);
                        on
                    }
                    LogEnt::Marker { .. } => true,
                })
            }),
            Property::always("no_logged_row_names_a_deleted_chunk", |_, s: &LoneState| {
                (in_log(&s.log) | s.copies) & s.deleted == 0
            }),
            Property::always("chunk_of_an_acked_row_is_kept", |_, s: &LoneState| {
                s.acked & s.deleted & !s.power_lost == 0
            }),
            // Two directories of the node id never journal different rows under
            // one identity.
            Property::always("position_names_one_row", |_, s: &LoneState| {
                let shipped = s.log.iter().filter_map(|e| match e {
                    LogEnt::Row { r, epoch, pos } if *pos > 0 => Some((*epoch, *pos, *r)),
                    LogEnt::Row { .. } | LogEnt::Marker { .. } => None,
                });
                let held = s.dirs.iter().flat_map(|d| &d.journal);
                let mut all: Vec<_> = held.map(|e| (e.epoch, e.pos, e.r)).chain(shipped).collect();
                all.sort_unstable();
                all.windows(2)
                    .all(|w| (w[0].0, w[0].1) != (w[1].0, w[1].1) || w[0].2 == w[1].2)
            }),
            Property::always("only_registered_node_keeps_its_mark", |_, s: &LoneState| {
                not(s, Violation::ClearedAlone)
            }),
            // Witnesses: the runs the properties are about do happen.
            Property::sometimes("shipped_then_taken_over", |_, s: &LoneState| {
                s.b_phase == Phase::Open && s.acked != 0 && s.forced == 0
            }),
            Property::sometimes("return_rejournals", |_, s: &LoneState| s.rejournaled),
            Property::sometimes("acked_row_abandoned", |_, s: &LoneState| {
                s.acked & s.abandoned != 0
            }),
            Property::sometimes("abandoned_row_exported", |_, s: &LoneState| {
                s.copies & s.acked & s.abandoned != 0
            }),
            Property::sometimes("abandon_misses_uncounted_rows", |_, s: &LoneState| {
                s.uncounted
            }),
            Property::sometimes("idle_mark_cleared_with_a_peer", |_, s: &LoneState| {
                s.idle_cleared
            }),
        ]
    }
}
