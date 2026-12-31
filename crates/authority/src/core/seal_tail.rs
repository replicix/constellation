//! Plan 43 C1-3: the tail fetch — a claim of a lease by TTL carries the
//! group's committed tail, or waits for it.
//!
//! # Why
//!
//! An acknowledgement under a `Backup` lease means every listed backup
//! holds the row (write-all, C1-1), so any one member of the group — the
//! holder or a listed backup — holds every row the holder acknowledged and
//! has not shipped. A seal takeover carries them (the sealer is listed and
//! re-ships its tail). A claim by TTL did not: it re-executed nothing and
//! lost the tail ("a double fault"), and what the clients had been told
//! was committed came back only as replays by rid, after the ops invoked
//! meanwhile. C1 makes the commit real, so the TTL claimant fetches the
//! tail first:
//!
//! - **`SealTail`** to every member of the old group (the holder and each
//!   listed backup; or, for a lease whose tenure re-ships a predecessor's
//!   tail and lists no backup yet, the holder and the group the lease
//!   names: `Lease::inherited_tail`). A member persists and syncs a seal of
//!   the epoch, so that its group commits nothing more of it, and answers
//!   with what it holds, in batches. The first member that answers has the
//!   tail; the claim goes on as a takeover of the epoch whose tail it
//!   carries (`TailFollows` in its marker).
//! - **No member answers**: the claim *waits* (G4, plan 43 Q1): the
//!   attempt ends, the lease path of the ops behind it retries every
//!   `backup_takeover_ms`, `status.lease.waiting_for_group` says for what.
//!   A group whose members are all gone for good is the operator's to
//!   abandon (`constellation repair abandon --epoch`, [`Control::Abandon`]):
//!   the claim then proceeds without the tail and its marker says so
//!   (`LogRecord::GroupAbandoned`).
//!
//! The member side ([`Core::on_seal_tail`]) is where the safety lives: what
//! it answers it seals first. A *holder* that is asked deposes itself (it
//! never acknowledges the epoch again; its unshipped rows are kept as a
//! member copy before its recovery strands them) and re-claims its own
//! lease at the next epoch (D7, amended: at once when the lease has moved
//! off every key a sealer read, whose claim CAS cannot land any more;
//! otherwise once it expired by TTL, if nobody else claims it). The message
//! names the lease key the claimant read; a holder whose own renewal landed
//! with a newer key refuses the seal (its claim could not land either). A
//! *backup* seals its role and answers its contiguous tail.
//!
//! The claim CAS is conditioned on the lease read that named the group, so
//! a holder that renewed (or reconfigured) meanwhile fails it and the
//! attempt starts over.

use super::{Core, Timer};
use crate::action::Action;
use crate::event::{PeerMsg, SealRefusal};
use crate::ids::{Epoch, NodeId, Now, OpId, TimerId, WaitMs};
use crate::replica::Replica;
use constellation_meta::{BackupRole, BackupTx, TailAppend};
use constellation_types::LeaseBody;
use replicix_objcas::{AckPolicy, InheritedTail, Lease, LeaseTag, RenewalKey};
use std::collections::{BTreeMap, BTreeSet};

/// One attempt of a claim to fetch the group's sealed tail.
#[derive(Debug)]
pub(crate) struct TailFetch {
    /// The lease the claim is conditioned on, and its tag.
    pub prev: Lease,
    pub tag: LeaseTag,
    /// First requests in flight, by request id.
    pub asked: BTreeMap<OpId, (NodeId, Epoch, u64)>,
    /// The member whose batches are being pulled (the first to answer
    /// `held`).
    pub chosen: Option<Chosen>,
    /// The answer of the node whose copy was in doubt when an attempt last ended, and where
    /// its next batch starts: taken only when the attempt can bring nothing more, as
    /// another member may have a sound copy.
    pub aside: Option<(Chosen, Option<u64>)>,
    /// The timer that ends this attempt.
    pub timer: Option<TimerId>,
    /// Plan 46 M0.3 (G): a source that did not prove it holds nothing of
    /// its epoch (it said nothing, failed, or refused without `empty`, or its answer is
    /// in doubt). The one place that decides "nobody has anything".
    /// While none did, a claim whose every source answered `empty` has the
    /// whole tail (nothing) and goes on without waiting out its window.
    pub unproven: bool,
    /// The members whose tail has a gap, this node too, and the first change that each
    /// lacks: the claim waits for the tail of a member without one.
    pub short: Vec<(NodeId, Epoch, u64)>,
}

/// The member a tail is being pulled from.
#[derive(Debug, Clone)]
pub(crate) struct Chosen {
    pub node: NodeId,
    pub epoch: Epoch,
    pub config_version: u64,
    /// The batch request in flight.
    pub req: OpId,
    pub txs: Vec<BackupTx>,
    pub through: u64,
}

/// A tail this node fetched (or holds as the claimant of a sealed epoch)
/// and will re-ship: the epoch it belongs to and the group that held it.
#[derive(Debug, Clone)]
pub(crate) struct FetchedTail {
    pub epoch: Epoch,
    pub config_version: u64,
    pub members: Vec<NodeId>,
    pub through: u64,
    /// ADR-51: the tail is a kept fetch's union of the committed rows of
    /// this node's tenure (the lease the claim writes names it `kept`).
    pub kept_owner: Option<NodeId>,
}

/// What `status.lease.waiting_for_group` reports.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WaitingForGroup {
    /// The epoch of the lease whose group's tail is awaited.
    pub epoch: Epoch,
    /// How long this claimant has waited, ms.
    pub waited_ms: u64,
    /// The members asked that have not answered yet.
    pub sources: Vec<NodeId>,
    /// The nodes that refused ([`GroupWait::refused_by`]).
    pub refused_by: Vec<NodeId>,
    /// What to do about it ([`GroupWait::advice`]).
    pub advice: String,
    /// Whether something on this node still needs the claim. `false`: this is
    /// what its last claim ended with.
    pub asking: bool,
    /// How long ago the last attempt was, ms.
    pub asked_ms_ago: u64,
}

/// The persistent part of a wait across attempts.
#[derive(Debug, Clone)]
pub(crate) struct GroupWait {
    pub epoch: Epoch,
    pub since: WaitMs,
    /// The members asked, whether or not they answered: a leave of one is
    /// refused.
    pub sources: Vec<NodeId>,
    /// The last WARN (once a minute).
    pub warned: WaitMs,
    /// The last attempt to fetch (the ops behind the claim retry it): its
    /// begin while it is out, then its end.
    pub last_attempt: WaitMs,
    /// When this node last asked the group, or stopped to wait for its answers:
    /// not every attempt gets there (the lease cannot be read).
    pub asked_at: WaitMs,
    /// Since when attempts have followed each other without a long pause.
    pub asking_since: WaitMs,
    /// The lease the wait is for, as the claimant watches it: a read that
    /// shows another key (a renewal, another claim) ends the wait.
    pub key: replicix_objcas::lease::RenewalKey,
    /// ADR-51: the wait is a kept fetch's, for the rows of the tenure of this
    /// epoch (`Control::Abandon` names either).
    pub kept: Option<Epoch>,
    /// The nodes that have answered this attempt.
    pub answered: Vec<NodeId>,
    /// The nodes that had not answered when an attempt last ended.
    pub silent: Vec<NodeId>,
    /// The nodes whose P2P key a newer node has ([`super::roster::Roster::replaced`]).
    pub replaced: BTreeSet<NodeId>,
    /// The holder of the lease is not to be started: it is this node, or was retired.
    pub holder_out: bool,
    /// The nodes that refused in any attempt of this wait and have not handed
    /// their rows over since: they may hold some.
    /// (Only a kept fetch takes a node out again. One that answers a tail
    /// fetch with its tail stays until the wait ends.)
    pub refused_by: Vec<NodeId>,
    /// Some have changes that follow one nobody has handed over.
    pub gap: Option<GapWait>,
    /// `gap` is what the attempt under way found: one that finds none takes it back.
    pub gap_seen: bool,
    /// A copy that contradicts itself ([`Core::adopt_tail`]).
    pub in_doubt: Option<InDoubt>,
}

/// A member's copy of a tail in which a span without records lies over rows: it does
/// not say whether they were there, and is no tail to claim with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct InDoubt {
    pub node: NodeId,
    /// The epoch of the tail.
    pub epoch: Epoch,
    /// The journal seqs of the rows, first and last of each transaction.
    pub rows: Vec<(u64, u64)>,
}

impl InDoubt {
    fn of(node: NodeId, epoch: Epoch, txs: &[BackupTx]) -> Option<InDoubt> {
        let rows = constellation_meta::rows_in_doubt(txs);
        (!rows.is_empty()).then_some(InDoubt { node, epoch, rows })
    }

    /// The first few of the rows, for a line of text.
    fn listed(&self) -> String {
        const SHOWN: usize = 8;
        let shown = self.rows.iter().take(SHOWN);
        let mut text: Vec<String> = shown.map(|(a, b)| format!("{a}-{b}")).collect();
        if self.rows.len() > SHOWN {
            text.push(format!("and {} more", self.rows.len() - SHOWN));
        }
        text.join(", ")
    }
}

/// What the answers of a group lack. No abandon is offered then: it would give up
/// the changes above the gap too.
#[derive(Debug, Clone)]
pub(crate) struct GapWait {
    /// The missing numbers, by epoch.
    pub lacking: Vec<(Epoch, u64)>,
    /// The nodes with changes above them.
    pub keepers: Vec<NodeId>,
    /// The nodes that have not answered, and so may have them.
    pub may_have: Vec<NodeId>,
    /// The nodes that have answered, and do not have them.
    pub answered: Vec<NodeId>,
}

/// `nodes` as a message names them.
fn list(nodes: &[NodeId]) -> String {
    let nodes: Vec<String> = nodes.iter().map(u64::to_string).collect();
    nodes.join(", ")
}

impl GroupWait {
    /// A wait of `me` for the lease `prev` that begins now.
    fn new(now: Now, prev: &Lease, me: NodeId) -> GroupWait {
        GroupWait {
            epoch: prev.epoch,
            since: now.wait,
            sources: Vec::new(),
            warned: now.wait,
            last_attempt: now.wait,
            asked_at: now.wait,
            asking_since: now.wait,
            key: prev.renewal_key(),
            kept: None,
            answered: Vec::new(),
            silent: Vec::new(),
            replaced: BTreeSet::new(),
            holder_out: GroupWait::holder_out(prev, me),
            refused_by: Vec::new(),
            gap: None,
            gap_seen: false,
            in_doubt: None,
        }
    }

    /// Whether the holder of `prev` is not to be started: it is `me`, or was retired.
    fn holder_out(prev: &Lease, me: NodeId) -> bool {
        prev.holder == me || prev.retired.contains(&prev.holder)
    }

    /// The wait as `status` shows it.
    pub(crate) fn shown(&self, now: Now) -> WaitingForGroup {
        WaitingForGroup {
            epoch: self.epoch,
            waited_ms: now.wait.since(self.since).max(0) as u64,
            sources: self.without_answered(&self.sources),
            refused_by: self.refused_by.clone(),
            advice: self.advice(),
            asking: true,
            asked_ms_ago: now.wait.since(self.asked_at).max(0) as u64,
        }
    }

    /// The wait as `status` shows it while nobody asks. `back`: the silent
    /// nodes heard from since. `needed`: an op here waits all the same.
    pub(crate) fn shown_idle(&self, now: Now, back: &[NodeId], needed: bool) -> WaitingForGroup {
        let mut missing = self.without_answered(&self.silent);
        missing.retain(|n| !back.contains(n));
        let mut shown = self.shown(now);
        let mut advice = format!(
            "nobody held the lease when this node last asked, {} s ago ({}): ",
            shown.asked_ms_ago / 1000,
            if needed {
                "it has not come to ask again since"
            } else {
                "nothing here has needed it since"
            }
        );
        if !self.refused_by.is_empty() || self.gap.is_some() || self.in_doubt.is_some() {
            advice += &format!("{}; ", shown.advice);
        } else if !missing.is_empty() {
            advice += &format!(
                "{}, and delete no data folder; {}; ",
                self.start(&missing),
                self.cost(&missing)
            );
        }
        if !back.is_empty() {
            advice += &format!(
                "node(s) {} are back and may hold it again or hand their rows over; ",
                list(back)
            );
        }
        if !needed {
            advice += "write something on this node, it asks again; if that waits too, read this \
                       status again meanwhile";
        } else {
            advice += "see this node's log for why";
        }
        shown.advice = advice;
        shown.asking = false;
        shown
    }

    /// Some answers lack a change that others follow: what to say of it. `me` is the
    /// claimant, which claims `prev`.
    pub(super) fn note_gap(
        &mut self,
        me: NodeId,
        prev: &Lease,
        lacking: Vec<(Epoch, u64)>,
        keepers: Vec<NodeId>,
    ) {
        let mut may_have = self.without_answered(&self.sources);
        if !may_have.contains(&prev.holder) && !self.answered.contains(&prev.holder) {
            may_have.push(prev.holder);
        }
        // (A retired node is given up: nobody is told to start it.)
        may_have.retain(|n| *n != me && !prev.retired.contains(n));
        let mut answered = self.answered.clone();
        answered.push(me);
        answered.sort_unstable();
        answered.dedup();
        self.gap_seen = true;
        self.gap = Some(GapWait {
            lacking,
            keepers,
            may_have,
            answered,
        });
    }

    /// Whether a node refused to hand its rows over. (One that lacks a change is
    /// listed as well: it answered, and says which.)
    fn refused(&self) -> bool {
        let keepers = self.gap.as_ref().map_or(&[][..], |g| &g.keepers);
        self.refused_by.iter().any(|n| !keepers.contains(n))
    }

    /// Whether every node asked has answered, and none has the missing change.
    fn gap_stuck(&self) -> bool {
        !self.refused() && self.gap.as_ref().is_some_and(|g| g.may_have.is_empty())
    }

    /// To start `nodes`, the holder of the lease first, but none that was replaced.
    fn start(&self, nodes: &[NodeId]) -> String {
        let mut wanted = nodes.to_vec();
        wanted.retain(|n| !self.was_replaced(*n));
        wanted.sort_by_key(|n| *n != self.key.holder);
        let not_again = self.not_again(nodes);
        if wanted.is_empty() {
            let way_out = if self.holder_out || self.answered.contains(&self.key.holder) {
                "no node named here can end the wait: keep every node and report it".into()
            } else {
                format!(
                    "node {}, which held the lease, can usually end the wait if its data folder \
                     is still there",
                    self.key.holder
                )
            };
            return format!("{}; {way_out}", not_again.trim_start_matches("; "));
        }
        format!(
            "start node(s) {}, each with its own data folder{not_again}",
            list(&wanted)
        )
    }

    /// What it costs if `nodes` stay away.
    fn cost(&self, nodes: &[NodeId]) -> &'static str {
        if nodes.iter().any(|n| self.was_replaced(*n)) {
            "changes may be in the folder of one node only"
        } else {
            "if they never come back, the changes only they had are lost"
        }
    }

    /// Whether a newer node has the P2P key of `node`, and `node` was no holder but a
    /// backup. A holder that ran before ADR-163 may have confirmed changes for it that the
    /// newer node received and dropped: started again, it takes the lease over without
    /// them. The holder has its own changes: it is started, replaced or not.
    fn was_replaced(&self, node: NodeId) -> bool {
        node != self.key.holder && self.replaced.contains(&node)
    }

    /// Not to start those of `nodes` that were replaced.
    fn not_again(&self, nodes: &[NodeId]) -> String {
        let mut replaced = nodes.to_vec();
        replaced.retain(|n| self.was_replaced(*n));
        if replaced.is_empty() {
            return String::new();
        }
        format!(
            "; do NOT start node(s) {} again: a newer node runs with the P2P key, and changes may \
             be missing there",
            list(&replaced)
        )
    }

    pub(super) fn without_answered(&self, nodes: &[NodeId]) -> Vec<NodeId> {
        let answered = |n: &NodeId| self.answered.contains(n);
        nodes.iter().copied().filter(|n| !answered(n)).collect()
    }

    /// What the claim waits for and what to do about it, for the log line,
    /// `status` and a refused leave. It offers no `repair abandon`: that gives
    /// up the rows of a node that comes back unseen, too.
    pub(crate) fn advice(&self) -> String {
        // (Not one that has answered the attempt under way.)
        let silent = self.without_answered(&self.silent);
        if let Some(doubt) = &self.in_doubt {
            let others = match silent.as_slice() {
                [] => String::new(),
                nodes => format!(
                    " another node may have a sound copy: {};",
                    self.start(nodes)
                ),
            };
            return format!(
                "node {node}'s copy of the tail of epoch {epoch} contradicts itself about journal \
                 rows {rows}, which may be acknowledged: keep node {node} and its data folder;\
                 {others} do not abandon the epoch before these rows are accounted for, and \
                 report this with the logs of every node",
                node = doubt.node,
                epoch = doubt.epoch,
                rows = doubt.listed(),
            );
        }
        if self.refused() {
            let missing = match silent.as_slice() {
                [] => String::new(),
                nodes => format!(
                    " (no answer from node(s) {}){}",
                    list(nodes),
                    self.not_again(nodes)
                ),
            };
            return format!(
                "node(s) {} refused and may hold acknowledged rows: keep every node and its data \
                 folder, start the nodes that are down{missing}, and look at `status` on all of \
                 them",
                list(&self.refused_by)
            );
        }
        if let Some(gap) = &self.gap {
            let lacking: Vec<String> = gap
                .lacking
                .iter()
                .map(|(epoch, n)| format!("change {n} of epoch {epoch}"))
                .collect();
            let who = match gap.may_have.as_slice() {
                [] => format!(
                    "node(s) {} have answered, and none of them has it",
                    list(&gap.answered)
                ),
                nodes => format!(
                    "node(s) {} may have it (a data folder can also be moved to another machine \
                     and mounted there): {}",
                    list(nodes),
                    self.start(nodes)
                ),
            };
            return format!(
                "node(s) {} have changes that follow {}, which is missing, and may have \
                 acknowledged them: {who}; keep every node and its data folder: nothing is lost \
                 while this waits, and reads go on, but one that needs a change not back yet fails",
                list(&gap.keepers),
                lacking.join(", ")
            );
        }
        if silent.is_empty() {
            return format!(
                "asked node(s) {} for the rows of epoch {}; if it stays so, see the errors in this \
                 node's log",
                list(&self.sources),
                self.epoch
            );
        }
        format!(
            "no answer from node(s) {} for the rows of epoch {}: {}, and delete no data folder; \
             report it before you give anything up; {}",
            list(&silent),
            self.epoch,
            self.start(&silent),
            self.cost(&silent)
        )
    }
}

/// ADR-51: the fields of a `SealedTail` that only a kept request fills.
#[derive(Default)]
pub(crate) struct KeptFields {
    pub(crate) members: Vec<Vec<NodeId>>,
    pub(crate) sealed: Vec<(Epoch, NodeId)>,
    pub(crate) refused: Option<SealRefusal>,
    pub(crate) short: Option<u64>,
    pub(crate) loose: Vec<u64>,
}

/// ADR-51: what [`Core::seal_kept_hold`] decided.
pub(super) enum KeptSeal {
    /// The store could not be read: no answer at all.
    Unreadable,
    Refused(SealRefusal),
    Held {
        txs: Vec<BackupTx>,
        through: u64,
        members: Vec<Vec<NodeId>>,
        sealed: Vec<(Epoch, NodeId)>,
        /// The first number of each of `txs` that this node stored as the backup above
        /// a row it lost, and has in no other copy.
        loose: Vec<u64>,
    },
}

/// How often a wait for a group says so at WARN.
const WARN_EVERY_MS: u64 = 60_000;

impl Core {
    // ------------------------------------------------ the member's side

    /// Plan 46 M0.3 (G): whether this node holds no row of `epoch` a
    /// claimant could need, and can acknowledge none: no lease held or lost
    /// (a live holder of `epoch` may hold rows it has not journaled as
    /// shipped, a deposed one has not stranded yet), no role of `epoch`, and
    /// its journal, backup tail and member copies carry nothing of it. Any
    /// read that fails says no. Only asked after [`Self::seal_tail_hold`]
    /// refused (nothing to seal).
    fn holds_nothing_of(&self, epoch: Epoch, replica: &dyn Replica) -> bool {
        self.lease.held.is_none()
            && !self.lease.lost
            && !self.lease.epoch_held()
            && self.bk.role.is_none_or(|r| r.epoch != epoch)
            && replica.journal_has_epoch_rows(epoch) == Some(false)
            && replica.backup_tail(epoch).is_some_and(|t| t.is_empty())
            && replica.member_copy_held(epoch) == Some(false)
    }

    /// The rows of `epoch` this node can hand a claimant that seals it, and
    /// the last journal seq of its contiguous hold; sealing first. `None`:
    /// not a member of that epoch's group (or the seal could not be
    /// persisted: the claimant retries). A store that could not be read sets
    /// `bk.seal_unreadable`: no answer at all is sent then.
    #[allow(clippy::too_many_arguments)]
    fn seal_tail_hold(
        &mut self,
        now: Now,
        from: NodeId,
        epoch: Epoch,
        config_version: u64,
        key: RenewalKey,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) -> Option<(Vec<BackupTx>, u64)> {
        // A store that cannot be read is no answer at all: not "I hold
        // nothing", nor an empty tail (plan 43 C2e review). The claimant
        // asks again.
        if !self.backup_sealed_known(replica) {
            self.bk.seal_unreadable = true;
            return None;
        }
        // 1. The holder of `epoch` (or a node that restarted holding rows it
        // executed under it and has not shipped): it answers from its
        // journal, kept as a member copy, and never acknowledges the epoch
        // again.
        let held_epoch = self
            .lease
            .held
            .as_ref()
            .map(|(l, _)| (l.epoch, l.config_version));
        let holds_rows = match held_epoch {
            // (Holding a continuation epoch is being alive under it: such a
            // node goes on acknowledging. A restarted one has no lease held
            // here, only the restored hold.)
            _ if self.lease.epoch_held() => false,
            Some((e, cv)) => e == epoch && config_version >= cv,
            None if self.lease.lost => false,
            None => match replica.journal_has_epoch_rows(epoch) {
                Some(held) => held,
                None => {
                    self.bk.seal_unreadable = true;
                    return None;
                }
            },
        };
        // The claimant read the lease of this node at this epoch.
        let own_key = key.holder == self.cfg.node_id && key.epoch == epoch;
        if holds_rows {
            // A renewal of ours has landed since the key the claimant read:
            // its claim CAS (on that key's tag) can no longer land. Sealing
            // would depose a holder for nothing, and leave its lease naming
            // a node that does not sequence. Refused; the claimant reads the
            // lease again and watches the new key.
            if own_key
                && self.lease.held.as_ref().is_some_and(|(l, _)| {
                    l.epoch == epoch
                        && l.holder_clock == key.holder_clock
                        && l.holder_wait_ms > key.holder_wait_ms
                })
            {
                self.stats.seal_tail_stale_key += 1;
                return None;
            }
            if !replica.backup_seal(epoch) {
                return None;
            }
            self.bk.sealed = self.bk.sealed.max(epoch);
            let first = replica.journal_acked_seq().unwrap_or(0) + 1;
            // (With the class each row was journaled under: an abandon queues
            // only what a lone node's replay would not.)
            let txs = replica.member_copy_put_journal(epoch, config_version, first)?;
            if !self.bk.member_epochs.contains(&epoch) {
                self.bk.member_epochs.push(epoch);
            }
            if own_key {
                self.note_sealer_key(now, key, replica);
            }
            self.stats.seal_tail_holder += 1;
            tracing::warn!(
                node = self.cfg.node_id,
                claimant = from,
                epoch,
                rows = txs.len(),
                "a claimant asked for this holder's tail: sealed its own epoch, acknowledging \
                 nothing of it again"
            );
            // Deposed by the claimant's seal: every parked answer aborts,
            // the recovery round strands the rows (the copy is what the
            // claimant and any later one is answered from).
            if self.lease.held.is_some() {
                self.deposed(now, from, epoch + 1, epoch, replica, out);
                self.nudge(now, out);
            }
        } else if let Some(role) = self.bk.role.filter(|r| r.epoch == epoch) {
            // 2. A backup with a role for `epoch`: seal it, answer the
            // contiguous tail (D8: any version at or above the role's).
            if config_version < role.config_version {
                return None;
            }
            if self.bk.sealed < epoch {
                if !replica.backup_seal(epoch) {
                    return None;
                }
                self.bk.sealed = epoch;
            }
            let Some((txs, acked)) = self.role_tail(epoch, replica) else {
                self.bk.seal_unreadable = true;
                return None;
            };
            // A claimant takes one tail as the whole: it asks another member.
            if from != self.cfg.node_id && self.tail_short(epoch) {
                return None;
            }
            self.stats.seal_tail_backup += 1;
            return Some((txs, acked));
        }
        // 3. A member copy of `epoch` (a sealed holder's, or one a later
        // claimant is told again): idempotent. Never while this node holds
        // that epoch: the copy lacks what it has answered since.
        if self.lease.epoch_hold() == Some(epoch) {
            return None;
        }
        // (A read error is no answer at all, not "nothing held".)
        match replica.member_copy_held(epoch) {
            None => {
                self.bk.seal_unreadable = true;
                return None;
            }
            Some(false) => return None,
            Some(true) => {}
        }
        let Some((_, txs)) = replica.member_copy(epoch) else {
            self.bk.seal_unreadable = true;
            return None;
        };
        let through = txs.iter().map(|t| t.last).max().unwrap_or(0);
        self.stats.seal_tail_member_copy += 1;
        // (A re-ask of the holder's own sealed epoch: this claimant's CAS
        // can land too, whichever key it read.)
        if own_key && self.bk.sealed >= epoch {
            self.note_sealer_key(now, key, replica);
        }
        Some((txs, through))
    }

    /// A claimant that read `key` of this node's own lease at an epoch this
    /// node sealed was answered: its claim CAS can land while the lease sits
    /// at `key` (`LeaseState::sealer_doomed`). Only the keys of the sealed
    /// epoch are kept.
    fn note_sealer_key(&mut self, now: Now, key: RenewalKey, replica: &dyn Replica) {
        // b677: a sealer answered for the epoch a deposition sealed: the
        // ordinary sealer rules decide the own claim, not the mark.
        self.clear_deposed_mark(key.epoch, replica);
        self.bk.sealer_at = now.wait;
        self.bk.sealer_keys.retain(|k| k.epoch == key.epoch);
        if !self.bk.sealer_keys.contains(&key) {
            self.bk.sealer_keys.push(key);
        }
    }

    /// ADR-51: what this node kept of `epoch`'s hold streams of the tenure
    /// `(holder, lease_epoch)` for a claimant that takes the tenure over,
    /// sealing those streams first (K4, per stream: after this node answers,
    /// it installs and acknowledges nothing more of them, so the set it
    /// reports is final). `epoch` is the stream epoch asked about: the
    /// tenure's own (`lease_epoch`), or the one a hold handed to a
    /// transferee journaled under (`lease_epoch + 1`).
    ///
    /// The evidence is the epoch rows whose recorded carrier is exactly the
    /// tenure ([`Replica::epochs_possibly_carrying`]): the streams `(e, s)`
    /// for every `s` among their members, at `lease_epoch` and
    /// `lease_epoch + 1`, are sealed here (not this node's own). The answer
    /// is the merge, by journal seq, of the role tail through its ack and
    /// the member copy (`epoch == lease_epoch` only) and the committed
    /// streamed copies of the asked epoch; an empty list means "I hold
    /// none". Refused while this node's own open epoch carries the tenure (a
    /// live hold: nothing is sealed), and behind a renewal this node saw
    /// after the claimant's key (its claim cannot land). `config_version` and
    /// `key` are of the lease body the claimant read: what is sealed is the
    /// tenure as of that body (ADR-118).
    pub(super) fn seal_kept_hold(
        &mut self,
        (holder, lease_epoch): (NodeId, Epoch),
        epoch: Epoch,
        (config_version, key): (u64, &RenewalKey),
        closed_hold: bool,
        replica: &dyn Replica,
    ) -> KeptSeal {
        let me = self.cfg.node_id;
        if !self.backup_sealed_known(replica) || !self.backup_role_known(replica) {
            self.bk.seal_unreadable = true;
            return KeptSeal::Unreadable;
        }
        if self.epoch.open
            && !closed_hold
            // ADR-99: a promised epoch may be active and carry it.
            && ((self.epoch.promised() && self.pr.epoch_members.contains(&holder))
                || self
                    .pr
                    .carried
                    .is_some_and(|c| c.node == holder && c.epoch == lease_epoch))
        {
            return KeptSeal::Refused(SealRefusal::EpochOpen);
        }
        if self.lease.last_seen.as_ref().is_some_and(|l| {
            l.holder == holder
                && l.epoch == lease_epoch
                && l.holder_clock == key.holder_clock
                && l.holder_wait_ms > key.holder_wait_ms
        }) {
            return KeptSeal::Refused(SealRefusal::StaleKey);
        }
        let rows = match replica.epochs_possibly_carrying(holder, lease_epoch) {
            Ok(rows) => rows,
            Err(_) => {
                self.bk.seal_unreadable = true;
                return KeptSeal::Unreadable;
            }
        };
        let members: BTreeSet<NodeId> = rows.iter().flatten().copied().collect();
        let sources: Vec<NodeId> = members
            .iter()
            .copied()
            .chain(std::iter::once(holder))
            .filter(|s| *s != me)
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let streams: Vec<(Epoch, NodeId)> = sources
            .iter()
            .flat_map(|s| [(lease_epoch, *s), (lease_epoch + 1, *s)])
            .collect();
        // The tenure is what is sealed, not its streams: the successor's own
        // tenure at `lease_epoch + 1` (the sealed holder's re-claim, or a
        // member's claim) shares the stream keys `(lease_epoch + 1, s)` and
        // must be acknowledged as any other.
        let tenure = (holder, lease_epoch);
        match self.seal_lease_tenure(tenure, (config_version, key), closed_hold, replica) {
            Some(true) => {}
            // (The engine joined an epoch that this core has not heard of.)
            Some(false) => return KeptSeal::Refused(SealRefusal::EpochOpen),
            None => {
                self.bk.seal_unreadable = true;
                return KeptSeal::Unreadable;
            }
        };
        let mut by_first: BTreeMap<u64, BackupTx> = BTreeMap::new();
        let mut unreadable = false;
        let mut add = |txs: Vec<BackupTx>| {
            for t in txs {
                by_first.entry(t.first).or_insert(t);
            }
        };
        if epoch == lease_epoch {
            if self
                .bk
                .role
                .is_some_and(|r| r.epoch == epoch && r.holder == holder)
            {
                match self.role_tail(epoch, replica) {
                    Some((tail, _)) => add(tail),
                    None => unreadable = true,
                }
            }
            match replica.member_copy_held(epoch) {
                Some(true) => match replica.member_copy(epoch) {
                    Some((_, txs)) => add(txs),
                    None => unreadable = true,
                },
                Some(false) => {}
                None => unreadable = true,
            }
        }
        let mut sealed: Vec<(Epoch, NodeId)> = Vec::new();
        for &(e, s) in &streams {
            match replica.kept_streamed(e, s) {
                Ok(txs) => {
                    if !txs.is_empty() {
                        sealed.push((e, s));
                    }
                    if e == epoch {
                        add(txs);
                    }
                }
                Err(_) => unreadable = true,
            }
        }
        if unreadable {
            self.bk.seal_unreadable = true;
            return KeptSeal::Unreadable;
        }
        let through = by_first.values().map(|t| t.last).max().unwrap_or(0);
        // The stored rows above one that this node lost go along, marked: another
        // node may have the lost one.
        let mut loose: Vec<u64> = Vec::new();
        if let Some(lacks) = self.tail_gap_of((holder, lease_epoch), epoch) {
            let Some(stored) = replica.backup_tail(epoch) else {
                self.bk.seal_unreadable = true;
                return KeptSeal::Unreadable;
            };
            for t in stored.into_iter().filter(|t| t.first >= lacks) {
                match by_first.get_mut(&t.first) {
                    None => {
                        loose.push(t.first);
                        by_first.insert(t.first, t);
                    }
                    Some(old) if old.records.is_empty() || t.records.is_empty() => {}
                    Some(old) if !old.same_change(&t) => {
                        self.stats.kept_diverged += 1;
                        tracing::error!(
                            node = me,
                            epoch,
                            first = t.first,
                            "this node has two different copies of one change: it does not answer \
                             the claim (operator: keep this node and its data folder, and report it)"
                        );
                        self.bk.seal_unreadable = true;
                        return KeptSeal::Unreadable;
                    }
                    Some(old) if t.tells_more_than(old) => *old = t,
                    Some(_) => {}
                }
            }
        }
        let txs: Vec<BackupTx> = by_first.into_values().collect();
        self.stats.seal_tail_kept += 1;
        let mut members = rows;
        members.iter_mut().for_each(|m| m.sort_unstable());
        KeptSeal::Held {
            txs,
            through,
            members,
            sealed,
            loose,
        }
    }

    /// Seal a lease tenure as of the body whose configuration version and key
    /// these are (ADR-118), on disk before it returns `Some(true)`: from then
    /// on no epoch that this node is in carries it. `Some(false)`: an epoch
    /// that it is in, or has promised to join, may; nothing is sealed, unless
    /// the claimant held that epoch's hold and closed it (`closed_hold`).
    /// `None`: the store failed.
    pub(super) fn seal_lease_tenure(
        &mut self,
        tenure: (NodeId, Epoch),
        (config_version, key): (u64, &RenewalKey),
        closed_hold: bool,
        replica: &dyn Replica,
    ) -> Option<bool> {
        // (After a fence, and for an older tenure whose tail the lease names, the version
        // is above that of every body of the sealed tenure, as each claim and each fence
        // adds one: no read of an old body ends the seal.)
        let body = LeaseBody {
            epoch: tenure.1,
            config_version,
            holder_wait_ms: key.holder_wait_ms,
        };
        let done = replica.seal_tenure(tenure.0, body, closed_hold);
        if done == Some(true) {
            let last = self.bk.sealed_tenures.entry(tenure).or_insert(body);
            *last = body.max(*last);
        }
        done
    }

    /// `SealTail`: a claimant of a lease by TTL asks for the tail of
    /// `epoch`. Answered in batches of `backup_batch_rows` from journal
    /// seq `from_seq`; the same answer every time (the seal is persisted).
    /// `kept` (ADR-51): the claimant takes the tenure `tenure` over and
    /// asks for the committed rows this node kept of its hold streams (see
    /// [`Self::seal_kept_hold`]).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn on_seal_tail(
        &mut self,
        now: Now,
        from: NodeId,
        req: OpId,
        (epoch, config_version, from_seq): (Epoch, u64, u64),
        key: RenewalKey,
        (kept, tenure, closed_hold): (bool, (NodeId, Epoch), bool),
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let reply = |held: bool,
                     empty: bool,
                     txs: Vec<BackupTx>,
                     through: u64,
                     next: Option<u64>,
                     kept_fields: KeptFields,
                     out: &mut Vec<Action>| {
            let KeptFields {
                members,
                sealed,
                refused,
                short,
                loose,
            } = kept_fields;
            out.push(Action::Send {
                to: from,
                msg: PeerMsg::SealedTail {
                    req,
                    epoch,
                    held,
                    empty,
                    txs,
                    through,
                    next,
                    members,
                    sealed,
                    refused,
                    short,
                    loose,
                },
            });
        };
        if kept {
            match self.seal_kept_hold(tenure, epoch, (config_version, &key), closed_hold, replica) {
                KeptSeal::Unreadable => {
                    // Not "I hold nothing": no answer (the claimant asks again).
                    self.bk.seal_unreadable = false;
                    self.stats.seal_tail_unreadable += 1;
                }
                KeptSeal::Refused(why) => {
                    match why {
                        SealRefusal::EpochOpen => self.stats.seal_kept_refused_epoch_open += 1,
                        SealRefusal::StaleKey => self.stats.seal_kept_refused_stale_key += 1,
                    }
                    reply(
                        false,
                        false,
                        Vec::new(),
                        0,
                        None,
                        KeptFields {
                            refused: Some(why),
                            ..Default::default()
                        },
                        out,
                    );
                }
                KeptSeal::Held {
                    txs,
                    through,
                    members,
                    sealed,
                    mut loose,
                } => {
                    let (batch, next) = batch_of(&txs, from_seq, self.cfg.backup_batch_rows.max(1));
                    loose.retain(|n| batch.iter().any(|t| t.first == *n));
                    let short = self.tail_gap_of(tenure, epoch);
                    reply(
                        true,
                        false,
                        batch,
                        through,
                        next,
                        KeptFields {
                            members,
                            sealed,
                            refused: None,
                            short,
                            loose,
                        },
                        out,
                    );
                }
            }
            return;
        }
        // (A plain request for this node's own tenure also reports the
        // members of the epochs that carried it: the holder's evidence is
        // the whole of it, ADR-51.)
        let evidence = |this: &mut Self| -> Option<Vec<Vec<NodeId>>> {
            if key.holder != this.cfg.node_id {
                return Some(Vec::new());
            }
            // (Unreadable is not "no epoch carried it": the claimant would
            // ask no member. No answer, as below.)
            let rows = replica.epochs_possibly_carrying(key.holder, epoch).ok();
            if rows.is_none() {
                this.stats.seal_tail_unreadable += 1;
            }
            rows
        };
        let stale_before = self.stats.seal_tail_stale_key;
        let Some((txs, through)) =
            self.seal_tail_hold(now, from, epoch, config_version, key, replica, out)
        else {
            if std::mem::take(&mut self.bk.seal_unreadable) {
                // Not "I hold nothing": nothing at all (the claimant asks
                // again, or another member answers).
                self.stats.seal_tail_unreadable += 1;
                return;
            }
            // A stale-key refusal is counted in `seal_tail_stale_key` only.
            if self.stats.seal_tail_stale_key == stale_before {
                self.stats.seal_tail_refused += 1;
            }
            let Some(members) = evidence(self) else {
                return;
            };
            let empty = self.holds_nothing_of(epoch, replica);
            if empty {
                self.stats.seal_tail_empty += 1;
            }
            // (A claimant is told why it gets no tail from here.)
            let short = self.tail_gap(epoch).filter(|_| !empty);
            reply(
                false,
                empty,
                Vec::new(),
                0,
                None,
                KeptFields {
                    members,
                    short,
                    ..Default::default()
                },
                out,
            );
            return;
        };
        let (batch, next) = batch_of(&txs, from_seq, self.cfg.backup_batch_rows.max(1));
        let Some(members) = evidence(self) else {
            return;
        };
        reply(
            true,
            false,
            batch,
            through,
            next,
            KeptFields {
                members,
                ..Default::default()
            },
            out,
        );
    }

    // ------------------------------------------------ the claimant's side

    /// Begin an attempt to fetch the tail of `prev`'s group (`Plan::FetchTail`):
    /// ask every source at once.
    pub(crate) fn begin_tail_fetch(
        &mut self,
        now: Now,
        prev: Lease,
        tag: LeaseTag,
        sources: Vec<(NodeId, Epoch, u64)>,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        self.open_group_wait(now, &prev, sources.iter().map(|s| s.0).collect());
        // The operator said the group is gone: no wait.
        if self.bk.abandon == Some(prev.renewal_key()) {
            self.claim_without_tail(now, prev, tag, replica, out);
            return;
        }
        if let Some(old) = self.bk.tf.take() {
            if let Some(t) = old.timer {
                self.cancel_timer(t, out);
            }
        }
        let prev_key = prev.renewal_key();
        let mut tf = TailFetch {
            prev,
            tag,
            asked: BTreeMap::new(),
            chosen: None,
            aside: None,
            timer: None,
            unproven: false,
            short: Vec::new(),
        };
        let round = self.op_id();
        let at = now.wait.plus(self.cfg.backup_takeover_ms.max(1));
        tf.timer = Some(self.set_timer_wait(at, Timer::JobRequestTimeout(round), out));
        self.bk.tf_round = Some(round);
        self.bk.tf = Some(tf);
        self.tail_fetch_phase();
        self.stats.tail_fetch_attempts += 1;
        for (node, epoch, config_version) in sources {
            if node == self.cfg.node_id {
                // This node's own copy (a member copy of the inherited
                // epoch, a role of it): asked in place.
                let own =
                    self.seal_tail_hold(now, node, epoch, config_version, prev_key, replica, out);
                // (Unreadable: not chosen; the other members are asked.)
                let unreadable = std::mem::take(&mut self.bk.seal_unreadable);
                if own.is_none() && (unreadable || !self.holds_nothing_of(epoch, replica)) {
                    if let Some(tf) = self.bk.tf.as_mut() {
                        tf.unproven = true;
                    }
                }
                let short = self.tail_gap(epoch);
                if let Some((txs, through)) = own {
                    if let Some(w) = self.bk.group_wait.as_mut() {
                        w.answered.push(node);
                    }
                    if let Some(n) = short {
                        if let Some(tf) = self.bk.tf.as_mut() {
                            tf.short.push((node, epoch, n));
                        }
                        continue;
                    }
                    let answer = Chosen {
                        node,
                        epoch,
                        config_version,
                        req: OpId(0),
                        txs,
                        through,
                    };
                    if self.tail_answer(answer, None) {
                        self.tail_fetch_next(now, None, replica, out);
                        return;
                    }
                }
                continue;
            }
            let req = self.op_id();
            if let Some(tf) = self.bk.tf.as_mut() {
                tf.asked.insert(req, (node, epoch, config_version));
            }
            out.push(Action::Send {
                to: node,
                msg: PeerMsg::SealTail {
                    req,
                    epoch,
                    config_version,
                    from: 0,
                    key: prev_key,
                    kept: false,
                    tenure: (0, 0),
                    closed_hold: false,
                },
            });
        }
        self.tail_fetch_if_proved_empty(now, replica, out);
    }

    /// A member's first answer with a tail: whether it is chosen, as the first one is
    /// unless a copy was in doubt when an attempt last ended. Then the answer from that
    /// copy is set aside while another may come, and an older tail is not taken past rows
    /// that the holder is known to have of its own epoch.
    pub(super) fn tail_answer(&mut self, answer: Chosen, next: Option<u64>) -> bool {
        let Some(tf) = self.bk.tf.as_mut() else {
            return false;
        };
        // (A lease read may have ended the wait while the attempt is out.)
        let wait = self.bk.group_wait.as_ref();
        if let Some(doubt) = wait.and_then(|w| w.in_doubt.as_ref()) {
            // (This node's own copy comes before the others are asked.)
            let others = !tf.asked.is_empty() || answer.node == self.cfg.node_id;
            if others && (doubt.node, doubt.epoch) == (answer.node, answer.epoch) {
                tf.unproven = true;
                tf.aside = Some((answer, next));
                return false;
            }
            if doubt.epoch == tf.prev.epoch && answer.epoch < tf.prev.epoch {
                tf.unproven = true;
                return false;
            }
        }
        tf.asked.clear();
        tf.chosen = Some(answer);
        true
    }

    /// The attempt can bring nothing more: go on with the answer set aside, if there is one
    /// (the copy may be sound by now; if not, the attempt ends).
    fn tail_fetch_take_aside(
        &mut self,
        now: Now,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) -> bool {
        let Some(tf) = self.bk.tf.as_mut().filter(|tf| tf.chosen.is_none()) else {
            return false;
        };
        let Some((answer, next)) = tf.aside.take() else {
            return false;
        };
        tf.asked.clear();
        tf.chosen = Some(answer);
        if let Some(w) = self.bk.group_wait.as_mut() {
            w.silent = w.without_answered(&w.sources);
        }
        self.tail_fetch_next(now, next, replica, out);
        true
    }

    /// Plan 46 M0.3 (G): every source of this attempt answered, none holds
    /// a row of the epoch it was asked for, and each proved it (`empty`: no
    /// journal row, role, tail or member copy of it, and no lease to
    /// acknowledge more under). Write-all puts every row the group
    /// acknowledged on each member, so the tail is complete, and empty: the
    /// claim goes on at once, as with a member that answered `held` with no
    /// rows, instead of waiting out its window for an answer no member can
    /// give (`backup-crash` 24: the holder restarted with nothing of its
    /// epoch unshipped, every member refused, and the claim waited the
    /// whole settle window out). A source that said nothing, failed, or
    /// refused without proof (`unproven`) keeps the wait, unless an answer was set aside
    /// for this moment.
    fn tail_fetch_if_proved_empty(
        &mut self,
        now: Now,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let Some(tf) = self.bk.tf.as_ref() else {
            return;
        };
        if tf.chosen.is_some() || !tf.asked.is_empty() {
            return;
        }
        if tf.unproven {
            self.tail_fetch_take_aside(now, replica, out);
            return;
        }
        // Nobody else has a row, and this node has some above the one it lacks: it may
        // have acknowledged them. The claim does not go on without them.
        if !tf.short.is_empty() {
            return;
        }
        let ch = Chosen {
            node: tf.prev.holder,
            epoch: tf.prev.epoch,
            config_version: tf.prev.config_version,
            req: OpId(0),
            txs: Vec::new(),
            through: 0,
        };
        self.stats.tail_fetch_proved_empty += 1;
        tracing::info!(
            node = self.cfg.node_id,
            epoch = ch.epoch,
            "every member of the lease's group holds nothing of its tail: the claim goes on"
        );
        self.tail_fetch_complete(now, ch, true, replica, out);
    }

    /// A member answered a `SealTail` of this claim.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn on_sealed_tail(
        &mut self,
        now: Now,
        from: NodeId,
        req: OpId,
        epoch: Epoch,
        (held, empty): (bool, bool),
        (txs, through, next): (Vec<BackupTx>, u64, Option<u64>),
        kept: KeptFields,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        if self.bk.kept.is_some() {
            self.on_kept_sealed_tail(
                now,
                from,
                req,
                epoch,
                (held, empty),
                (txs, through, next),
                kept,
                replica,
                out,
            );
            return;
        }
        let Some(tf) = self.bk.tf.as_mut() else {
            return;
        };
        match tf.chosen.as_mut() {
            // A batch of the member being pulled from.
            Some(ch) => {
                if ch.req != req || ch.node != from || ch.epoch != epoch {
                    // A late first answer of another member: the tail is
                    // already coming from the first.
                    return;
                }
                if !held {
                    // The member lost it between batches: the attempt ends
                    // and starts over.
                    self.end_tail_fetch_attempt(now, replica, out);
                    return;
                }
                ch.txs.extend(txs);
                ch.through = ch.through.max(through);
            }
            // A first answer.
            None => {
                let Some((node, e, config_version)) = tf.asked.remove(&req) else {
                    return;
                };
                if let Some(w) = self.bk.group_wait.as_mut() {
                    if node == from && !tf.asked.values().any(|(n, ..)| *n == node) {
                        w.answered.push(node);
                    }
                }
                if node != from || e != epoch || !held {
                    // Not a member that holds it: the others may; when
                    // none does the attempt ends at its timer — unless
                    // every source proved it holds nothing (plan 46 M0.3
                    // G): the answer must be the asked member's, about the
                    // epoch it was asked for.
                    if node != from || e != epoch || !empty {
                        tf.unproven = true;
                    }
                    if let Some(n) = kept.short.filter(|_| node == from && e == epoch) {
                        tf.short.push((node, epoch, n));
                    }
                    // (An answer that is neither a tail nor "nothing" is a
                    // refusal; another member may still hand the tail over.)
                    if node == from && e == epoch && !held && !empty {
                        self.note_group_refusal(node);
                    }
                    self.tail_fetch_if_proved_empty(now, replica, out);
                    return;
                }
                let answer = Chosen {
                    node,
                    epoch,
                    config_version,
                    req,
                    txs,
                    through,
                };
                if !self.tail_answer(answer, next) {
                    self.tail_fetch_if_proved_empty(now, replica, out);
                    return;
                }
            }
        }
        self.tail_fetch_next(now, next, replica, out);
    }

    /// Pull the next batch of the chosen member (in a window of its own), or
    /// finish.
    fn tail_fetch_next(
        &mut self,
        now: Now,
        next: Option<u64>,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        match next {
            Some(from_seq) => {
                if self.bk.tf.as_ref().is_none_or(|t| t.chosen.is_none()) {
                    return;
                }
                // A member that answers is no member that is gone: each
                // batch it is asked for gets a window of its own. The
                // attempt's one window, armed when it began, ended the pull
                // of any tail longer than one window's batches and started
                // it over from the first, every attempt, with the member
                // answering all along (a wait no member's return ends).
                let old = self.bk.tf.as_mut().and_then(|t| t.timer.take());
                if let Some(t) = old {
                    self.cancel_timer(t, out);
                }
                let round = self.op_id();
                let at = now.wait.plus(self.cfg.backup_takeover_ms.max(1));
                let timer = self.set_timer_wait(at, Timer::JobRequestTimeout(round), out);
                self.bk.tf_round = Some(round);
                let req = self.op_id();
                let Some(tf) = self.bk.tf.as_mut() else {
                    return;
                };
                tf.timer = Some(timer);
                let key = tf.prev.renewal_key();
                let Some(ch) = tf.chosen.as_mut() else {
                    return;
                };
                ch.req = req;
                out.push(Action::Send {
                    to: ch.node,
                    msg: PeerMsg::SealTail {
                        req,
                        epoch: ch.epoch,
                        config_version: ch.config_version,
                        from: from_seq,
                        key,
                        kept: false,
                        tenure: (0, 0),
                        closed_hold: false,
                    },
                });
            }
            None => {
                let Some(ch) = self.bk.tf.as_mut().and_then(|t| t.chosen.take()) else {
                    return;
                };
                self.tail_fetch_complete(now, ch, false, replica, out);
            }
        }
    }

    /// No answer from this member (it is simply not one that answered). The
    /// attempt ends at its timer, or at once when no ask is left outstanding
    /// and nothing more can arrive (see the comments below).
    pub(crate) fn on_tail_fetch_failed(
        &mut self,
        now: Now,
        req: OpId,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) -> bool {
        if self.on_kept_failed(req) {
            // The last source failed: nothing is outstanding, so the window
            // can bring nothing, except a slack read still out (it can finish
            // the fetch from the answers in, `kept_complete`). An abandoned
            // fetch keeps its window. The end is the window's own (never a
            // finish), so the attempt ends unacquired and retries paced.
            if self.bk.kept.as_ref().is_some_and(|k| {
                k.asked.is_empty()
                    && !k.abandon
                    && (k.slack.is_some() || self.cfg.kept_fetch_skipped)
            }) {
                self.end_tail_fetch_attempt(now, replica, out);
            }
            return true;
        }
        let Some(tf) = self.bk.tf.as_mut() else {
            return false;
        };
        if tf.asked.remove(&req).is_some() {
            // Not an answer: the fetch is unproven. With no ask left and no
            // member being pulled from, the timer can bring nothing: end now.
            tf.unproven = true;
            if tf.asked.is_empty()
                && tf.chosen.is_none()
                && !self.tail_fetch_take_aside(now, replica, out)
            {
                self.end_tail_fetch_attempt(now, replica, out);
            }
            return true;
        }
        if tf.chosen.as_ref().is_some_and(|c| c.req == req) {
            // The member we pulled from went quiet between batches.
            self.end_tail_fetch_attempt(now, replica, out);
            return true;
        }
        false
    }

    /// The attempt's timer ran out (or its chosen member failed): end it.
    /// The ops behind the acquisition retry, and the next attempt asks
    /// again (the lease may have changed).
    pub(crate) fn on_tail_fetch_timer(
        &mut self,
        now: Now,
        req: OpId,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) -> bool {
        if self.bk.tf_round != Some(req) {
            return false;
        }
        if self.bk.kept.is_some() {
            self.bk.tf_round = None;
            self.on_kept_window_ended(now, replica, out);
            return true;
        }
        if self.bk.kept_roster_wait.take().is_some() {
            // No roster read arrived in the window: the attempt ends and the
            // ops behind the claim retry.
            self.bk.tf_round = None;
            self.end_tail_fetch_attempt(now, replica, out);
            return true;
        }
        self.bk.tf_round = None;
        if let Some(tf) = self.bk.tf.as_mut() {
            tf.timer = None;
        }
        if !self.tail_fetch_take_aside(now, replica, out) {
            self.end_tail_fetch_attempt(now, replica, out);
        }
        true
    }

    /// The claim's attempt ends, and these nodes (`short`) lost a change that nobody has
    /// handed over: `status` says so.
    fn note_gap_wait(&mut self, prev: &Lease, short: &[(NodeId, Epoch, u64)]) {
        let Some(w) = self.bk.group_wait.as_mut().filter(|_| !short.is_empty()) else {
            return;
        };
        let lacking: BTreeSet<(Epoch, u64)> = short.iter().map(|(_, e, n)| (*e, *n)).collect();
        let keepers: BTreeSet<NodeId> = short.iter().map(|(node, ..)| *node).collect();
        let lacking = lacking.into_iter().collect();
        w.note_gap(
            self.cfg.node_id,
            prev,
            lacking,
            keepers.into_iter().collect(),
        );
        self.stats.backup_gap_waits += 1;
        self.stats.backup_gap_stuck += u64::from(w.gap_stuck());
    }

    pub(super) fn end_tail_fetch_attempt(
        &mut self,
        now: Now,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let asked = self.bk.tf.is_some() || self.bk.kept.is_some();
        if let Some(tf) = self.bk.tf.take() {
            if let Some(t) = tf.timer {
                self.cancel_timer(t, out);
            }
            if tf.chosen.is_none() {
                self.note_gap_wait(&tf.prev, &tf.short);
            }
        }
        if let Some(k) = self.bk.kept.take() {
            if let Some(t) = k.timer {
                self.cancel_timer(t, out);
            }
            self.note_gap_wait(&k.prev, &Self::kept_short(&k, replica));
        }
        if let Some((_, t)) = self.bk.kept_roster_wait.take() {
            self.cancel_timer(t, out);
        }
        self.bk.tf_round = None;
        if let Some(w) = self.bk.group_wait.as_mut() {
            if !std::mem::take(&mut w.gap_seen) && asked {
                w.gap = None;
            }
            w.silent = w.without_answered(&w.sources);
            w.asked_at = now.wait;
            let waited = now.wait.since(w.since).max(0) as u64;
            if now.wait.since(w.warned) >= WARN_EVERY_MS as i64 || w.warned == w.since {
                w.warned = now.wait;
                tracing::warn!(
                    node = self.cfg.node_id,
                    epoch = w.epoch,
                    sources = ?w.sources,
                    waited_ms = waited,
                    "the claim of the lease waits for the tail of its group: {}",
                    w.advice()
                );
            } else {
                tracing::debug!(
                    node = self.cfg.node_id,
                    epoch = w.epoch,
                    waited_ms = waited,
                    "still waiting for the tail of the lease's group"
                );
            }
            self.stats.tail_fetch_wait_ms_total += self.cfg.backup_takeover_ms;
        }
        // Retry no later than the next window.
        self.acquire_retry_hint = Some(now.wait.plus(self.cfg.backup_takeover_ms.max(1)));
        self.end_acquire_attempt(now, replica, out);
    }

    /// Every batch is in: write the tail as a sealed backup's, and go on
    /// with the claim as a takeover that carries it. `proved_empty` (plan 46
    /// M0.3 G): no member sealed anything, so this node does not seal the
    /// epoch either: the holder may still win its own re-adoption CAS at the
    /// same epoch, and a seal here would refuse its backup stream for that
    /// whole tenure (the role is still written: the marker names the epoch).
    pub(super) fn tail_fetch_complete(
        &mut self,
        now: Now,
        ch: Chosen,
        proved_empty: bool,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let Some(tf) = self.bk.tf.take() else {
            return;
        };
        if let Some(t) = tf.timer {
            self.cancel_timer(t, out);
        }
        self.bk.tf_round = None;
        let prev = tf.prev;
        // The tail is written only if it holds contiguously to its tip, which
        // the store decides in the append's own transaction (its merge of
        // holes and late copies included): a gap writes nothing, as a role
        // and a tail left behind would answer a later claimant truncated at
        // the gap. The attempt ends in every build (integrity over
        // availability); the holder's copy still has the rows.
        if !self.adopt_tail("fetched", ch.epoch, &ch.txs, replica) {
            if let Some(w) = self.bk.group_wait.as_mut() {
                w.in_doubt = InDoubt::of(ch.node, ch.epoch, &ch.txs);
            }
            self.end_acquire_attempt(now, replica, out);
            return;
        }
        let role = BackupRole {
            holder: prev.holder,
            epoch: ch.epoch,
            config_version: ch.config_version,
        };
        if let Err(error) = replica.set_backup_role(role) {
            tracing::error!(node = self.cfg.node_id, %error, "the fetched tail's role could not be persisted: the claim ends");
            self.end_acquire_attempt(now, replica, out);
            return;
        }
        if !proved_empty {
            if !replica.backup_seal(ch.epoch) {
                self.end_acquire_attempt(now, replica, out);
                return;
            }
            self.bk.sealed = self.bk.sealed.max(ch.epoch);
        }
        let short = self.tail_short(ch.epoch);
        self.bk.role = Some(role);
        if short {
            // The stored rows above the gap count only if what was fetched fills it.
            // (The lease names the tail as fetched. If they count, the gate ships them
            // as well; nobody had been answered for them, as that member lacks them.)
            self.bk.hold = super::backup::HoldProof::Unproven;
            self.bk.past_gap = 0;
            self.prove_hold(ch.epoch, true, replica);
        } else {
            self.adopt_hold(ch.epoch, replica);
        }
        // The members of the old group: who held the tail a later claimant
        // may ask; this node's copy outlives the fetch.
        let mut members: Vec<NodeId> = match &prev.inherited_tail {
            Some(t) if t.epoch == ch.epoch && prev.epoch != ch.epoch => t.members.clone(),
            // A tail of the lease's own epoch (`own_group_tail`): the group
            // it names holds the rows as well as whoever the lease lists.
            Some(t) if t.epoch == ch.epoch => std::iter::once(prev.holder)
                .chain(prev.backups.iter().copied())
                .chain(t.members.iter().copied())
                .collect(),
            _ => std::iter::once(prev.holder)
                .chain(prev.backups.iter().copied())
                .collect(),
        };
        members.push(self.cfg.node_id);
        members.sort_unstable();
        members.dedup();
        self.bk.fetched = vec![FetchedTail {
            epoch: ch.epoch,
            config_version: ch.config_version,
            members,
            through: ch.through,
            kept_owner: None,
        }];
        self.stats.tail_fetches += 1;
        if prev.inherited_tail.is_some() {
            self.stats.inherited_tail_fetches += 1;
        }
        if let Some(w) = self.bk.group_wait.take() {
            tracing::info!(
                node = self.cfg.node_id,
                epoch = ch.epoch,
                from = ch.node,
                rows = ch.txs.len(),
                waited_ms = now.wait.since(w.since).max(0),
                "fetched the sealed tail of the lease's group: the claim carries it"
            );
        }
        self.claim_with_tail(now, prev, tf.tag, replica, out);
    }

    /// The operator abandoned the group: the claim goes on without a tail
    /// (and says so in its marker).
    fn claim_without_tail(
        &mut self,
        now: Now,
        prev: Lease,
        tag: LeaseTag,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        self.bk.abandon = None;
        self.bk.abandoned_claim = Some(prev.epoch);
        self.bk.group_wait = None;
        self.stats.groups_abandoned += 1;
        tracing::warn!(
            node = self.cfg.node_id,
            epoch = prev.epoch,
            "the operator abandoned the group of the lease: claiming it without its tail"
        );
        self.claim_with_tail(now, prev, tag, replica, out);
    }

    /// `Control::Abandon` (plan 46 M1.3 step 13, Q5): `Epoch(e)` is valid
    /// while a claim waits for `e`'s group and none of its members has
    /// answered (a lease claim's wait for a backup group's tail: no stream,
    /// no read delegations of a holder to recall; the claim's own takeover
    /// quarantine covers the old holder's grants). `Gen` and `Node` abandon
    /// delegation streams ([`Core::on_control_abandon_streams`]).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn on_control_abandon(
        &mut self,
        now: Now,
        op: OpId,
        target: crate::event::AbandonTarget,
        force: bool,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        use crate::event::AbandonTarget;
        let epoch = match target {
            AbandonTarget::Epoch(e) => e,
            AbandonTarget::Gen(g) => {
                use super::delegate::AbandonSel;
                self.on_control_abandon_streams(now, op, AbandonSel::Gen(g), force, replica, out);
                return;
            }
            AbandonTarget::Node { node, gen } => {
                use super::delegate::AbandonSel;
                self.on_control_abandon_streams(
                    now,
                    op,
                    AbandonSel::Node(node, gen),
                    force,
                    replica,
                    out,
                );
                return;
            }
        };
        let waiting = self.bk.group_wait.as_ref().map(|w| w.epoch);
        let chosen = self.bk.tf.as_ref().is_some_and(|t| t.chosen.is_some());
        // ADR-51: a kept fetch is abandoned by the lease epoch it waits for
        // (`waiting_for_group.epoch`) or by the tenure epoch whose rows it
        // collects, even after some sources answered: the claim goes on with
        // what answered.
        let kept_epoch = self.bk.group_wait.as_ref().and_then(|w| w.kept);
        let result = if (waiting != Some(epoch) && kept_epoch != Some(epoch)) || chosen {
            Err(format!("not waiting for epoch {epoch}'s group"))
        } else {
            Ok(crate::action::ControlOk::Text(format!(
                "abandoning the group of epoch {epoch} (this can give up acknowledged changes of \
                 nodes that come back: look at `status` on all nodes before you do it anywhere \
                 else): the waiting claim goes on without its tail; \
                 changes only its members had, answered ones too, are lost (those that a node still \
                 has run again as new changes; until then a program reads without them, under a \
                 file lock too)"
            )))
        };
        let ok = result.is_ok();
        out.push(Action::ControlDone { op, result });
        if !ok {
            return;
        }
        if self.bk.kept.is_some() {
            self.kept_abandon_now(now, force, replica, out);
            return;
        }
        self.bk.kept_force |= force && kept_epoch == Some(epoch);
        self.bk.abandon = self.bk.group_wait.as_ref().map(|w| w.key);
        match self.bk.tf.take() {
            // An attempt is out: its claim goes on at once.
            Some(tf) => {
                if let Some(t) = tf.timer {
                    self.cancel_timer(t, out);
                }
                self.bk.tf_round = None;
                self.claim_without_tail(now, tf.prev, tf.tag, replica, out);
            }
            // Between attempts: the next one claims.
            None => self.acquire_retry_hint = Some(now.wait),
        }
    }

    // ------------------------------------------------ the claim's tail

    /// The tail this claim will re-ship, as the lease its CAS writes names
    /// it (`Lease::inherited_tail`): until the log carries the re-shipped
    /// rows, the old group's members keep their copies and a later claimant
    /// of this lease fetches from them (D2). `None`: nothing to re-ship.
    pub(crate) fn tail_to_inherit(
        &self,
        prev: &Lease,
        replica: &dyn Replica,
    ) -> Option<InheritedTail> {
        // (Unreadable: as if it carried rows, so the lease names the tail
        // and a later claimant fetches it from the members.)
        let carried = |epoch: Epoch| {
            replica
                .backup_tail(epoch)
                .is_none_or(|tail| tail.iter().any(|t| !t.records.is_empty()))
        };
        if let Some(f) = self.bk.fetched.iter().find(|f| carried(f.epoch)) {
            return Some(InheritedTail {
                epoch: f.epoch,
                config_version: f.config_version,
                members: f.members.clone(),
                through: f.through,
                kept: f.kept_owner.is_some(),
                holder: f.kept_owner.unwrap_or(0),
            });
        }
        let role = self
            .bk
            .role
            .filter(|r| r.epoch == prev.epoch && r.holder == prev.holder && carried(r.epoch))?;
        let mut members: Vec<NodeId> = std::iter::once(prev.holder)
            .chain(prev.backups.iter().copied())
            .chain(std::iter::once(self.cfg.node_id))
            .collect();
        members.sort_unstable();
        members.dedup();
        Some(InheritedTail {
            epoch: role.epoch,
            config_version: prev.config_version,
            members,
            through: self.bk.acked,
            kept: false,
            holder: 0,
        })
    }

    /// A self-sealed holder's re-claim of a lease that lists no backup, and
    /// that inherited a tail of an older epoch, or of its own epoch (a
    /// re-adoption named the group `own_group_tail` found), the log does not
    /// carry yet:
    /// the rows of that older group are re-shipped by this tenure (they are
    /// in the member copy the claim takes), but held by that group's members
    /// as well. The claim keeps naming it, with this node among the
    /// members, as the unsealed re-adoption does; `own` (this tenure's copy
    /// alone, `[me]`) would drop the group while the rows are unshipped, and
    /// a loss of this node would lose acknowledged rows the older members
    /// still hold. With listed backups `own` is right: they were streamed
    /// the whole unshipped journal.
    pub(crate) fn keep_older_group(
        &self,
        prev: &Lease,
        own: Box<InheritedTail>,
    ) -> Box<InheritedTail> {
        let me = self.cfg.node_id;
        let Some(older) = prev
            .inherited_tail
            .as_ref()
            .filter(|t| t.epoch <= prev.epoch)
            .filter(|_| {
                prev.holder == me
                    && !prev.released
                    && self.bk.sealed >= prev.epoch
                    && prev.backups.is_empty()
            })
        else {
            return own;
        };
        let mut kept: InheritedTail = (**older).clone();
        kept.members.push(me);
        kept.members.extend(own.members.iter().copied());
        kept.members.sort_unstable();
        kept.members.dedup();
        if kept.epoch == own.epoch {
            // (A re-adoption named this epoch's own group, and `own` is its
            // member copy: the group's members and the larger tip stay.)
            kept.through = kept.through.max(own.through);
        }
        Box::new(kept)
    }

    /// The tail of this node's backup role, an epoch below `below`, if the
    /// log does not carry it, with its contiguous hold. A gate with no tail to
    /// re-ship takes this one: its marker would say that there is none, and
    /// every copy of the rows would go. (Rows stored without a role lie above
    /// a gap, `drop_ended_tail`: no gate re-ships them past it.) `None`:
    /// unreadable, the claim ends.
    pub(crate) fn stored_tail(
        &mut self,
        below: Epoch,
        replica: &dyn Replica,
    ) -> Option<Vec<(Epoch, u64)>> {
        if !self.backup_role_known(replica) {
            return None;
        }
        let Some(role) = self.bk.role.filter(|r| r.epoch < below) else {
            return Some(Vec::new());
        };
        match replica.tail_owed(role.epoch) {
            Ok(true) => {}
            Ok(false) => return Some(Vec::new()),
            Err(error) => {
                tracing::error!(node = self.cfg.node_id, %error, "the stored tail could not be read: the claim ends");
                return None;
            }
        }
        let hold = self.gate_hold(role.epoch, replica);
        Some(
            (hold > 0)
                .then_some((role.epoch, hold))
                .into_iter()
                .collect(),
        )
    }

    /// `prev` is this node's own lease, and this node sealed its epoch.
    pub(crate) fn sealed_own_lease(&self, prev: &Lease) -> bool {
        prev.holder == self.cfg.node_id && !prev.released && self.bk.sealed >= prev.epoch
    }

    /// Whether this node's member copy of `epoch` has rows (unreadable: as if it
    /// had some; the claim ends at it, `prepare_tail_for_claim`).
    pub(crate) fn own_copy_has_rows(&self, epoch: Epoch, replica: &dyn Replica) -> bool {
        match replica.member_copy_held(epoch) {
            Some(false) => false,
            Some(true) => replica
                .member_copy(epoch)
                .is_none_or(|(_, txs)| !txs.is_empty()),
            None => true,
        }
    }

    /// The log is proved to carry the tail `t` that a lease names.
    pub(crate) fn tail_in_log(t: &InheritedTail, replica: &dyn Replica) -> bool {
        t.through > 0
            && replica
                .log_carries_through(t.epoch, t.through)
                .unwrap_or(false)
    }

    /// The tail a claim of `prev` names that re-ships neither a fetched one
    /// nor an own copy. A lease of this node keeps naming the older tail that
    /// it named, unless the log is proved to carry it: the claim that
    /// inherited it may have ended before its upload (named without need, it
    /// costs a later claimant a question). Any other tail that is still
    /// `stored` here is named too.
    pub(crate) fn unshipped_tail(
        &self,
        prev: &Lease,
        stored: Option<(Epoch, u64)>,
        replica: &dyn Replica,
    ) -> Option<InheritedTail> {
        let me = self.cfg.node_id;
        if prev.released || prev.holder == 0 {
            return None;
        }
        // (Asked, and nobody had a row of it: it is gone. A fetch says so by a
        // tail of its epoch, or by an empty one if every member proved that it
        // has none. This node's own copy of its epoch, which `fetched` holds
        // too, asked nobody.)
        let asked = |t: &InheritedTail| {
            self.bk.kept_ready == Some(prev.renewal_key())
                || self
                    .bk
                    .fetched
                    .iter()
                    .any(|f| f.epoch == t.epoch || f.through == 0)
        };
        let older = prev
            .inherited_tail
            .as_deref()
            .filter(|t| prev.holder == me && !asked(t) && !Self::tail_in_log(t, replica));
        if let Some(older) = older {
            let mut tail = older.clone();
            if !tail.members.contains(&me) {
                tail.members.push(me);
                tail.members.sort_unstable();
            }
            return Some(tail);
        }
        let (epoch, through) = stored?;
        Some(InheritedTail {
            epoch,
            config_version: prev.config_version,
            members: vec![me],
            through,
            kept: true,
            holder: self.bk.role.map_or(prev.holder, |r| r.holder),
        })
    }

    /// A re-adoption of this node's own `Backup` lease (a restart, or a CAS
    /// whose reply was lost): the configuration its CAS writes lists no
    /// backup (`granted_lease`), but the rows its tenure acknowledged and
    /// has not shipped are held by this disk and by every backup `prev`
    /// lists (write-all, C1-1). The lease names that group until the log
    /// carries them (D2, `clear_covered_tail`), so that a TTL claimant of
    /// the re-adopted lease fetches them (from a backup, if this node is
    /// gone) and does not claim a `Local` lease at once without them.
    pub(crate) fn own_group_tail(
        &self,
        prev: &Lease,
        replica: &dyn Replica,
    ) -> Option<InheritedTail> {
        if prev.ack_policy != AckPolicy::Backup
            || prev.backups.is_empty()
            // (Unreadable: as if it held rows, so the group's tail is
            // fetched rather than given up.)
            || !replica.journal_has_epoch_rows(prev.epoch).unwrap_or(true)
        {
            return None;
        }
        let mut members: Vec<NodeId> = std::iter::once(prev.holder)
            .chain(prev.backups.iter().copied())
            .collect();
        members.sort_unstable();
        members.dedup();
        Some(InheritedTail {
            epoch: prev.epoch,
            config_version: prev.config_version,
            members,
            through: replica.journal_tip(),
            kept: false,
            holder: 0,
        })
    }

    /// Whether a claim of `prev` would carry this node's backup tail, though
    /// that has a gap (the claim's log is at the head).
    pub(crate) fn own_tail_short(&mut self, prev: &Lease, replica: &dyn Replica) -> bool {
        // (Settled by an abandon, or by another member's tail: the claim goes on.)
        let asked = self.bk.fetched.iter().any(|f| f.epoch == prev.epoch);
        let settled = asked || self.bk.abandoned_claim.is_some();
        if prev.released || settled || !self.hold_known_for_claim(replica) {
            return false;
        }
        self.tail_gap_of((prev.holder, prev.epoch), prev.epoch)
            .is_some()
    }

    /// Before a claim's CAS: a listed backup that claims at the lease's
    /// expiry seals its role first (it takes the tail it holds, and its
    /// group commits nothing more of the epoch); a self-sealed holder
    /// re-claims with its own member copy as the tail (D7). `false`: could
    /// not (the seal or the copy did not persist): the claim ends.
    pub(crate) fn prepare_tail_for_claim(&mut self, prev: &Lease, replica: &dyn Replica) -> bool {
        if !self.backup_sealed_known(replica) || !self.backup_role_known(replica) {
            return false;
        }
        // (Nor by a claim that cannot say how far the tail reaches: its marker
        // would drop the acknowledged rows past what it names.)
        if !self.hold_known_for_claim(replica) {
            tracing::warn!(
                node = self.cfg.node_id,
                epoch = prev.epoch,
                "this node's backup tail could not be read: the claim ends"
            );
            return false;
        }
        let me = self.cfg.node_id;
        if prev.holder == me && self.bk.sealed >= prev.epoch {
            // Self-sealed: the copy of the epoch is the tail.
            if self.bk.fetched.iter().any(|f| f.epoch == prev.epoch) {
                return true;
            }
            // (A store read error is not "no copy": a claim that took it for
            // one would name no tail of the epoch, and the rows this node
            // acknowledged in it would be dropped or left in copies no lease
            // names. Only a read that says "none held" lets the claim go on.)
            match replica.member_copy_held(prev.epoch) {
                None => {
                    tracing::error!(
                        node = me,
                        epoch = prev.epoch,
                        "the member copy could not be read: the claim ends"
                    );
                    return false;
                }
                Some(false) => return true,
                Some(true) => {}
            }
            let Some((cv, txs)) = replica.member_copy(prev.epoch) else {
                tracing::error!(
                    node = me,
                    epoch = prev.epoch,
                    "a held member copy could not be read: the claim ends"
                );
                return false;
            };
            if !txs.is_empty() {
                // A gap in the copy ends the claim (integrity over
                // availability, as `reship_failed` and `TailDiverged` do):
                // the marker's `through` would stop below the rows past the
                // gap and drop them, answered ones included. The store
                // decides it in the append's own transaction and writes
                // nothing on a gap: a role or tail left behind would answer
                // a later claimant's `SealTail` truncated at the gap. The
                // copy keeps the rows; a claimant that takes it as its
                // source is answered from it (the gap and the tip) and ends
                // the same way.
                let last = self.bk.own_copy_wait.take();
                if !self.adopt_tail("member copy", prev.epoch, &txs, replica) {
                    let since = last.filter(|w| w.key == prev.renewal_key());
                    let since = since.map_or(self.clk.wait, |w| w.since);
                    self.bk.own_copy_wait =
                        InDoubt::of(me, prev.epoch, &txs).map(|doubt| GroupWait {
                            in_doubt: Some(doubt),
                            since,
                            ..GroupWait::new(self.clk, prev, me)
                        });
                    return false;
                }
                let role = BackupRole {
                    holder: me,
                    epoch: prev.epoch,
                    config_version: cv,
                };
                if let Err(error) = replica.set_backup_role(role) {
                    tracing::error!(node = me, %error, "the member copy's role could not be persisted: the claim ends");
                    return false;
                }
                self.bk.role = Some(role);
                self.adopt_hold(prev.epoch, replica);
                let mut members: Vec<NodeId> = prev.backups.clone();
                members.push(me);
                members.sort_unstable();
                members.dedup();
                self.bk.fetched = vec![FetchedTail {
                    epoch: prev.epoch,
                    config_version: cv,
                    members,
                    through: txs.iter().map(|t| t.last).max().unwrap_or(0),
                    kept_owner: None,
                }];
            }
            return true;
        }
        // (A released lease's holder flushed everything: no group holds
        // anything to seal.)
        let listed_with_role = prev.holder != me
            && !prev.released
            && prev.ack_policy == AckPolicy::Backup
            && prev.backups.contains(&me)
            && self
                .bk
                .role
                .is_some_and(|r| r.holder == prev.holder && r.epoch == prev.epoch);
        // A seal that this node has is raised to the body that it claims now: one for an
        // earlier body would end with it (`Self::seal_counts`), while the claim is out.
        let others = !prev.released && prev.holder != me;
        let tenure = (prev.holder, prev.retired_tenure().unwrap_or(prev.epoch));
        if others && self.bk.sealed_tenures.contains_key(&tenure) {
            let key = prev.renewal_key();
            let (body, closed_hold) = ((prev.config_version, &key), self.owner_closed(prev));
            let raised = self.seal_lease_tenure(tenure, body, closed_hold, replica);
            if raised != Some(true) {
                tracing::warn!(
                    holder = tenure.0,
                    epoch = tenure.1,
                    in_epoch = raised.is_some(),
                    "no claim: this node's own seal could not be raised to the lease read"
                );
                return false;
            }
        }
        if listed_with_role && self.bk.sealed < prev.epoch {
            if !replica.backup_seal(prev.epoch) {
                return false;
            }
            self.bk.sealed = prev.epoch;
            self.stats.claim_seals += 1;
        }
        true
    }

    /// Tripwire where a gap in a tail answer forms: the copy a claim takes
    /// as the tail (its own member copy, or the answer it fetched) must hold
    /// contiguously up to its tip, or the gate's `through`
    /// (`backup_acked`) stops below rows it carries and the gate drops
    /// them as never committed, answered ones included. Every answer is
    /// contiguous by construction (a journal's seq gaps are holes, a
    /// backup's answer stops at what it holds, a member copy keeps a hole
    /// for a covered row below a live one, a successor's copy of a tail
    /// keeps the tail's holes as fillers, and a tail kept as a member copy
    /// keeps the spans it shipped): a violation is a bug, counted
    /// in `tail_answer_gaps` (the sim fails a seed that has one).
    ///
    /// Writes the tail through `Replica::backup_adopt`: the store
    /// commits only when the hold reaches the tip, so a gap leaves nothing
    /// behind. Returns whether the tail was written; the caller ends its
    /// claim on `false`, in every build.
    #[must_use]
    pub(crate) fn adopt_tail(
        &mut self,
        source: &'static str,
        epoch: Epoch,
        txs: &[BackupTx],
        replica: &dyn Replica,
    ) -> bool {
        // (Rows of the epoch left from a role that ended over a gap, and in
        // the log since, would be that gap here.)
        if self.bk.role.is_none_or(|r| r.epoch == epoch) {
            if let Ok(logged @ 1..) = replica.applied_jseq_of(epoch) {
                self.trim_stored(epoch, logged, &[], replica);
            }
        }
        match replica.backup_adopt(epoch, txs) {
            Some(TailAppend::Held) => true,
            Some(TailAppend::Gap { acked }) => {
                let tip = txs.iter().map(|t| t.last).max().unwrap_or(0);
                self.stats.tail_answer_gaps += 1;
                tracing::error!(
                    node = self.cfg.node_id,
                    epoch,
                    source,
                    acked,
                    tip,
                    "a tail answer is not contiguous, or contradicts itself: the claim ends, as rows it may have would be dropped as never committed \
                     (what to do: see \"A tail answer is not contiguous\" in the durability and failover reference)"
                );
                false
            }
            // A store error: logged once, with the error, where the replica
            // sees it ("persisting an adopted tail failed; the claim ends").
            None => false,
        }
    }

    /// The wait of a claim for `prev`'s group (`status.lease.waiting_for_group`)
    /// as this attempt sees it: kept across the attempts for the same lease,
    /// however long nobody tried (the group stood still all the time).
    pub(super) fn open_group_wait(&mut self, now: Now, prev: &Lease, sources: Vec<NodeId>) {
        let (me, stale_after) = (self.cfg.node_id, self.group_wait_stale_after());
        let wait = self
            .bk
            .group_wait
            .get_or_insert_with(|| GroupWait::new(now, prev, me));
        if wait.key != prev.renewal_key() {
            *wait = GroupWait::new(now, prev, me);
        } else {
            if now.wait.since(wait.last_attempt) > stale_after {
                wait.asking_since = now.wait;
            }
            if now.wait.since(wait.asked_at) > stale_after {
                // (Whoever said nothing then may be back.)
                wait.silent.clear();
            }
        }
        wait.asked_at = now.wait;
        wait.last_attempt = now.wait;
        wait.replaced.clone_from(&self.roster.replaced);
        wait.holder_out = GroupWait::holder_out(prev, me);
        wait.sources = sources;
        wait.answered.clear();
    }

    /// `node` refused to hand its rows over.
    pub(super) fn note_group_refusal(&mut self, node: NodeId) {
        if let Some(w) = self.bk.group_wait.as_mut() {
            w.answered.push(node);
            if !w.refused_by.contains(&node) {
                w.refused_by.push(node);
            }
        }
    }

    /// Whether something on this node needs the claim: an attempt is out, or an
    /// op of this node waits for the lease (or retries for it).
    fn group_wait_needed(&self) -> bool {
        self.bk.tf.is_some()
            || self.bk.kept.is_some()
            || self.clients.values().any(|c| {
                matches!(
                    c.phase,
                    super::client::Phase::WaitingLease | super::client::Phase::AcquireRetry
                )
            })
    }

    /// How long after its last attempt a claim is still taken to ask, ms.
    fn group_wait_stale_after(&self) -> i64 {
        (4 * self.cfg.backup_takeover_ms).max(10_000) as i64
    }

    /// The wait of the last claim for the group of a lease, for `status` and
    /// a refused leave: also when nobody asks any more, as the group stands
    /// still all the same. It ends when this node learns that the lease moved
    /// on (a lease read, the applied log): nothing is asked for the report.
    pub fn waiting_for_group(&self, now: Now) -> Option<WaitingForGroup> {
        let seen = self.lease.last_seen.as_ref();
        let stands = |w: &&GroupWait| {
            self.ship.max_epoch <= w.epoch && seen.is_none_or(|l| l.renewal_key() == w.key)
        };
        let Some(w) = self.bk.group_wait.as_ref().filter(stands) else {
            // (This node's own copy: shown whether or not an op needs its rows.)
            let own = self.bk.own_copy_wait.as_ref().filter(stands);
            return own.map(|w| w.shown(now));
        };
        let needed = self.group_wait_needed();
        let asks = self.bk.tf.is_some()
            || self.bk.kept.is_some()
            || now.wait.since(w.asked_at) <= self.group_wait_stale_after();
        if needed && asks {
            return Some(w.shown(now));
        }
        let mut back = w.without_answered(&w.silent);
        back.retain(|n| self.link_heard(*n).is_some_and(|at| at > w.asked_at));
        Some(w.shown_idle(now, &back, needed))
    }

    /// The wait of a claim that asks now, with how long it has asked.
    pub(crate) fn asking_group(&self, now: Now) -> Option<WaitingForGroup> {
        let w = self.bk.group_wait.as_ref()?;
        let late = now.wait.since(w.last_attempt) > self.group_wait_stale_after();
        (self.group_wait_needed() && !late).then(|| WaitingForGroup {
            waited_ms: now.wait.since(w.asking_since).max(0) as u64,
            ..w.shown(now)
        })
    }

    /// A lease read: the wait for a group ends when the lease moved on
    /// (another key than the one the claim was for).
    /// The operator's abandon was for that lease, and ends with it.
    pub(crate) fn note_group_wait_lease(&mut self, lease: &Lease) {
        let key = lease.renewal_key();
        self.bk.group_wait.take_if(|w| w.key != key);
        self.bk.own_copy_wait.take_if(|w| w.key != key);
        self.bk.abandon.take_if(|k| *k != key);
    }

    /// Count what a stranding pass did to committed work (plan 43 C1-4).
    pub(crate) fn note_committed_stranded(&mut self, s: &constellation_meta::Stranded) {
        self.stats.rows_member_copied += s.member_copied as u64;
        self.stats.committed_superseded += s.superseded as u64;
        self.stats.committed_rolled_back += s.committed_rolled_back as u64;
        self.stats.replay_gated_enqueued += s.gated_queued as u64;
        self.stats.deleg_append_queued += s.deleg_append_queued as u64;
        self.stats.deleg_dropped += s.deleg_dropped as u64;
        self.stats.archive_dropped += s.archive_dropped as u64;
        self.stats.answered_lost += s.answered_lost as u64;
    }
}

/// The batch of `txs` from journal seq `from` (0: the start): whole
/// transactions up to `rows` rows, and where the next batch starts.
fn batch_of(txs: &[BackupTx], from: u64, rows: usize) -> (Vec<BackupTx>, Option<u64>) {
    let mut out = Vec::new();
    let mut count = 0usize;
    for (i, t) in txs.iter().enumerate() {
        if t.first < from {
            continue;
        }
        let n = t.records.len().max(1);
        if count > 0 && count + n > rows {
            return (out, Some(t.first));
        }
        count += n;
        out.push(t.clone());
        if i + 1 == txs.len() {
            break;
        }
    }
    (out, None)
}
