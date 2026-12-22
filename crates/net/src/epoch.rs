//! Continuation-epoch state machine (DESIGN.md §5.3).
//!
//! An epoch is legal only when the live P2P component contains every
//! write-eligible node. Members persist a **promise** locally before
//! the epoch activates; that promise is what makes the two safety
//! rules crash-safe:
//!
//! 1. Lose contact with any other member mid-epoch → freeze (read-only).
//!    The remaining nodes cannot know whether the departed one can
//!    still reach S3.
//! 2. An open promise forbids taking epoch-held leases via S3 (the
//!    ordinary expired-lease takeover path) until holders have flushed
//!    and the epoch is closed. Both sides freeze; no conflict.
//!
//! There is no global epoch object. S3 CAS on the log is the
//! serialization point when S3 returns; the epoch only justifies who
//! could write while it was gone.
//!
//! The machine is clock-free: liveness is whatever set of member ids
//! the caller observed (typically via ping). Tests inject that set
//! directly — the "loopback transport" the plan asks for.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EpochState {
    Promised,
    Active,
    Frozen,
    Closed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Promise {
    pub epoch_id: String,
    pub members: Vec<u64>,
    pub base: BTreeMap<String, u64>,
    pub promised_at: i64,
    pub state: EpochState,
}

impl Promise {
    pub fn new(
        epoch_id: impl Into<String>,
        mut members: Vec<u64>,
        base: BTreeMap<String, u64>,
        promised_at: i64,
    ) -> Self {
        members.sort_unstable();
        members.dedup();
        Self {
            epoch_id: epoch_id.into(),
            members,
            base,
            promised_at,
            state: EpochState::Promised,
        }
    }
}

/// Pure epoch protocol. Persistence and P2P are the caller's job; this
/// type only decides legal transitions.
#[derive(Debug, Clone, Default)]
pub struct Machine {
    current: Option<Promise>,
    /// The id of this node's own proposal ([`Self::propose`]), while it is
    /// `current` and this process collects its acks. Not persisted: after a
    /// restart nobody collects them.
    own: Option<String>,
}

/// A new epoch id, `<node>-<stamp>-<random>`. The random part keeps it from
/// ever coming back: a node that lost its store does not know which stamps it
/// used (ADR-99).
pub fn new_epoch_id(node: u64, stamp: i64) -> String {
    use std::hash::BuildHasher;
    let random = std::hash::RandomState::new().hash_one(stamp);
    format!("{node}-{stamp}-{random:016x}")
}

/// The node an epoch id `<node>-<number>-<random>` names as its proposer.
pub fn proposer_of(epoch_id: &str) -> Option<u64> {
    epoch_id.split_once('-')?.0.parse().ok()
}

/// What the answers to a member's [`crate::Payload::EpochQuery`] come to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Resolved {
    /// The epoch is active at a member: this node is in it too.
    Active(Activation),
    /// It was activated once and is over; its carrier.
    Over(Option<(u64, u64)>),
    /// It was never activated and never will be.
    Never,
    /// It may be active: these nodes have to answer first.
    Wait(Vec<u64>),
}

/// ADR-99: when a member may leave an epoch it acked and has not heard the
/// activation of. `answers`: every other member still in the roster, `None`
/// for one that did not answer. `retired`: the proposer has left the roster;
/// then the epoch is over once all of them, and this node before it asked,
/// have barred an activation none of them heard.
pub fn resolve_promise(
    epoch_id: &str,
    retired: bool,
    answers: Vec<(u64, Option<crate::EpochVerdict>)>,
) -> Resolved {
    use crate::EpochVerdict as V;
    let proposer = proposer_of(epoch_id);
    let (mut over, mut never, mut waits) = (None, false, Vec::new());
    for (node, verdict) in answers {
        match verdict {
            Some(V::Active {
                members,
                base,
                carrier,
                stale_below,
            }) => {
                return Resolved::Active(Activation {
                    epoch_id: epoch_id.to_string(),
                    members,
                    base,
                    carrier,
                    stale_below,
                })
            }
            Some(V::Over { carrier }) => over = Some(carrier),
            Some(V::Never) => never = true,
            Some(V::Unheard { barred: true }) if retired => {}
            Some(V::Unheard { .. } | V::Unknown | V::Forgotten) | None => {
                if retired || Some(node) == proposer {
                    waits.push(node);
                }
            }
        }
    }
    match over {
        Some(carrier) => Resolved::Over(carrier),
        None if never || (retired && waits.is_empty()) => Resolved::Never,
        None => Resolved::Wait(waits),
    }
}

impl Machine {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn from_promise(p: Promise) -> Self {
        Self {
            current: Some(p),
            own: None,
        }
    }

    pub fn current(&self) -> Option<&Promise> {
        self.current.as_ref()
    }

    /// The epoch this node acked and has not heard the activation of
    /// (ADR-99): it may be active.
    pub fn promised(&self) -> Option<&Promise> {
        self.current
            .as_ref()
            .filter(|p| p.state == EpochState::Promised)
    }

    /// This process collects the acks of its own proposal `epoch_id`.
    pub fn collects(&self, epoch_id: &str) -> bool {
        self.own.as_deref() == Some(epoch_id)
            && self.promised().is_some_and(|p| p.epoch_id == epoch_id)
    }

    /// This process stops collecting them: it will not activate it.
    pub fn stop_collecting(&mut self) {
        self.own = None;
    }

    /// This node's own proposal, only while it is in no open epoch. A
    /// proposer checks that before it pings its peers and may ack another
    /// node's proposal meanwhile; that ack stands (ADR-98).
    pub fn propose(&mut self, p: Promise) -> Result<(), &'static str> {
        if self.is_open() {
            return Err("an open epoch promise already exists");
        }
        self.own = Some(p.epoch_id.clone());
        self.current = Some(p);
        Ok(())
    }

    /// Persist a promise to another node's proposal. Refusing a *different*
    /// open epoch is load-bearing: a node cannot be in two epochs at once,
    /// and a crash mid-propose must resume the one already on disk.
    ///
    /// That holds for a merely promised epoch too: once this node has
    /// acked it, its proposer may have activated it, and the activation
    /// may still be on its way (ADR-98). The one promise given up for
    /// another is this node's *own* proposal, which only this node could
    /// activate.
    pub fn persist_promise(&mut self, p: Promise) -> Result<(), &'static str> {
        match &self.current {
            Some(cur) if cur.epoch_id == p.epoch_id => {
                if cur.state == EpochState::Closed {
                    // An ack would promise what this node has let go.
                    return Err("this epoch is closed here");
                }
                // Idempotent replay of the same propose.
                return Ok(());
            }
            Some(cur)
                if cur.state == EpochState::Promised
                    && self.own.as_ref() == Some(&cur.epoch_id)
                    && p.epoch_id < cur.epoch_id =>
            {
                // Concurrent proposers deterministically converge on the
                // lexicographically smallest id before either activates.
            }
            Some(cur) if cur.state != EpochState::Closed => {
                return Err("an open epoch promise already exists");
            }
            None | Some(_) => {}
        }
        self.own = None;
        self.current = Some(p);
        Ok(())
    }

    /// [`Self::persist_promise`] for a proposal from `proposer`, which may
    /// also replace this node's open epoch: the closed hold owner's fresh
    /// epoch (chunk epoch-liveness-gap). `carrier` is the node whose lease
    /// the open epoch carries (`None` if unknown), `holds` whether this
    /// node owns that epoch's hold, `closed` the epoch the proposal says
    /// its proposer has closed.
    ///
    /// The members of an epoch carrying another node's lease stay in it
    /// until the carried lease has moved in S3 (the core's
    /// `epoch_carrier_checked`). Its hold owner closes as soon as S3 is
    /// back, and its re-claim moves the lease; if S3 is cut again before
    /// the re-claim lands, every other member is still in the last epoch,
    /// so no new one can form and the lease, with the lock grants it kept,
    /// lapses at its expiry. So an activated (active or frozen) epoch is
    /// replaced by a proposal from its carrier that names it as closed,
    /// when this node does not own the hold itself. That is safe because:
    ///
    /// - The proposer closed this epoch, which leaves no hold of it
    ///   anywhere. That it proposes does not show it: the proposer was in
    ///   no open epoch when it *sent* the proposal, but a proposal can be
    ///   handled late, after the proposer gave it up and activated a later
    ///   epoch, which is then the open one here (ADR-98). `closed` shows
    ///   it, however late it arrives: a closed epoch never opens again.
    ///   A carrier that owned the hold ended it at its close. A
    ///   carrier that had handed the hold on closes only once the carried
    ///   lease has moved, and that lease moves only by the hold owner's
    ///   flush after its own close (the members promise nothing while
    ///   open, so nobody else can take it). A carrier that owed the move
    ///   (`owes_move`) never held. The carrier never abandons the epoch
    ///   for its own retirement (`abandon_if_carrier_retired`), the one
    ///   path that leaves a member closed beside a live hold.
    /// - This node goes from the open epoch straight to the proposal, but
    ///   it may still close before the carried lease moved: the proposer
    ///   aborts a proposal another member refused (`EpochAbort`), or the
    ///   new epoch carries no lease and closes on the first S3 probe.
    ///   That is safe for another reason: no hold of the old epoch
    ///   remains (above), and the carrier's remaining authority, its
    ///   closed claim, ends at the closed lease's expiry. It holds again
    ///   only through the activation of an epoch it acked while that
    ///   claim was usable, and an aborted proposal is never activated. So
    ///   this node, closed, is any closed node: a taker outside an epoch
    ///   waits out the expiry it reads, and the promises and the join
    ///   gate keep takers and epochs apart.
    /// - The new epoch is formed and resolved like any other: its carrier
    ///   is the claim at the highest epoch among its members' acks. The
    ///   closed hold owner claims the lease its close let go while the
    ///   re-claim is pending (`epoch_closed_claim`), so the new epoch
    ///   usually carries that same lease, and the members again wait for
    ///   it to move.
    ///
    /// A merely promised epoch gives way only to its own proposer, which
    /// says that it is over (ADR-99): the carrier this node knows is then
    /// an older epoch's.
    pub fn persist_promise_proposed(
        &mut self,
        p: Promise,
        proposer: u64,
        carrier: Option<u64>,
        holds: bool,
        closed: Option<&str>,
    ) -> Result<(), &'static str> {
        let refused = match self.persist_promise(p.clone()) {
            Ok(()) => return Ok(()),
            Err(e) => e,
        };
        let succeeds = self.current.as_ref().is_some_and(|cur| {
            closed == Some(cur.epoch_id.as_str())
                && cur.members.contains(&proposer)
                && p.members.contains(&proposer)
                && match cur.state {
                    EpochState::Active | EpochState::Frozen => carrier == Some(proposer) && !holds,
                    EpochState::Promised => proposer_of(&cur.epoch_id) == Some(proposer),
                    EpochState::Closed => false,
                }
        });
        if !succeeds {
            return Err(refused);
        }
        self.own = None;
        self.current = Some(p);
        Ok(())
    }

    pub fn activate(&mut self, epoch_id: &str) -> Result<(), &'static str> {
        let cur = self.current.as_mut().ok_or("no promise to activate")?;
        if cur.epoch_id != epoch_id {
            return Err("activate for a different epoch");
        }
        match cur.state {
            EpochState::Promised | EpochState::Active => {
                cur.state = EpochState::Active;
                Ok(())
            }
            EpochState::Frozen => Ok(()), // activation does not unfreeze
            EpochState::Closed => Err("cannot activate a closed epoch"),
        }
    }

    /// Rule 1: any missing member while promised/active/frozen freezes
    /// the node immediately. All members visible again unfreezes to
    /// Active (the epoch resumes) unless it was already closed.
    pub fn note_live_members(&mut self, live: &[u64]) {
        let Some(cur) = self.current.as_mut() else {
            return;
        };
        if cur.state == EpochState::Closed || cur.state == EpochState::Promised {
            return;
        }
        let all_here = cur.members.iter().all(|m| live.contains(m));
        if !all_here {
            cur.state = EpochState::Frozen;
        } else if cur.state == EpochState::Frozen {
            cur.state = EpochState::Active;
        }
    }

    pub fn close(&mut self) {
        if let Some(cur) = self.current.as_mut() {
            cur.state = EpochState::Closed;
        }
    }

    pub fn is_active(&self) -> bool {
        matches!(
            self.current.as_ref().map(|p| p.state),
            Some(EpochState::Active)
        )
    }

    pub fn is_frozen(&self) -> bool {
        matches!(
            self.current.as_ref().map(|p| p.state),
            Some(EpochState::Frozen)
        )
    }

    pub fn is_open(&self) -> bool {
        matches!(
            self.current.as_ref().map(|p| p.state),
            Some(EpochState::Promised | EpochState::Active | EpochState::Frozen)
        )
    }

    /// Rule 2: an open promise forbids S3 takeover of epoch-held leases.
    pub fn blocks_s3_takeover(&self) -> bool {
        self.is_open()
    }

    /// Writes during an epoch are allowed only while Active. Frozen is
    /// EROFS. No epoch means the ordinary lease path applies.
    pub fn epoch_writes_ok(&self) -> bool {
        self.is_active()
    }

    pub fn status(&self) -> (bool, Option<String>, Vec<u64>) {
        match &self.current {
            Some(p) if p.state != EpochState::Closed => (
                p.state == EpochState::Active,
                Some(p.epoch_id.clone()),
                p.members.clone(),
            ),
            _ => (false, None, Vec::new()),
        }
    }
}

/// Live P2P component covers the write-eligible roster (self plus every
/// connected peer that is in `roster`).
pub fn component_covers_roster(self_id: u64, connected_peer_ids: &[u64], roster: &[u64]) -> bool {
    if roster.is_empty() {
        return false;
    }
    roster
        .iter()
        .all(|&id| id == self_id || connected_peer_ids.contains(&id))
}

/// Plan 30 §M10: an [`crate::Payload::EpochActivate`] as a service sees
/// it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Activation {
    pub epoch_id: String,
    pub members: Vec<u64>,
    pub base: Vec<(String, u64)>,
    pub carrier: Option<crate::message::EpochCarrier>,
    pub stale_below: u64,
}

/// Plan 30 §M10: the members a flexible-quorum epoch would have — every
/// roster node in the live component (self plus connected peers) — if
/// they are at least `N − epoch_slack` and include this node. With
/// `epoch_slack = 0` this is [`component_covers_roster`]. The quorum is
/// only half of the rule: each member also joins only once its own last
/// issued heartbeat promise has expired (`store_s3::heartbeat`).
pub fn component_quorum(
    self_id: u64,
    connected_peer_ids: &[u64],
    roster: &[u64],
    epoch_slack: u32,
) -> Option<Vec<u64>> {
    if !roster.contains(&self_id) {
        return None;
    }
    let mut members: Vec<u64> = roster
        .iter()
        .copied()
        .filter(|id| *id == self_id || connected_peer_ids.contains(id))
        .collect();
    members.sort_unstable();
    members.dedup();
    let quorum = roster.len().checked_sub(epoch_slack as usize)?.max(1);
    (members.len() >= quorum).then_some(members)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn promised(members: &[u64]) -> Machine {
        let mut m = Machine::new();
        m.persist_promise(Promise::new("e1", members.to_vec(), BTreeMap::new(), 1))
            .unwrap();
        m
    }

    #[test]
    fn promise_then_activate() {
        let mut m = promised(&[1, 2]);
        assert!(m.is_open());
        assert!(!m.is_active());
        m.activate("e1").unwrap();
        assert!(m.is_active());
        assert!(m.blocks_s3_takeover());
    }

    #[test]
    fn persist_is_required_before_activate() {
        let mut m = Machine::new();
        assert_eq!(m.activate("e1"), Err("no promise to activate"));
    }

    #[test]
    fn second_distinct_promise_is_refused() {
        let mut m = promised(&[1, 2]);
        assert_eq!(
            m.persist_promise(Promise::new("e2", vec![1, 2], BTreeMap::new(), 2)),
            Err("an open epoch promise already exists")
        );
    }

    fn active(members: &[u64]) -> Machine {
        let mut m = promised(members);
        m.activate("e1").unwrap();
        m
    }

    fn proposal(id: &str, members: &[u64]) -> Promise {
        Promise::new(id, members.to_vec(), BTreeMap::new(), 2)
    }

    /// Chunk epoch-liveness-gap: a member of an activated epoch carrying
    /// node 1's lease accepts node 1's fresh proposal (node 1 closed that
    /// epoch, its re-claim cut off), active or frozen.
    #[test]
    fn the_carriers_fresh_epoch_replaces_an_activated_one() {
        for frozen in [false, true] {
            let mut m = active(&[1, 2, 3]);
            if frozen {
                m.note_live_members(&[2, 3]);
                assert!(m.is_frozen());
            }
            m.persist_promise_proposed(proposal("e2", &[1, 2, 3]), 1, Some(1), false, Some("e1"))
                .unwrap();
            let cur = m.current().unwrap();
            assert_eq!(
                (cur.epoch_id.as_str(), cur.state),
                ("e2", EpochState::Promised)
            );
            assert!(m.is_open(), "never closed in between");
            m.activate("e2").unwrap();
            assert!(m.is_active());
        }
    }

    /// The cases that keep refusing: another proposer (a competing closed
    /// node, or a member that abandoned the epoch beside a live hold), an
    /// unknown carrier, a member owning the hold (handed to it by the
    /// carrier), a merely promised epoch (its carrier is not known here),
    /// and a proposer outside the open epoch.
    #[test]
    fn only_the_carrier_replaces_an_open_epoch_and_never_at_the_hold_owner() {
        let refused = Err("an open epoch promise already exists");
        let mut m = active(&[1, 2, 3]);
        let p = proposal("e2", &[1, 2, 3]);
        assert_eq!(
            m.persist_promise_proposed(p.clone(), 3, Some(1), false, Some("e1")),
            refused
        );
        assert_eq!(
            m.persist_promise_proposed(p.clone(), 1, None, false, Some("e1")),
            refused
        );
        assert_eq!(
            m.persist_promise_proposed(p.clone(), 1, Some(1), true, Some("e1")),
            refused
        );
        assert_eq!(m.current().unwrap().epoch_id, "e1");
        assert!(m.is_active());
        let mut m = promised(&[1, 2, 3]);
        assert_eq!(
            m.persist_promise_proposed(proposal("e2", &[1, 2, 3]), 1, Some(1), false, Some("e1")),
            refused
        );
        let mut m = active(&[2, 3]);
        assert_eq!(
            m.persist_promise_proposed(proposal("e2", &[1, 2, 3]), 1, Some(1), false, Some("e1")),
            refused
        );
        // The ordinary rules are unchanged: the same id is idempotent, and
        // a closed epoch takes anyone's proposal.
        let mut m = active(&[1, 2, 3]);
        m.persist_promise_proposed(proposal("e1", &[1, 2, 3]), 3, Some(1), false, None)
            .unwrap();
        assert!(m.is_active());
        m.close();
        m.persist_promise_proposed(proposal("e3", &[2, 3]), 3, Some(1), true, None)
            .unwrap();
        assert_eq!(m.current().unwrap().epoch_id, "e3");
    }

    /// ADR-98: node 1 closed "e1", proposed "e2", gave it up and activated
    /// "e3"; "e2" is handled only now. Its proposer is the carrier of the
    /// open epoch, but it closed "e1", not "e3".
    #[test]
    fn a_late_proposal_never_replaces_a_later_activated_epoch() {
        for frozen in [false, true] {
            for closed in [None, Some("e1"), Some("e2")] {
                let mut m = Machine::new();
                m.persist_promise(proposal("e3", &[1, 2, 3])).unwrap();
                m.activate("e3").unwrap();
                if frozen {
                    m.note_live_members(&[2, 3]);
                }
                let before = m.current().cloned();
                assert_eq!(
                    m.persist_promise_proposed(
                        proposal("e2", &[1, 2, 3]),
                        1,
                        Some(1),
                        false,
                        closed
                    ),
                    Err("an open epoch promise already exists"),
                    "{closed:?}"
                );
                assert_eq!(m.current(), before.as_ref());
            }
        }
    }

    /// ADR-98: the same late proposal, handled between this node's ack of
    /// "e3" and its activation. Its id is the smaller one, which used to
    /// win: "e3" then activated without this node, whose ack it counted.
    #[test]
    fn an_acked_promise_is_not_given_up_for_a_smaller_id() {
        let mut m = Machine::new();
        m.persist_promise(proposal("e3", &[1, 2, 3])).unwrap();
        for proposer in [1, 3] {
            assert_eq!(
                m.persist_promise_proposed(
                    proposal("e2", &[1, 2, 3]),
                    proposer,
                    Some(1),
                    false,
                    Some("e1")
                ),
                Err("an open epoch promise already exists")
            );
        }
        m.activate("e3").unwrap();
        assert!(m.is_active());
    }

    /// ADR-98: this node acked "e2" while it pinged its peers for its own
    /// proposal "e1": its own must not displace the ack.
    #[test]
    fn an_own_proposal_never_displaces_an_open_epoch() {
        let mut m = Machine::new();
        m.persist_promise(proposal("e2", &[1, 2])).unwrap();
        let refused = Err("an open epoch promise already exists");
        assert_eq!(m.propose(proposal("e1", &[1, 2])), refused);
        m.activate("e2").unwrap();
        assert_eq!(m.propose(proposal("e1", &[1, 2])), refused);
        assert_eq!(m.current().unwrap().epoch_id, "e2");
        m.close();
        m.propose(proposal("e1", &[1, 2])).unwrap();
        assert!(m.is_open());
    }

    /// Concurrent proposers still converge on the smallest id: a node
    /// gives up its own proposal, which it alone could activate, but not
    /// once activated, and not the one it took instead.
    #[test]
    fn an_own_proposal_gives_way_to_a_smaller_id_until_activated() {
        let refused = Err("an open epoch promise already exists");
        let mut m = Machine::new();
        m.propose(proposal("e5", &[1, 2])).unwrap();
        assert_eq!(m.persist_promise(proposal("e6", &[1, 2])), refused);
        m.persist_promise(proposal("e4", &[1, 2])).unwrap();
        assert_eq!(
            m.activate("e5"),
            Err("activate for a different epoch"),
            "the own proposal cannot be activated any more"
        );
        assert_eq!(m.persist_promise(proposal("e3", &[1, 2])), refused);
        let mut m = Machine::new();
        m.propose(proposal("e5", &[1, 2])).unwrap();
        m.activate("e5").unwrap();
        assert_eq!(m.persist_promise(proposal("e4", &[1, 2])), refused);
    }

    /// A replay of a proposal this node has closed since is not acked.
    #[test]
    fn a_closed_epoch_is_not_acked_again() {
        let mut m = promised(&[1, 2]);
        m.close();
        assert_eq!(
            m.persist_promise(proposal("e1", &[1, 2])),
            Err("this epoch is closed here")
        );
        assert!(!m.is_open());
    }

    /// Discipline rule 1: lose any member → freeze (read-only).
    #[test]
    fn losing_a_member_mid_epoch_freezes() {
        let mut m = promised(&[1, 2]);
        m.activate("e1").unwrap();
        m.note_live_members(&[1, 2]);
        assert!(m.is_active());
        m.note_live_members(&[1]); // 2 vanished
        assert!(m.is_frozen());
        assert!(!m.epoch_writes_ok());
        assert!(m.blocks_s3_takeover());
    }

    /// Returning member unfreezes: the epoch resumes.
    #[test]
    fn returning_member_unfreezes() {
        let mut m = promised(&[1, 2]);
        m.activate("e1").unwrap();
        m.note_live_members(&[1]);
        assert!(m.is_frozen());
        m.note_live_members(&[1, 2]);
        assert!(m.is_active());
    }

    /// Only an activated epoch has a liveness to watch. A merely promised one
    /// (ADR-99) that froze, or was active once the member is back, would pass
    /// for an activated one, whose carrier this node does not know; a closed
    /// one never opens again.
    #[test]
    fn a_promised_or_closed_epoch_neither_freezes_nor_thaws() {
        let mut closed = active(&[1, 2]);
        closed.close();
        for mut m in [promised(&[1, 2]), closed] {
            let before = m.current().cloned();
            for live in [&[1][..], &[1, 2]] {
                m.note_live_members(live);
                assert_eq!(m.current(), before.as_ref(), "{live:?}");
            }
        }
    }

    /// Discipline rule 2: open promise forbids S3 takeover, even after
    /// freeze, until close (holders flushed).
    #[test]
    fn open_promise_blocks_s3_takeover_until_close() {
        let mut m = promised(&[1, 2]);
        assert!(m.blocks_s3_takeover(), "promised is already binding");
        m.activate("e1").unwrap();
        m.note_live_members(&[1]);
        assert!(m.blocks_s3_takeover());
        m.close();
        assert!(!m.blocks_s3_takeover());
        assert!(!m.is_open());
    }

    #[test]
    fn roster_coverage() {
        assert!(component_covers_roster(1, &[2], &[1, 2]));
        assert!(!component_covers_roster(1, &[2], &[1, 2, 3]));
        assert!(component_covers_roster(1, &[], &[1]));
        assert!(!component_covers_roster(1, &[], &[1, 2]));
    }

    #[test]
    fn flexible_quorum_takes_n_minus_f_roster_members() {
        // f = 0 is `component_covers_roster`.
        assert_eq!(
            component_quorum(1, &[2, 3], &[1, 2, 3], 0),
            Some(vec![1, 2, 3])
        );
        assert_eq!(component_quorum(1, &[2], &[1, 2, 3], 0), None);
        // f = 1: two of three.
        assert_eq!(component_quorum(1, &[2], &[1, 2, 3], 1), Some(vec![1, 2]));
        assert_eq!(component_quorum(1, &[], &[1, 2, 3], 1), None);
        // Connected peers outside the roster (read-only, retired) do not
        // count; this node must be in the roster.
        assert_eq!(component_quorum(1, &[7, 8], &[1, 2, 3], 1), None);
        assert_eq!(component_quorum(9, &[1, 2], &[1, 2, 3], 1), None);
        // Never an epoch of nobody.
        assert_eq!(component_quorum(1, &[], &[1], 5), None);
        assert_eq!(component_quorum(1, &[], &[1], 0), Some(vec![1]));
    }
}
