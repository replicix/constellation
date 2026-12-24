//! When a control call that journals a row itself may answer.
//!
//! `snapshot create`, a clone, a quota and their like are metadata mutations:
//! an answered one must survive what an answered `mkdir` survives. They do not
//! go through the view's write gate, so they wait here, by the same rule and
//! through the same functions ([`AckPath`]): a lone node's row is answered
//! from its disk, any other once its backups or the log have it.
//!
//! The wait is bounded, and running out of it is not a failure: the row is in
//! this node's journal and may still reach the log, or be lost with the node.
//! The caller is told so, and how to check ([`OutcomeUnknown`]).

use crate::lease::{AdmitGuard, LeaseView};
use crate::sync::SyncRequest;
use crate::view::{AckPath, FastAck};
use constellation_meta::Meta;
use std::sync::Arc;

/// How the text of every [`OutcomeUnknown`] starts. An answer from the
/// lease holder is only a string on the peer path, and most control calls
/// hand their errors on as strings: [`is_unknown`] tells by this.
pub(crate) const OUTCOME_UNKNOWN: &str = "the outcome is unknown";

/// The change is journaled here, but not yet as safe as an answer promises.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error(
    "{OUTCOME_UNKNOWN}: the change is recorded on the node that holds the write lease, but neither \
     S3 nor a backup node confirmed it in time. It may take effect or be lost. Check with \
     `{check}` before you repeat it"
)]
pub(crate) struct OutcomeUnknown {
    /// The command that shows whether it took effect.
    pub(crate) check: &'static str,
}

/// Whether `message` is an [`OutcomeUnknown`]'s text.
pub(crate) fn is_unknown(message: &str) -> bool {
    message.starts_with(OUTCOME_UNKNOWN)
}

/// What a control call waits with.
#[derive(Clone)]
pub struct ControlAck {
    pub(crate) meta: Arc<Meta>,
    pub(crate) tx: tokio::sync::mpsc::UnboundedSender<SyncRequest>,
    pub(crate) lease: Arc<LeaseView>,
}

/// [`ControlAck::begin`].
pub(crate) struct Begun {
    tip: Option<u64>,
    /// The epoch this node holds, if it holds one.
    holder: Option<u64>,
}

impl ControlAck {
    fn path(&self) -> AckPath<'_> {
        AckPath {
            meta: &self.meta,
            tx: &self.tx,
            lease: &self.lease,
        }
    }

    /// Where this node's journal and its lease are before a command that others
    /// run here (the authority core, the pruner), for [`Self::since`].
    pub(crate) fn begin(&self) -> Begun {
        Begun {
            // (An error reads as "something was journaled since".)
            tip: self.meta.journal_tip().ok(),
            holder: self.lease.usable().then(|| self.meta.holder_epoch()),
        }
    }

    /// What the answer of a command waits for that ran since `begun`:
    /// everything journaled so far. In doubt if rows were journaled and the
    /// tenure they are of is over: what became of them is the next holder's
    /// to say, and the gate being off says nothing any more.
    pub(crate) fn since(&self, begun: &Begun) -> FastAck {
        let journaled = begun.tip.is_none() || self.meta.journal_tip().ok() != begun.tip;
        let same_tenure = self.lease.usable()
            && begun
                .holder
                .is_none_or(|epoch| epoch == self.meta.holder_epoch());
        if journaled && !same_tenure {
            return FastAck::InDoubt;
        }
        constellation_meta::clear_last_journaled();
        self.path().fast_ack_target()
    }

    /// Run `write`, which journals at most one transaction and does so on
    /// this thread, and say what an answer that rests on it waits for: that
    /// transaction or, if it journaled nothing ("exists already", "no such
    /// snapshot"), everything journaled so far, since the row it found may
    /// itself not be safe yet. Without the lease nothing vouches for that row.
    /// `admitted`: what admitted the write (`None`: it journals nothing).
    pub(crate) fn journal<T>(
        &self,
        admitted: Option<AdmitGuard<'_>>,
        write: impl FnOnce() -> T,
    ) -> (T, FastAck) {
        constellation_meta::clear_last_journaled();
        let result = match &admitted {
            Some(admitted) => {
                constellation_meta::with_admission(admitted.admission(&self.lease), write)
            }
            None => write(),
        };
        // (Before a release that waits for this write can go on.)
        let waits = match self.path().fast_ack_target() {
            FastAck::Now if !self.lease.usable() => FastAck::InDoubt,
            waits => waits,
        };
        drop(admitted);
        (result, waits)
    }

    /// As [`Self::journal`] for an answer that rests on what is there.
    pub(crate) fn so_far(&self) -> FastAck {
        self.journal(None, || ()).1
    }

    /// Put everything journaled so far on this node's disk. A commit alone
    /// survives the process and not a power loss, which is all a lone node's
    /// mutation promises before an `fsync`.
    pub(crate) fn persist(&self, check: &'static str) -> Result<(), OutcomeUnknown> {
        self.meta.sync().map_err(|error| {
            tracing::warn!(%error, "a control call's row could not be synced");
            OutcomeUnknown { check }
        })
    }

    /// Wait until an answer may be given; `false`: the outcome is unknown.
    /// Blocks the thread, up to the budget of a mutation's wait. Never called
    /// with a lock held that another control call needs.
    fn is_safe(&self, ack: FastAck) -> bool {
        match ack {
            FastAck::Now => true,
            FastAck::InDoubt => false,
            FastAck::Wait(target) => match self.path().local_ack_durable(target) {
                Ok(safe) => safe,
                Err(error) => {
                    tracing::warn!(%error, "a control call's row could not be answered for");
                    false
                }
            },
        }
    }

    /// [`Self::is_safe`], as the error a caller gets. For a thread that may
    /// block (`control`'s handlers).
    pub(crate) fn wait(&self, ack: FastAck, check: &'static str) -> Result<(), OutcomeUnknown> {
        if self.is_safe(ack) {
            return Ok(());
        }
        Err(OutcomeUnknown { check })
    }

    /// [`Self::wait`] for all of `acks`, off the runtime. The newest row
    /// first: what is durable is a prefix of the journal, so once that one is,
    /// the others are, and all of them share one budget.
    pub(crate) async fn wait_all(
        &self,
        acks: Vec<FastAck>,
        check: &'static str,
    ) -> Result<(), OutcomeUnknown> {
        if acks.iter().all(|ack| matches!(ack, FastAck::Now)) {
            return Ok(());
        }
        let this = self.clone();
        let waited = tokio::task::spawn_blocking(move || {
            acks.into_iter()
                .rev()
                .try_for_each(|ack| this.wait(ack, check))
        });
        // (A task that did not run to its end has confirmed nothing.)
        waited.await.unwrap_or(Err(OutcomeUnknown { check }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use constellation_authority::core::LeaseState;
    use constellation_authority::Config;
    use constellation_meta::{MetaStore, RowCommit};
    use object_store::memory::InMemory;
    use replicix_objcas::{Lease, LeaseMode, LeaseStore};

    /// Both ends of the prefix: every text made here is recognized, whatever
    /// the check, and no other error is.
    #[test]
    fn an_unknown_outcome_is_told_from_a_failure() {
        for check in ["constellation snapshot ls <name>", "ls <a clone>"] {
            let text = OutcomeUnknown { check }.to_string();
            assert!(is_unknown(&text), "{text}");
            assert!(text.contains(check), "{text}");
            assert!(!text.contains("failed"), "{text}");
            // As `anyhow` carries it to a caller.
            assert!(is_unknown(&format!(
                "{:#}",
                anyhow::Error::from(OutcomeUnknown { check })
            )));
        }
        for other in [
            "snapshot /a@b already exists",
            "node 2: the outcome is unknown",
        ] {
            assert!(!is_unknown(other), "{other}");
        }
    }

    /// A holder of epoch 1 whose rows wait for a backup, and the receiving end
    /// of the task that ships.
    fn holder() -> (
        ControlAck,
        tokio::sync::mpsc::UnboundedReceiver<SyncRequest>,
    ) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let tag = rt.block_on(async {
            LeaseStore::new(Arc::new(InMemory::new()), "p0", LeaseMode::Cas)
                .try_create(&Lease::granted("p0", 1, 1, 1000))
                .await
                .unwrap()
        });
        let cfg = Config::defaults(1, 1);
        let now = constellation_platform::clock::protocol().now();
        let mut state = LeaseState::default();
        let granted = state.granted_lease(now, &cfg, None, false, false);
        state.adopt(now, granted, tag, None);
        let lease = Arc::new(LeaseView::default());
        lease.mirror(&state, now, &cfg, true);
        let meta = Arc::new(Meta::open_in_memory().unwrap());
        meta.set_holder_epoch(1);
        meta.session().set_durable(
            true,
            meta.journal_tip().unwrap(),
            false,
            RowCommit::ROOT_GROUP,
            false,
        );
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        (ControlAck { meta, tx, lease }, rx)
    }

    /// The core lost the lease: the gate is off, and says nothing.
    fn depose(ack: &ControlAck) {
        let now = constellation_platform::clock::protocol().now();
        let none = LeaseState::default();
        ack.lease.mirror(&none, now, &Config::defaults(1, 1), false);
        ack.meta.set_holder_epoch(0);
        let session = ack.meta.session();
        session.set_durable(false, 0, true, RowCommit::ROOT_GROUP, false);
    }

    fn change(ack: &ControlAck) {
        ack.meta.set_quota(Some(1 << 30)).unwrap();
    }

    const UNKNOWN: Result<(), OutcomeUnknown> = Err(OutcomeUnknown { check: "x" });

    /// The role is lost while the answer waits: unknown, and at once.
    #[test]
    fn a_role_lost_during_the_wait_is_an_unknown_outcome() {
        let (ack, _rx) = holder();
        let ((), waits) = ack.journal(ack.lease.admit(), || change(&ack));
        assert!(matches!(waits, FastAck::Wait(_)));
        std::thread::scope(|scope| {
            let answer = scope.spawn(|| ack.wait(waits, "x"));
            std::thread::sleep(std::time::Duration::from_millis(100));
            assert!(!answer.is_finished(), "nobody confirmed the row");
            depose(&ack);
            assert_eq!(answer.join().unwrap(), UNKNOWN);
        });
    }

    /// The role is lost between the change and the wait. The gate is off by
    /// then, which on a lone holder means that the disk is enough.
    #[test]
    fn a_role_lost_before_the_wait_is_an_unknown_outcome() {
        let (ack, _rx) = holder();
        // A command that others run here.
        let begun = ack.begin();
        change(&ack);
        depose(&ack);
        assert_eq!(ack.wait(ack.since(&begun), "x"), UNKNOWN);
        // An answer that rests on a row found here.
        assert_eq!(ack.wait(ack.so_far(), "x"), UNKNOWN);
        // A refusal by a node that never held the lease is an answer.
        assert_eq!(ack.wait(ack.since(&ack.begin()), "x"), Ok(()));
    }

    /// The same when the node has the lease again: another tenure's.
    #[test]
    fn a_row_of_an_earlier_tenure_is_an_unknown_outcome() {
        let (ack, _rx) = holder();
        let begun = ack.begin();
        change(&ack);
        ack.meta.set_holder_epoch(2);
        // The new tenure's log has everything journaled here, by its own
        // count: that must not vouch for the row.
        let tip = ack.meta.journal_tip().unwrap();
        let session = ack.meta.session();
        session.set_durable(true, tip, false, RowCommit::ROOT_GROUP, false);
        assert_eq!(ack.wait(ack.since(&begun), "x"), UNKNOWN);
        assert_eq!(ack.wait(ack.since(&ack.begin()), "x"), Ok(()));
    }

    /// The core has stopped: nobody ships the row, and nobody says so.
    #[test]
    fn a_stopped_core_is_an_unknown_outcome() {
        let (ack, rx) = holder();
        drop(rx);
        let ((), waits) = ack.journal(ack.lease.admit(), || change(&ack));
        assert_eq!(ack.wait(waits, "x"), UNKNOWN);
    }
}
