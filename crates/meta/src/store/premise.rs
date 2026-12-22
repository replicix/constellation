//! What an execution in a delegation stream rests on (ADR-55).
//!
//! A stream row can be answered as soon as it is journaled here, and it
//! outlives this node's root tenure. A row this node appended as the root for
//! another delegate does not: a deposition strands it until it is in the
//! log. So no stream row may be journaled on such an append.

use super::local::{
    decode_journal_origin_key, deleg_idx_key, deleg_log_idx_key, get_journal_tx_head,
    journal_origin_key, journal_records,
};
use super::{journal, kv_get_tx, Meta};
use crate::error::MetaError;
use crate::replay::TouchSet;
use crate::session::Position;
use fjall::Readable;

/// Whether a stream row may be journaled now ([`Meta::stream_premise`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StreamPremise {
    Holds,
    /// It rests on an append no proof covers yet: it waits.
    Unproven,
    /// This replica does not hold what the `deps` name (a strand took it
    /// back, or it has not arrived): it waits.
    Absent,
    /// The `deps` name a row its generation ended without.
    Lost,
}

/// How an execution is judged at the store's writer lock.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AppendGuard {
    /// Any append not in the log refuses it: a thread that is not the core's
    /// may have read a row its `deps` do not name yet.
    Any,
    /// The appends its `deps` name, those at or below `mark`, and those its
    /// keys touch; the group holds the journal through `group_through`.
    Core { mark: u64, group_through: u64 },
    /// Fault injection for the simulation's negative control.
    Off,
}

thread_local! {
    static GUARD: std::cell::Cell<Option<AppendGuard>> = const { std::cell::Cell::new(None) };
}

/// How the calls of this thread are judged while it lives.
#[must_use]
pub struct AppendGuardScope {
    prev: Option<AppendGuard>,
}

impl AppendGuardScope {
    /// The core's executions. `mark`: the append tip when the op was
    /// submitted. `group_through`: the last journal seq the root's group
    /// holds under its own tenure (0: none). See [`Meta::stream_premise`].
    pub fn core(mark: u64, group_through: u64) -> Self {
        Self::set(AppendGuard::Core {
            mark,
            group_through,
        })
    }

    pub(crate) fn any() -> Self {
        Self::set(AppendGuard::Any)
    }

    /// Fault injection for the simulation's negative control
    /// (`Config::skip_deleg_dep_wait`): nothing is judged.
    pub fn off() -> Self {
        Self::set(AppendGuard::Off)
    }

    fn set(guard: AppendGuard) -> Self {
        AppendGuardScope {
            prev: GUARD.with(|c| c.replace(Some(guard))),
        }
    }
}

impl Drop for AppendGuardScope {
    fn drop(&mut self) {
        GUARD.with(|c| c.set(self.prev));
    }
}

impl Meta {
    /// Whether a row of stream `gen` that depends on `deps`, and whose op
    /// touches `keys`, may be journaled now. The one rule: the core asks it
    /// before it runs or parks an op, and the store again under its writer
    /// lock (`Meta::begin_local`), whoever executes.
    ///
    /// Everything the op rests on must be in the log. A row of another
    /// delegate's stream is *in the log* when this replica's index of the
    /// stream has reached it and no append of it is left unshipped in this
    /// journal: the append itself raises the index, and a strand takes the
    /// row out of the journal and lowers the index in one transaction, so
    /// neither says it alone. (An append this root's group holds counts too:
    /// `group_through`.) The op rests on
    /// - what its `deps` name;
    /// - every append at or below `mark`, the append tip when it was
    ///   submitted: a row is readable only once it is applied, so its client
    ///   can have read those, whatever the `deps` name. The mark does not
    ///   see an append that a strand took since; the `deps`, taken after the
    ///   append was noted, do;
    /// - an append its `keys` touch, however new: a subtree that came back
    ///   from another stream, its last rows not shipped.
    ///
    /// A newer append it neither names nor touches does not hold it, so a
    /// peer that never stops writing does not either.
    ///
    /// # Errors
    /// A store read that failed; the caller must not execute.
    pub fn stream_premise(
        &self,
        gen: u64,
        deps: &Position,
        keys: Option<&TouchSet>,
        mark: u64,
        group_through: u64,
    ) -> Result<StreamPremise, MetaError> {
        if self.deps_lost_deps(deps) {
            return Ok(StreamPremise::Lost);
        }
        // (A strand lowers the session's index before it commits, under the
        // writer lock: a row it took back is not reached here.)
        if !self.reaches_streams_deps(deps) {
            return Ok(StreamPremise::Absent);
        }
        let r = self.db.read_tx();
        // Under a root tenure the streams of others come by appends only, and
        // the store's own index says which are here: raised by an append or
        // by the log, lowered in the strand's transaction.
        if self.holder_epoch() != 0 {
            for (g, idx) in deps.streams.iter() {
                if g == gen || idx == 0 || self.session().void_cut(g).is_some() {
                    continue;
                }
                let read = |key: String| -> Result<u64, MetaError> {
                    Ok(kv_get_tx(&r, &self.local, &key)?
                        .and_then(|v| v.parse::<u64>().ok())
                        .unwrap_or(0))
                };
                if read(deleg_log_idx_key(g))? < idx && read(deleg_idx_key(g))? < idx {
                    return Ok(StreamPremise::Absent);
                }
            }
        }
        let proven = journal::acked_watermark(&r, &self.local)?.max(group_through);
        // (The tip is an upper bound, rebuilt from the journal at open.)
        if self.holder_append_tip() <= proven || self.append_rule_off() {
            return Ok(StreamPremise::Holds);
        }
        let own = journal_origin_key(gen, 0, 0)..=journal_origin_key(gen, u64::MAX, u64::MAX);
        let below = r.range(&self.journal_origin, ..own.start().clone());
        let above = r.range(
            &self.journal_origin,
            (
                std::ops::Bound::Excluded(own.end().clone()),
                std::ops::Bound::Unbounded,
            ),
        );
        let mut left = false;
        for guard in below.chain(above) {
            let (g, idx, first) = decode_journal_origin_key(&guard.key()?)?;
            let Some(head) = get_journal_tx_head(&r, self, first)? else {
                continue;
            };
            if !head.appended {
                continue;
            }
            left = true;
            if head.last <= proven {
                continue;
            }
            if first <= mark || deps.streams.get(g).is_some_and(|named| idx <= named) {
                return Ok(StreamPremise::Unproven);
            }
            let Some(keys) = keys else {
                continue;
            };
            let rows = journal_records(&r, self, first, head.last)?;
            if TouchSet::from_records(rows.iter().map(|(_, rec)| rec)).overlaps(keys) {
                return Ok(StreamPremise::Unproven);
            }
        }
        if !left {
            // (A strand took the last append out: the tip that stayed high
            // would send every op of the fast path through the core.)
            self.lower_holder_append_tip()?;
        }
        Ok(StreamPremise::Holds)
    }

    /// Fault injection for the simulation's negative control: whether
    /// unproven appends are not looked at.
    #[cfg(any(test, feature = "test-util"))]
    fn append_rule_off(&self) -> bool {
        self.append_rule_off
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    #[cfg(not(any(test, feature = "test-util")))]
    fn append_rule_off(&self) -> bool {
        false
    }

    /// Tests only: take the rule out of this store.
    #[cfg(any(test, feature = "test-util"))]
    pub fn set_append_rule_off_for_tests(&self) {
        self.append_rule_off
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    /// The rule at the journaling, with the writer lock held: refused
    /// unwritten ([`MetaError::NotAdmitted`]), the core orders the op.
    pub(crate) fn check_stream_premise_at_write(
        &self,
        gen: u64,
        deps: &Position,
        op: &crate::mutate::MutateOp,
    ) -> Result<(), MetaError> {
        // No scope: nobody vouched for the op's `deps`, the strict rule.
        let guard = GUARD.with(|c| c.get()).unwrap_or(AppendGuard::Any);
        let premise = match guard {
            AppendGuard::Off => return Ok(()),
            AppendGuard::Any if !self.append_rule_off() && !self.appends_shipped() => {
                StreamPremise::Unproven
            }
            AppendGuard::Any => self.stream_premise(gen, deps, None, 0, 0)?,
            AppendGuard::Core {
                mark,
                group_through,
            } => {
                let keys = TouchSet::from_op(op);
                self.stream_premise(gen, deps, Some(&keys), mark, group_through)?
            }
        };
        if premise == StreamPremise::Holds {
            Ok(())
        } else {
            Err(MetaError::NotAdmitted)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::locks::LockTag;
    use crate::mutate::MutateOp;
    use crate::rid::Rid;
    use crate::{LogRecord, MetaStore};
    use constellation_fs_core::types::ROOT_INO;
    use constellation_types::clock::Now;

    const OWN: u64 = 5;
    const FAR: u64 = 9;
    const FAR_INO: u64 = (2 << 40) | 1;

    fn deps(gen: u64, idx: u64) -> Position {
        let mut p = Position::ZERO;
        assert!(p.streams.raise(gen, idx));
        p
    }

    fn rid(node: u64, seq: u64) -> Rid {
        Rid {
            node,
            incarnation: 1,
            seq,
        }
    }

    /// The root's append of row 1 of node 2's stream. The session is not
    /// told (`apply_delegate_tx` leaves that to its caller).
    fn append(meta: &Meta) {
        meta.set_holder_epoch(1);
        let far = rid(2, 1);
        let row = [
            LogRecord::Create {
                parent: ROOT_INO,
                name: "far".into(),
                ino: FAR_INO,
                mode: 0o644,
                uid: 0,
                gid: 0,
                time_ns: 5,
            },
            LogRecord::Completed { rid: far },
        ];
        assert!(meta
            .apply_delegate_tx(&row, Some(far), FAR, 1, Position::ZERO)
            .unwrap());
    }

    fn create(seq: u64) -> MutateOp {
        MutateOp::Create {
            parent: ROOT_INO,
            name: format!("own-{seq}"),
            ino: (1 << 40) | seq,
            mode: 0o644,
            uid: 0,
            gid: 0,
        }
    }

    fn run(meta: &Meta, op: &MutateOp, seq: u64, deps: Position) -> Result<u64, MetaError> {
        meta.delegate_execute(op, Some(rid(1, seq)), OWN, deps, &LockTag::NONE, Now::same(0))
            .map(|(_, idx)| idx)
    }

    /// A row that is readable before the session names it: an op that does
    /// not name it either is refused at the write, by anyone but the core.
    #[test]
    fn a_row_the_op_does_not_name_refuses_it_at_the_write() {
        let meta = Meta::open_in_memory().unwrap();
        append(&meta);
        let tip = meta.journal_tip().unwrap();
        let early = run(&meta, &create(1), 1, Position::ZERO);
        assert!(matches!(early, Err(MetaError::NotAdmitted)), "{early:?}");
        assert_eq!(meta.journal_tip().unwrap(), tip, "nothing is written");
        assert!(meta.lookup(ROOT_INO, "own-1").unwrap().is_none());
        meta.ack_journal(tip).unwrap();
        assert_eq!(run(&meta, &create(1), 1, Position::ZERO).unwrap(), 1);
    }

    /// The core's calls: an append the op names or touches refuses it, one it
    /// does neither with does not, and one its group holds never does.
    #[test]
    fn the_cores_call_is_judged_by_what_the_op_names_and_touches() {
        let meta = Meta::open_in_memory().unwrap();
        append(&meta);
        meta.session().note_stream(FAR, 1);
        let tip = meta.journal_tip().unwrap();
        let chmod = MutateOp::Setattr {
            ino: FAR_INO,
            mode: Some(0o600),
            uid: None,
            gid: None,
            size: None,
            atime_ns: None,
            mtime_ns: None,
        };
        {
            let _core = AppendGuardScope::core(0, tip - 1);
            for (op, deps) in [(&create(1), deps(FAR, 1)), (&chmod, Position::ZERO)] {
                let r = run(&meta, op, 1, deps);
                assert!(matches!(r, Err(MetaError::NotAdmitted)), "{op:?}: {r:?}");
            }
            assert_eq!(run(&meta, &create(2), 2, Position::ZERO).unwrap(), 1);
        }
        {
            // Submitted once the append was readable: its client may have
            // read it, though the op does not name it.
            let _core = AppendGuardScope::core(tip, 0);
            let r = run(&meta, &create(1), 1, Position::ZERO);
            assert!(matches!(r, Err(MetaError::NotAdmitted)), "{r:?}");
        }
        let _core = AppendGuardScope::core(tip, tip);
        assert_eq!(run(&meta, &create(1), 1, deps(FAR, 1)).unwrap(), 2);
        assert_eq!(run(&meta, &chmod, 3, Position::ZERO).unwrap(), 3);
    }

    /// A strand empties the journal of the append without the log having it:
    /// the gone row is no proof. The op that names it is refused, before and
    /// after the log ends the generation without it.
    #[test]
    fn a_stranded_append_is_no_proof() {
        let meta = Meta::open_in_memory().unwrap();
        append(&meta);
        meta.session().note_stream(FAR, 1);
        meta.strand_appended_below(2).unwrap();
        for epoch in [0, 3] {
            meta.set_holder_epoch(epoch);
            assert!(meta.appends_shipped(), "premise: the journal has none");
            assert_eq!(
                meta.stream_premise(OWN, &deps(FAR, 1), None, 0, 0).unwrap(),
                StreamPremise::Absent
            );
            let r = run(&meta, &create(1), 1, deps(FAR, 1));
            assert!(matches!(r, Err(MetaError::NotAdmitted)), "{r:?}");
        }
        meta.session().void_stream(FAR, 0);
        assert_eq!(
            meta.stream_premise(OWN, &deps(FAR, 1), None, 0, 0).unwrap(),
            StreamPremise::Lost
        );
        let r = run(&meta, &create(1), 1, deps(FAR, 1));
        assert!(matches!(r, Err(MetaError::NotAdmitted)), "{r:?}");
    }

    /// Under a root tenure the session's word is not enough: the store's own
    /// index of the stream has to reach what the op names.
    #[test]
    fn a_row_only_the_session_names_is_absent() {
        let meta = Meta::open_in_memory().unwrap();
        meta.set_holder_epoch(1);
        meta.session().note_stream(FAR, 1);
        assert_eq!(
            meta.stream_premise(OWN, &deps(FAR, 1), None, 0, 0).unwrap(),
            StreamPremise::Absent
        );
    }

    /// A refusal runs no op and rests on nothing: it is journaled while an
    /// append waits (a settle ends an op without waiting for it).
    #[test]
    fn a_refusal_does_not_wait() {
        let meta = Meta::open_in_memory().unwrap();
        append(&meta);
        let idx = meta
            .delegate_refusal(
                rid(1, 7),
                constellation_types::Code::TimedOut,
                OWN,
                Position::ZERO,
            )
            .unwrap();
        assert_eq!(idx, 1);
    }

    /// After a restart the append still refuses the op: the tip is read from
    /// the journal at open.
    #[test]
    fn a_restart_keeps_the_unshipped_append() {
        let dir = tempfile::tempdir().unwrap();
        let meta = Meta::open(dir.path()).unwrap();
        append(&meta);
        drop(meta);
        let meta = Meta::open(dir.path()).unwrap();
        assert!(!meta.appends_shipped(), "the append is forgotten");
        let r = run(&meta, &create(1), 1, Position::ZERO);
        assert!(matches!(r, Err(MetaError::NotAdmitted)), "{r:?}");
    }
}
