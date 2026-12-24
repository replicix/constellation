//! Mount adoption (Q-INCARNATION-REUSE): the incarnation and the ino range a
//! mount runs under come from the registry, not from the state directory
//! alone (`constellation_store_s3::mount`), so a state directory restored
//! from an older copy cannot repeat what an earlier process minted.

use super::*;

/// What an extender tells the directory about the registry record: each read
/// that showed it holding a nonce ([`Meta::note_mount_holds`]), each write
/// about to be sent, with a nonce of its own ([`Meta::note_mount_write`]), and
/// each write that was refused for good ([`Meta::note_mount_lost`]).
pub struct MountNotes<'a> {
    pub holds: &'a (dyn Fn(&str) -> Result<(), MetaError> + Sync),
    pub will_write: &'a (dyn Fn(&str) -> Result<(), MetaError> + Sync),
    pub lost: &'a (dyn Fn(&str) -> Result<(), MetaError> + Sync),
}

/// The registry is asked for inos by one thread at a time, and not again at
/// once after it failed: every attempt notes a nonce, synced, that stays until
/// a later write lands, and a create storm over a store that refuses writes
/// would note one per create.
#[derive(Debug, Default)]
pub(super) struct ExtensionGate {
    failed: Option<FailedExtension>,
}

#[derive(Debug)]
struct FailedExtension {
    at: std::time::Instant,
    wait: std::time::Duration,
    error: String,
}

/// How long the callers after a failed extension get its error without a new
/// attempt: this at first, doubled with each failure up to the maximum.
const EXTENSION_RETRY_MIN: std::time::Duration = std::time::Duration::from_millis(50);
const EXTENSION_RETRY_MAX: std::time::Duration = std::time::Duration::from_secs(1);

/// What an [`InoExtender`] is given.
pub type NoteWrite<'a> = &'a MountNotes<'a>;

/// See [`Meta::set_ino_extender`]: `(current_hi, wanted_hi, note_write)` to
/// the new top, at least `wanted_hi`, and the nonce the registry's record
/// holds at that top (the one the extender wrote, or the one it found
/// already recording the range). `note_write` hears of each read of
/// the record and of each write about to be sent. Blocking: called from the thread that
/// needs the inos, with no store lock held.
pub type InoExtender = std::sync::Arc<
    dyn Fn(u64, u64, NoteWrite<'_>) -> Result<(u64, String), MetaError> + Send + Sync,
>;

/// A directory with this many unconfirmed nonces, and at each multiple of it,
/// logs a warning (see [`Meta::note_mount_write`]).
const MANY_PENDING_NONCES: usize = 1024;

/// How many confirmed nonces a directory remembers (see `KV_MOUNT_RECENT`).
const MAX_RECENT_NONCES: usize = 64;

/// [`Meta::local_incarnation`] as of `r`.
pub(crate) fn incarnation_at(r: &impl Readable, meta: &Meta) -> Result<u32, MetaError> {
    let v = kv_get_u64(r, &meta.local, KV_INCARNATION)?.unwrap_or(0);
    u32::try_from(v).map_err(|_| MetaError::Invalid("incarnation is not a u32".into()))
}

/// The pending nonces as stored: comma-separated, oldest first.
fn pending_nonces(raw: Option<String>) -> Vec<String> {
    raw.map(|r| {
        r.split(',')
            .filter(|n| !n.is_empty())
            .map(str::to_owned)
            .collect()
    })
    .unwrap_or_default()
}

impl Meta {
    /// This state directory's own incarnation counter (0 before the first
    /// mount): the local half of `max(registry, local) + 1`.
    pub fn local_incarnation(&self) -> Result<u32, MetaError> {
        incarnation_at(&self.db.read_tx(), self)
    }

    /// The node-local ino counter: the local half of the reservation's lower
    /// bound.
    pub fn local_next_ino(&self) -> Result<u64, MetaError> {
        let r = self.db.read_tx();
        Ok(kv_get_u64(&r, &self.local, KV_NEXT_INO)?.unwrap_or(0))
    }

    /// The last confirmed nonces, oldest first ([`Self::mount_nonces`]'s
    /// confirmed one is the last).
    pub fn recent_mount_nonces(&self) -> Result<Vec<String>, MetaError> {
        let r = self.db.read_tx();
        Ok(pending_nonces(kv_get_tx(&r, &self.local, KV_MOUNT_RECENT)?))
    }

    /// The nonces of this directory's registry record writes: `(confirmed,
    /// pending)`, the pending ones oldest first, see
    /// [`Self::note_mount_write`].
    pub fn mount_nonces(&self) -> Result<(Option<String>, Vec<String>), MetaError> {
        let r = self.db.read_tx();
        Ok((
            kv_get_tx(&r, &self.local, KV_MOUNT_NONCE)?,
            pending_nonces(kv_get_tx(&r, &self.local, KV_MOUNT_PENDING)?),
        ))
    }

    /// Record, synced, that a write of the registry's mount record with
    /// `nonce` is about to be sent. Before the write: a crash or a lost reply
    /// after it lands leaves the record's nonce here as pending, which is how
    /// the next mount knows the record is this directory's own and not a
    /// later writer's (a restored copy has neither).
    ///
    /// Every PUT attempt has a nonce of its own and the pending ones are a
    /// **set** (oldest first): a write that landed unseen is not forgotten by
    /// the next attempt, and a nonce still names one write, so a backup taken
    /// while some are pending does not own the record a later mount writes.
    /// A write that landed is confirmed by the next read that sees it
    /// ([`Self::note_mount_holds`]), before another nonce is noted, so the
    /// set holds only writes never seen to land. It has no bound: any of them
    /// may still land (the version it names is the record's until another
    /// write lands), and a nonce dropped before that would have the next
    /// mount take this directory's own record for a stranger's and refuse the
    /// one directory that must mount. A later write's confirmation drops the
    /// older ones, and [`Self::note_mount_lost`] one the registry refused for
    /// good: neither can land any more. A directory gathers many only when the
    /// record's write fails attempt after attempt while the store otherwise
    /// answers, at some 37 bytes each: one per mount attempt, and at most one a
    /// second for a running mount ([`EXTENSION_RETRY_MAX`]).
    ///
    /// Synced by [`Self::sync`], as everything here is: the group commit's
    /// `fsync` of the store's journal, which returns once a sync that began
    /// after this commit is done.
    pub fn note_mount_write(&self, nonce: &str) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        let mut pending = pending_nonces(kv_get_tx(&tx, &self.local, KV_MOUNT_PENDING)?);
        if !pending.iter().any(|n| n == nonce) {
            pending.push(nonce.to_owned());
        }
        if pending.len().is_multiple_of(MANY_PENDING_NONCES) {
            tracing::warn!(
                unconfirmed = pending.len(),
                "the writes of this node's mount record keep failing; each one is remembered \
                 until a later one is confirmed"
            );
        }
        kv_set_tx(&mut tx, &self.local, KV_MOUNT_PENDING, &pending.join(","));
        tx.commit()?;
        self.sync()?;
        Ok(())
    }

    /// A successful read showed the registry's record holding `nonce`: when
    /// it is a pending one, that write landed, and it is confirmed now (its
    /// own and the older pending nonces go). Any other nonce is ignored.
    pub fn note_mount_holds(&self, nonce: &str) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        if self.confirm_nonce_tx(&mut tx, nonce)? {
            tx.commit()?;
            self.sync()?;
        }
        Ok(())
    }

    /// The registry refused the write noted with `nonce` for good (the record
    /// had moved from the version it was based on): it is forgotten. Not
    /// synced: one that comes back after a crash names a write that never
    /// lands.
    pub fn note_mount_lost(&self, nonce: &str) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        let mut pending = pending_nonces(kv_get_tx(&tx, &self.local, KV_MOUNT_PENDING)?);
        let before = pending.len();
        pending.retain(|n| n != nonce);
        if pending.len() == before {
            return Ok(());
        }
        if pending.is_empty() {
            tx.remove(&self.local, KV_MOUNT_PENDING.as_bytes().to_vec());
        } else {
            kv_set_tx(&mut tx, &self.local, KV_MOUNT_PENDING, &pending.join(","));
        }
        tx.commit()?;
        Ok(())
    }

    /// Confirm `nonce`, which the registry's record is known to hold: it
    /// becomes the confirmed nonce, and it and every pending nonce noted
    /// before it go (a write based on an older record version cannot land
    /// after this one). Those noted after it stay: their writes may be in
    /// flight. A nonce that is not pending is ignored (already confirmed,
    /// or not this directory's). Returns whether it was pending.
    fn confirm_nonce_tx(
        &self,
        tx: &mut SingleWriterWriteTx<'_>,
        nonce: &str,
    ) -> Result<bool, MetaError> {
        let pending = pending_nonces(kv_get_tx(tx, &self.local, KV_MOUNT_PENDING)?);
        let Some(i) = pending.iter().position(|n| n == nonce) else {
            return Ok(false);
        };
        kv_set_tx(tx, &self.local, KV_MOUNT_NONCE, nonce);
        let mut recent = pending_nonces(kv_get_tx(tx, &self.local, KV_MOUNT_RECENT)?);
        recent.push(nonce.to_owned());
        if recent.len() > MAX_RECENT_NONCES {
            recent.drain(..recent.len() - MAX_RECENT_NONCES);
        }
        kv_set_tx(tx, &self.local, KV_MOUNT_RECENT, &recent.join(","));
        let rest = pending[i + 1..].join(",");
        if rest.is_empty() {
            tx.remove(&self.local, KV_MOUNT_PENDING.as_bytes().to_vec());
        } else {
            kv_set_tx(tx, &self.local, KV_MOUNT_PENDING, &rest);
        }
        Ok(true)
    }

    /// Adopt the incarnation and ino range the registry granted this mount,
    /// in one synced transaction: the incarnation, the ino counter at the
    /// range's start, the range's top, and no per-directory cursors (those of
    /// an older copy of this directory point into blocks another process drew
    /// from). Synced before anything is minted under them: the lock table's
    /// grant ids are seeded above `incarnation << 40` (at most 2^40 grants per
    /// incarnation), so a value lost to a power cut would repeat the ids of
    /// the incarnation before.
    ///
    /// Refused whole when the grant is not above this directory: an
    /// incarnation at or below its own, past [`crate::INC_LIMIT`], a range
    /// that starts below its counter or holds no block. The registry's value
    /// is `max(registry, local) + 1`, so a refusal means a caller bug or a
    /// registry that is not the one this directory belongs to. It is refused
    /// too unless the write it came from was noted first
    /// ([`Self::note_mount_write`] with `nonce`), which it then confirms.
    pub fn adopt_mount(
        &self,
        incarnation: u32,
        ino_lo: u64,
        ino_hi: u64,
        nonce: &str,
    ) -> Result<(), MetaError> {
        if incarnation > crate::INC_LIMIT {
            return Err(MetaError::Invalid(format!(
                "incarnation {incarnation} is past the limit {}",
                crate::INC_LIMIT
            )));
        }
        let mut tx = self.db.write_tx();
        let current = kv_get_u64(&tx, &self.local, KV_INCARNATION)?.unwrap_or(0);
        if u64::from(incarnation) <= current {
            return Err(MetaError::Invalid(format!(
                "incarnation {incarnation} is not above this directory's {current}"
            )));
        }
        if !pending_nonces(kv_get_tx(&tx, &self.local, KV_MOUNT_PENDING)?)
            .iter()
            .any(|n| n == nonce)
        {
            return Err(MetaError::Invalid(
                "the registry write this grant came from was not noted first".into(),
            ));
        }
        let next_ino = kv_get_u64(&tx, &self.local, KV_NEXT_INO)?.unwrap_or(0);
        if ino_lo < next_ino || ino_hi < ino_lo.saturating_add(INO_BLOCK_SIZE) {
            return Err(MetaError::Invalid(format!(
                "ino range [{ino_lo}, {ino_hi}) is below this directory's counter {next_ino} \
                 or holds no block"
            )));
        }
        kv_set_tx(
            &mut tx,
            &self.local,
            KV_INCARNATION,
            &incarnation.to_string(),
        );
        kv_set_tx(&mut tx, &self.local, KV_NEXT_INO, &ino_lo.to_string());
        kv_set_tx(
            &mut tx,
            &self.local,
            KV_INO_RESERVED_HI,
            &ino_hi.to_string(),
        );
        self.confirm_nonce_tx(&mut tx, nonce)?;
        clear_ino_cursors(&mut tx, &self.ino_alloc)?;
        tx.commit()?;
        self.sync()?;
        Ok(())
    }

    /// The top of the reserved ino range, `None` before any mount adopted one.
    pub fn ino_reserved_hi(&self) -> Result<Option<u64>, MetaError> {
        let r = self.db.read_tx();
        kv_get_u64(&r, &self.local, KV_INO_RESERVED_HI)
    }

    /// What `blocks` more ino blocks above the counter need from the
    /// registry: `None` when the reserved range has room (or no range was
    /// ever adopted), else `(current top, wanted top)`.
    pub(crate) fn ino_room_missing(
        &self,
        r: &impl Readable,
        blocks: u64,
    ) -> Result<Option<(u64, u64)>, MetaError> {
        let Some(hi) = kv_get_u64(r, &self.local, KV_INO_RESERVED_HI)? else {
            return Ok(None);
        };
        let next = kv_get_u64(r, &self.local, KV_NEXT_INO)?.unwrap_or(0);
        let wanted = next
            .div_ceil(INO_BLOCK_SIZE)
            .saturating_add(blocks)
            .saturating_mul(INO_BLOCK_SIZE);
        Ok((wanted > hi).then_some((hi, wanted)))
    }

    /// Make room for `blocks` more ino blocks above the counter before a
    /// write that draws them inside its own transaction (a tree clone): the
    /// registry is asked for the range first, with no store lock held
    /// (skeleton: nothing).
    pub(crate) fn ensure_ino_room(&self, blocks: u64) -> Result<(), MetaError> {
        let missing = {
            let r = self.db.read_tx();
            self.ino_room_missing(&r, blocks)?
        };
        match missing {
            Some((hi, wanted)) => self.extend_through_registry(hi, wanted),
            None => Ok(()),
        }
    }

    /// The write transaction of a write that draws `blocks` ino blocks, with
    /// the room for them checked **under the writer lock**: the room is
    /// asked of the registry first (no store lock held), and once the
    /// transaction is open it is checked again, since a writer that went
    /// first may have drawn the last block. If so the transaction is dropped
    /// and the registry asked again, a bounded number of times: the draw
    /// inside the transaction then cannot meet the top of the range, and an
    /// operation never fails at a range boundary another operation crossed
    /// first.
    pub(crate) fn write_tx_with_ino_room(
        &self,
        blocks: u64,
    ) -> Result<SingleWriterWriteTx<'_>, MetaError> {
        let ((), tx) = self.admitted_write_tx_with_ino_room(blocks, || Ok(()))?;
        Ok(tx)
    }

    /// [`Self::write_tx_with_ino_room`] for a write that `admit` admits before the
    /// transaction opens, by a guard that must not be held while the registry is asked.
    pub(crate) fn admitted_write_tx_with_ino_room<A>(
        &self,
        blocks: u64,
        admit: impl Fn() -> Result<A, MetaError>,
    ) -> Result<(A, SingleWriterWriteTx<'_>), MetaError> {
        // Each pass either finds room or adds a range; more passes than
        // concurrent writers could take it away would be a registry that
        // keeps answering below what was asked.
        const PASSES: u32 = 8;
        let mut top = 0;
        for _ in 0..PASSES {
            self.ensure_ino_room(blocks)?;
            let admitted = admit()?;
            let tx = self.db.write_tx();
            match self.ino_room_missing(&tx, blocks)? {
                None => return Ok((admitted, tx)),
                Some((hi, _)) => top = hi,
            }
        }
        Err(MetaError::InoReserveExhausted { hi: top })
    }

    /// Ask the registry (the mount's extender) for a range up to at least
    /// `wanted`, and take it. With no extender (a store no mount ran on) or an
    /// answer below `wanted`, nothing is taken and the caller fails.
    ///
    /// One caller asks at a time ([`ExtensionGate`]); the ones that waited take
    /// what it got, or its error for a moment.
    pub(crate) fn extend_through_registry(&self, hi: u64, wanted: u64) -> Result<(), MetaError> {
        let mut gate = self.ino_extension.lock().unwrap_or_else(|e| e.into_inner());
        let hi = self.ino_reserved_hi()?.unwrap_or(hi);
        if hi >= wanted {
            return Ok(());
        }
        if let Some(f) = &gate.failed {
            if f.at.elapsed() < f.wait {
                return Err(MetaError::InoExtension(f.error.clone()));
            }
        }
        let asked = self.ask_registry_for_inos(hi, wanted);
        gate.failed = asked.as_ref().err().map(|e| FailedExtension {
            at: std::time::Instant::now(),
            wait: gate.failed.as_ref().map_or(EXTENSION_RETRY_MIN, |f| {
                (f.wait * 2).min(EXTENSION_RETRY_MAX)
            }),
            error: match e {
                MetaError::InoExtension(text) => text.clone(),
                other => other.to_string(),
            },
        });
        asked
    }

    fn ask_registry_for_inos(&self, hi: u64, wanted: u64) -> Result<(), MetaError> {
        let extender = self
            .ino_extender
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .ok_or(MetaError::InoReserveExhausted { hi })?;
        let holds = |nonce: &str| self.note_mount_holds(nonce);
        let will_write = |nonce: &str| self.note_mount_write(nonce);
        let lost = |nonce: &str| self.note_mount_lost(nonce);
        let (new_hi, held) = extender(
            hi,
            wanted,
            &MountNotes {
                holds: &holds,
                will_write: &will_write,
                lost: &lost,
            },
        )?;
        if new_hi < wanted {
            return Err(MetaError::InoExtension(format!(
                "the registry answered {new_hi}, below the {wanted} asked for"
            )));
        }
        self.extend_ino_reserve(new_hi, &held)
    }

    /// Raise the reserved range's top to `new_hi` (never lower it), and
    /// confirm the nonce the registry's record **holds** (`held`, as the
    /// extender saw it), when it is a pending one. Not whatever is pending:
    /// concurrent extensions each have a pending nonce, and one of them may
    /// find the record already carrying another's. The registry's record already holds the range: nothing to
    /// sync here (a restart adopts a new range anyway, and the nonce was
    /// synced when it was noted).
    pub fn extend_ino_reserve(&self, new_hi: u64, held: &str) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        let confirmed_now = self.confirm_nonce_tx(&mut tx, held)?;
        let Some(hi) = kv_get_u64(&tx, &self.local, KV_INO_RESERVED_HI)? else {
            return Err(MetaError::Invalid(
                "no ino range to extend: no mount adopted one".into(),
            ));
        };
        // The nonce the record holds is one this directory noted: a write of
        // its own (pending, or already confirmed by a read that saw it land).
        // Anything else, for an answer that raises the range, is a breach of
        // "every PUT notes a fresh nonce", and it is an error, not a shrug:
        // the next mount would take this directory's own record for a
        // stranger's. An answer that raises nothing (a later extension
        // already took the range) changes no ownership, and its nonce may
        // have left the recent list under a create storm: a no-op.
        if new_hi > hi
            && !confirmed_now
            && kv_get_tx(&tx, &self.local, KV_MOUNT_NONCE)?.as_deref() != Some(held)
            && !pending_nonces(kv_get_tx(&tx, &self.local, KV_MOUNT_RECENT)?)
                .iter()
                .any(|n| n == held)
        {
            return Err(MetaError::Invalid(format!(
                "the registry's record holds nonce {held}, which this directory never noted \
                 as pending or confirmed"
            )));
        }
        if new_hi > hi {
            kv_set_tx(
                &mut tx,
                &self.local,
                KV_INO_RESERVED_HI,
                &new_hi.to_string(),
            );
        }
        tx.commit()?;
        Ok(())
    }

    /// How this mount gets more inos when its reserved range runs out: given
    /// the range's current top and the top wanted, the registry's answer
    /// with the new one
    /// (`constellation_store_s3::mount::extend_ino_reserve`). Set by every
    /// mount, after [`Self::adopt_mount`]: a mount's extender is the registry's
    /// answer for that mount's incarnation only.
    pub fn set_ino_extender(&self, extender: InoExtender) {
        *self.ino_extender.write().unwrap_or_else(|e| e.into_inner()) = Some(extender);
    }

    /// What this directory holds that a mount can neither flush nor safely
    /// run again, as a short description (`None`: nothing): unshipped journal
    /// rows, queued replays, speculation applied ahead of the log, pending
    /// uploads. Each names the node that wrote it, and all of it may already
    /// have been executed by a process whose state this directory is not.
    pub fn unshipped_work(&self) -> Result<Option<String>, MetaError> {
        let journal = self.unmarked_journal_len()?;
        let replays = self.pending_replays()?.len();
        let speculation = self.speculation_counts()?.outstanding;
        let uploads = self.pending_upload_count()?;
        // (Whoever takes over from their owner asks for them under the old id,
        // and asks no retired node. What was streamed here is speculation.)
        let held = self.held_for_others()?.total();
        if journal == 0 && replays == 0 && speculation == 0 && uploads == 0 && held == 0 {
            return Ok(None);
        }
        Ok(Some(format!(
            "unshipped work ({journal} journal rows, {replays} queued replays, \
             {speculation} speculative effects, {uploads} pending uploads, {held} rows held for \
             other nodes)"
        )))
    }

    /// Whether this directory holds work under node id `old` that a new id
    /// would strand ([`Self::unshipped_work`]).
    pub fn check_can_reenroll(&self, old: u64) -> Result<(), MetaError> {
        if let Some(work) = self.unshipped_work()? {
            return Err(MetaError::Invalid(format!(
                "node {old} holds {work}; it cannot take a new node id until they are shipped \
                 (or, if they may be lost, `constellation export --force` gives the directory up)"
            )));
        }
        Ok(())
    }

    /// Replace this directory's node identity after the registry retired the
    /// old id for want of incarnations or inos, in one synced transaction: the
    /// new id and prefix, an ino counter at the start of the new prefix, no
    /// incarnation, range or cursors. `retire` is the old id, kept until the
    /// registry's tombstone for it is confirmed
    /// ([`Self::pending_retirement`]).
    ///
    /// Refused while this directory holds work under the old id: an unshipped
    /// journal row, a queued replay or a pending upload names the old node.
    pub fn reenroll_as(&self, old: u64, new: u64) -> Result<(), MetaError> {
        self.check_can_reenroll(old)?;
        if new >= 1u64 << (64 - INO_PREFIX_SHIFT) {
            return Err(MetaError::Invalid("node prefix out of range".into()));
        }
        let mut tx = self.db.write_tx();
        kv_set_tx(&mut tx, &self.local, "node_id", &new.to_string());
        kv_set_tx(&mut tx, &self.local, KV_NODE_PREFIX, &new.to_string());
        kv_set_tx(&mut tx, &self.local, KV_NEXT_INO, "1");
        kv_set_tx(&mut tx, &self.local, KV_INCARNATION, "0");
        tx.remove(&self.local, KV_INO_RESERVED_HI.as_bytes().to_vec());
        // Everything keyed by incarnation without a node id restarts with the
        // new id: the new id's record is its own (no nonce of the old one),
        // and the first incarnation that mints file tokens is recorded again
        // at its first start (ADR-91 R2), so incarnations 1.. of the new id
        // are not read as older than the old id's.
        tx.remove(&self.local, KV_MOUNT_NONCE.as_bytes().to_vec());
        tx.remove(&self.local, KV_MOUNT_RECENT.as_bytes().to_vec());
        tx.remove(&self.local, KV_MOUNT_PENDING.as_bytes().to_vec());
        tx.remove(&self.local, KV_FILE_TOKENS_SINCE.as_bytes().to_vec());
        kv_set_tx(
            &mut tx,
            &self.local,
            KV_RETIRE_AFTER_REENROLL,
            &old.to_string(),
        );
        clear_ino_cursors(&mut tx, &self.ino_alloc)?;
        tx.commit()?;
        self.sync()?;
        Ok(())
    }

    /// The old node id a re-enrollment replaced, until the registry's
    /// tombstone for it is confirmed ([`Self::retirement_confirmed`]).
    pub fn pending_retirement(&self) -> Result<Option<u64>, MetaError> {
        let r = self.db.read_tx();
        kv_get_u64(&r, &self.local, KV_RETIRE_AFTER_REENROLL)
    }

    pub fn retirement_confirmed(&self) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        tx.remove(&self.local, KV_RETIRE_AFTER_REENROLL.as_bytes().to_vec());
        tx.commit()?;
        self.sync()?;
        Ok(())
    }

    /// Tests only: a second store opened over a copy of this one's files
    /// as they are after a sync: the state directory a snapshot or backup
    /// taken now would hold.
    #[cfg(any(test, feature = "test-util"))]
    pub fn fork_for_tests(&self) -> Result<Meta, MetaError> {
        self.sync()?;
        let dst = tempfile::Builder::new()
            .prefix("constellation-meta-fork-")
            .tempdir()?
            .keep();
        if let Err(e) = copy_dir(&self.dir, &dst) {
            std::fs::remove_dir_all(&dst).ok();
            return Err(e);
        }
        // The copy owns its directory: it goes with the store, so a seed
        // that forks leaves nothing behind in the temp dir.
        Meta::open_owned_copy_for_tests(dst)
    }
}

/// Drop every per-directory block cursor.
fn clear_ino_cursors(
    tx: &mut SingleWriterWriteTx,
    ino_alloc: &SingleWriterTxKeyspace,
) -> Result<(), MetaError> {
    let keys: Vec<Vec<u8>> = tx
        .iter(ino_alloc)
        .map(|g| g.into_inner().map(|(k, _)| k.to_vec()))
        .collect::<Result<_, _>>()?;
    for k in keys {
        tx.remove(ino_alloc, k);
    }
    Ok(())
}

#[cfg(any(test, feature = "test-util"))]
fn copy_dir(from: &Path, to: &Path) -> Result<(), MetaError> {
    for entry in std::fs::read_dir(from)? {
        let entry = entry?;
        let target = to.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            std::fs::create_dir_all(&target)?;
            copy_dir(&entry.path(), &target)?;
        } else {
            std::fs::copy(entry.path(), &target)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::record::LogRecord;
    use crate::MetaStore;
    use constellation_fs_core::types::ROOT_INO;
    use std::collections::BTreeSet;

    const RESERVE: u64 = 1 << 20;

    fn counter(ino: constellation_fs_core::Ino) -> u64 {
        ino & ((1u64 << INO_PREFIX_SHIFT) - 1)
    }

    fn draw(m: &Meta, n: usize) -> Vec<u64> {
        // Two directories, so two cursors are in use.
        (0..n)
            .map(|i| counter(m.allocate_ino(ROOT_INO + (i as u64 % 2)).unwrap()))
            .collect()
    }

    /// Adopt a grant the way a mount does: its registry write noted first.
    fn adopt(m: &Meta, inc: u32, lo: u64, hi: u64) -> Result<(), MetaError> {
        let nonce = format!("test-{inc}-{lo}");
        m.note_mount_write(&nonce)?;
        m.adopt_mount(inc, lo, hi, &nonce)
    }

    /// An extender from a plain function of the range, over a registry
    /// record of its own: each call reads it (telling the directory which
    /// nonce it holds), notes a write with a nonce of its own, and writes it,
    /// one call at a time as a conditional PUT orders them.
    fn ext(f: impl Fn(u64, u64) -> Result<u64, MetaError> + Send + Sync + 'static) -> InoExtender {
        let n = std::sync::atomic::AtomicU64::new(0);
        let record = std::sync::Mutex::new(String::new());
        std::sync::Arc::new(move |hi: u64, wanted: u64, note: NoteWrite<'_>| {
            let mut held = record.lock().unwrap();
            if !held.is_empty() {
                (note.holds)(&held)?;
            }
            let nonce = format!(
                "ext-{}",
                n.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            );
            (note.will_write)(&nonce)?;
            let new_hi = f(hi, wanted)?;
            *held = nonce.clone();
            Ok((new_hi, nonce))
        })
    }

    /// A forked store's directory goes with it: a sim seed that snapshots a
    /// state directory leaves nothing in the temp dir (Q-RESTORE-TMP-BLOAT:
    /// each fork left its copy behind, filling the tmpfs in a long sweep).
    #[test]
    fn a_forked_store_removes_its_directory_when_dropped() {
        let m = Meta::open_in_memory().unwrap();
        m.set_node_prefix(3).unwrap();
        adopt(&m, 1, 1024, 1024 + RESERVE).unwrap();
        let copy = m.fork_for_tests().unwrap();
        let dir = copy.dir.clone();
        assert!(
            dir.read_dir().unwrap().count() > 0,
            "premise: the copy holds files"
        );
        drop(copy);
        assert!(!dir.exists(), "the dropped fork left {}", dir.display());
    }

    fn cursors(m: &Meta) -> usize {
        m.db.read_tx().iter(&m.ino_alloc).count()
    }

    /// T2: a directory copied after incarnation 1 and run again after the
    /// registry went on to incarnation 3 adopts incarnation 4 and a range
    /// above everything handed out, and drops the cursors that point into the
    /// blocks the later mounts used. Red before: the copy drew the same blocks.
    #[test]
    fn a_restored_directory_adopts_above_the_registry_and_drops_its_cursors() {
        let m = Meta::open_in_memory().unwrap();
        m.set_node_prefix(3).unwrap();
        adopt(&m, 1, 1024, 1024 + RESERVE).unwrap();
        let mut used: BTreeSet<u64> = draw(&m, 3).into_iter().collect();
        let d0 = m.fork_for_tests().unwrap();
        assert_eq!(d0.local_incarnation().unwrap(), 1);
        assert!(cursors(&d0) > 0, "the copy holds cursors");
        used.extend(draw(&m, 5));
        adopt(&m, 2, 1024 + RESERVE, 1024 + 2 * RESERVE).unwrap();
        used.extend(draw(&m, 5));
        adopt(&m, 3, 1024 + 2 * RESERVE, 1024 + 3 * RESERVE).unwrap();
        used.extend(draw(&m, 5));
        assert!(used.len() > 10, "premise: the lost process handed out inos");

        let lo = 1024 + 3 * RESERVE;
        adopt(&d0, 4, lo, lo + RESERVE).unwrap();
        assert_eq!(d0.local_incarnation().unwrap(), 4);
        assert_eq!(cursors(&d0), 0, "cursors from the copy are dropped");
        assert_eq!(d0.ino_reserved_hi().unwrap(), Some(lo + RESERVE));
        let fresh = draw(&d0, 6);
        assert!(!fresh.is_empty());
        for c in fresh {
            assert!(!used.contains(&c), "ino counter {c} was handed out before");
            assert!((lo..lo + RESERVE).contains(&c), "{c} outside [{lo}, ..)");
        }
    }

    /// A grant below what this directory already has is refused whole: the
    /// registry cannot be behind the directory it adopts for.
    #[test]
    fn an_adoption_below_the_directory_or_past_the_limit_is_refused() {
        let m = Meta::open_in_memory().unwrap();
        m.set_node_prefix(3).unwrap();
        adopt(&m, 5, 1024, 1024 + RESERVE).unwrap();
        m.allocate_ino(10).unwrap();
        for (inc, lo, hi) in [
            (5, 1024 + RESERVE, 1024 + 2 * RESERVE),
            (4, 1024 + RESERVE, 1024 + 2 * RESERVE),
            (crate::INC_LIMIT + 1, 1024 + RESERVE, 1024 + 2 * RESERVE),
            (6, 1024, 1024 + RESERVE),
            (6, 1024 + RESERVE, 1024 + RESERVE),
        ] {
            assert!(adopt(&m, inc, lo, hi).is_err(), "{inc} {lo} {hi}");
        }
        assert_eq!(m.local_incarnation().unwrap(), 5);
    }

    /// The reserved range is a hard bound: a block that would cross its top
    /// is not drawn.
    #[test]
    fn a_block_draw_never_crosses_the_reserved_range() {
        let m = Meta::open_in_memory().unwrap();
        m.set_node_prefix(3).unwrap();
        let lo = 1024;
        adopt(&m, 1, lo, lo + 2 * INO_BLOCK_SIZE).unwrap();
        // Three directories, each wants its own block.
        m.allocate_ino(10).unwrap();
        m.allocate_ino(11).unwrap();
        let err = m.allocate_ino(12);
        assert!(
            matches!(err, Err(MetaError::InoReserveExhausted { hi }) if hi == lo + 2 * INO_BLOCK_SIZE),
            "{err:?}"
        );
        // A directory with room in its block still allocates.
        m.allocate_ino(10).unwrap();
    }

    /// With an extender the third block is drawn after the range grows.
    #[test]
    fn an_exhausted_range_is_extended_through_the_registry() {
        let m = Meta::open_in_memory().unwrap();
        m.set_node_prefix(3).unwrap();
        let lo = 1024;
        let hi = lo + 2 * INO_BLOCK_SIZE;
        adopt(&m, 1, lo, hi).unwrap();
        m.set_ino_extender(ext(move |cur, _| {
            assert_eq!(cur, hi, "the extender is given the current top");
            Ok(cur + RESERVE)
        }));
        m.allocate_ino(10).unwrap();
        m.allocate_ino(11).unwrap();
        let third = counter(m.allocate_ino(12).unwrap());
        assert!(third >= hi && third < hi + INO_BLOCK_SIZE, "{third}");
        assert_eq!(m.ino_reserved_hi().unwrap(), Some(hi + RESERVE));
    }

    /// A write that draws many blocks in one transaction asks for them first.
    #[test]
    fn room_for_many_blocks_is_asked_for_before_the_write() {
        let m = Meta::open_in_memory().unwrap();
        m.set_node_prefix(3).unwrap();
        let hi = 1024 + 2 * INO_BLOCK_SIZE;
        adopt(&m, 1, 1024, hi).unwrap();
        let wanted = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = wanted.clone();
        m.set_ino_extender(ext(move |cur, want| {
            seen.lock().unwrap().push((cur, want));
            Ok(want + INO_BLOCK_SIZE)
        }));
        m.ensure_ino_room(1).unwrap();
        assert!(wanted.lock().unwrap().is_empty(), "a block fits");
        m.ensure_ino_room(5).unwrap();
        assert_eq!(
            *wanted.lock().unwrap(),
            vec![(hi, 1024 + 5 * INO_BLOCK_SIZE)]
        );
        assert_eq!(
            m.ino_reserved_hi().unwrap(),
            Some(1024 + 6 * INO_BLOCK_SIZE)
        );
    }

    /// A failing extension fails the create: nothing is drawn outside the range.
    #[test]
    fn a_refused_extension_fails_the_allocation() {
        let m = Meta::open_in_memory().unwrap();
        m.set_node_prefix(3).unwrap();
        adopt(&m, 1, 1024, 1024 + INO_BLOCK_SIZE).unwrap();
        m.set_ino_extender(ext(|_, _| {
            Err(MetaError::InoExtension("superseded".into()))
        }));
        m.allocate_ino(10).unwrap();
        assert!(m.allocate_ino(11).is_err());
        assert_eq!(m.ino_reserved_hi().unwrap(), Some(1024 + INO_BLOCK_SIZE));
    }

    /// T4 (premise, green on both trees): a durable create of an ino that
    /// already exists is skipped as "the same record applied again", so a
    /// different file created under a reused ino is silently missing here.
    /// This is why an ino must never be handed out twice.
    #[test]
    fn a_second_create_under_a_used_ino_is_skipped_not_applied() {
        let rec = |name: &str| LogRecord::Create {
            parent: ROOT_INO,
            name: name.into(),
            ino: (3 << INO_PREFIX_SHIFT) | 2048,
            mode: 0o644,
            uid: 0,
            gid: 0,
            time_ns: 1,
        };
        let r = Meta::open_in_memory().unwrap();
        r.apply_records(&[rec("a")]).unwrap();
        r.apply_records(&[rec("b")]).unwrap();
        assert!(r.lookup(ROOT_INO, "a").unwrap().is_some());
        assert!(
            r.lookup(ROOT_INO, "b").unwrap().is_none(),
            "the second file never appears: the replica holds one file for two creates"
        );
    }

    /// M3: a re-enrolled directory starts the new id's incarnations from 1
    /// with nothing keyed by the old id's: the ADR-91 first-file-token
    /// incarnation is recorded again (not kept at the old id's value, which
    /// would read the new id's first incarnations as older than it), and the
    /// registry-write nonces of the old record are gone. Red before: the
    /// value 5 survived.
    #[test]
    fn re_enrolling_forgets_what_is_keyed_by_the_old_ids_incarnations() {
        let m = Meta::open_in_memory().unwrap();
        m.set_node_prefix(3).unwrap();
        adopt(&m, 5, 1024, 1024 + RESERVE).unwrap();
        assert_eq!(m.file_tokens_since(5).unwrap(), 5, "premise: recorded");
        assert!(m.mount_nonces().unwrap().0.is_some(), "premise: a nonce");
        m.reenroll_as(3, 4).unwrap();
        assert_eq!(m.mount_nonces().unwrap(), (None, vec![]));
        assert_eq!(
            m.file_tokens_since(1).unwrap(),
            1,
            "the new id's first incarnation is the first with file tokens"
        );
    }

    /// The nonce chain: noted before the write, confirmed by the adoption or
    /// the extension, and a grant whose write was not noted is refused.
    #[test]
    fn a_grant_is_confirmed_only_for_the_write_that_was_noted() {
        let m = Meta::open_in_memory().unwrap();
        m.set_node_prefix(3).unwrap();
        assert!(m.adopt_mount(1, 1024, 1024 + RESERVE, "n1").is_err());
        m.note_mount_write("n1").unwrap();
        assert_eq!(m.mount_nonces().unwrap(), (None, vec!["n1".to_string()]));
        assert!(m.adopt_mount(1, 1024, 1024 + RESERVE, "other").is_err());
        m.adopt_mount(1, 1024, 1024 + RESERVE, "n1").unwrap();
        assert_eq!(m.mount_nonces().unwrap(), (Some("n1".into()), vec![]));
        // An extension notes its write too, and confirms it.
        m.set_ino_extender(std::sync::Arc::new(
            move |cur: u64, _wanted: u64, note: NoteWrite<'_>| {
                (note.will_write)("n2")?;
                Ok((cur + RESERVE, "n2".to_string()))
            },
        ));
        m.extend_through_registry(1024 + RESERVE, 1024 + RESERVE + 1)
            .unwrap();
        assert_eq!(m.mount_nonces().unwrap(), (Some("n2".into()), vec![]));
    }

    /// Every write has a nonce of its own and the pending ones are a set: a
    /// write that landed unseen stays recognised, and a confirmation drops it
    /// and the older ones, not the ones noted after it (in flight). Red with
    /// the pending nonce reused: a backup taken in the window then owned the
    /// record a later mount wrote.
    #[test]
    fn pending_nonces_are_a_set_and_a_confirmation_drops_through_its_own() {
        let m = Meta::open_in_memory().unwrap();
        m.set_node_prefix(3).unwrap();
        for n in ["n1", "n2", "n3"] {
            m.note_mount_write(n).unwrap();
        }
        m.note_mount_write("n2").unwrap();
        assert_eq!(
            m.mount_nonces().unwrap(),
            (None, vec!["n1".into(), "n2".into(), "n3".into()]),
            "oldest first, no duplicate"
        );
        m.adopt_mount(1, 1024, 1024 + RESERVE, "n2").unwrap();
        assert_eq!(
            m.mount_nonces().unwrap(),
            (Some("n2".into()), vec!["n3".into()]),
            "n1 and n2 go, n3 may still be in flight"
        );
    }

    /// No pending nonce is dropped for want of room: any of the writes may
    /// still land. A later one's confirmation drops them all.
    #[test]
    fn the_pending_set_keeps_every_write_in_doubt() {
        let m = Meta::open_in_memory().unwrap();
        m.set_node_prefix(3).unwrap();
        let n = MANY_PENDING_NONCES + 5;
        for i in 0..n {
            m.note_mount_write(&format!("n{i}")).unwrap();
        }
        let (_, pending) = m.mount_nonces().unwrap();
        assert_eq!(pending.len(), n);
        assert_eq!(pending[0], "n0");
        m.note_mount_holds(&format!("n{}", n - 1)).unwrap();
        assert_eq!(
            m.mount_nonces().unwrap(),
            (Some(format!("n{}", n - 1)), vec![])
        );
    }

    /// A write the registry refused for good is forgotten; the others stay.
    #[test]
    fn a_refused_write_is_forgotten() {
        let m = Meta::open_in_memory().unwrap();
        m.set_node_prefix(3).unwrap();
        for n in ["n1", "n2"] {
            m.note_mount_write(n).unwrap();
        }
        m.note_mount_lost("n1").unwrap();
        m.note_mount_lost("never").unwrap();
        assert_eq!(m.mount_nonces().unwrap(), (None, vec!["n2".to_string()]));
        m.note_mount_lost("n2").unwrap();
        assert_eq!(m.mount_nonces().unwrap(), (None, vec![]));
    }

    /// Over a registry that refuses every write, a create storm asks (and
    /// notes a nonce) once per wait, not once per create, and the creates in
    /// between fail with the same error; once the registry answers and the
    /// wait is over the next create goes on. Red before: one nonce a create.
    #[test]
    fn failing_extensions_are_asked_for_once_per_wait() {
        use std::sync::atomic::{AtomicBool, AtomicU32, Ordering::SeqCst};
        let m = Meta::open_in_memory().unwrap();
        m.set_node_prefix(3).unwrap();
        let hi = 1024 + INO_BLOCK_SIZE;
        adopt(&m, 1, 1024, hi).unwrap();
        let (asked, up) = (
            std::sync::Arc::new(AtomicU32::new(0)),
            std::sync::Arc::new(AtomicBool::new(false)),
        );
        let (a, u) = (asked.clone(), up.clone());
        m.set_ino_extender(std::sync::Arc::new(
            move |_: u64, wanted: u64, note: NoteWrite<'_>| {
                let nonce = format!("e{}", a.fetch_add(1, SeqCst));
                (note.will_write)(&nonce)?;
                if u.load(SeqCst) {
                    Ok((wanted + RESERVE, nonce))
                } else {
                    Err(MetaError::InoExtension("503".into()))
                }
            },
        ));
        let began = std::time::Instant::now();
        for _ in 0..500 {
            let err = m.extend_through_registry(hi, hi + 1).unwrap_err();
            assert_eq!(
                err.to_string(),
                MetaError::InoExtension("503".into()).to_string()
            );
        }
        // One at once, and at most one per shortest wait after it.
        let most = 1 + began.elapsed().as_millis() / EXTENSION_RETRY_MIN.as_millis();
        let n = asked.load(SeqCst);
        assert!(u128::from(n) <= most, "{n} asked, at most {most}");
        assert_eq!(m.mount_nonces().unwrap().1.len(), n as usize);
        up.store(true, SeqCst);
        std::thread::sleep(EXTENSION_RETRY_MAX);
        m.extend_through_registry(hi, hi + 1).unwrap();
        assert_eq!(m.mount_nonces().unwrap().1, Vec::<String>::new());
    }

    /// Creates that find the range used up together ask the registry once.
    #[test]
    fn extensions_wanted_together_are_asked_for_once() {
        use std::sync::atomic::{AtomicU32, Ordering::SeqCst};
        let m = Meta::open_in_memory().unwrap();
        m.set_node_prefix(3).unwrap();
        let hi = 1024 + INO_BLOCK_SIZE;
        adopt(&m, 1, 1024, hi).unwrap();
        let asked = std::sync::Arc::new(AtomicU32::new(0));
        let a = asked.clone();
        m.set_ino_extender(std::sync::Arc::new(
            move |_: u64, wanted: u64, note: NoteWrite<'_>| {
                let nonce = format!("e{}", a.fetch_add(1, SeqCst));
                (note.will_write)(&nonce)?;
                std::thread::sleep(std::time::Duration::from_millis(100));
                Ok((wanted + RESERVE, nonce))
            },
        ));
        let start = std::sync::Barrier::new(4);
        std::thread::scope(|t| {
            for _ in 0..4 {
                t.spawn(|| {
                    start.wait();
                    m.extend_through_registry(hi, hi + 1).unwrap();
                });
            }
        });
        assert_eq!(asked.load(SeqCst), 1);
    }

    /// The note is on stable storage when it returns: a real sync of the
    /// store ran after its commit.
    #[test]
    fn a_note_is_synced() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("m.db");
        let m = Meta::open(&path).unwrap();
        m.set_node_prefix(3).unwrap();
        m.arm_power_loss_for_tests().unwrap();
        let before = m.syncs.load(std::sync::atomic::Ordering::Relaxed);
        m.note_mount_write("n1").unwrap();
        assert!(m.syncs.load(std::sync::atomic::Ordering::Relaxed) > before);
        m.drop_losing_unsynced_for_tests();
        let m = Meta::open(&path).unwrap();
        assert_eq!(m.mount_nonces().unwrap(), (None, vec!["n1".to_string()]));
    }

    /// An extension confirms the nonce the record holds, never a pending one
    /// that is another write's: one that found its range already recorded
    /// (`held` the confirmed nonce) leaves a write in flight pending.
    #[test]
    fn an_extension_that_found_its_range_recorded_leaves_a_write_in_flight_pending() {
        let m = Meta::open_in_memory().unwrap();
        m.set_node_prefix(3).unwrap();
        m.note_mount_write("n1").unwrap();
        m.adopt_mount(1, 1024, 1024 + RESERVE, "n1").unwrap();
        // Another extension has noted its write and not yet confirmed it.
        m.note_mount_write("n2").unwrap();
        m.extend_ino_reserve(1024 + RESERVE, "n1").unwrap();
        assert_eq!(
            m.mount_nonces().unwrap(),
            (Some("n1".into()), vec!["n2".to_string()])
        );
        m.extend_ino_reserve(1024 + RESERVE, "n2").unwrap();
        assert_eq!(m.mount_nonces().unwrap(), (Some("n2".into()), vec![]));
    }

    /// MUST (extension race): when one extension's write has landed and the
    /// other reads the record and finds its range, both end with the nonce the
    /// record holds confirmed and nothing wrongly pending: the next mount of
    /// this live directory is not taken for a restore. The extender honours
    /// the notes, as the registry's does: a read that shows a pending nonce
    /// confirms it, a write notes a nonce of its own first.
    #[test]
    fn racing_extensions_confirm_the_nonce_the_record_holds() {
        for _ in 0..5 {
            let m = std::sync::Arc::new(Meta::open_in_memory().unwrap());
            m.set_node_prefix(3).unwrap();
            let hi = 1024 + INO_BLOCK_SIZE;
            adopt(&m, 1, 1024, hi).unwrap();
            let record = std::sync::Arc::new(std::sync::Mutex::new((hi, "adopted".to_string())));
            let wrote = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
            let n = std::sync::Arc::new(std::sync::atomic::AtomicU32::new(0));
            let (r, w) = (record.clone(), wrote.clone());
            m.set_ino_extender(std::sync::Arc::new(
                move |cur: u64, wanted: u64, note: NoteWrite<'_>| {
                    let id = n.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    if id == 0 {
                        (note.will_write)("cand-0")?;
                        let mut rec = r.lock().unwrap();
                        *rec = (wanted.max(rec.0 + RESERVE), "cand-0".to_string());
                        let hi = rec.0;
                        drop(rec);
                        w.store(true, std::sync::atomic::Ordering::SeqCst);
                        Ok((hi, "cand-0".to_string()))
                    } else {
                        // Reads after the first's write landed: the range is
                        // recorded, and the record holds the first's nonce.
                        while !w.load(std::sync::atomic::Ordering::SeqCst) {
                            std::thread::yield_now();
                        }
                        let rec = r.lock().unwrap().clone();
                        assert!(rec.0 > cur && rec.0 >= wanted);
                        (note.holds)(&rec.1)?;
                        Ok((rec.0, rec.1))
                    }
                },
            ));
            let handles: Vec<_> = (0..2)
                .map(|_| {
                    let m = m.clone();
                    std::thread::spawn(move || {
                        m.ask_registry_for_inos(hi, hi + 1).unwrap();
                    })
                })
                .collect();
            for h in handles {
                h.join().unwrap();
            }
            let held = record.lock().unwrap().1.clone();
            assert_eq!(m.mount_nonces().unwrap(), (Some(held), vec![]));
        }
    }

    /// A stale answer (its range already taken by later extensions, more than
    /// the recent list keeps having confirmed since) is a no-op, not an error:
    /// a create storm must not fail a healthy extension with EIO. Red when the
    /// breach is raised whatever the range.
    #[test]
    fn a_superseded_answer_is_a_no_op_after_many_confirmations() {
        let m = Meta::open_in_memory().unwrap();
        m.set_node_prefix(3).unwrap();
        m.note_mount_write("n0").unwrap();
        m.adopt_mount(1, 1024, 1024 + RESERVE, "n0").unwrap();
        let mut hi = 1024 + RESERVE;
        // Ea read the record and found "h" holding the range it asked for.
        m.note_mount_write("h").unwrap();
        m.note_mount_holds("h").unwrap();
        for i in 0..MAX_RECENT_NONCES + 3 {
            let n = format!("later-{i}");
            m.note_mount_write(&n).unwrap();
            hi += RESERVE;
            m.extend_ino_reserve(hi, &n).unwrap();
        }
        m.extend_ino_reserve(1024 + RESERVE, "h")
            .expect("a superseded answer changes nothing");
        assert_eq!(m.ino_reserved_hi().unwrap(), Some(hi));
        // The same nonce, raising the range, is the breach.
        assert!(m.extend_ino_reserve(hi + RESERVE, "h").is_err());
    }

    /// A write confirmed by a read (the next extension saw it land) is
    /// confirmed again by its own writer after the later write was: that is
    /// not a breach.
    #[test]
    fn a_writer_confirms_its_own_nonce_after_a_later_write_was_confirmed() {
        let m = Meta::open_in_memory().unwrap();
        m.set_node_prefix(3).unwrap();
        m.note_mount_write("n0").unwrap();
        m.adopt_mount(1, 1024, 1024 + RESERVE, "n0").unwrap();
        m.note_mount_write("e2").unwrap();
        // E3 reads E2's record (confirming it), notes and lands its own.
        m.note_mount_holds("e2").unwrap();
        m.note_mount_write("e3").unwrap();
        m.extend_ino_reserve(1024 + RESERVE, "e3").unwrap();
        assert_eq!(m.mount_nonces().unwrap(), (Some("e3".into()), vec![]));
        // E2's own thread now confirms the nonce it wrote.
        m.extend_ino_reserve(1024 + RESERVE, "e2").unwrap();
        assert_eq!(m.mount_nonces().unwrap(), (Some("e3".into()), vec![]));
    }

    /// SHOULD (every PUT notes a fresh nonce): confirming the nonce the record
    /// holds when the directory never noted it as pending, and it is not the
    /// confirmed one, is an invariant breach and an error, not a shrug. The
    /// scenario: Ea notes na, Eb notes nb and lands (confirming nb drops na);
    /// Ea re-PUTs the same na after a 412 and lands: na is then no longer
    /// pending. Red before: it returned Ok and left confirmed at nb while the
    /// record held na.
    #[test]
    fn an_extension_confirming_a_nonce_it_no_longer_has_pending_is_an_error() {
        let m = Meta::open_in_memory().unwrap();
        m.set_node_prefix(3).unwrap();
        m.note_mount_write("n0").unwrap();
        m.adopt_mount(1, 1024, 1024 + RESERVE, "n0").unwrap();
        m.note_mount_write("na").unwrap();
        m.note_mount_write("nb").unwrap();
        m.extend_ino_reserve(1024 + RESERVE, "nb").unwrap();
        assert_eq!(m.mount_nonces().unwrap(), (Some("nb".into()), vec![]));
        let err = m.extend_ino_reserve(1024 + 2 * RESERVE, "na");
        assert!(
            err.is_err(),
            "na was dropped, the record cannot hold it: {err:?}"
        );
        let err = m.extend_ino_reserve(1024 + 2 * RESERVE, "never-noted");
        assert!(err.is_err(), "{err:?}");
        // The confirmed nonce itself is fine (a read after the confirmation).
        m.extend_ino_reserve(1024 + RESERVE, "nb").unwrap();
    }

    /// M1: what a mount cannot safely run again is named: unshipped rows.
    #[test]
    fn unshipped_work_is_named_and_a_clean_directory_has_none() {
        let m = Meta::open_in_memory().unwrap();
        m.set_node_prefix(3).unwrap();
        assert_eq!(m.unshipped_work().unwrap(), None);
        m.create(ROOT_INO, "f", 0o644, 0, 0).unwrap();
        let work = m.unshipped_work().unwrap().expect("a journal row");
        assert!(work.contains("journal rows"), "{work}");
    }

    /// Fails before: the old id was retired, and with it the copy that a
    /// takeover from the rows' owner asks it for.
    #[test]
    fn rows_held_for_another_node_keep_the_node_id() {
        let m = Meta::open_in_memory().unwrap();
        m.set_node_prefix(3).unwrap();
        let rid = crate::Rid {
            node: 1,
            incarnation: 1,
            seq: 1,
        };
        let row = crate::BackupTx {
            first: 1,
            last: 1,
            records: vec![crate::LogRecord::Completed { rid }],
            origin: (0, 0),
        };
        m.backup_append(4, &[row]).unwrap();
        let work = m.unshipped_work().unwrap().expect("a held row");
        assert!(work.contains("1 rows held for other nodes"), "{work}");
        m.check_can_reenroll(3).unwrap_err();
    }

    /// SHOULD (range-boundary race): creators that all pass the room check
    /// before any of them draws a block do not fail when the range has room
    /// for fewer blocks than there are creators: each re-checks under the
    /// writer lock and asks the registry again. Red before: the last ones
    /// failed with `InoReserveExhausted`.
    #[test]
    fn creators_racing_for_the_last_block_all_succeed() {
        use crate::MetaStore;
        for _ in 0..20 {
            let m = std::sync::Arc::new(Meta::open_in_memory().unwrap());
            m.set_node_prefix(3).unwrap();
            // Parents first (their own block), then a range of one block.
            let parents: Vec<_> = (0..8)
                .map(|i| {
                    m.mkdir(ROOT_INO, &format!("d{i}"), 0o755, 0, 0)
                        .unwrap()
                        .ino
                })
                .collect();
            let next = m.local_next_ino().unwrap().div_ceil(INO_BLOCK_SIZE) * INO_BLOCK_SIZE;
            adopt(&m, 1, next, next + INO_BLOCK_SIZE).unwrap();
            // Only one more block at a time: every creator crosses a top.
            m.set_ino_extender(ext(move |cur, _| Ok(cur + INO_BLOCK_SIZE)));
            let barrier = std::sync::Arc::new(std::sync::Barrier::new(parents.len()));
            let handles: Vec<_> = parents
                .into_iter()
                .map(|p| {
                    let (m, b) = (m.clone(), barrier.clone());
                    std::thread::spawn(move || {
                        b.wait();
                        m.create(p, "f", 0o644, 0, 0).map(|a| a.ino)
                    })
                })
                .collect();
            let mut inos = BTreeSet::new();
            for h in handles {
                let ino = h.join().unwrap().expect("a create at a range boundary");
                assert!(inos.insert(ino), "ino {ino} handed out twice");
            }
            assert_eq!(inos.len(), 8, "premise: every creator created");
        }
    }
}
