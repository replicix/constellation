//! Mount adoption (Q-INCARNATION-REUSE): the incarnation and the ino range a
//! mount runs under come from the registry, not from the state directory
//! alone (`constellation_store_s3::mount`), so a state directory restored
//! from an older copy cannot repeat what an earlier process minted.

use super::*;

/// See [`Meta::set_ino_extender`]: `(current_hi, wanted_hi)` to the new top, at
/// least `wanted_hi`. Blocking: called from the thread that needs the inos,
/// with no store lock held.
pub type InoExtender = std::sync::Arc<dyn Fn(u64, u64) -> Result<u64, MetaError> + Send + Sync>;

impl Meta {
    /// This state directory's own incarnation counter (0 before the first
    /// mount): the local half of `max(registry, local) + 1`.
    pub fn local_incarnation(&self) -> Result<u32, MetaError> {
        let r = self.db.read_tx();
        let v = kv_get_u64(&r, &self.local, KV_INCARNATION)?.unwrap_or(0);
        u32::try_from(v).map_err(|_| MetaError::Invalid("incarnation is not a u32".into()))
    }

    /// The node-local ino counter: the local half of the reservation's lower
    /// bound.
    pub fn local_next_ino(&self) -> Result<u64, MetaError> {
        let r = self.db.read_tx();
        Ok(kv_get_u64(&r, &self.local, KV_NEXT_INO)?.unwrap_or(0))
    }

    /// Adopt the incarnation and ino range the registry granted this mount
    /// (skeleton: the incarnation only).
    pub fn adopt_mount(
        &self,
        incarnation: u32,
        _ino_lo: u64,
        _ino_hi: u64,
    ) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        kv_set_tx(&mut tx, &self.local, KV_INCARNATION, &incarnation.to_string());
        tx.commit()?;
        self.db.persist(fjall::PersistMode::SyncAll)?;
        Ok(())
    }

    /// The top of the reserved ino range, `None` before any mount adopted one.
    pub fn ino_reserved_hi(&self) -> Result<Option<u64>, MetaError> {
        let r = self.db.read_tx();
        kv_get_u64(&r, &self.local, KV_INO_RESERVED_HI)
    }

    /// Make room for `blocks` more ino blocks above the counter before a
    /// write that draws them inside its own transaction (a tree clone): the
    /// registry is asked for the range first, with no store lock held
    /// (skeleton: nothing).
    pub(crate) fn ensure_ino_room(&self, _blocks: u64) -> Result<(), MetaError> {
        Ok(())
    }

    /// Raise the reserved range's top to `new_hi` (skeleton: nothing).
    pub fn extend_ino_reserve(&self, _new_hi: u64) -> Result<(), MetaError> {
        Ok(())
    }

    /// How this mount gets more inos when its reserved range runs out: given
    /// the range's current top and the top wanted, the registry's answer
    /// with the new one
    /// (`constellation_store_s3::mount::extend_ino_reserve`). Set by every
    /// mount, after [`Self::adopt_mount`]: a mount's extender is the registry's
    /// answer for that mount's incarnation only.
    pub fn set_ino_extender(&self, extender: InoExtender) {
        *self
            .ino_extender
            .write()
            .unwrap_or_else(|e| e.into_inner()) = Some(extender);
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
        copy_dir(&self.dir, &dst)?;
        Meta::open(&dst)
    }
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
        m.adopt_mount(1, 1024, 1024 + RESERVE).unwrap();
        let mut used: BTreeSet<u64> = draw(&m, 3).into_iter().collect();
        let d0 = m.fork_for_tests().unwrap();
        assert_eq!(d0.local_incarnation().unwrap(), 1);
        assert!(cursors(&d0) > 0, "the copy holds cursors");
        used.extend(draw(&m, 5));
        m.adopt_mount(2, 1024 + RESERVE, 1024 + 2 * RESERVE).unwrap();
        used.extend(draw(&m, 5));
        m.adopt_mount(3, 1024 + 2 * RESERVE, 1024 + 3 * RESERVE)
            .unwrap();
        used.extend(draw(&m, 5));
        assert!(used.len() > 10, "premise: the lost process handed out inos");

        let lo = 1024 + 3 * RESERVE;
        d0.adopt_mount(4, lo, lo + RESERVE).unwrap();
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
        m.adopt_mount(5, 1024, 1024 + RESERVE).unwrap();
        for (inc, lo, hi) in [
            (5, 1024 + RESERVE, 1024 + 2 * RESERVE),
            (4, 1024 + RESERVE, 1024 + 2 * RESERVE),
            (crate::INC_LIMIT + 1, 1024 + RESERVE, 1024 + 2 * RESERVE),
            (6, 1024, 1024 + RESERVE),
            (6, 1024 + RESERVE, 1024 + RESERVE),
        ] {
            assert!(m.adopt_mount(inc, lo, hi).is_err(), "{inc} {lo} {hi}");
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
        m.adopt_mount(1, lo, lo + 2 * INO_BLOCK_SIZE).unwrap();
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
        m.adopt_mount(1, lo, hi).unwrap();
        m.set_ino_extender(std::sync::Arc::new(move |cur, _| {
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
        m.adopt_mount(1, 1024, hi).unwrap();
        let wanted = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = wanted.clone();
        m.set_ino_extender(std::sync::Arc::new(move |cur, want| {
            seen.lock().unwrap().push((cur, want));
            Ok(want + INO_BLOCK_SIZE)
        }));
        m.ensure_ino_room(1).unwrap();
        assert!(wanted.lock().unwrap().is_empty(), "a block fits");
        m.ensure_ino_room(5).unwrap();
        assert_eq!(*wanted.lock().unwrap(), vec![(hi, 1024 + 5 * INO_BLOCK_SIZE)]);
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
        m.adopt_mount(1, 1024, 1024 + INO_BLOCK_SIZE).unwrap();
        m.set_ino_extender(std::sync::Arc::new(|_, _| {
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
}
