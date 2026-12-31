//! Convergent replay: applying a batch of [`LogRecord`]s — from a
//! shipped segment, a bootstrap replay of the whole log, or a
//! reintegration decision — to the local replica.
//!
//! The whole batch (every record plus the trailing ino-counter
//! recompute) is one fjall write transaction, exactly as it was one
//! SQLite transaction: a crash mid-batch must leave either the fully
//! applied batch or none of it. Idempotency and "skip, don't error" are
//! load-bearing here — the same segment can be tailed twice (at-least-
//! once delivery), and a record whose target was already removed by an
//! earlier-in-the-same-batch conflict must not abort the rest.

use crate::error::MetaError;
use crate::record::{CloneNode, LogRecord};
use crate::store::{atime, misc, ns, reclaim_ino_counter, Meta};
use constellation_fs_core::{Ino, InodeKind};
use constellation_mtree::keys;
use constellation_mtree::record::{self, Attrs, DentryRecord, Kind};
use constellation_types::Rdev;
use fjall::{Readable, SingleWriterWriteTx};
use std::collections::{BTreeMap, BTreeSet};

/// The first names of an inode, in key order ([`TouchSet::from_op_in_names`]'s
/// `names` argument).
///
/// Contract: `names` is the key-order prefix of `min(limit, n)` of the `n`
/// names the inode has, and `complete` implies it is all of them. Every
/// implementation must also set `complete` when `names.len() < limit`; it
/// may leave it clear when `names.len() == limit` and the inode has no more
/// (the store does, for an inode whose primary row is not `ONE`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NamePrefix {
    /// `(parent, name)`, in key order.
    pub names: Vec<(u64, String)>,
    /// `names` is every name the inode has.
    pub complete: bool,
}

impl NamePrefix {
    /// No names, and that is all of them: an inode with none (or one the
    /// bounded read does not apply to).
    pub fn none() -> Self {
        Self {
            names: Vec::new(),
            complete: true,
        }
    }

    /// The prefix of `limit` names of `full` (sorted), with the tightest
    /// `complete`: set when `full.len() <= limit`.
    #[cfg(any(test, feature = "test-util"))]
    pub fn prefix_of(full: Vec<(u64, String)>, limit: usize) -> Self {
        let complete = full.len() <= limit;
        let mut names = full;
        names.truncate(limit);
        Self { names, complete }
    }
}

/// Which dentries/inos a batch of records touches, used to suppress a
/// foreign record that collides with the caller's own not-yet-shipped
/// work. Atime is deliberately invisible here (see [`LogRecord::Atime`]):
/// it records neither a dentry nor an ino, so it can neither suppress
/// nor be suppressed.
///
/// `BTreeSet`s: [`crate::delegation::DelegationTable::resolve`] walks these
/// in order to list a cross-subtree op's `involved` delegations, and the
/// root recalls them in that order; with `HashSet`s the order (and so
/// the whole schedule after it) changed from process to process, and
/// the authority sim's `locks-delegated` seed 196102 replayed its
/// failure only about one run in two.
#[derive(Default, Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TouchSet {
    pub dentries: BTreeSet<(u64, String)>,
    /// Inodes held *exclusively*: their own attributes change, or (a
    /// directory) their subtree is removed, moved or re-attributed.
    pub inos: BTreeSet<u64>,
    /// Plan 30 §M12: directories held *shared* — a create, unlink or
    /// link in them changes their times and link count, but by a
    /// commutative merge (`max` times, additive nlink), so two such
    /// holds never conflict; an exclusive hold on the same directory
    /// (rmdir, a rename of it, setattr on it) conflicts with both.
    pub shared: BTreeSet<u64>,
}

impl TouchSet {
    pub fn from_records<'a>(records: impl Iterator<Item = &'a LogRecord>) -> Self {
        let mut set = TouchSet::default();
        for rec in records {
            set.add(rec);
        }
        set
    }

    pub fn add(&mut self, rec: &LogRecord) {
        match rec {
            LogRecord::Mkdir {
                parent, name, ino, ..
            }
            | LogRecord::Create {
                parent, name, ino, ..
            }
            | LogRecord::Symlink {
                parent, name, ino, ..
            }
            | LogRecord::Mknod {
                parent, name, ino, ..
            }
            | LogRecord::Link {
                parent, name, ino, ..
            } => {
                self.dentries.insert((*parent, name.clone()));
                self.inos.insert(*ino);
                self.shared.insert(*parent);
            }
            LogRecord::Unlink { parent, name, .. } | LogRecord::Rmdir { parent, name, .. } => {
                self.dentries.insert((*parent, name.clone()));
                self.shared.insert(*parent);
            }
            LogRecord::Rename {
                parent,
                name,
                new_parent,
                new_name,
                ..
            }
            | LogRecord::Exchange {
                parent,
                name,
                new_parent,
                new_name,
                ..
            } => {
                self.dentries.insert((*parent, name.clone()));
                self.dentries.insert((*new_parent, new_name.clone()));
                self.shared.insert(*parent);
                self.shared.insert(*new_parent);
            }
            LogRecord::Setattr { ino, .. }
            | LogRecord::WriteManifest { ino, .. }
            | LogRecord::SetXattr { ino, .. }
            | LogRecord::RemoveXattr { ino, .. } => {
                self.inos.insert(*ino);
            }
            LogRecord::SnapCreate { .. }
            | LogRecord::SnapCreate2 { .. }
            | LogRecord::SnapHold { .. }
            | LogRecord::SnapDelete { .. }
            | LogRecord::SetQuota { .. }
            | LogRecord::Atime { .. }
            // Touches no dentry/ino: it can neither suppress nor be
            // suppressed, exactly like `Atime` (see this type's doc).
            | LogRecord::Completed { .. }
            | LogRecord::Refused { .. }
            | LogRecord::InboxAck { .. }
            | LogRecord::RequesterFloor { .. }
            | LogRecord::Unvouched { .. }
            | LogRecord::DelegateNode { .. }
            | LogRecord::SubtreeReleased { .. }
            | LogRecord::StreamReleased { .. }
            | LogRecord::DelegateNodeGroup { .. }
            | LogRecord::DelegateNodeEnded { .. }
            | LogRecord::ReleaseCut { .. }
            | LogRecord::NodeLeaving { .. }
            | LogRecord::GroupAbandoned { .. }
            | LogRecord::TailOf { .. }
            | LogRecord::TailFollowsThrough { .. }
            | LogRecord::DropHeld { .. }
            | LogRecord::DropHeldSpans { .. }
            | LogRecord::TailFollows { .. } => {}
            LogRecord::Clone { nodes, .. } => {
                for node in nodes {
                    self.dentries.insert((node.parent, node.name.clone()));
                    self.inos.insert(node.ino);
                    self.shared.insert(node.parent);
                }
            }
        }
    }

    /// Plan 30 §M12: whether two sets conflict — a common dentry, a
    /// common exclusive inode, or an exclusive hold against any hold on
    /// the same inode. Shared holds never conflict with each other.
    pub fn overlaps(&self, other: &TouchSet) -> bool {
        self.dentries.iter().any(|d| other.dentries.contains(d))
            || self
                .inos
                .iter()
                .any(|i| other.inos.contains(i) || other.shared.contains(i))
            || self.shared.iter().any(|i| other.inos.contains(i))
    }

    /// The keys `op` reads or writes, before it runs (plan 30 §M11's
    /// ownership resolution and the core's reply base both use it).
    pub fn from_op(op: &crate::mutate::MutateOp) -> Self {
        use crate::mutate::MutateOp;
        let mut set = TouchSet::default();
        let mut dentry = |p: u64, n: &str| {
            set.dentries.insert((p, n.to_string()));
            set.shared.insert(p);
        };
        match op {
            MutateOp::Mkdir { parent, name, .. }
            | MutateOp::Create { parent, name, .. }
            | MutateOp::Symlink { parent, name, .. }
            | MutateOp::Mknod { parent, name, .. }
            | MutateOp::Unlink { parent, name }
            | MutateOp::Rmdir { parent, name } => dentry(*parent, name),
            MutateOp::Link { ino, parent, name } => {
                dentry(*parent, name);
                set.inos.insert(*ino);
            }
            MutateOp::Rename {
                parent,
                name,
                new_parent,
                new_name,
                ..
            }
            | MutateOp::Exchange {
                parent,
                name,
                new_parent,
                new_name,
            } => {
                dentry(*parent, name);
                dentry(*new_parent, new_name);
            }
            MutateOp::Setattr { ino, .. }
            | MutateOp::SetManifest { ino, .. }
            | MutateOp::SetXattr { ino, .. }
            | MutateOp::RemoveXattr { ino, .. } => {
                set.inos.insert(*ino);
            }
            MutateOp::Publish {
                ino, parent, name, ..
            } => {
                dentry(*parent, name);
                set.inos.insert(*ino);
            }
            MutateOp::AtimeBatch { entries } => {
                for (i, _, _) in entries {
                    set.inos.insert(*i);
                }
            }
            MutateOp::Records { records } => {
                set = TouchSet::from_records(records.iter());
            }
        }
        set
    }

    /// [`Self::from_op`] plus the inodes the op takes away or moves,
    /// looked up through `lookup` (plan 30 §M12: an rmdir or a rename
    /// holds the directory it removes or moves *exclusively* — against
    /// the creates inside it, and against a delegation of it). An
    /// unlink's inode too: its `nlink` and `ctime` change, so a link in a
    /// delegated subtree to a file another sequencer owns (and grants
    /// read delegations on) is cross-subtree, as creating it was. The
    /// core's `keys_of_op_in` and both FUSE fast paths compute the same, and
    /// so does a stranded replay's `Records` (the dentries they name are
    /// looked up before they apply, as for the ops they came from; the
    /// records alone, [`Self::add`], have no inode to name for these).
    pub fn from_op_in(
        op: &crate::mutate::MutateOp,
        lookup: &dyn Fn(u64, &str) -> Option<u64>,
    ) -> Self {
        use crate::mutate::MutateOp;
        let mut set = TouchSet::from_op(op);
        match op {
            MutateOp::Rmdir { parent, name } | MutateOp::Unlink { parent, name } => {
                if let Some(i) = lookup(*parent, name) {
                    set.inos.insert(i);
                }
            }
            MutateOp::Rename {
                parent,
                name,
                new_parent,
                new_name,
                ..
            }
            | MutateOp::Exchange {
                parent,
                name,
                new_parent,
                new_name,
            } => {
                for (p, n) in [(parent, name), (new_parent, new_name)] {
                    if let Some(i) = lookup(*p, n) {
                        set.inos.insert(i);
                    }
                }
            }
            // A stranded replay (`MutateOp::Records`): the records name
            // the same dentries as the ops they came from, and the same
            // inodes are taken away, moved or unlinked.
            MutateOp::Records { records } => {
                for rec in records {
                    match rec {
                        LogRecord::Unlink { parent, name, .. }
                        | LogRecord::Rmdir { parent, name, .. } => {
                            if let Some(i) = lookup(*parent, name) {
                                set.inos.insert(i);
                            }
                        }
                        LogRecord::Rename {
                            parent,
                            name,
                            new_parent,
                            new_name,
                            ..
                        }
                        | LogRecord::Exchange {
                            parent,
                            name,
                            new_parent,
                            new_name,
                            ..
                        } => {
                            for (p, n) in [(parent, name), (new_parent, new_name)] {
                                if let Some(i) = lookup(*p, n) {
                                    set.inos.insert(i);
                                }
                            }
                        }
                        _ => {}
                    }
                }
            }
            _ => {}
        }
        set
    }

    /// ADR-91 (M5): the keys of `op` as the core holds them, with the
    /// unlink's victim looked up as the submitter sees it: `.inos` are the
    /// inodes the op mutates — what R1 holds a release for and R2 names a
    /// file token for. The one function the engine's scope, the core's
    /// registration and its conflict keys use.
    pub fn mutated(
        op: &crate::mutate::MutateOp,
        lookup: &dyn Fn(u64, &str) -> Option<u64>,
        names: &dyn Fn(u64, usize) -> NamePrefix,
    ) -> Self {
        let mut set = Self::from_op_in_names(op, lookup, names);
        if let crate::mutate::MutateOp::Unlink { parent, name } = op {
            if let Some(i) = lookup(*parent, name) {
                set.inos.insert(i);
            }
        }
        set
    }

    /// [`Self::from_op_in`] plus, for each inode the op takes a name away
    /// from (an unlink, the names a rename or an exchange moves, the name
    /// a rename overwrites) whose *primary* name that is, the name that
    /// becomes its primary one (plan 46 M0.3 S5, ADR-42). An inode's keys
    /// belong to the delegation containing its primary name's parent (the
    /// lowest `RDentry` key, plan 45), so removing the primary name of an
    /// inode that has other names moves the inode, with its attributes and
    /// the read delegations on it, to the owner of the next name: an
    /// unlink in a root directory that leaves the file named in a
    /// delegated one resolved to the root alone, recalled nothing, and the
    /// delegate then owned a file whose read grants the root had made
    /// (they are recalled when a subtree is delegated, not when a key
    /// moves into it). The next name is held as the op's own dentries
    /// are, so the op is cross-subtree and the root recalls the
    /// delegation first.
    ///
    /// `names(ino, limit)` lists the first `limit` names of `ino` in key
    /// order, or nothing when there is no table to consult
    /// (`Meta::names_of_ino`): a [`NamePrefix`], whose `complete` says the
    /// names are all of them (the contract is on the type). A name the op
    /// adds to the inode needs no hold here: its dentry is held already.
    ///
    /// Only a prefix of the names is read: one name for an inode that has
    /// one name and for a name that leaves without being the primary one,
    /// two names when the primary leaves (an unlink of a name of an inode
    /// with 8,192 names does not read 8,192). Per inode, the moves are
    /// replayed against `limit` = 1 names, and again against twice as many
    /// (from a fresh `names` call, so every attempt sees one snapshot)
    /// until the outcome is decided. The store answers each read from the
    /// inode's primary row (`store::primaries`): a point get, then one seek
    /// at the primary name, whatever tombstones the names unlinked before
    /// left; its `complete` for a single-name inode comes from the row's
    /// `ONE` flag, so that inode's unlink or rename reads one name, not two.
    /// The first limit is one and not two because a limit of two reads the
    /// second live name, which in a link order like the stress tools' (the
    /// primary stays, the others go in key order) is the name leaving.
    ///
    /// Why that is exact. The fetched names are a prefix of the snapshot's
    /// names in key order, which is `(u64, String)`'s `Ord` (the `RDentry`
    /// key is `ino | parent BE | name bytes`), so every unfetched name is
    /// greater than every fetched one. When some fetched name `s` is not
    /// removed by the moves so far, the true minimum of the inode's names
    /// is at most `s`: a fetched survivor or a name the op added, both of
    /// which are known. If the name that becomes primary is an original
    /// name it is at most `s`, so it was fetched, and `binary_search` of
    /// the fetched names equals "the inode had it before the op". With
    /// every name fetched this is the full computation
    /// (`from_op_in_names_reference`, which the simulation and the meta
    /// tests compare against, `Self::names_cross_check`).
    pub fn from_op_in_names(
        op: &crate::mutate::MutateOp,
        lookup: &dyn Fn(u64, &str) -> Option<u64>,
        names: &dyn Fn(u64, usize) -> NamePrefix,
    ) -> Self {
        let (mut set, moves) = Self::name_moves(op, lookup);
        // The moves of one inode, in the op's order. The inodes are
        // independent (the holds go into ordered sets), so the grouping
        // does not change the result.
        let mut by_ino: BTreeMap<u64, Vec<NameMove>> = BTreeMap::new();
        for (ino, gone, arrives) in moves {
            by_ino.entry(ino).or_default().push((gone, arrives));
        }
        for (ino, moves) in by_ino {
            let mut limit = FIRST_NAMES_LIMIT;
            let holds = loop {
                match replay_name_moves(&moves, limit, names(ino, limit)) {
                    Some(holds) => break holds,
                    None => limit = limit.saturating_mul(2),
                }
            };
            for next in holds {
                set.shared.insert(next.0);
                set.dentries.insert(next);
            }
        }
        #[cfg(any(test, feature = "test-util"))]
        if NAMES_CROSS_CHECK.with(std::cell::Cell::get) {
            let reference = Self::from_op_in_names_reference(op, lookup, names);
            assert_eq!(
                set, reference,
                "bounded name reads changed the keys of {op:?}: {set:?} vs {reference:?}"
            );
        }
        set
    }

    /// Makes [`Self::from_op_in_names`], on this thread, also compute the
    /// keys the unbounded way and assert that they are the same, until the
    /// guard drops (the simulation turns it on for the thread of a seed, and
    /// a meta test for its own). It is per thread because the two
    /// computations read the store one after the other: another thread
    /// linking or unlinking in between would make them differ without any
    /// bug (the simulation's held-write threads are such threads, and are
    /// not checked). Off by default, and not built in release builds, which
    /// do not have the `test-util` feature.
    #[cfg(any(test, feature = "test-util"))]
    pub fn names_cross_check() -> NamesCrossCheck {
        NamesCrossCheck {
            before: NAMES_CROSS_CHECK.with(|c| c.replace(true)),
            _not_send: std::marker::PhantomData,
        }
    }

    /// [`Self::from_op_in`] and the name moves of the op, in the order the
    /// op applies them: for each, the inode, the name leaving it and the
    /// name it takes instead. The lookups of a record see what the earlier
    /// records moved, removed or replaced, not the state before the op.
    fn name_moves(
        op: &crate::mutate::MutateOp,
        lookup: &dyn Fn(u64, &str) -> Option<u64>,
    ) -> (Self, Vec<Move>) {
        use crate::mutate::MutateOp;
        let set = Self::from_op_in(op, lookup);
        // The names of the inodes as the records leave them: a record's
        // lookups see what the earlier ones moved, removed or replaced
        // (`overlay`: `None` is a name that is gone), not the state before
        // the op.
        struct Steps<'a> {
            lookup: &'a dyn Fn(u64, &str) -> Option<u64>,
            overlay: std::collections::HashMap<(u64, String), Option<u64>>,
            moves: Vec<Move>,
        }
        impl Steps<'_> {
            fn get(&self, p: u64, n: &str) -> Option<u64> {
                match self.overlay.get(&(p, n.to_string())) {
                    Some(i) => *i,
                    None => (self.lookup)(p, n),
                }
            }
            fn take(&mut self, p: u64, n: &str, to: Option<(u64, &str)>) {
                if let Some(i) = self.get(p, n) {
                    self.moves.push((
                        i,
                        (p, n.to_string()),
                        to.map(|(tp, tn)| (tp, tn.to_string())),
                    ));
                }
            }
            fn set(&mut self, p: u64, n: &str, i: Option<u64>) {
                self.overlay.insert((p, n.to_string()), i);
            }
            fn rename(&mut self, from: (u64, &str), to: (u64, &str)) {
                let moved = self.get(from.0, from.1);
                self.set(from.0, from.1, None);
                if moved.is_some() {
                    self.set(to.0, to.1, moved);
                }
            }
            fn exchange(&mut self, a: (u64, &str), b: (u64, &str)) {
                let (ia, ib) = (self.get(a.0, a.1), self.get(b.0, b.1));
                self.set(a.0, a.1, ib);
                self.set(b.0, b.1, ia);
            }
        }
        let mut steps = Steps {
            lookup,
            overlay: Default::default(),
            moves: Vec::new(),
        };
        match op {
            MutateOp::Unlink { parent, name } => steps.take(*parent, name, None),
            MutateOp::Rename {
                parent,
                name,
                new_parent,
                new_name,
                ..
            } => {
                steps.take(*parent, name, Some((*new_parent, new_name)));
                steps.take(*new_parent, new_name, None);
            }
            MutateOp::Exchange {
                parent,
                name,
                new_parent,
                new_name,
            } => {
                steps.take(*parent, name, Some((*new_parent, new_name)));
                steps.take(*new_parent, new_name, Some((*parent, name)));
            }
            MutateOp::Records { records } => {
                for rec in records {
                    match rec {
                        LogRecord::Unlink { parent, name, .. } => {
                            steps.take(*parent, name, None);
                            steps.set(*parent, name, None);
                        }
                        LogRecord::Rmdir { parent, name, .. } => steps.set(*parent, name, None),
                        LogRecord::Rename {
                            parent,
                            name,
                            new_parent,
                            new_name,
                            ..
                        } => {
                            steps.take(*parent, name, Some((*new_parent, new_name)));
                            steps.take(*new_parent, new_name, None);
                            steps.rename((*parent, name), (*new_parent, new_name));
                        }
                        LogRecord::Exchange {
                            parent,
                            name,
                            new_parent,
                            new_name,
                            ..
                        } => {
                            steps.take(*parent, name, Some((*new_parent, new_name)));
                            steps.take(*new_parent, new_name, Some((*parent, name)));
                            steps.exchange((*parent, name), (*new_parent, new_name));
                        }
                        _ => {}
                    }
                }
            }
            _ => {}
        }
        (set, steps.moves)
    }

    /// What [`Self::from_op_in_names`] computed before it read a prefix of
    /// the names: all of them, and the primary changes judged one move at a
    /// time against a per-inode name list.
    #[cfg(any(test, feature = "test-util"))]
    fn from_op_in_names_reference(
        op: &crate::mutate::MutateOp,
        lookup: &dyn Fn(u64, &str) -> Option<u64>,
        names: &dyn Fn(u64, usize) -> NamePrefix,
    ) -> Self {
        let (mut set, moves) = Self::name_moves(op, lookup);
        // One after another, as the op applies them: a `Records` op that
        // removes the primary name and then the next one of an inode hands
        // it to the third name, so each primary change is judged against the
        // names the earlier steps left (`orig` is what the inode had before
        // the op: a name the op adds is held as the op's own dentry).
        type Names = Vec<(u64, String)>;
        let mut seen: std::collections::HashMap<u64, (Names, Names)> =
            std::collections::HashMap::new();
        for (ino, gone, arrives) in moves {
            let (orig, now) = seen.entry(ino).or_insert_with(|| {
                let before = names(ino, usize::MAX).names;
                (before.clone(), before)
            });
            let primary = now.first().cloned();
            now.retain(|n| *n != gone);
            if let Some(a) = arrives {
                if !now.contains(&a) {
                    now.push(a);
                }
            }
            now.sort();
            if let (Some(primary), Some(next)) = (primary, now.first()) {
                if *next != primary && orig.contains(next) {
                    set.dentries.insert((next.0, next.1.clone()));
                    set.shared.insert(next.0);
                }
            }
        }
        set
    }

    pub fn conflicts(&self, rec: &LogRecord) -> bool {
        let touched = TouchSet::from_records(std::iter::once(rec));
        self.overlaps(&touched)
    }
}

/// The name an op takes from an inode and the name it takes instead
/// (`TouchSet::from_op_in_names`).
type NameMove = ((u64, String), Option<(u64, String)>);
/// An inode, with one [`NameMove`].
type Move = (u64, (u64, String), Option<(u64, String)>);

/// The first `limit` of the names asked for: one, so that the read ends at
/// the primary name and never reaches the second live name, behind the
/// tombstones that the names unlinked before it left
/// (`TouchSet::from_op_in_names`; the meta test
/// `the_unlinks_of_a_link_order_do_not_scan_more_tombstones_each` pins it).
const FIRST_NAMES_LIMIT: usize = 1;

#[cfg(any(test, feature = "test-util"))]
thread_local! {
    static NAMES_CROSS_CHECK: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// [`TouchSet::names_cross_check`]'s guard: the previous state comes back
/// when it drops.
#[cfg(any(test, feature = "test-util"))]
#[must_use = "the cross-check ends when the guard drops"]
pub struct NamesCrossCheck {
    before: bool,
    /// The flag is the creating thread's: the guard stays on it (`!Send`),
    /// and nested guards drop in reverse order of creation.
    _not_send: std::marker::PhantomData<*const ()>,
}

#[cfg(any(test, feature = "test-util"))]
impl Drop for NamesCrossCheck {
    fn drop(&mut self) {
        NAMES_CROSS_CHECK.with(|c| c.set(self.before));
    }
}

/// The moves of one inode judged against the first `limit` of its names
/// (`fetched`, in key order): the names that become primary and were the
/// inode's before the op (to be held), or `None` when the prefix does not
/// decide the outcome (the caller asks for more names).
fn replay_name_moves(
    moves: &[NameMove],
    limit: usize,
    fetched: NamePrefix,
) -> Option<Vec<(u64, String)>> {
    debug_assert!(fetched.names.is_sorted(), "names come in key order");
    debug_assert!(
        fetched.complete || fetched.names.len() == limit,
        "a prefix that is not complete has `limit` names"
    );
    // `names.len() < limit` is complete by the contract; relying on it
    // too keeps a provider that broke it from driving the caller's
    // doubling loop to `usize::MAX` in a release build.
    let complete = fetched.complete || fetched.names.len() < limit;
    let fetched = fetched.names;
    // A name the moves so far removed (`false`) or added (`true`).
    let mut overlay: BTreeMap<(u64, String), bool> = BTreeMap::new();
    let survivor = |overlay: &BTreeMap<(u64, String), bool>| {
        fetched.iter().find(|n| overlay.get(*n) != Some(&false))
    };
    // Every name that sorts after the fetched ones is unfetched: the
    // outcome is decided once a fetched name survives (the true minimum is
    // then known) or every name is in hand.
    let exact = |overlay: &BTreeMap<(u64, String), bool>| complete || survivor(overlay).is_some();
    let min_now = |overlay: &BTreeMap<(u64, String), bool>| {
        let added = overlay.iter().find(|(_, on)| **on).map(|(n, _)| n);
        match (survivor(overlay), added) {
            (Some(a), Some(b)) => Some(a.min(b).clone()),
            (a, b) => a.or(b).cloned(),
        }
    };
    let mut holds = Vec::new();
    for (gone, arrives) in moves {
        if !exact(&overlay) {
            return None;
        }
        let primary = min_now(&overlay);
        overlay.insert(gone.clone(), false);
        if let Some(a) = arrives {
            overlay.insert(a.clone(), true);
        }
        if !exact(&overlay) {
            return None;
        }
        let next = min_now(&overlay);
        // An unfetched `next` is an arrival, which the op already holds
        // (`from_op`); the check mirrors the reference's `orig.contains`.
        if let (Some(primary), Some(next)) = (primary, next) {
            if next != primary && fetched.binary_search(&next).is_ok() {
                holds.push(next);
            }
        }
    }
    Some(holds)
}

pub(crate) enum Applied {
    Done,
    Skipped(&'static str),
}

/// How one record is applied: which `Dirty` context its `ns` writes go
/// through (plain dirty-tracking, or dirty-tracking plus a speculation
/// capture — plan 30 §M3a), and whether it is durable log content.
///
/// `durable` only decides one thing: whether a `Completed { rid }` record
/// is written to the `completed` keyspace. That keyspace is the M2
/// coverage oracle ("did this rid take effect in the log?"), so a
/// requester's shadow or `Exists` hint — records applied *ahead of* the
/// log — must never populate it; only a tailed segment (or a redo of one)
/// may.
#[derive(Clone, Copy)]
pub(crate) struct ApplyCx<'a> {
    pub dirty: ns::Dirty<'a>,
    pub durable: bool,
    /// The records are read from the log, not journaled here (a tail this
    /// node re-ships, a stream's rows it appends) nor redone: only the log
    /// says that an inbox position is answered (`Meta::inbox_ack`) or a rid
    /// refused.
    pub logged: bool,
}

/// Apply one record in the caller's transaction (the shared body of
/// [`Meta::apply_foreign`], `Meta::apply_segment` and the speculation
/// log's install/redo paths in `store::spec`). Returns whether it was
/// skipped, and why, for the caller to count or log.
pub(crate) fn apply_record(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    cx: ApplyCx<'_>,
    rec: &LogRecord,
    staged: &crate::store::UsageTracker,
) -> Result<Option<&'static str>, MetaError> {
    // (The row of an `Unvouched` journaled here is `journal::append_tx`'s, that
    // of a `Refused` `Meta::note_refusal_journaled_tx`'s.)
    if matches!(
        rec,
        LogRecord::InboxAck { .. } | LogRecord::Unvouched { .. } | LogRecord::Refused { .. }
    ) && !cx.logged
    {
        if matches!(rec, LogRecord::Unvouched { .. }) && cx.durable {
            meta.any_unvouched
                .store(true, std::sync::atomic::Ordering::Release);
        }
        return Ok(None);
    }
    let applied = apply_one(tx, meta, cx.dirty, cx.durable, rec, staged)?;
    if let Some(ino) = primary_ino(rec) {
        reclaim_ino_counter(tx, &meta.local, ino)?;
    }
    Ok(match applied {
        Applied::Done => None,
        Applied::Skipped(why) => Some(why),
    })
}

impl Meta {
    pub fn apply_records(&self, records: &[LogRecord]) -> Result<(), MetaError> {
        self.apply_foreign(records, &TouchSet::default())?;
        Ok(())
    }

    /// Apply `records`, skipping any that collide with `pending` (the
    /// caller's own unshipped local journal — see the module doc).
    /// Returns how many were skipped (conflict or a downstream cascade).
    ///
    /// Durable content, applied without speculation capture. The tailer
    /// uses `Meta::apply_segment` instead, which also runs the plan 30
    /// §M3a stranding/retirement rules around the same application.
    pub fn apply_foreign(
        &self,
        records: &[LogRecord],
        pending: &TouchSet,
    ) -> Result<usize, MetaError> {
        let mut tx = self.db.write_tx();
        let staged = crate::store::UsageTracker::staging();
        let cx = ApplyCx {
            dirty: self.dirty_for_ns(),
            durable: true,
            logged: true,
        };
        let (skipped, _) = apply_batch_tx(&mut tx, self, cx, records, pending, &staged, false)?;
        let (staged_bytes, staged_files) = staged.raw_delta();
        crate::store::adjust_usage_tx(&mut tx, &self.local, staged_bytes, staged_files)?;
        tx.commit()?;
        self.lower_deleg_any();
        staged.drain_into(self.usage_tracker());
        Ok(skipped)
    }
}

impl Meta {
    /// [`Self::apply_foreign`] with nothing pending, saying why each record
    /// that was not applied was not. For `heal keep`, which runs a node's
    /// changes that the log lacks on a copy of its own.
    ///
    /// `whole`: where one is not applied, none is.
    pub fn rerun_records(
        &self,
        records: &[LogRecord],
        whole: bool,
    ) -> Result<Vec<(usize, &'static str)>, MetaError> {
        let mut tx = self.db.write_tx();
        let staged = crate::store::UsageTracker::staging();
        let cx = ApplyCx {
            dirty: self.dirty_for_ns(),
            durable: true,
            logged: true,
        };
        let mut skipped = Vec::new();
        for (at, record) in records.iter().enumerate() {
            let why = match self.lacks(&mut tx, record)? {
                Some(why) => Some(why),
                None => apply_record(&mut tx, self, cx, record, &staged)?,
            };
            skipped.extend(why.map(|why| (at, why)));
        }
        if whole && !skipped.is_empty() {
            return Ok(skipped);
        }
        tx.commit()?;
        self.lower_deleg_any();
        Ok(skipped)
    }

    /// What `record` acts on and this store does not have. A replica takes
    /// such a record of the log for one that is done; a node's change that was
    /// never in the log was not.
    fn lacks(
        &self,
        tx: &mut SingleWriterWriteTx,
        record: &LogRecord,
    ) -> Result<Option<&'static str>, MetaError> {
        use LogRecord as R;
        // (Every kind is named: a new one has to be decided here.)
        Ok(match record {
            R::Unlink { parent, name, .. } | R::Rmdir { parent, name, .. } => {
                ns::get_dentry_record(tx, &self.ns, *parent, name)?
                    .is_none()
                    .then_some("there is no such name")
            }
            R::Rename { parent, name, .. } => {
                match ns::get_dentry_record(tx, &self.ns, *parent, name)? {
                    None => Some("there is no such name"),
                    Some(dentry) => ns::get_inode_record(tx, &self.ns, dentry.ino)?
                        .is_none()
                        .then_some("there is no such file"),
                }
            }
            R::Exchange {
                parent,
                name,
                new_parent,
                new_name,
                ..
            } => (ns::get_dentry_record(tx, &self.ns, *parent, name)?.is_none()
                || ns::get_dentry_record(tx, &self.ns, *new_parent, new_name)?.is_none())
            .then_some("there is no such name"),
            // (A small set of attributes is in the inode's record, a large
            // one in rows of their own.)
            R::RemoveXattr { ino, name, .. } => match ns::get_inode_record(tx, &self.ns, *ino)? {
                None => Some("there is no such file"),
                Some(rec) => {
                    let there = match rec.xattrs_spilled {
                        true => tx
                            .get(&self.ns, keys::xattr(*ino, name.as_bytes()))?
                            .is_some(),
                        false => rec.xattrs.iter().any(|(n, _)| n == name.as_bytes()),
                    };
                    (!there).then_some("there is no such attribute")
                }
            },
            R::Link { ino, .. }
            | R::Setattr { ino, .. }
            | R::WriteManifest { ino, .. }
            | R::SetXattr { ino, .. } => ns::get_inode_record(tx, &self.ns, *ino)?
                .is_none()
                .then_some("there is no such file"),
            R::SnapDelete { id, .. } | R::SnapHold { id, .. } => {
                let key = keys::subsystem(keys::Subsystem::Snapshot, id.as_bytes());
                tx.get(&self.ns, key)?
                    .is_none()
                    .then_some("there is no such snapshot")
            }
            // Whether what these make can be made, `apply_record` says
            // itself; the rest are no changes of a user's.
            R::Mkdir { .. }
            | R::Create { .. }
            | R::Symlink { .. }
            | R::Mknod { .. }
            | R::SetQuota { .. }
            | R::Clone { .. }
            | R::SnapCreate { .. }
            | R::SnapCreate2 { .. }
            | R::Atime { .. }
            | R::Completed { .. }
            | R::Refused { .. }
            | R::InboxAck { .. }
            | R::TailOf { .. }
            | R::TailFollows { .. }
            | R::TailFollowsThrough { .. }
            | R::GroupAbandoned { .. }
            | R::DropHeld { .. }
            | R::DropHeldSpans { .. }
            | R::DelegateNode { .. }
            | R::DelegateNodeGroup { .. }
            | R::DelegateNodeEnded { .. }
            | R::SubtreeReleased { .. }
            | R::StreamReleased { .. }
            | R::ReleaseCut { .. }
            | R::NodeLeaving { .. }
            | R::RequesterFloor { .. }
            | R::Unvouched { .. } => None,
        })
    }
}

/// Apply `records` in order inside `tx`, skipping (and counting) any that
/// collide with `pending` or that `apply_one` itself skips. Returns the
/// skip count and — when `keep` is set — the records that were actually
/// handed to `apply_one` (everything not suppressed by `pending`): what a
/// speculation-log entry must redo later. The plain tailing path passes
/// `keep: false` and pays for no copies.
pub(crate) fn apply_batch_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    cx: ApplyCx<'_>,
    records: &[LogRecord],
    pending: &TouchSet,
    staged: &crate::store::UsageTracker,
    keep: bool,
) -> Result<(usize, Vec<LogRecord>), MetaError> {
    let mut skipped = 0usize;
    let mut applied = Vec::with_capacity(if keep { records.len() } else { 0 });
    for rec in records {
        if pending.conflicts(rec) {
            tracing::warn!(
                ?rec,
                "replay: skipping record that conflicts with pending local work"
            );
            skipped += 1;
            continue;
        }
        if let Some(why) = apply_record(tx, meta, cx, rec, staged)? {
            tracing::warn!(why, ?rec, "replay: skipped");
            skipped += 1;
        }
        if keep {
            applied.push(rec.clone());
        }
    }
    Ok((skipped, applied))
}

/// Whether `rec` creates an inode this replica already holds: the tolerant
/// apply takes that for the same record applied again and does nothing
/// (`apply_one`), which a strict re-ship must not (plan 46 M1.2 step 5: an
/// inode is created once, so a tail row that creates a present one is a
/// diverged premise; a row already applied here is told by its rid, which
/// the caller has checked).
pub(crate) fn creates_existing_ino(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    rec: &LogRecord,
) -> Result<bool, MetaError> {
    match primary_ino(rec) {
        Some(ino) => Ok(ns::get_inode_record(tx, &meta.ns, ino)?.is_some()),
        None => Ok(false),
    }
}

/// The inode `rec` creates, if it creates one.
pub(crate) fn primary_ino(rec: &LogRecord) -> Option<Ino> {
    match rec {
        LogRecord::Mkdir { ino, .. }
        | LogRecord::Create { ino, .. }
        | LogRecord::Symlink { ino, .. }
        | LogRecord::Mknod { ino, .. } => Some(*ino),
        _ => None,
    }
}

#[allow(clippy::too_many_lines)]
fn apply_one(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    dirty: ns::Dirty<'_>,
    durable: bool,
    rec: &LogRecord,
    staged: &crate::store::UsageTracker,
) -> Result<Applied, MetaError> {
    // Plan 30 §M12: a stamp applied here is one this node's clock stays
    // above from now on (the HLC's receive rule) — within the skew
    // tolerance of its wall clock. The record is applied as is (every
    // replica must agree on it); a sequencer's or delegate's bad clock
    // just does not become every node's, for good.
    if let Some(t) = rec.stamp_ns() {
        crate::hlc::observe_within_tolerance(t);
    }
    // EC2 campaign 4 B-2: an inode is created once — inos are never
    // reused — so a durable create whose ino already exists here is this
    // very record applied again, over state that already holds it and
    // possibly later ops: a root appending a delegate's transaction over
    // its own shadow of the op, a record redone or re-shipped. Re-running
    // it re-created the inode with one link and put its name back: under
    // git's loose object (`create tmp`, `link tmp obj`, `unlink tmp`) the
    // `link` then found `obj` in place and added no link, and the `unlink
    // tmp` dropped the inode under `obj`. The first application stands.
    if durable {
        if let Some(ino) = primary_ino(rec) {
            if ns::get_inode_record(tx, &meta.ns, ino)?.is_some() {
                return Ok(Applied::Done);
            }
        }
    }
    match rec {
        LogRecord::Mkdir {
            parent,
            name,
            ino,
            mode,
            uid,
            gid,
            time_ns,
        } => insert_node(
            tx,
            meta,
            dirty,
            *parent,
            name,
            *ino,
            Kind::Dir,
            *mode,
            *uid,
            *gid,
            Rdev::default(),
            2,
            0,
            None,
            *time_ns,
            staged,
        ),
        LogRecord::Create {
            parent,
            name,
            ino,
            mode,
            uid,
            gid,
            time_ns,
        } => insert_node(
            tx,
            meta,
            dirty,
            *parent,
            name,
            *ino,
            Kind::File,
            *mode,
            *uid,
            *gid,
            Rdev::default(),
            1,
            0,
            None,
            *time_ns,
            staged,
        ),
        LogRecord::Symlink {
            parent,
            name,
            ino,
            target,
            uid,
            gid,
            time_ns,
        } => insert_node(
            tx,
            meta,
            dirty,
            *parent,
            name,
            *ino,
            Kind::Symlink,
            0o777,
            *uid,
            *gid,
            Rdev::default(),
            1,
            target.len() as u64,
            Some(target.clone()),
            *time_ns,
            staged,
        ),
        LogRecord::Mknod {
            parent,
            name,
            ino,
            kind,
            mode,
            uid,
            gid,
            rdev,
            time_ns,
        } => {
            let Some(kind) = InodeKind::from_u8(*kind) else {
                return Err(MetaError::Invalid(format!("unknown mknod kind {kind}")));
            };
            insert_node(
                tx,
                meta,
                dirty,
                *parent,
                name,
                *ino,
                ns::kind_to_mtree(kind),
                *mode,
                *uid,
                *gid,
                *rdev,
                1,
                0,
                None,
                *time_ns,
                staged,
            )
        }
        LogRecord::Link {
            ino,
            parent,
            name,
            time_ns,
        } => apply_link(tx, meta, dirty, *ino, *parent, name, *time_ns),
        LogRecord::Unlink {
            parent,
            name,
            time_ns,
        } => apply_unlink(tx, meta, dirty, *parent, name, *time_ns),
        LogRecord::Rmdir {
            parent,
            name,
            time_ns,
        } => apply_rmdir(tx, meta, dirty, *parent, name, *time_ns),
        LogRecord::Rename {
            parent,
            name,
            new_parent,
            new_name,
            time_ns,
        } => apply_rename(
            tx,
            meta,
            dirty,
            *parent,
            name,
            *new_parent,
            new_name,
            *time_ns,
        ),
        LogRecord::Exchange {
            parent,
            name,
            new_parent,
            new_name,
            time_ns,
            ino,
            new_ino,
        } => {
            // Swapped already (see the record's doc): applied.
            let at = |p: Ino, n: &str| -> Result<Option<Ino>, MetaError> {
                Ok(ns::get_dentry_record(tx, &meta.ns, p, n)?.map(|d| d.ino))
            };
            if ino != new_ino
                && at(*parent, name)? == Some(*new_ino)
                && at(*new_parent, new_name)? == Some(*ino)
            {
                return Ok(Applied::Done);
            }
            match crate::store::writes::exchange_in_tx(
                tx,
                &meta.ns,
                dirty,
                *parent,
                name,
                *new_parent,
                new_name,
                *time_ns,
                false,
            )? {
                crate::store::writes::Exchanged::Missing => {
                    Ok(Applied::Skipped("exchange entry missing"))
                }
                _ => Ok(Applied::Done),
            }
        }
        LogRecord::Setattr {
            ino,
            mode,
            uid,
            gid,
            size,
            atime_ns,
            mtime_ns,
            time_ns,
        } => apply_setattr(
            tx, meta, dirty, *ino, *mode, *uid, *gid, *size, *atime_ns, *mtime_ns, *time_ns, staged,
        ),
        LogRecord::WriteManifest {
            ino,
            manifest,
            size,
            time_ns,
            mtime_ns,
            ..
        } => apply_write_manifest(
            tx, meta, dirty, *ino, manifest, *size, *time_ns, *mtime_ns, staged,
        ),
        LogRecord::SetXattr {
            ino,
            name,
            value,
            time_ns,
        } => apply_set_xattr(tx, meta, dirty, *ino, name, value, *time_ns),
        LogRecord::RemoveXattr { ino, name, time_ns } => {
            apply_remove_xattr(tx, meta, dirty, *ino, name, *time_ns)
        }
        LogRecord::SnapCreate {
            id,
            path,
            name,
            root_hash,
            created_unix_ms,
        } => {
            ns::ns_insert(
                tx,
                &meta.ns,
                dirty,
                keys::subsystem(keys::Subsystem::Snapshot, id.as_bytes()),
                crate::store::snapshot_record(&crate::SnapshotRow::new(
                    id.clone(),
                    path.clone(),
                    name.clone(),
                    root_hash.clone(),
                    *created_unix_ms,
                )),
            )?;
            meta.note_snapshot_change();
            Ok(Applied::Done)
        }
        LogRecord::SnapCreate2 {
            id,
            path,
            name,
            root_hash,
            created_unix_ms,
            origin,
            policy_ino,
            creator,
            refer_bytes,
        } => {
            let key = keys::subsystem(keys::Subsystem::Snapshot, id.as_bytes());
            // A name is taken until its delete: a create of another
            // creation never replaces the row (ADR-95).
            if let Some(value) = tx.get(&meta.ns, &key)? {
                let row = crate::store::parse_snapshot_record(id, &value)?;
                if row.created_unix_ms != *created_unix_ms {
                    tracing::warn!(%id, %path, %name, "a snapshot name is already taken; second create refused");
                    return Ok(Applied::Skipped("snapshot name already taken"));
                }
            }
            ns::ns_insert(
                tx,
                &meta.ns,
                dirty,
                key,
                crate::store::snapshot_record(&crate::SnapshotRow {
                    id: id.clone(),
                    path: path.clone(),
                    name: name.clone(),
                    root_hash: root_hash.clone(),
                    created_unix_ms: *created_unix_ms,
                    origin: *origin,
                    policy_ino: *policy_ino,
                    creator: *creator,
                    refer_bytes: *refer_bytes,
                    // The hold, if any, rides in its own record.
                    held: false,
                    held_by: None,
                }),
            )?;
            meta.note_snapshot_change();
            Ok(Applied::Done)
        }
        LogRecord::SnapHold { id, held, by } => {
            let key = keys::subsystem(keys::Subsystem::Snapshot, id.as_bytes());
            // A hold for a snapshot that is already gone is a no-op: the
            // delete is ahead of us in the log and wins.
            if let Some(value) = tx.get(&meta.ns, &key)? {
                let mut row = crate::store::parse_snapshot_record(id, &value)?;
                row.held = *held;
                row.held_by = match *held {
                    true => by.clone().filter(|by| !by.is_empty()),
                    false => None,
                };
                ns::ns_insert(
                    tx,
                    &meta.ns,
                    dirty,
                    key,
                    crate::store::snapshot_record(&row),
                )?;
            }
            Ok(Applied::Done)
        }
        LogRecord::SnapDelete { id, .. } => {
            ns::ns_remove(
                tx,
                &meta.ns,
                dirty,
                keys::subsystem(keys::Subsystem::Snapshot, id.as_bytes()),
            )?;
            meta.note_snapshot_change();
            Ok(Applied::Done)
        }
        LogRecord::Clone { nodes, .. } => apply_clone(tx, meta, dirty, nodes, staged),
        LogRecord::SetQuota { max_logical_bytes } => {
            ns::ns_insert(
                tx,
                &meta.ns,
                dirty,
                keys::subsystem(keys::Subsystem::Quota, b""),
                crate::store::quota_record(*max_logical_bytes),
            )?;
            Ok(Applied::Done)
        }
        LogRecord::Atime {
            ino,
            atime_ns,
            time_ns,
        } => {
            let skew = atime::atime_skew_tolerance_ns();
            atime::apply_atime_one(
                tx,
                &meta.ns,
                &meta.orphans,
                &meta.atime,
                *ino,
                *atime_ns,
                *time_ns,
                skew,
            )?;
            Ok(Applied::Done)
        }
        // Plan 30 §M2: node-local and unpublished, exactly like `Atime`
        // above — writes directly to `completed`, never through
        // `ns`/`dirty`. Idempotent: replaying the same segment twice (or
        // a rid whose row this replica already has, e.g. because it was
        // the holder that recorded it in `recent` before shipping) just
        // overwrites the same key with the same value.
        // Plan 30 §M3a: only durable log content may say a rid took
        // effect. A speculative install (shadow, hint) carries its op's
        // `Completed` too, but recording it would make the M2 coverage
        // check believe an op the log may never contain had completed.
        LogRecord::Completed { .. } if !durable => Ok(Applied::Done),
        LogRecord::Completed { rid } => {
            // A row applied from a segment records position 0; the
            // writer's own `journal::append_tx` records its journal seq.
            // The retry-resolution path needs only presence, but the
            // distinction is load-bearing: 0 means "the log carries this
            // outcome", which is what `store::spec`'s `strand_local_tx`
            // checks before it drops a stranded transaction's `completed`
            // row (a nonzero position is this node's own unshipped
            // journal, which the strand takes back out).
            let now_ms = constellation_fs_core::types::now_ns() / 1_000_000;
            meta.completed.put(
                tx,
                *rid,
                crate::store::Meta::encode_completed_row(0, now_ms, &meta.local),
            );
            Ok(Applied::Done)
        }
        // Plan 30 §M13: a refusal is an outcome too, with the same
        // durable-only rule as `Completed` (an inbox op is never installed
        // speculatively, so `!durable` cannot happen for it in practice).
        LogRecord::Refused { .. } if !durable => Ok(Applied::Done),
        LogRecord::Refused { rid, code } => {
            let now_ms = constellation_fs_core::types::now_ns() / 1_000_000;
            meta.completed.put(
                tx,
                *rid,
                crate::store::Meta::encode_refused_row(0, now_ms, *code, &meta.local),
            );
            Ok(Applied::Done)
        }
        // ADR-88 (DF0): node-local like `InboxAck`, durable log content only.
        LogRecord::RequesterFloor { .. } if !durable => Ok(Applied::Done),
        LogRecord::RequesterFloor {
            node,
            incarnation,
            floor,
            pins,
        } => {
            crate::store::floor::set_requester_floor_tx(
                tx,
                &meta.local,
                *node,
                *incarnation,
                &crate::floor::FloorPins {
                    floor: *floor,
                    pins: pins.clone(),
                },
            )?;
            Ok(Applied::Done)
        }
        LogRecord::Unvouched { .. } if !durable => Ok(Applied::Done),
        LogRecord::Unvouched { rid } => {
            meta.set_unvouched_tx(tx, *rid);
            Ok(Applied::Done)
        }
        LogRecord::InboxAck { .. } if !durable => Ok(Applied::Done),
        LogRecord::InboxAck { epoch, node, n, i } => {
            crate::store::inbox::set_inbox_ack_tx(
                tx,
                &meta.local,
                crate::store::inbox::InboxAck {
                    epoch: *epoch,
                    node: *node,
                    n: *n,
                    i: *i,
                },
            )?;
            Ok(Applied::Done)
        }
        // Plan 30 §M11: the delegation table is one `0x30` row written
        // through the ordinary `ns` funnel — dirty-tracked (so the
        // publisher carries it) and captured (so a holder's unshipped
        // `DelegateNode`/`DelegateNodeEnded` is substituted out of its commits like any
        // other unshipped effect).
        LogRecord::DelegateNode { node, gen, dirs } => {
            // A generation number is unique in the log, so a grant of `gen`
            // is preceded by no end of it there: a void on it here would be
            // one a deposed root's own journaled end left (`void_stream`
            // when the `DelegateNodeEnded` was journaled) whose row never reached
            // the log with the grant before it. Before ADR-43 a successor
            // re-minted a number the log never named, so the new
            // generation met that void and, left voided, its rows dropped
            // out of this node's `deps` (placement-hot seed 6239: its own
            // row, and the root executed its next write ahead of it). A
            // number now carries its minting epoch (`epoch << 32 | n`), so
            // two tenures never mint the same one and a grant never meets
            // another grant's void. The restart's seeding does not void a
            // key above the table's highest either (`seed_generations`:
            // a deposed root's stranded appends leave one), so the void
            // this lifts is only the in-incarnation one a journaled end
            // left (the strand's staged unvoid covers an end it reverts;
            // this lift is the guard for a grant that reaches the log
            // first). Lifting a void satisfies no wait; it can only make
            // one. The test
            // `a_reused_generation_number_drops_the_void_a_deposed_roots_unshipped_end_left`
            // keeps the guard honest.
            if meta.session().is_voided(*gen) {
                meta.session().unvoid(*gen);
            }
            let mut table = crate::delegation::read_table_tx(tx, meta)?;
            table.apply(crate::delegation::DelegationRecord::DelegateNode {
                node: *node,
                gen: *gen,
                dirs: dirs.clone(),
            });
            crate::delegation::write_table_tx(tx, meta, dirty, &table)?;
            Ok(Applied::Done)
        }
        // Plan 46 M1.2 step 8a (§5.2): rows of the delegate's own stream.
        // The table forgets the subtree (or, for `StreamReleased`, every
        // subtree); the stream itself lives on until the root's
        // `DelegateNodeEnded`, whose cut voids what is past it.
        LogRecord::SubtreeReleased { node, gen, dir, .. } => {
            let mut table = crate::delegation::read_table_tx(tx, meta)?;
            table.apply(crate::delegation::DelegationRecord::SubtreeReleased {
                node: *node,
                gen: *gen,
                dir: *dir,
            });
            crate::delegation::write_table_tx(tx, meta, dirty, &table)?;
            crate::store::local::clear_own_cut_tx(tx, meta, *gen, Some(*dir))?;
            Ok(Applied::Done)
        }
        // Step 15b (ADR-64): the holder's cut. The table marks the subtrees;
        // nothing else changes until the release row.
        LogRecord::ReleaseCut {
            node, gen, dirs, ..
        } => {
            let mut table = crate::delegation::read_table_tx(tx, meta)?;
            table.apply(crate::delegation::DelegationRecord::ReleaseCut {
                node: *node,
                gen: *gen,
                dirs: dirs.clone(),
            });
            crate::delegation::write_table_tx(tx, meta, dirty, &table)?;
            // The holder's own journal-time apply (`Meta::delegate_cut`):
            // its view forgets the subtrees, in this transaction.
            if crate::store::journal::PendingOwnCut::peek() == Some(*gen) {
                crate::store::local::mark_own_cut_tx(tx, meta, *gen, dirs)?;
            }
            Ok(Applied::Done)
        }
        LogRecord::StreamReleased { node, gen, .. } => {
            let mut table = crate::delegation::read_table_tx(tx, meta)?;
            table.apply(crate::delegation::DelegationRecord::StreamReleased {
                node: *node,
                gen: *gen,
            });
            crate::delegation::write_table_tx(tx, meta, dirty, &table)?;
            crate::store::local::clear_own_cut_tx(tx, meta, *gen, None)?;
            if crate::store::journal::PendingOwnRelease::peek() == Some(*gen) {
                meta.released_whole_any
                    .store(true, std::sync::atomic::Ordering::Release);
                crate::store::local::mark_released_whole_tx(tx, &meta.local, *gen);
            }
            // Plan 46 M1.2 step 11 (L1): the holder's release is the last row
            // of its stream, and the log carries it only after every row the
            // holder ordered before it: no `Local` row of the generation is
            // left to order, as at its end. Only from the durable log, as the
            // end's (a streamed-ahead install of the release may strand).
            if durable {
                crate::store::local::clear_deleg_streamed_tx(tx, &meta.local, *gen);
            }
            Ok(Applied::Done)
        }
        // Plan 43 C2: the generation's end with its cut. Every replica
        // reads the cut from the record, not from what it holds of the
        // generation (a delegate's head holds its unappended rows too).
        LogRecord::DelegateNodeEnded { node, gen, through } => {
            let mut table = crate::delegation::read_table_tx(tx, meta)?;
            table.apply(crate::delegation::DelegationRecord::DelegateNodeEnded {
                node: *node,
                gen: *gen,
            });
            crate::delegation::write_table_tx(tx, meta, dirty, &table)?;
            crate::delegation::remove_group_tx(tx, meta, dirty, *gen)?;
            crate::store::local::clear_own_cut_tx(tx, meta, *gen, None)?;
            // (The WP6.2b released-whole mark is not cleared here: this apply
            // also runs at a journal-time end and for a streamed-ahead one,
            // both of which may strand and leave the generation live. It is
            // cleared where the log's segment ends the generation:
            // `apply_segment`'s end and orphan loops.)
            // Only from the durable log (a streamed-ahead
            // install of the record may strand, and the generation would
            // then be live again under the successor) — the void, and the
            // cut kept for a restart (`deleg_void_cut`: written with the
            // record in one transaction, so it is never ahead of the table
            // row that says the generation ended).
            if durable {
                meta.session().void_stream(*gen, *through);
                meta.session().note_void_cut(*gen, *through);
                crate::store::local::bump_void_cut_tx(tx, &meta.local, *gen, *through)?;
                // The rows this node held reads of for the generation are
                // final with its end (ADR-57), in the end's own transaction.
                meta.release_ended_gen_tx(tx, *gen)?;
                // L1: none of the generation's `Local` rows outlives this
                // segment (appended ones retire with it, the rest strand).
                // Not from the stream: its `DelegateNodeEnded` arrives between the
                // delegate's own row and the root's rows after it.
                crate::store::local::clear_deleg_streamed_tx(tx, &meta.local, *gen);
            }
            Ok(Applied::Done)
        }
        // Plan 43 C2: the generation's configuration, a key of its own
        // beside the table's row (same funnel: dirty-tracked, captured, so
        // an unshipped record strands with the rows around it). A stale or
        // replayed version changes nothing.
        LogRecord::DelegateNodeGroup {
            gen,
            version,
            backups,
            ..
        } => {
            crate::delegation::apply_group_tx(tx, meta, dirty, *gen, *version, backups)?;
            Ok(Applied::Done)
        }
        // WP6.3: the leave of a node, a key of its own (same funnel as the
        // group row). The latest row in log order wins.
        LogRecord::NodeLeaving { node, req, leaving } => {
            crate::delegation::apply_leave_tx(tx, meta, dirty, *node, *req, *leaving)?;
            Ok(Applied::Done)
        }
        // The replica's session state reads it (`SessionState::owe`).
        LogRecord::TailFollows { .. }
        | LogRecord::TailFollowsThrough { .. }
        | LogRecord::TailOf { .. }
        | LogRecord::DropHeld { .. }
        | LogRecord::DropHeldSpans { .. }
        | LogRecord::GroupAbandoned { .. } => Ok(Applied::Done),
    }
}

#[allow(clippy::too_many_arguments)]
fn insert_node(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    dirty: ns::Dirty<'_>,
    parent: Ino,
    name: &str,
    ino: Ino,
    kind: Kind,
    mode: u32,
    uid: u32,
    gid: u32,
    rdev: Rdev,
    nlink: u32,
    size: u64,
    target: Option<String>,
    t: i64,
    staged: &crate::store::UsageTracker,
) -> Result<Applied, MetaError> {
    if ns::get_inode_record(tx, &meta.ns, parent)?.is_none() {
        return Ok(Applied::Skipped("parent does not exist"));
    }
    if let Some(existing) = ns::get_dentry_record(tx, &meta.ns, parent, name)? {
        if existing.ino == ino {
            return Ok(Applied::Done);
        }
        match evict_dentry(tx, meta, dirty, parent, name, existing.ino, t)? {
            Applied::Done => {}
            skip => return Ok(skip),
        }
    }
    let prior_file =
        ns::get_inode_record(tx, &meta.ns, ino)?.is_some_and(|r| r.attrs.kind == Kind::File);
    let attrs = Attrs {
        kind,
        mode: mode & 0o7777,
        uid,
        gid,
        nlink,
        size,
        mtime_ns: t,
        ctime_ns: t,
        rdev,
    };
    ns::put_inode(
        tx,
        &meta.ns,
        dirty,
        &meta.blobs,
        ino,
        attrs,
        None,
        target.map(String::into_bytes),
        &[],
        None,
    )?;
    let is_new_dentry = ns::get_dentry_record(tx, &meta.ns, parent, name)?.is_none();
    ns::put_dentry(tx, &meta.ns, dirty, parent, name, ino, attrs)?;
    atime::set_atime_tx(tx, &meta.atime, ino, t);
    if is_new_dentry && kind == Kind::Dir {
        misc::bump_nlink_tx(tx, &meta.ns, dirty, parent, 1, t)?;
    }
    misc::touch_times_tx(tx, &meta.ns, dirty, parent, t)?;
    if kind == Kind::File && !prior_file {
        // A fresh file always starts at 0 bytes (Create/Mkdir/Symlink/
        // Mknod never carry file content), but the file *count* still
        // moves, mirroring the local `create()` path's `adjust(0, 1)`.
        staged.adjust(0, 1);
    }
    Ok(Applied::Done)
}

/// Evict whatever currently sits at `(parent, name)` so a later insert
/// can claim the name. Mirrors the old engine's rules: a non-empty
/// directory is left alone (skip, don't cascade-delete a subtree), an
/// empty directory or a dropped-to-zero non-directory is removed
/// outright (an orphan reaped later, exactly like a local `unlink`).
fn evict_dentry(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    dirty: ns::Dirty<'_>,
    parent: Ino,
    name: &str,
    ino: Ino,
    t: i64,
) -> Result<Applied, MetaError> {
    let Some(rec) = ns::get_inode_record(tx, &meta.ns, ino)? else {
        ns::remove_dentry(tx, &meta.ns, dirty, parent, name, ino)?;
        return Ok(Applied::Done);
    };
    if rec.attrs.kind == Kind::Dir {
        if ns::has_children(tx, &meta.ns, ino)? {
            return Ok(Applied::Skipped("name held by non-empty directory"));
        }
        ns::remove_dentry(tx, &meta.ns, dirty, parent, name, ino)?;
        ns::orphan_dir(tx, meta, dirty, ino, &rec, t)?;
        // The parent lost a subdirectory (`..`): the same delta the
        // writer applied (`writes::rename_in_tx`); plan 30 §M12 makes
        // every parent delta additive, so replay must carry it too.
        misc::bump_nlink_tx(tx, &meta.ns, dirty, parent, -1, t)?;
    } else {
        ns::remove_dentry(tx, &meta.ns, dirty, parent, name, ino)?;
        if rec.attrs.nlink <= 1 {
            let manifest_bytes = rec
                .manifest
                .as_ref()
                .map(|p| ns::resolve_payload(tx, &meta.blobs, p))
                .transpose()?;
            misc::track_manifest_transition_tx(
                tx,
                &meta.chunk_ref,
                &meta.chunk_ref_by_ino,
                ino,
                manifest_bytes.as_deref(),
                None,
            )?;
            let mut orphan_rec = rec.clone();
            orphan_rec.attrs.nlink = 0;
            orphan_rec.attrs.ctime_ns = t;
            ns::orphan_inode(
                tx,
                &meta.ns,
                dirty,
                &meta.blobs,
                &meta.xattr_by_name,
                &meta.orphans,
                ino,
                &rec,
                orphan_rec,
            )?;
            ns::ns_remove(tx, &meta.ns, dirty, keys::inode(ino))?;
        } else {
            misc::bump_file_nlink_tx(tx, &meta.ns, dirty, ino, -1, t)?;
        }
    }
    Ok(Applied::Done)
}

fn apply_link(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    dirty: ns::Dirty<'_>,
    ino: Ino,
    parent: Ino,
    name: &str,
    t: i64,
) -> Result<Applied, MetaError> {
    if ns::get_inode_record(tx, &meta.ns, ino)?.is_none()
        || ns::get_inode_record(tx, &meta.ns, parent)?.is_none()
    {
        return Ok(Applied::Skipped("link endpoint missing"));
    }
    if let Some(existing) = ns::get_dentry_record(tx, &meta.ns, parent, name)? {
        if existing.ino == ino {
            return Ok(Applied::Done);
        }
        match evict_dentry(tx, meta, dirty, parent, name, existing.ino, t)? {
            Applied::Done => {}
            skip => return Ok(skip),
        }
    }
    let rec = misc::bump_file_nlink_tx(tx, &meta.ns, dirty, ino, 1, t)?.expect("checked above");
    ns::put_dentry(tx, &meta.ns, dirty, parent, name, ino, rec.attrs)?;
    misc::touch_times_tx(tx, &meta.ns, dirty, parent, t)?;
    Ok(Applied::Done)
}

fn apply_unlink(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    dirty: ns::Dirty<'_>,
    parent: Ino,
    name: &str,
    t: i64,
) -> Result<Applied, MetaError> {
    let Some(d) = ns::get_dentry_record(tx, &meta.ns, parent, name)? else {
        return Ok(Applied::Done);
    };
    let result = evict_dentry(tx, meta, dirty, parent, name, d.ino, t)?;
    misc::touch_times_tx(tx, &meta.ns, dirty, parent, t)?;
    Ok(result)
}

fn apply_rmdir(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    dirty: ns::Dirty<'_>,
    parent: Ino,
    name: &str,
    t: i64,
) -> Result<Applied, MetaError> {
    let Some(d) = ns::get_dentry_record(tx, &meta.ns, parent, name)? else {
        return Ok(Applied::Done);
    };
    let Some(rec) = ns::get_inode_record(tx, &meta.ns, d.ino)? else {
        ns::remove_dentry(tx, &meta.ns, dirty, parent, name, d.ino)?;
        return Ok(Applied::Done);
    };
    if rec.attrs.kind != Kind::Dir {
        return Ok(Applied::Skipped("rmdir target is not a directory"));
    }
    if ns::has_children(tx, &meta.ns, d.ino)? {
        return Ok(Applied::Skipped("directory not empty locally"));
    }
    ns::remove_dentry(tx, &meta.ns, dirty, parent, name, d.ino)?;
    ns::orphan_dir(tx, meta, dirty, d.ino, &rec, t)?;
    misc::bump_nlink_tx(tx, &meta.ns, dirty, parent, -1, t)?;
    Ok(Applied::Done)
}

#[allow(clippy::too_many_arguments)]
fn apply_rename(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    dirty: ns::Dirty<'_>,
    parent: Ino,
    name: &str,
    new_parent: Ino,
    new_name: &str,
    t: i64,
) -> Result<Applied, MetaError> {
    let Some(src) = ns::get_dentry_record(tx, &meta.ns, parent, name)? else {
        return Ok(Applied::Done);
    };
    let ino = src.ino;
    if ns::get_inode_record(tx, &meta.ns, new_parent)?.is_none() {
        return Ok(Applied::Skipped("rename destination parent missing"));
    }
    let Some(src_rec) = ns::get_inode_record(tx, &meta.ns, ino)? else {
        return Ok(Applied::Done);
    };
    if let Some(existing) = ns::get_dentry_record(tx, &meta.ns, new_parent, new_name)? {
        if existing.ino == ino {
            return Ok(Applied::Done);
        }
        match evict_dentry(tx, meta, dirty, new_parent, new_name, existing.ino, t)? {
            Applied::Done => {}
            skip => return Ok(skip),
        }
    }
    ns::ns_remove(tx, &meta.ns, dirty, keys::dentry(parent, name.as_bytes()))?;
    ns::ns_remove(
        tx,
        &meta.ns,
        dirty,
        keys::rdentry(ino, parent, name.as_bytes()),
    )?;
    ns::ns_insert(
        tx,
        &meta.ns,
        dirty,
        keys::dentry(new_parent, new_name.as_bytes()),
        DentryRecord::for_inode(ino, &src_rec.attrs).encode(),
    )?;
    ns::ns_insert(
        tx,
        &meta.ns,
        dirty,
        keys::rdentry(ino, new_parent, new_name.as_bytes()),
        record::RDENTRY_VALUE.to_vec(),
    )?;
    if src_rec.attrs.kind == Kind::Dir && parent != new_parent {
        misc::bump_nlink_tx(tx, &meta.ns, dirty, parent, -1, t)?;
        misc::bump_nlink_tx(tx, &meta.ns, dirty, new_parent, 1, t)?;
    }
    misc::touch_times_tx(tx, &meta.ns, dirty, parent, t)?;
    misc::touch_times_tx(tx, &meta.ns, dirty, new_parent, t)?;
    misc::bump_file_nlink_tx(tx, &meta.ns, dirty, ino, 0, t)?;
    Ok(Applied::Done)
}

/// The signed byte-usage delta `new - old` between two sizes, computed
/// without the overflow an `i64` subtraction can hit. `size` fields come off
/// decoded log records, so a corrupt or hostile record can carry a value near
/// `u64::MAX`; casting each to `i64` and subtracting would panic under
/// `overflow-checks` and wrap silently in release. Widening to `i128` and
/// clamping to the `i64` range is exact for every legitimate size (all far
/// below `i64::MAX`) and merely bounds a nonsensical one instead of crashing
/// the replay.
fn size_delta(new: u64, old: u64) -> i64 {
    (new as i128 - old as i128).clamp(i64::MIN as i128, i64::MAX as i128) as i64
}

#[allow(clippy::too_many_arguments)]
fn apply_setattr(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    dirty: ns::Dirty<'_>,
    ino: Ino,
    mode: Option<u32>,
    uid: Option<u32>,
    gid: Option<u32>,
    size: Option<u64>,
    atime_ns: Option<i64>,
    mtime_ns: Option<i64>,
    t: i64,
    staged: &crate::store::UsageTracker,
) -> Result<Applied, MetaError> {
    let Some(mut rec) = ns::get_inode_record(tx, &meta.ns, ino)? else {
        return Ok(Applied::Done);
    };
    let old_size = rec.attrs.size;
    if let Some(m) = mode {
        rec.attrs.mode = m & 0o7777;
    }
    if let Some(u) = uid {
        rec.attrs.uid = u;
    }
    if let Some(g) = gid {
        rec.attrs.gid = g;
    }
    if let Some(s) = size {
        rec.attrs.size = s;
        rec.attrs.mtime_ns = t;
    }
    if let Some(m) = mtime_ns {
        rec.attrs.mtime_ns = m;
    }
    rec.attrs.ctime_ns = t;
    let attrs = rec.attrs;
    // The one path of every `0x01` write, which keeps the names' dentries in
    // the form the record decides (`nlink` is unchanged here).
    ns::put_inode_record(tx, &meta.ns, dirty, ino, &rec, Some(attrs))?;
    if let Some(a) = atime_ns {
        atime::set_atime_tx(tx, &meta.atime, ino, a);
    }
    if size.is_some() && attrs.kind == Kind::File {
        staged.adjust(size_delta(attrs.size, old_size), 0);
        clip_manifest_to_size_tx(tx, meta, dirty, ino)?;
    }
    Ok(Applied::Done)
}

/// A truncate's effect on the file's content: its manifest keeps only
/// what lies below the new size — `file_len` lowered to it, chunks wholly
/// past it dropped (a spilled list keeps its blob; the chunks past
/// `file_len` in it are dead). `None`: nothing to cut.
///
/// A size change used to leave the manifest as it was. Readers stop at
/// the size, so the bytes past it looked gone — until the file was
/// extended again (a write past a gap, a truncate-up, a `fallocate`),
/// and they came back from the old manifest. The invariant now: **a
/// manifest's content is valid only below its `file_len`**, and a
/// truncate lowers it; every reader of manifest content clips there.
pub fn clip_manifest(manifest: &[u8], size: u64) -> Option<Vec<u8>> {
    let mut m = constellation_fs_core::Manifest::decode(manifest).ok()?;
    if size >= m.file_len {
        return None;
    }
    let cs = u64::from(m.layout.chunk_size);
    if let constellation_fs_core::ChunkInfo::Inline(chunks) = &mut m.chunks {
        chunks.retain(|index, _| *index * cs < size);
    }
    m.file_len = size;
    Some(m.encode())
}

/// Apply [`clip_manifest`] to `ino`'s stored manifest at its current
/// size, in the caller's transaction (a `setattr(size)` executed here or
/// replayed from the log: every replica cuts the same way).
pub(crate) fn clip_manifest_to_size_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    dirty: ns::Dirty<'_>,
    ino: Ino,
) -> Result<(), MetaError> {
    let Some(rec) = ns::get_inode_record(tx, &meta.ns, ino)? else {
        return Ok(());
    };
    if rec.attrs.kind != Kind::File {
        return Ok(());
    }
    let Some(payload) = rec.manifest.as_ref() else {
        return Ok(());
    };
    let current = ns::resolve_payload(tx, &meta.blobs, payload)?;
    let Some(clipped) = clip_manifest(&current, rec.attrs.size) else {
        return Ok(());
    };
    let symlink = rec
        .symlink_target
        .as_ref()
        .map(|p| ns::resolve_payload(tx, &meta.blobs, p))
        .transpose()?;
    ns::put_inode_keeping_xattrs(
        tx,
        &meta.ns,
        dirty,
        &meta.blobs,
        ino,
        &rec,
        rec.attrs,
        Some(clipped.clone()),
        symlink,
    )?;
    misc::track_manifest_transition_tx(
        tx,
        &meta.chunk_ref,
        &meta.chunk_ref_by_ino,
        ino,
        Some(&current),
        Some(&clipped),
    )?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn apply_write_manifest(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    dirty: ns::Dirty<'_>,
    ino: Ino,
    manifest: &[u8],
    size: u64,
    t: i64,
    mtime_ns: i64,
    staged: &crate::store::UsageTracker,
) -> Result<Applied, MetaError> {
    let Some(rec) = ns::get_inode_record(tx, &meta.ns, ino)? else {
        return Ok(Applied::Done);
    };
    let old_size = rec.attrs.size;
    let current = rec
        .manifest
        .as_ref()
        .map(|p| ns::resolve_payload(tx, &meta.blobs, p))
        .transpose()?;
    let mut attrs = rec.attrs;
    attrs.size = size;
    attrs.mtime_ns = mtime_ns;
    attrs.ctime_ns = t;
    let target = rec
        .symlink_target
        .as_ref()
        .map(|p| ns::resolve_payload(tx, &meta.blobs, p))
        .transpose()?;
    ns::put_inode_keeping_xattrs(
        tx,
        &meta.ns,
        dirty,
        &meta.blobs,
        ino,
        &rec,
        attrs,
        Some(manifest.to_vec()),
        target,
    )?;
    misc::track_manifest_transition_tx(
        tx,
        &meta.chunk_ref,
        &meta.chunk_ref_by_ino,
        ino,
        current.as_deref(),
        Some(manifest),
    )?;
    staged.adjust(size_delta(size, old_size), 0);
    Ok(Applied::Done)
}

fn apply_set_xattr(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    dirty: ns::Dirty<'_>,
    ino: Ino,
    name: &str,
    value: &[u8],
    t: i64,
) -> Result<Applied, MetaError> {
    let Some(rec) = ns::get_inode_record(tx, &meta.ns, ino)? else {
        return Ok(Applied::Done);
    };
    let mut attrs = rec.attrs;
    attrs.ctime_ns = t;
    if ns::put_spilled_xattr(
        tx,
        &meta.ns,
        dirty,
        &meta.blobs,
        ino,
        &rec,
        attrs,
        name,
        Some(value),
    )? {
        misc::xattr_by_name_put_tx(tx, &meta.xattr_by_name, name, ino, value);
        return Ok(Applied::Done);
    }
    let mut xattrs = ns::all_xattrs(tx, &meta.ns, &meta.blobs, &rec, ino)?;
    if let Some(slot) = xattrs.iter_mut().find(|(n, _)| n == name) {
        slot.1 = value.to_vec();
    } else {
        xattrs.push((name.to_string(), value.to_vec()));
    }
    let xattr_pairs: Vec<(Vec<u8>, Vec<u8>)> = xattrs
        .into_iter()
        .map(|(n, v)| (n.into_bytes(), v))
        .collect();
    let manifest = rec
        .manifest
        .as_ref()
        .map(|p| ns::resolve_payload(tx, &meta.blobs, p))
        .transpose()?;
    let target = rec
        .symlink_target
        .as_ref()
        .map(|p| ns::resolve_payload(tx, &meta.blobs, p))
        .transpose()?;
    ns::put_inode(
        tx,
        &meta.ns,
        dirty,
        &meta.blobs,
        ino,
        attrs,
        manifest,
        target,
        &xattr_pairs,
        Some(rec.attrs),
    )?;
    misc::xattr_by_name_put_tx(tx, &meta.xattr_by_name, name, ino, value);
    Ok(Applied::Done)
}

fn apply_remove_xattr(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    dirty: ns::Dirty<'_>,
    ino: Ino,
    name: &str,
    t: i64,
) -> Result<Applied, MetaError> {
    let Some(rec) = ns::get_inode_record(tx, &meta.ns, ino)? else {
        return Ok(Applied::Done);
    };
    let mut attrs = rec.attrs;
    attrs.ctime_ns = t;
    if ns::put_spilled_xattr(
        tx,
        &meta.ns,
        dirty,
        &meta.blobs,
        ino,
        &rec,
        attrs,
        name,
        None,
    )? {
        misc::xattr_by_name_del_tx(tx, &meta.xattr_by_name, name, ino);
        return Ok(Applied::Done);
    }
    let mut xattrs = ns::all_xattrs(tx, &meta.ns, &meta.blobs, &rec, ino)?;
    xattrs.retain(|(n, _)| n != name);
    let xattr_pairs: Vec<(Vec<u8>, Vec<u8>)> = xattrs
        .into_iter()
        .map(|(n, v)| (n.into_bytes(), v))
        .collect();
    let manifest = rec
        .manifest
        .as_ref()
        .map(|p| ns::resolve_payload(tx, &meta.blobs, p))
        .transpose()?;
    let target = rec
        .symlink_target
        .as_ref()
        .map(|p| ns::resolve_payload(tx, &meta.blobs, p))
        .transpose()?;
    ns::put_inode(
        tx,
        &meta.ns,
        dirty,
        &meta.blobs,
        ino,
        attrs,
        manifest,
        target,
        &xattr_pairs,
        Some(rec.attrs),
    )?;
    misc::xattr_by_name_del_tx(tx, &meta.xattr_by_name, name, ino);
    Ok(Applied::Done)
}

fn apply_clone(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    dirty: ns::Dirty<'_>,
    nodes: &[CloneNode],
    staged: &crate::store::UsageTracker,
) -> Result<Applied, MetaError> {
    if let Some(root) = nodes.first() {
        let there = ns::get_dentry_record(tx, &meta.ns, root.parent, &root.name)?;
        if let Some(there) = there.filter(|d| d.ino != root.ino) {
            meta.session().count_clone_over_entry();
            tracing::error!(
                parent = root.parent,
                name = root.name,
                clone = root.ino,
                replaced = there.ino,
                "a clone in the log takes a name that is in use: what had it can no longer be reached by it"
            );
        }
    }
    for node in nodes {
        let Some(kind) = InodeKind::from_u8(node.kind) else {
            return Err(MetaError::Invalid(format!(
                "unknown clone node kind {}",
                node.kind
            )));
        };
        if ns::get_inode_record(tx, &meta.ns, node.parent)?.is_none() {
            return Ok(Applied::Skipped("clone parent does not exist"));
        }
        let prior = ns::get_inode_record(tx, &meta.ns, node.ino)?;
        let (prior_file, prior_size) = prior.as_ref().map_or((false, 0u64), |r| {
            (r.attrs.kind == Kind::File, r.attrs.size)
        });
        let attrs = Attrs {
            kind: ns::kind_to_mtree(kind),
            mode: node.mode,
            uid: node.uid,
            gid: node.gid,
            nlink: if kind == InodeKind::Dir { 2 } else { 1 },
            size: node.size,
            mtime_ns: node.mtime_ns,
            ctime_ns: node.mtime_ns,
            rdev: node.rdev,
        };
        let xattrs: Vec<(Vec<u8>, Vec<u8>)> = node
            .xattrs
            .iter()
            .map(|(n, v)| (n.as_bytes().to_vec(), v.clone()))
            .collect();
        ns::put_inode(
            tx,
            &meta.ns,
            dirty,
            &meta.blobs,
            node.ino,
            attrs,
            node.manifest.clone(),
            node.target.clone().map(String::into_bytes),
            &xattrs,
            None,
        )?;
        ns::put_dentry(
            tx,
            &meta.ns,
            dirty,
            node.parent,
            &node.name,
            node.ino,
            attrs,
        )?;
        atime::set_atime_tx(tx, &meta.atime, node.ino, node.mtime_ns);
        misc::track_manifest_transition_tx(
            tx,
            &meta.chunk_ref,
            &meta.chunk_ref_by_ino,
            node.ino,
            None,
            node.manifest.as_deref(),
        )?;
        for (n, v) in &node.xattrs {
            misc::xattr_by_name_put_tx(tx, &meta.xattr_by_name, n, node.ino, v);
        }
        if kind == InodeKind::Dir {
            misc::bump_nlink_tx(tx, &meta.ns, dirty, node.parent, 1, node.mtime_ns)?;
        }
        let is_file = kind == InodeKind::File;
        match (prior_file, is_file) {
            // `size_delta` for the same reason as the subtraction sites: a
            // hostile record can carry `size` near `u64::MAX`, where
            // `node.size as i64` goes negative and `-(prior_size as i64)`
            // panics at `i64::MIN` under overflow-checks. Adding a file is
            // `size_delta(node.size, 0)`; removing one is `size_delta(0, prior_size)`.
            (false, true) => staged.adjust(size_delta(node.size, 0), 1),
            (true, false) => staged.adjust(size_delta(0, prior_size), -1),
            (true, true) => staged.adjust(size_delta(node.size, prior_size), 0),
            (false, false) => {}
        }
    }
    Ok(Applied::Done)
}

#[cfg(test)]
mod tests {
    use super::size_delta;
    use crate::record::LogRecord;
    use crate::store::Meta;
    use crate::MetaStore;
    use constellation_fs_core::types::ROOT_INO;

    /// ADR-95: a name is taken until its delete. A create of another
    /// creation of it does not replace the row.
    #[test]
    fn a_second_create_of_a_taken_snapshot_name_is_refused() {
        let create = |created_unix_ms: i64, root: &str| LogRecord::SnapCreate2 {
            id: "id".into(),
            path: "/d".into(),
            name: "s".into(),
            root_hash: root.into(),
            created_unix_ms,
            origin: 0,
            policy_ino: 0,
            creator: 0,
            refer_bytes: None,
        };
        let meta = Meta::open_in_memory().unwrap();
        let root = |meta: &Meta| meta.snapshot_by_id("id").unwrap().unwrap().root_hash;
        meta.apply_records(&[create(1, "first"), create(2, "second")])
            .unwrap();
        assert_eq!(root(&meta), "first");
        meta.apply_records(&[create(1, "first")]).unwrap();
        meta.apply_records(&[
            LogRecord::SnapDelete {
                id: "id".into(),
                path: "/d".into(),
                name: "s".into(),
            },
            create(2, "second"),
        ])
        .unwrap();
        assert_eq!(root(&meta), "second");
    }

    /// A record stamped far ahead of this node's clock — a delegate or a
    /// former lease holder with a bad clock — is applied as is (it is in
    /// the log, every replica must agree), but moves this node's clock no
    /// further than the skew tolerance: the stamps it issues next are its
    /// own clock's, not a day ahead, for good.
    // Relies on no other test in this binary observing a far-ahead stamp
    // (the clock is process-wide).
    #[test]
    fn a_record_stamped_far_ahead_is_applied_but_moves_no_clock() {
        let writer = Meta::open_in_memory().unwrap();
        let f = writer.create(ROOT_INO, "f", 0o644, 0, 0).unwrap();
        let replica = Meta::open_in_memory().unwrap();
        let records: Vec<LogRecord> = writer
            .peek_journal_after(0)
            .unwrap()
            .into_iter()
            .map(|(_, r)| r)
            .collect();
        replica.apply_records(&records).unwrap();
        let day_ahead = crate::hlc::now_ns() + 86_400_000_000_000;
        replica
            .apply_records(&[LogRecord::Setattr {
                ino: f.ino,
                mode: Some(0o600),
                uid: None,
                gid: None,
                size: None,
                atime_ns: None,
                mtime_ns: None,
                time_ns: day_ahead,
            }])
            .unwrap();
        let applied = replica.getattr(f.ino).unwrap().unwrap();
        assert_eq!(
            (applied.mode & 0o7777, applied.ctime_ns),
            (0o600, day_ahead)
        );
        assert!(crate::hlc::last_ns() < day_ahead, "the clock was dragged");
        assert!(crate::hlc::now_ns() < day_ahead);
    }

    /// POSIX `link(2)`/`unlink(2)`: a new or removed name changes the
    /// file's *ctime* only (its status: `nlink`), never its mtime — the
    /// content did not change. The directory gaining or losing the name
    /// changes both. Checked on the writer and on a replica replaying the
    /// writer's records (the two paths must agree, or replicas diverge).
    #[test]
    fn link_and_unlink_change_the_files_ctime_but_not_its_mtime() {
        const OLD_MTIME: i64 = 1_000_000_000;
        let writer = Meta::open_in_memory().unwrap();
        writer.set_node_prefix(1).unwrap();
        let dir = writer.mkdir(ROOT_INO, "d", 0o755, 0, 0).unwrap();
        let f = writer.create(ROOT_INO, "f", 0o644, 0, 0).unwrap();
        writer
            .setattr(f.ino, None, None, None, None, None, Some(OLD_MTIME))
            .unwrap();
        let before = writer.getattr(f.ino).unwrap().unwrap();
        let dir_before = writer.getattr(dir.ino).unwrap().unwrap();
        assert_eq!(before.mtime_ns, OLD_MTIME);

        let linked = writer.link(f.ino, dir.ino, "g").unwrap();
        let after_link = writer.getattr(f.ino).unwrap().unwrap();
        assert_eq!(after_link.nlink, 2);
        assert_eq!(linked.mtime_ns, OLD_MTIME, "link's reply");
        assert_eq!(after_link.mtime_ns, OLD_MTIME, "link must not touch mtime");
        assert!(after_link.ctime_ns > before.ctime_ns, "link changes ctime");
        let dir_after = writer.getattr(dir.ino).unwrap().unwrap();
        assert!(
            dir_after.mtime_ns > dir_before.mtime_ns,
            "new parent's mtime"
        );
        assert!(
            dir_after.ctime_ns > dir_before.ctime_ns,
            "new parent's ctime"
        );

        writer.unlink(dir.ino, "g").unwrap();
        let after_unlink = writer.getattr(f.ino).unwrap().unwrap();
        assert_eq!(after_unlink.nlink, 1);
        assert_eq!(
            after_unlink.mtime_ns, OLD_MTIME,
            "unlink must not touch mtime"
        );
        assert!(
            after_unlink.ctime_ns > after_link.ctime_ns,
            "unlink changes ctime"
        );

        // A second name removed by a rename over it: same rule.
        writer.link(f.ino, dir.ino, "h").unwrap();
        let other = writer.create(ROOT_INO, "other", 0o644, 0, 0).unwrap();
        writer.rename(ROOT_INO, "other", dir.ino, "h").unwrap();
        let after_rename = writer.getattr(f.ino).unwrap().unwrap();
        assert_eq!(after_rename.nlink, 1);
        assert_eq!(
            after_rename.mtime_ns, OLD_MTIME,
            "rename-over must not touch mtime"
        );
        assert!(writer.getattr(other.ino).unwrap().is_some());

        // The replica applies the same records to the same attributes.
        let records: Vec<_> = writer
            .take_journal(usize::MAX)
            .unwrap()
            .into_iter()
            .map(|(_, record)| record)
            .collect();
        let replica = Meta::open_in_memory().unwrap();
        replica.apply_records(&records).unwrap();
        let mirrored = replica.getattr(f.ino).unwrap().unwrap();
        let written = writer.getattr(f.ino).unwrap().unwrap();
        assert_eq!(mirrored.mtime_ns, OLD_MTIME);
        assert_eq!(
            (mirrored.nlink, mirrored.ctime_ns),
            (written.nlink, written.ctime_ns)
        );
    }

    /// Plan 46 M0.3 S5 (ADR-42): an inode's keys belong to the owner of its
    /// primary name's parent (the lowest `RDentry` key), so the op that
    /// removes or moves away that name hands the inode to the owner of its
    /// next name: the next name is a hold of the op, and the op is
    /// cross-subtree when the two owners differ. Fails without
    /// `from_op_in_names`: the keys are the op's own, `/y` alone.
    #[test]
    fn removing_the_primary_name_of_a_linked_inode_holds_the_next_name() {
        use crate::mutate::MutateOp;
        use crate::replay::{NamePrefix, TouchSet};
        // Inode 10 is named (2, "a") (primary), (5, "b") and (9, "c");
        // inode 11 has one name, (2, "s"). Directory 3 holds 12 at (3, "t").
        let lookup = |p: u64, n: &str| match (p, n) {
            (2, "a") | (5, "b") | (9, "c") => Some(10),
            (2, "s") => Some(11),
            (3, "t") => Some(12),
            _ => None,
        };
        let full = |i: u64| match i {
            10 => vec![
                (2, "a".to_string()),
                (5, "b".to_string()),
                (9, "c".to_string()),
            ],
            11 => vec![(2, "s".to_string())],
            12 => vec![(3, "t".to_string())],
            _ => Vec::new(),
        };
        let names = |i: u64, limit: usize| NamePrefix::prefix_of(full(i), limit);
        let keys = |op: &MutateOp| TouchSet::from_op_in_names(op, &lookup, &names);
        let holds = |k: &TouchSet, p: u64, n: &str| {
            k.dentries.contains(&(p, n.to_string())) && k.shared.contains(&p)
        };
        // The primary name leaves: the next one is held.
        let k = keys(&MutateOp::Unlink {
            parent: 2,
            name: "a".into(),
        });
        assert!(holds(&k, 5, "b"), "{k:?}");
        assert!(!holds(&k, 9, "c"), "only the next name: {k:?}");
        // The plain `from_op_in` has the op's own keys only.
        let plain = TouchSet::from_op_in(
            &MutateOp::Unlink {
                parent: 2,
                name: "a".into(),
            },
            &lookup,
        );
        assert!(!holds(&plain, 5, "b"));
        // A name that is not the primary one leaving, or the only name of
        // an inode: no hold beyond the op's own.
        for (p, n) in [(5u64, "b"), (9, "c"), (2, "s")] {
            let k = keys(&MutateOp::Unlink {
                parent: p,
                name: n.into(),
            });
            assert_eq!(k.dentries.len(), 1, "{p} {n}: {k:?}");
        }
        // Moved away, to a name that sorts after the next one: the next one
        // is the primary now. To one that sorts before it: the new name is
        // (its dentry is held as the op's own).
        for (np, nn, held) in [(7u64, "x", true), (4, "x", false)] {
            let k = keys(&MutateOp::Rename {
                parent: 2,
                name: "a".into(),
                new_parent: np,
                new_name: nn.into(),
                noreplace: false,
            });
            assert_eq!(holds(&k, 5, "b"), held, "to ({np}, {nn}): {k:?}");
        }
        // Overwritten by a rename: the victim loses its primary name.
        let k = keys(&MutateOp::Rename {
            parent: 3,
            name: "t".into(),
            new_parent: 2,
            new_name: "a".into(),
            noreplace: false,
        });
        assert!(holds(&k, 5, "b"), "{k:?}");
        // Exchanged: the name moves to (8, "z"), the next name is primary.
        let k = keys(&MutateOp::Exchange {
            parent: 2,
            name: "a".into(),
            new_parent: 8,
            new_name: "z".into(),
        });
        assert!(holds(&k, 5, "b"), "{k:?}");
        // A stranded replay's records name the same moves.
        let k = keys(&MutateOp::Records {
            records: vec![LogRecord::Unlink {
                parent: 2,
                name: "a".into(),
                time_ns: 1,
            }],
        });
        assert!(holds(&k, 5, "b"), "{k:?}");
    }

    /// Review of S5 (N1): a `Records` op that removes the primary name and
    /// then the next name of one inode makes the third name the primary
    /// one: every intermediate primary is held, not only the one the first
    /// removal leaves. Fails before: `(9, "c")` is not held (each move was
    /// computed against the names before the op).
    #[test]
    fn records_that_remove_two_names_of_an_inode_hold_the_third() {
        use crate::mutate::MutateOp;
        use crate::replay::{NamePrefix, TouchSet};
        let lookup = |p: u64, n: &str| match (p, n) {
            (2, "a") | (5, "b") | (9, "c") => Some(10),
            _ => None,
        };
        let full = |i: u64| match i {
            10 => vec![
                (2, "a".to_string()),
                (5, "b".to_string()),
                (9, "c".to_string()),
            ],
            _ => Vec::new(),
        };
        let names = |i: u64, limit: usize| NamePrefix::prefix_of(full(i), limit);
        let keys = |records: Vec<LogRecord>| {
            TouchSet::from_op_in_names(&MutateOp::Records { records }, &lookup, &names)
        };
        let holds = |k: &TouchSet, p: u64, n: &str| {
            k.dentries.contains(&(p, n.to_string())) && k.shared.contains(&p)
        };
        let unlink = |p: u64, n: &str| LogRecord::Unlink {
            parent: p,
            name: n.into(),
            time_ns: 1,
        };
        let k = keys(vec![unlink(2, "a"), unlink(5, "b")]);
        assert!(holds(&k, 5, "b"), "{k:?}");
        assert!(holds(&k, 9, "c"), "the third name becomes primary: {k:?}");
        // The other order: the primary name goes last, to the third.
        let k = keys(vec![unlink(5, "b"), unlink(2, "a")]);
        assert!(holds(&k, 9, "c"), "{k:?}");
        // One removal alone still holds only the next name.
        let k = keys(vec![unlink(2, "a")]);
        assert!(holds(&k, 5, "b") && !holds(&k, 9, "c"), "{k:?}");
    }

    /// Review of S5 (N1 residual): a record's lookups see what the earlier
    /// records of the op moved. Inode 10 is named (2, "a") and (9, "c");
    /// (4, "b") belongs to inode 20. `Rename (2,"a") -> (4,"b")` then
    /// `Unlink (4,"b")` removes inode 10's primary name (the rename's
    /// target is gone with the unlink), so `(9, "c")` becomes its primary
    /// and is held; inode 20 lost its only name. Fails before: the unlink's
    /// lookup of (4, "b") finds inode 20, and `(9, "c")` is not held.
    #[test]
    fn a_record_that_removes_a_name_an_earlier_one_moved_resolves_the_moved_inode() {
        use crate::mutate::MutateOp;
        use crate::replay::{NamePrefix, TouchSet};
        let lookup = |p: u64, n: &str| match (p, n) {
            (2, "a") | (9, "c") => Some(10),
            (4, "b") => Some(20),
            _ => None,
        };
        let full = |i: u64| match i {
            10 => vec![(2, "a".to_string()), (9, "c".to_string())],
            20 => vec![(4, "b".to_string())],
            _ => Vec::new(),
        };
        let names = |i: u64, limit: usize| NamePrefix::prefix_of(full(i), limit);
        let holds = |k: &TouchSet, p: u64, n: &str| {
            k.dentries.contains(&(p, n.to_string())) && k.shared.contains(&p)
        };
        let k = TouchSet::from_op_in_names(
            &MutateOp::Records {
                records: vec![
                    LogRecord::Rename {
                        parent: 2,
                        name: "a".into(),
                        new_parent: 4,
                        new_name: "b".into(),
                        time_ns: 1,
                    },
                    LogRecord::Unlink {
                        parent: 4,
                        name: "b".into(),
                        time_ns: 1,
                    },
                ],
            },
            &lookup,
            &names,
        );
        assert!(holds(&k, 9, "c"), "the third name becomes primary: {k:?}");
    }

    /// ADR-42's cost: the names of an inode are read in key order only
    /// until the outcome is decided, whatever the inode's name count. A name
    /// that is not the primary one leaves after one read of one name; the
    /// primary one after at most two reads (one name, then two: 1 + 2 names).
    /// (Fails before: the one-argument `names` listed all 8,192 at every
    /// call.)
    #[test]
    fn an_unlink_of_a_name_that_is_not_the_primary_reads_one_name() {
        use crate::mutate::MutateOp;
        use crate::replay::{NamePrefix, TouchSet};
        use std::cell::Cell;
        let all: Vec<(u64, String)> = (0..8_192).map(|i| (2, format!("n{i:05}"))).collect();
        let lookup = |p: u64, n: &str| (p == 2 && n.starts_with('n')).then_some(10);
        let (reads, read) = (Cell::new(0usize), Cell::new(0usize));
        let names = |i: u64, limit: usize| {
            assert_eq!(i, 10);
            assert!(limit <= 2, "a read of {limit} names");
            let got = NamePrefix::prefix_of(all.clone(), limit);
            reads.set(reads.get() + 1);
            read.set(read.get() + got.names.len());
            got
        };
        let unlink = |name: &str| MutateOp::Unlink {
            parent: 2,
            name: name.into(),
        };
        let k = TouchSet::from_op_in_names(&unlink("n04000"), &lookup, &names);
        assert_eq!((reads.get(), read.get()), (1, 1), "one read of one name");
        assert!(!k.dentries.contains(&(2, "n00001".to_string())), "{k:?}");
        reads.set(0);
        read.set(0);
        let k = TouchSet::from_op_in_names(&unlink("n00000"), &lookup, &names);
        assert!(reads.get() <= 2 && read.get() <= 3, "(1 + 2) names at most");
        assert_eq!((reads.get(), read.get()), (2, 3), "reads of one, then two");
        assert!(k.dentries.contains(&(2, "n00001".to_string())), "{k:?}");
        assert!(k.shared.contains(&2));
    }

    /// An unlink or a rename of a file that has one name reads one name: the
    /// store's `complete` for a single-name inode comes from the row's `ONE`
    /// flag, so that one name is all of them. (Fails with a first read that
    /// cannot tell: the unlink then reads a second time.)
    #[test]
    fn an_unlink_or_a_rename_of_a_single_name_file_reads_one_name() {
        use crate::mutate::MutateOp;
        use crate::replay::{NamePrefix, TouchSet};
        use std::cell::Cell;
        let lookup = |p: u64, n: &str| (p == 2 && n == "f").then_some(10);
        let (reads, read) = (Cell::new(0usize), Cell::new(0usize));
        let names = |i: u64, limit: usize| {
            assert_eq!(i, 10);
            assert!(limit <= 2, "a read of {limit} names");
            let got = NamePrefix::prefix_of(vec![(2u64, "f".to_string())], limit);
            reads.set(reads.get() + 1);
            read.set(read.get() + got.names.len());
            got
        };
        let unlink = MutateOp::Unlink {
            parent: 2,
            name: "f".into(),
        };
        let k = TouchSet::from_op_in_names(&unlink, &lookup, &names);
        assert_eq!((reads.get(), read.get()), (1, 1), "unlink: {k:?}");
        reads.set(0);
        read.set(0);
        let rename = MutateOp::Rename {
            parent: 2,
            name: "f".into(),
            new_parent: 3,
            new_name: "g".into(),
            noreplace: false,
        };
        let k = TouchSet::from_op_in_names(&rename, &lookup, &names);
        assert_eq!((reads.get(), read.get()), (1, 1), "rename: {k:?}");
    }

    mod bounded_names {
        use crate::mutate::MutateOp;
        use crate::record::LogRecord;
        use crate::replay::{NamePrefix, TouchSet};
        use proptest::prelude::*;

        const SLOTS: usize = 16;

        /// The `(parent, name)` of slot `s`: four parents, four names, so
        /// that the names of an inode collide and interleave across parents.
        fn slot(s: usize) -> (u64, String) {
            ((s / 4) as u64 + 1, ["a", "b", "c", "d"][s % 4].to_string())
        }

        #[derive(Debug, Clone)]
        enum Rec {
            Unlink(usize),
            Rmdir(usize),
            Rename(usize, usize),
            Exchange(usize, usize),
        }

        #[derive(Debug, Clone)]
        enum Spec {
            Unlink(usize),
            Rename(usize, usize),
            Exchange(usize, usize),
            Records(Vec<Rec>),
        }

        fn rec() -> impl Strategy<Value = Rec> {
            let s = 0..SLOTS;
            prop_oneof![
                s.clone().prop_map(Rec::Unlink),
                s.clone().prop_map(Rec::Rmdir),
                (s.clone(), s.clone()).prop_map(|(a, b)| Rec::Rename(a, b)),
                (s.clone(), s).prop_map(|(a, b)| Rec::Exchange(a, b)),
            ]
        }

        fn spec() -> impl Strategy<Value = Spec> {
            let s = 0..SLOTS;
            prop_oneof![
                s.clone().prop_map(Spec::Unlink),
                (s.clone(), s.clone()).prop_map(|(a, b)| Spec::Rename(a, b)),
                (s, 0..SLOTS).prop_map(|(a, b)| Spec::Exchange(a, b)),
                prop::collection::vec(rec(), 1..=6).prop_map(Spec::Records),
            ]
        }

        fn op_of(spec: &Spec) -> MutateOp {
            let rename = |a: usize, b: usize| {
                let ((parent, name), (new_parent, new_name)) = (slot(a), slot(b));
                (parent, name, new_parent, new_name)
            };
            match spec {
                Spec::Unlink(a) => {
                    let (parent, name) = slot(*a);
                    MutateOp::Unlink { parent, name }
                }
                Spec::Rename(a, b) => {
                    let (parent, name, new_parent, new_name) = rename(*a, *b);
                    MutateOp::Rename {
                        parent,
                        name,
                        new_parent,
                        new_name,
                        noreplace: false,
                    }
                }
                Spec::Exchange(a, b) => {
                    let (parent, name, new_parent, new_name) = rename(*a, *b);
                    MutateOp::Exchange {
                        parent,
                        name,
                        new_parent,
                        new_name,
                    }
                }
                Spec::Records(recs) => MutateOp::Records {
                    records: recs
                        .iter()
                        .map(|r| match r {
                            Rec::Unlink(a) => {
                                let (parent, name) = slot(*a);
                                LogRecord::Unlink {
                                    parent,
                                    name,
                                    time_ns: 1,
                                }
                            }
                            Rec::Rmdir(a) => {
                                let (parent, name) = slot(*a);
                                LogRecord::Rmdir {
                                    parent,
                                    name,
                                    time_ns: 1,
                                }
                            }
                            Rec::Rename(a, b) => {
                                let (parent, name, new_parent, new_name) = rename(*a, *b);
                                LogRecord::Rename {
                                    parent,
                                    name,
                                    new_parent,
                                    new_name,
                                    time_ns: 1,
                                }
                            }
                            Rec::Exchange(a, b) => {
                                let (parent, name, new_parent, new_name) = rename(*a, *b);
                                LogRecord::Exchange {
                                    parent,
                                    name,
                                    new_parent,
                                    new_name,
                                    time_ns: 1,
                                    ino: 0,
                                    new_ino: 0,
                                }
                            }
                        })
                        .collect(),
                },
            }
        }

        /// The names the closure serves: the table the lookup uses, one of
        /// its own (a lookup that is stale against the names snapshot, as
        /// a concurrent link or unlink makes it), or none (no delegation).
        #[derive(Debug, Clone)]
        enum Names {
            Same,
            Own(Vec<Option<u64>>),
            Empty,
        }

        fn names_table() -> impl Strategy<Value = Names> {
            prop_oneof![
                2 => Just(Names::Same),
                2 => prop::collection::vec(prop::option::weighted(0.7, 0u64..3), SLOTS)
                    .prop_map(Names::Own),
                1 => Just(Names::Empty),
            ]
        }

        proptest! {
            #![proptest_config(ProptestConfig::with_cases(4_000))]

            /// Reading a prefix of the names gives the keys that reading
            /// every name gives, for every op shape, whatever the names,
            /// and whether or not the lookup agrees with them.
            #[test]
            fn bounded_name_reads_give_the_keys_of_reading_every_name(
                table in prop::collection::vec(prop::option::weighted(0.7, 0u64..3), SLOTS),
                served in names_table(),
                loose in prop::collection::vec(any::<bool>(), 1..16),
                spec in spec(),
            ) {
                let lookup = |p: u64, n: &str| {
                    (0..SLOTS).find(|s| slot(*s) == (p, n.to_string())).and_then(|s| table[s]).map(|i| 10 + i)
                };
                // How `complete` is reported, per call: tight (`n <= limit`) or
                // loose (`n < limit`), the two ends of the contract.
                let calls = std::cell::Cell::new(0usize);
                let names = |i: u64, limit: usize| {
                    let from = match &served {
                        Names::Same => &table,
                        Names::Own(own) => own,
                        Names::Empty => return NamePrefix::none(),
                    };
                    let mut all: Vec<(u64, String)> = (0..SLOTS)
                        .filter(|s| from[*s].map(|t| 10 + t) == Some(i))
                        .map(slot)
                        .collect();
                    all.sort();
                    let n = all.len();
                    let tight = loose[calls.get() % loose.len()];
                    calls.set(calls.get() + 1);
                    all.truncate(limit);
                    NamePrefix { names: all, complete: if tight { n <= limit } else { n < limit } }
                };
                let op = op_of(&spec);
                let bounded = TouchSet::from_op_in_names(&op, &lookup, &names);
                let reference = TouchSet::from_op_in_names_reference(&op, &lookup, &names);
                prop_assert_eq!(bounded, reference);
            }
        }
    }

    mod store_names {
        use crate::record::LogRecord;
        use crate::store::Meta;
        use constellation_fs_core::types::ROOT_INO;
        use proptest::prelude::*;
        use std::collections::BTreeSet;

        /// Names that are prefixes of one another, carry a NUL, sort
        /// differently by bytes than by length, and are multi-byte UTF-8.
        const NAMES: [&str; 12] = [
            "a",
            "aa",
            "a\u{0}",
            "a\u{1}b",
            "b",
            "\u{e9}",
            "e",
            "\u{65e5}\u{672c}",
            "\u{65e5}",
            "\u{10000}",
            "\u{ffff}",
            "z",
        ];
        /// Directories above 2^32 (and the root, which sorts first).
        const PARENTS: [u64; 4] = [1, (1 << 33) | 2, (1 << 40) | 3, (1 << 48) | 4];

        proptest! {
            #![proptest_config(ProptestConfig::with_cases(100))]

            /// `names_of_ino(i, k)` is the first `k` of the names in
            /// `(parent, name)` order, whatever the names are (the order the
            /// bounded computation in `from_op_in_names` relies on): the
            /// full list is sorted under `(u64, String)`'s order, and every
            /// bounded read is its prefix.
            #[test]
            fn the_names_of_an_inode_come_in_tuple_order_and_a_limit_takes_a_prefix(
                picks in prop::collection::btree_set((0..PARENTS.len(), 0..NAMES.len()), 1..24),
            ) {
                let meta = Meta::open_in_memory().unwrap();
                let mkdir = |name: &str, ino: u64| LogRecord::Mkdir {
                    parent: ROOT_INO,
                    name: name.into(),
                    ino,
                    mode: 0o755,
                    uid: 0,
                    gid: 0,
                    time_ns: 1,
                };
                let dirs: Vec<LogRecord> = PARENTS
                    .iter()
                    .filter(|p| **p != ROOT_INO)
                    .map(|p| mkdir(&format!("d{p}"), *p))
                    .collect();
                meta.apply_records(&dirs).unwrap();
                let f = (1u64 << 40) | 9;
                let mut wanted: BTreeSet<(u64, String)> = BTreeSet::new();
                let mut records = Vec::new();
                for (pi, ni) in &picks {
                    let (parent, name) = (PARENTS[*pi], NAMES[*ni].to_string());
                    // The names of one file in one directory are distinct.
                    wanted.insert((parent, name.clone()));
                    records.push((parent, name));
                }
                let mut it = records.into_iter();
                let (parent, name) = it.next().unwrap();
                let mut recs = vec![LogRecord::Create {
                    parent,
                    name,
                    ino: f,
                    mode: 0o644,
                    uid: 0,
                    gid: 0,
                    time_ns: 1,
                }];
                recs.extend(it.map(|(parent, name)| LogRecord::Link {
                    ino: f,
                    parent,
                    name,
                    time_ns: 1,
                }));
                meta.apply_records(&recs).unwrap();
                // A delegation, for the names to be read at all.
                meta.apply_segment(
                    1,
                    1,
                    &[LogRecord::delegate_one(
                        4,
                        (1 << 32) | 1,
                        PARENTS[1],
                        crate::SubtreeKind::Placed,
                    )],
                    &crate::replay::TouchSet::default(),
                )
                .unwrap();
                let expected: Vec<(u64, String)> = wanted.into_iter().collect();
                let full = meta.names_of_ino(f, usize::MAX).names;
                prop_assert_eq!(&full, &expected);
                prop_assert!(full.is_sorted());
                for k in 0..=expected.len() + 1 {
                    let got = meta.names_of_ino(f, k).names;
                    prop_assert_eq!(&got[..], &expected[..k.min(expected.len())]);
                }
            }
        }
    }

    /// The store's `names_of_ino` stops at the `limit`th name, and the
    /// root's fast path admits what it admitted when it read every name
    /// (the cross-check compares the two in every call here).
    #[test]
    fn the_store_reads_a_prefix_of_the_names_and_the_fast_path_admits_as_before() {
        use crate::mutate::MutateOp;
        use crate::replay::TouchSet;
        let _cross_check = TouchSet::names_cross_check();
        let meta = Meta::open_in_memory().unwrap();
        let (p1, p2, p3) = (1u64 << 40 | 2, 1u64 << 40 | 3, 1u64 << 40 | 4);
        let mkdir = |name: &str, ino: u64| LogRecord::Mkdir {
            parent: ROOT_INO,
            name: name.into(),
            ino,
            mode: 0o755,
            uid: 0,
            gid: 0,
            time_ns: 1,
        };
        meta.apply_records(&[mkdir("p1", p1), mkdir("p2", p2), mkdir("p3", p3)])
            .unwrap();
        // The file: primary name (p1, "a"), then (p2, "x"), then 1,998
        // names in p3.
        let f = 1u64 << 40 | 5;
        let mut records = vec![LogRecord::Create {
            parent: p1,
            name: "a".into(),
            ino: f,
            mode: 0o644,
            uid: 0,
            gid: 0,
            time_ns: 1,
        }];
        let link = |parent: u64, name: String| LogRecord::Link {
            ino: f,
            parent,
            name,
            time_ns: 1,
        };
        records.push(link(p2, "x".into()));
        records.extend((0..1_998).map(|i| link(p3, format!("n{i:04}"))));
        meta.apply_records(&records).unwrap();
        // A delegation of p2 (any, for the names to be read at all).
        meta.apply_segment(
            1,
            1,
            &[LogRecord::delegate_one(
                4,
                (1 << 32) | 1,
                p2,
                crate::SubtreeKind::Placed,
            )],
            &TouchSet::default(),
        )
        .unwrap();
        assert!(meta.delegations_any());
        assert_eq!(
            meta.names_of_ino(f, 1).names,
            vec![(p1, "a".to_string())],
            "the primary name alone"
        );
        assert_eq!(meta.names_of_ino(f, 3).names.len(), 3);
        assert_eq!(meta.names_of_ino(f, 0).names.len(), 0);
        assert_eq!(meta.names_of_ino(f, usize::MAX).names.len(), 2_000);
        let unlink = |parent: u64, name: &str| MutateOp::Unlink {
            parent,
            name: name.into(),
        };
        // A middle name of p3 is the root's: admitted.
        assert!(meta.root_fast_path(&unlink(p3, "n1000")).is_some());
        // The primary name's next one, (p2, "x"), is the delegate's: the op
        // is cross-subtree and not the root's to run.
        assert!(meta.root_fast_path(&unlink(p1, "a")).is_none());
        // A name that is not the primary, in the root's: admitted.
        assert!(meta.root_fast_path(&unlink(p3, "n0000")).is_some());
    }

    /// M1's link order (one file, a primary name that stays, 8,192 links
    /// unlinked in key order) with a delegation present: the names an unlink
    /// asks for must not lie behind a tombstone for every earlier unlink. A
    /// delete leaves a tombstone at the name's key, a forward scan from the
    /// start steps over every one before the first live key, so the cost of
    /// a read is the number of dead names that sort before the last name it
    /// fetched. With a first limit of two the second live name (the one
    /// leaving) is fetched, behind all the k earlier ones, and the sum over
    /// the unlinks is n(n-1)/2 (the quadratic unlink: 25 to 48 s for 8,192
    /// links on ext4, against 0.7 to 1.9 s with one); with one the primary
    /// is the last name fetched and the sum is 0. The bound allows a few
    /// per op. (Fails with `FIRST_NAMES_LIMIT` = 2: the sum is 33,550,336.)
    #[test]
    fn the_unlinks_of_a_link_order_do_not_scan_more_tombstones_each() {
        use crate::mutate::MutateOp;
        use crate::replay::TouchSet;
        use std::cell::Cell;
        use std::collections::HashMap;
        const N: usize = 8_192;
        let meta = Meta::open_in_memory().unwrap();
        let dir = 1u64 << 40 | 2;
        meta.apply_records(&[LogRecord::Mkdir {
            parent: ROOT_INO,
            name: "x".into(),
            ino: dir,
            mode: 0o755,
            uid: 0,
            gid: 0,
            time_ns: 1,
        }])
        .unwrap();
        let f = 1u64 << 40 | 3;
        let link_name = |i: usize| format!("l{i:06}");
        let mut records = vec![LogRecord::Create {
            parent: dir,
            name: "base".into(),
            ino: f,
            mode: 0o644,
            uid: 0,
            gid: 0,
            time_ns: 1,
        }];
        records.extend((0..N).map(|i| LogRecord::Link {
            ino: f,
            parent: dir,
            name: link_name(i),
            time_ns: 1,
        }));
        meta.apply_records(&records).unwrap();
        // A delegation (of the directory, any would do), for the names to
        // be read at all.
        meta.apply_segment(
            1,
            1,
            &[LogRecord::delegate_one(
                4,
                (1 << 32) | 1,
                dir,
                crate::SubtreeKind::Placed,
            )],
            &TouchSet::default(),
        )
        .unwrap();
        assert!(meta.delegations_any());
        // The position of a name in the original key order: "base" first.
        let rank: HashMap<String, usize> = std::iter::once("base".to_string())
            .chain((0..N).map(link_name))
            .enumerate()
            .map(|(i, n)| (n, i))
            .collect();
        let lookup = |p: u64, n: &str| MetaStore::lookup(&meta, p, n).ok().flatten().map(|a| a.ino);
        // Dead names before the last name of each read, summed. (Names that
        // were unlinked are all before every live one in this order, so a
        // fetched name at original rank `r` with `j` live names before it
        // has `r - j` dead ones before it.)
        let crossed = Cell::new(0usize);
        let names = |i: u64, limit: usize| {
            let got = meta.names_of_ino(i, limit);
            if let Some((_, last)) = got.names.last() {
                crossed.set(crossed.get() + rank[last] - (got.names.len() - 1));
            }
            got
        };
        for i in 0..N {
            let name = link_name(i);
            let op = MutateOp::Unlink {
                parent: dir,
                name: name.clone(),
            };
            TouchSet::from_op_in_names(&op, &lookup, &names);
            meta.apply_records(&[LogRecord::Unlink {
                parent: dir,
                name,
                time_ns: 2,
            }])
            .unwrap();
        }
        let bound = 4 * N;
        assert!(
            crossed.get() <= bound,
            "the unlinks of {N} links stepped over {} dead names (at most {bound} allowed): quadratic",
            crossed.get()
        );
    }

    #[test]
    fn size_delta_is_exact_for_real_sizes_and_bounded_for_absurd_ones() {
        // Ordinary sizes: exact, both directions.
        assert_eq!(size_delta(0, 0), 0);
        assert_eq!(size_delta(1_000, 400), 600);
        assert_eq!(size_delta(400, 1_000), -600);

        // A size near u64::MAX (a corrupt/hostile record) would panic under
        // `overflow-checks` if cast to i64 and subtracted; here it saturates
        // to the i64 bounds instead of aborting the replay.
        assert_eq!(size_delta(u64::MAX, 0), i64::MAX);
        assert_eq!(size_delta(0, u64::MAX), i64::MIN);
        assert_eq!(size_delta(u64::MAX, u64::MAX), 0);
        // The specific pair that would panic as `-(prior as i64)` on i64::MIN.
        assert_eq!(size_delta(0, 1 << 63), i64::MIN);
    }
}
