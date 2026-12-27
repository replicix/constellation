//! Plan 30 §M11: the replicated delegation table, its row in `ns`, and
//! ownership resolution by an ancestor walk. (The per-stream pending
//! part of a position is `session::Streams`.)
//!
//! Nothing here does IO or touches the store. The namespace is reached
//! through the [`Namespace`] trait, which phase 2 implements for `Meta`
//! over the `0x02` (dentry) and `0x04` (reverse dentry) key ranges; the
//! model (`crates/model/src/delegation.rs`) is the specification of the
//! rules these helpers serve, and the "Plan 30 M11 — phase 1" section of
//! `docs/plans/v1/PROGRESS.md` the design they fit into.
//!
//! # Ownership
//!
//! - A dentry key `0x02 | parent | name` belongs to the delegation that
//!   *contains* `parent`: the innermost live delegation on `parent` or an
//!   ancestor of it, found by walking `parent_of` towards the root.
//! - An inode's own keys (`0x01`, `0x03`, `0x04`) belong to the
//!   delegation containing its primary link's parent
//!   (`Namespace::primary_parent`).
//! - Keys under no delegation belong to the root sequencer.
//! - An op whose keys resolve to more than one owner (two delegations, or
//!   a delegation and the root) is *cross-subtree* and goes to the root,
//!   which recalls the delegations involved before executing it.
//!
//! With an empty table (a single node, or a cluster with no delegation)
//! every resolution is one `is_empty` check: M11 is a strict no-op there.
//! With delegations, a resolution costs one parent lookup per ancestor
//! walked (the directory depth at worst) per distinct directory in the
//! op's keys — two or three walks for a rename, one for everything else.

use crate::error::MetaError;
use crate::record::{SubtreeGrant, SubtreeKind};
use crate::replay::TouchSet;
use crate::store::store_fault::{FaultRow, ReadFault};
use crate::store::{ns, Meta};
use constellation_fs_core::types::ROOT_INO;
use constellation_fs_core::Ino;
use constellation_mtree::keys;
use fjall::{Readable, SingleWriterWriteTx};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering;

pub type NodeId = u64;
/// A delegation generation: minted by the root tenure that grants it, in its
/// epoch's block (`epoch << 32 | n`, ADR-43), never reused for a directory
/// (a re-delegation is a new generation) and never minted twice by two
/// tenures.
pub type Gen = u64;

/// The log records that maintain the table (they touch no inode or
/// dentry, like `Completed`): the fold of [`LogRecord::DelegateNode`]
/// (a generation opens, or its set grows), `SubtreeReleased`,
/// `StreamReleased` and `DelegateNodeEnded` (plan 46 M1.2 step 8a, §5.2).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DelegationRecord {
    /// `node` holds the subtrees `dirs` under generation `gen` from this
    /// record on: the generation's first record opens its stream, a later
    /// one grows the live stream's set.
    DelegateNode {
        node: NodeId,
        gen: Gen,
        dirs: Vec<SubtreeGrant>,
    },
    /// The holder released the subtree `dir`; the rest of the set stays.
    SubtreeReleased { node: NodeId, gen: Gen, dir: Ino },
    /// The holder released every subtree (the generation lives on, with an
    /// empty set, until the root ends it).
    StreamReleased { node: NodeId, gen: Gen },
    /// Generation `gen` ended: every record of its stream that is not
    /// before this one in the log is void.
    DelegateNodeEnded { node: NodeId, gen: Gen },
    /// Plan 46 M1.3 step 15b (ADR-64): the holder stopped executing in
    /// `dirs` (the stream's `ReleaseCut` row). Marks them; changes nothing
    /// else: a cut subtree is still the stream's in every view, until its
    /// release row.
    ReleaseCut {
        node: NodeId,
        gen: Gen,
        dirs: Vec<Ino>,
    },
}

/// One live subtree grant, as the walk finds it: the subtree `dir`, the
/// stream `(node, gen)` that sequences it, and what kind of grant it is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Delegation {
    pub dir: Ino,
    pub node: NodeId,
    pub gen: Gen,
    /// Phase 2b: a `Designated` subtree is an offline designation:
    /// recalled only by `online`; a `Sticky` one ends by its holder's
    /// release or an operator action.
    pub kind: SubtreeKind,
}

impl Delegation {
    /// An offline designation (recalled only by `online`).
    pub fn designated(&self) -> bool {
        self.kind == SubtreeKind::Designated
    }

    /// Never ended by TTL or placement (a sticky grant or a designation).
    pub fn non_stealable(&self) -> bool {
        self.kind.non_stealable()
    }

    /// The stream that sequences the subtree.
    pub fn stream(&self) -> (NodeId, Gen) {
        (self.node, self.gen)
    }
}

/// The live delegations, derived from the log prefix (plus, on the root,
/// its unshipped journal): one [`NodeStream`] per `(node, gen)` with the
/// subtree set folded from its records, and a `by_dir` index for the
/// ownership walk. The key is `(node, gen)`, not the node alone: a generation
/// names one node's stream for good (ADR-43: minted once, never reused), so the
/// generation identifies the stream and the node is its redundancy (a
/// `DelegateNodeEnded` is matched by generation). A node holds one live stream
/// since plan 46 M1.2 step 9: the root grows it by a later `DelegateNode` of
/// the same generation instead of opening a second one; a recalled stream is
/// ended before the node's next grant opens another. Subtrees never overlap in one directory: the root writes a
/// grant only for a directory no live grant contains, and only after every
/// grant under it was recalled (plan 46 D5 deleted the hash-range splits).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DelegationTable {
    /// The live streams and the subtrees each holds.
    streams: BTreeMap<(NodeId, Gen), BTreeMap<Ino, SubtreeKind>>,
    /// The walk's index: a subtree's directory to its stream and kind.
    by_dir: BTreeMap<Ino, (NodeId, Gen, SubtreeKind)>,
    /// The highest generation any `DelegateNode` record ever named. A number
    /// is minted by one tenure in its epoch's block (ADR-43), so no two
    /// tenures mint the same one and a successor's numbers are above it
    /// anyway; it floors the next mint (`Meta::next_delegation_gen`) and
    /// seeds the restart's session (`SessionState::seed_generations`).
    max_gen: Gen,
    /// Plan 46 M1.3 step 15b (ADR-64): the subtrees whose holder journaled a
    /// `ReleaseCut` and has not released them yet, with the stream that cut
    /// them. Only [`Self::settle_at_cut`] and its accessors read it: `by_dir`,
    /// `streams`, `resolve` and `covering` still list a cut subtree as the
    /// stream's.
    cut: BTreeMap<Ino, (NodeId, Gen)>,
}

/// A live stream's subtrees (the persisted row of one stream).
type Row = (NodeId, Gen, Vec<(Ino, SubtreeKind)>);

/// One node stream as the table folded it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeStream {
    pub node: NodeId,
    pub gen: Gen,
    /// The subtrees it holds now, in directory order.
    pub subtrees: Vec<(Ino, SubtreeKind)>,
}

impl DelegationTable {
    pub fn apply(&mut self, rec: DelegationRecord) {
        match rec {
            DelegationRecord::DelegateNode { node, gen, dirs } => {
                self.max_gen = self.max_gen.max(gen);
                self.streams.entry((node, gen)).or_default();
                for g in dirs {
                    // A directory has one holder: a grant of it replaces
                    // whatever stream held it (the fold of a recall the log
                    // lacked, as before).
                    if let Some((n, gn, _)) = self.by_dir.insert(g.dir, (node, gen, g.kind)) {
                        if (n, gn) != (node, gen) {
                            // The old holder's cut of it goes with its hold.
                            self.cut.remove(&g.dir);
                            // The stream that lost its last subtree to the
                            // grant is gone, as the old fold dropped it (a
                            // stream that *released* its set stays until
                            // the root ends it).
                            if let Some(set) = self.streams.get_mut(&(n, gn)) {
                                set.remove(&g.dir);
                                if set.is_empty() {
                                    self.streams.remove(&(n, gn));
                                }
                            }
                        }
                    }
                    if let Some(set) = self.streams.get_mut(&(node, gen)) {
                        set.insert(g.dir, g.kind);
                    }
                }
            }
            DelegationRecord::SubtreeReleased { node, gen, dir } => {
                if self
                    .by_dir
                    .get(&dir)
                    .is_some_and(|e| (e.0, e.1) == (node, gen))
                {
                    self.by_dir.remove(&dir);
                    if let Some(set) = self.streams.get_mut(&(node, gen)) {
                        set.remove(&dir);
                    }
                }
                if self.cut.get(&dir) == Some(&(node, gen)) {
                    self.cut.remove(&dir);
                }
            }
            DelegationRecord::StreamReleased { node, gen } => {
                if let Some(set) = self.streams.get_mut(&(node, gen)) {
                    for dir in std::mem::take(set).into_keys() {
                        self.by_dir.remove(&dir);
                    }
                }
                self.cut.retain(|_, held| *held != (node, gen));
            }
            DelegationRecord::ReleaseCut { node, gen, dirs } => {
                for dir in dirs {
                    // A directory the stream does not hold is ignored, as a
                    // release of one is.
                    if self
                        .by_dir
                        .get(&dir)
                        .is_some_and(|e| (e.0, e.1) == (node, gen))
                    {
                        self.cut.insert(dir, (node, gen));
                    }
                }
            }
            // A generation number is unique in the log (ADR-43: minted in
            // one tenure's epoch block), so the end names its stream by
            // `gen`; `node` is the record's redundancy for its readers.
            DelegationRecord::DelegateNodeEnded { node: _, gen } => {
                let Some(key) = self.streams.keys().find(|(_, g)| *g == gen).copied() else {
                    return;
                };
                if let Some(set) = self.streams.remove(&key) {
                    for dir in set.into_keys() {
                        self.by_dir.remove(&dir);
                    }
                }
                self.cut.retain(|_, held| held.1 != gen);
            }
        }
    }

    /// Whether no stream is live (a stream that released everything is
    /// live until the root ends it).
    pub fn is_empty(&self) -> bool {
        self.streams.is_empty()
    }

    /// The highest generation ever delegated (0: none).
    pub fn max_gen(&self) -> Gen {
        self.max_gen
    }

    /// The `0x30 | Delegation` row's value: postcard of the live streams,
    /// sorted by `(node, gen)`.
    pub fn encode(&self) -> Vec<u8> {
        let rows: Vec<Row> = self
            .streams
            .iter()
            .map(|(&(n, g), set)| (n, g, set.iter().map(|(&d, &k)| (d, k)).collect()))
            .collect();
        let cuts: Vec<(Ino, NodeId, Gen)> =
            self.cut.iter().map(|(&d, &(n, g))| (d, n, g)).collect();
        postcard::to_allocvec(&(rows, self.max_gen, cuts)).unwrap_or_default()
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, MetaError> {
        let (rows, max_gen, cuts): (Vec<Row>, Gen, Vec<(Ino, NodeId, Gen)>) =
            crate::record::from_bytes_exact(bytes)
                .map_err(|e| MetaError::Invalid(format!("delegation row: {e}")))?;
        let mut t = DelegationTable {
            max_gen,
            ..DelegationTable::default()
        };
        for (node, gen, dirs) in rows {
            t.apply(DelegationRecord::DelegateNode {
                node,
                gen,
                dirs: dirs
                    .into_iter()
                    .map(|(dir, kind)| SubtreeGrant { dir, kind })
                    .collect(),
            });
        }
        for (dir, node, gen) in cuts {
            t.apply(DelegationRecord::ReleaseCut {
                node,
                gen,
                dirs: vec![dir],
            });
        }
        Ok(t)
    }

    /// The stream `(node, gen)` that cut the subtree `dir` and has not
    /// released it (`None`: not cut).
    pub fn cut_of(&self, dir: Ino) -> Option<(NodeId, Gen)> {
        self.cut.get(&dir).copied()
    }

    /// The subtrees stream `(node, gen)` cut and has not released.
    pub fn cut_dirs(&self, node: NodeId, gen: Gen) -> BTreeSet<Ino> {
        self.cut
            .iter()
            .filter(|(_, held)| **held == (node, gen))
            .map(|(&d, _)| d)
            .collect()
    }

    /// Whether any key of `keys` lies in a subtree of stream `gen` that its
    /// holder cut and has not released (ADR-64's store fence).
    pub fn touches_cut(&self, ns: &dyn Namespace, keys: &TouchSet, gen: Gen) -> bool {
        if self.cut.is_empty() {
            return false;
        }
        let hit = |ino: Ino| {
            self.covering(ns, ino)
                .is_some_and(|d| d.gen == gen && self.cut_of(d.dir) == Some(d.stream()))
        };
        keys.dentries.iter().any(|(parent, _)| hit(*parent))
            || keys.inos.iter().chain(keys.shared.iter()).any(|i| hit(*i))
    }

    /// Whether a settle on `keys` is answered at a cut (ADR-64): at least one
    /// key's covering delegation is a subtree its holder cut, and every key's
    /// is either the root's (`None`) or such a cut one. A key under a live,
    /// uncut delegation makes it false.
    pub fn settle_at_cut(&self, ns: &dyn Namespace, keys: &TouchSet) -> bool {
        if self.cut.is_empty() {
            return false;
        }
        let mut cut = false;
        let mut hit = |ino: Ino| match self.covering(ns, ino) {
            None => true,
            Some(d) if self.cut_of(d.dir) == Some(d.stream()) => {
                cut = true;
                true
            }
            Some(_) => false,
        };
        let all = keys.dentries.iter().all(|(parent, _)| hit(*parent))
            && keys
                .inos
                .iter()
                .chain(keys.shared.iter())
                .all(|ino| hit(*ino));
        all && cut
    }

    /// The subtree grant on `dir` itself, if any.
    pub fn get(&self, dir: Ino) -> Option<Delegation> {
        self.by_dir.get(&dir).map(|&(node, gen, kind)| Delegation {
            dir,
            node,
            gen,
            kind,
        })
    }

    /// Every live subtree grant, by directory.
    pub fn iter(&self) -> impl Iterator<Item = Delegation> + '_ {
        self.by_dir
            .iter()
            .map(|(&dir, &(node, gen, kind))| Delegation {
                dir,
                node,
                gen,
                kind,
            })
    }

    /// Every live stream with the subtrees it holds, by `(node, gen)`.
    pub fn streams(&self) -> impl Iterator<Item = NodeStream> + '_ {
        self.streams.iter().map(|(&(node, gen), set)| NodeStream {
            node,
            gen,
            subtrees: set.iter().map(|(&d, &k)| (d, k)).collect(),
        })
    }

    /// The directories that streams hold.
    pub(crate) fn dirs(&self) -> BTreeSet<Ino> {
        self.by_dir.keys().copied().collect()
    }

    /// The live stream `(node, gen)`: its subtrees (`None`: not live).
    pub fn stream(&self, node: NodeId, gen: Gen) -> Option<NodeStream> {
        self.streams.get(&(node, gen)).map(|set| NodeStream {
            node,
            gen,
            subtrees: set.iter().map(|(&d, &k)| (d, k)).collect(),
        })
    }

    /// Every live generation, ascending: a stream that released all its
    /// subtrees is still listed (readers of "is this generation live" must
    /// use this, not [`Self::iter`], which lists subtrees).
    pub fn gens(&self) -> impl Iterator<Item = Gen> + '_ {
        let mut v: Vec<Gen> = self.streams.keys().map(|&(_, g)| g).collect();
        v.sort_unstable();
        v.dedup();
        v.into_iter()
    }

    /// Whether generation `gen` is live (the fold's end matches by `gen`).
    pub fn has_gen(&self, gen: Gen) -> bool {
        self.node_of_gen(gen).is_some()
    }

    /// The node that holds generation `gen` (`None`: not live).
    pub fn node_of_gen(&self, gen: Gen) -> Option<NodeId> {
        self.streams
            .keys()
            .find(|(_, g)| *g == gen)
            .map(|&(n, _)| n)
    }

    /// The delegation containing `dir`: the innermost one on it or an
    /// ancestor (`None`: the root).
    pub fn covering(&self, ns: &dyn Namespace, dir: Ino) -> Option<Delegation> {
        if self.by_dir.is_empty() {
            return None;
        }
        let mut d = dir;
        // Bounded by the tree's depth; the guard only stops a corrupt
        // parent chain from looping.
        for _ in 0..MAX_WALK {
            if let Some(w) = self.get(d) {
                return Some(w);
            }
            d = ns.parent_of(d)?;
        }
        None
    }

    /// The stream `(node, gen)` that sequences `dir` (`None`: the root).
    pub fn owner_of_dir(&self, ns: &dyn Namespace, dir: Ino) -> Option<(NodeId, Gen)> {
        self.covering(ns, dir).map(|d| d.stream())
    }

    /// The stream that sequences the dentry `parent/_`: the one holding
    /// `parent`'s containing subtree (`None`: the root).
    pub fn owner_of_dentry(&self, ns: &dyn Namespace, parent: Ino) -> Option<(NodeId, Gen)> {
        self.owner_of_dir(ns, parent)
    }

    /// Whether any key of `keys` lies in a subtree of stream `gen` that is not
    /// among the `honoured` ones (plan 46 M1.2 step 9: a stream grown by a
    /// subtree its delegate has not come to honour yet; the delegate leaves
    /// such an op to the root). False without a look at the keys when the
    /// stream holds nothing but honoured subtrees.
    pub fn touches_unhonoured(
        &self,
        ns: &dyn Namespace,
        keys: &TouchSet,
        gen: Gen,
        honoured: &[Ino],
    ) -> bool {
        let Some(set) = self
            .streams
            .iter()
            .find(|((_, g), _)| *g == gen)
            .map(|(_, set)| set)
        else {
            return false;
        };
        if set.keys().all(|d| honoured.contains(d)) {
            return false;
        }
        let hit = |ino: Ino| {
            self.covering(ns, ino)
                .is_some_and(|d| d.gen == gen && !honoured.contains(&d.dir))
        };
        keys.dentries.iter().any(|(parent, _)| hit(*parent))
            || keys.inos.iter().chain(keys.shared.iter()).any(|i| hit(*i))
    }

    /// Who executes an op touching `keys`.
    pub fn resolve(&self, ns: &dyn Namespace, keys: &TouchSet) -> Ownership {
        if self.by_dir.is_empty() {
            return Ownership::Root;
        }
        // Owners are streams: two subtrees of one node's stream are one
        // owner (a rename between them is an ordinary op of the stream).
        let mut owners: Vec<Option<Delegation>> = Vec::new();
        let mut note = |o: Option<Delegation>| {
            if !owners
                .iter()
                .any(|x| x.map(|d| d.stream()) == o.map(|d| d.stream()))
            {
                owners.push(o);
            }
        };
        for (parent, _) in keys.dentries.iter() {
            note(self.covering(ns, *parent));
        }
        // An exclusive hold on a directory or a file involves the delegation
        // containing it (a file's is its parent's); a shared hold on a
        // directory is that delegation's.
        for ino in keys.inos.iter().chain(keys.shared.iter()) {
            note(self.covering(ns, *ino));
        }
        match owners.as_slice() {
            [] | [None] => Ownership::Root,
            [Some(d)] => Ownership::Delegated(*d),
            _ => Ownership::CrossSubtree {
                involved: owners.iter().flatten().copied().collect(),
                root_owned: owners.contains(&None),
            },
        }
    }
}

const MAX_WALK: usize = 4096;

/// Plan 30 §M12: a root fast-path execution admitted by
/// [`Meta::root_fast_path`]; dropped once the op is journaled (or
/// refused). Never held across a wait.
#[allow(dead_code)]
pub struct RootAdmission<'a>(std::sync::RwLockReadGuard<'a, ()>, crate::NoWait);

/// Where an op executes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Ownership {
    /// Every key is root-owned (or the table is empty).
    Root,
    /// Every key is under this one delegation.
    Delegated(Delegation),
    /// Keys under more than one owner: the root recalls `involved` and
    /// executes.
    CrossSubtree {
        involved: Vec<Delegation>,
        root_owned: bool,
    },
}

/// The namespace shape ownership resolution needs.
pub trait Namespace {
    /// The parent directory of `dir`; `None` at the root directory.
    fn parent_of(&self, dir: Ino) -> Option<Ino>;
    /// The parent of `ino`'s primary link (the first `0x04` entry);
    /// `None` for the root directory or an unlinked inode.
    fn primary_parent(&self, ino: Ino) -> Option<Ino>;
}

// ------------------------------------------- one snapshot's ownership

/// The rows an ownership decision reads, in one snapshot: the table, the
/// names that build an op's keys, and the walk to the covering subtree. The
/// first read that fails is kept, the rest are skipped, and
/// [`Self::done`] returns the failure in place of the answer, so an answer
/// built on a failed read never leaves. A walk that ends at an inode with no
/// name is no failure: in one snapshot that inode is an unlinked one, which
/// no subtree covers.
pub struct OwnershipView<'a> {
    meta: &'a Meta,
    r: fjall::Snapshot,
    fault: std::cell::RefCell<Option<ReadFault>>,
}

impl OwnershipView<'_> {
    fn read<T>(
        &self,
        failed: T,
        row: impl FnOnce() -> FaultRow,
        read: impl FnOnce() -> Result<T, MetaError>,
    ) -> T {
        if self.failed() {
            return failed;
        }
        #[cfg(any(test, feature = "test-util"))]
        let read = || self.meta.injected_ownership_fault().and_then(|()| read());
        match read() {
            Ok(v) => v,
            Err(error) => {
                *self.fault.borrow_mut() = Some(ReadFault { row: row(), error });
                failed
            }
        }
    }

    /// Whether a read failed: what was computed since is no answer.
    fn failed(&self) -> bool {
        self.fault.borrow().is_some()
    }

    pub(crate) fn done<T>(self, answer: T) -> Result<T, ReadFault> {
        match self.fault.into_inner() {
            None => Ok(answer),
            Some(fault) => Err(fault),
        }
    }

    pub(crate) fn snapshot(&self) -> &fjall::Snapshot {
        &self.r
    }

    /// [`Meta::delegation_table`] of this snapshot.
    pub fn table(&self) -> DelegationTable {
        let table = self.table_folded();
        if !self
            .meta
            .own_cut_any
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return table;
        }
        let cuts = self.read(
            Vec::new(),
            || FaultRow::OwnCuts,
            || self.meta.own_cuts_tx(&self.r),
        );
        less_own_cuts(table, cuts)
    }

    /// [`Meta::delegation_table_folded`] of this snapshot.
    pub fn table_folded(&self) -> DelegationTable {
        self.read(
            DelegationTable::default(),
            || FaultRow::DelegationTable,
            || read_table_tx(&self.r, self.meta),
        )
    }

    /// Every subtree the table lists for stream `gen` (`None`: no such
    /// stream).
    pub(crate) fn subtrees_of(&self, gen: Gen) -> Option<BTreeSet<Ino>> {
        let table = self.table_folded();
        let stream = table.stream(table.node_of_gen(gen)?, gen)?;
        Some(stream.subtrees.iter().map(|(dir, _)| *dir).collect())
    }

    /// The inode `name` names in `parent`.
    pub fn child_ino(&self, parent: Ino, name: &str) -> Option<Ino> {
        self.read(
            None,
            || FaultRow::Dentry {
                parent,
                name: name.to_string(),
            },
            || self.meta.child_ino_at(&self.r, parent, name),
        )
    }

    /// [`Meta::names_of_ino`] of this snapshot.
    pub fn names_of_ino(&self, ino: Ino, limit: usize) -> crate::replay::NamePrefix {
        use crate::replay::NamePrefix;
        if limit == 0 || ino == ROOT_INO || !self.meta.delegations_any() {
            return NamePrefix::none();
        }
        self.read(
            NamePrefix::none(),
            || FaultRow::Names { ino },
            || {
                let got = self.meta.names_prefix_at(&self.r, ino, limit)?;
                #[cfg(any(test, feature = "test-util"))]
                self.meta
                    .assert_names_prefix_is_scan(&self.r, ino, limit, &got);
                Ok(got)
            },
        )
    }

    /// The keys of `op`, with the inodes it takes away or moves.
    pub fn keys_of(&self, op: &crate::mutate::MutateOp) -> TouchSet {
        TouchSet::from_op_in_names(op, &|p, n| self.child_ino(p, n), &|i, limit| {
            self.names_of_ino(i, limit)
        })
    }

    /// Who executes an op touching `keys` (see the module doc).
    pub fn owner_of(&self, keys: &TouchSet) -> Ownership {
        self.table().resolve(self, keys)
    }
}

impl Namespace for OwnershipView<'_> {
    fn parent_of(&self, dir: Ino) -> Option<Ino> {
        self.primary_parent(dir)
    }

    fn primary_parent(&self, ino: Ino) -> Option<Ino> {
        if ino == ROOT_INO {
            return None;
        }
        self.read(
            None,
            || FaultRow::Parent { ino },
            || ns::parent_of(&self.r, &self.meta.ns, Some(&self.meta.primaries), ino),
        )
    }
}

/// `table` less the subtrees this node's own streams cut (`None`: every
/// subtree of the stream, whose key's value cannot be parsed).
fn less_own_cuts(
    mut table: DelegationTable,
    cuts: Vec<(Gen, Option<BTreeSet<Ino>>)>,
) -> DelegationTable {
    for (gen, dirs) in cuts {
        let Some(node) = table.node_of_gen(gen) else {
            continue;
        };
        let dirs: Vec<Ino> = match dirs {
            Some(dirs) => dirs.into_iter().collect(),
            None => table
                .stream(node, gen)
                .map(|s| s.subtrees.iter().map(|(d, _)| *d).collect())
                .unwrap_or_default(),
        };
        for dir in dirs {
            table.apply(DelegationRecord::SubtreeReleased { node, gen, dir });
        }
    }
    table
}

// ------------------------------------------------------ the row in `ns`

/// The key of the table's row.
pub fn table_key() -> Vec<u8> {
    keys::subsystem(keys::Subsystem::Delegation, b"")
}

pub(crate) fn read_table_tx(r: &impl Readable, meta: &Meta) -> Result<DelegationTable, MetaError> {
    match r.get(&meta.ns, table_key())? {
        Some(v) => DelegationTable::decode(&v),
        None => Ok(DelegationTable::default()),
    }
}

/// The fast path's cheap pre-check ([`Meta::delegations_any`]) follows a table
/// that a transaction writes. It is raised before the commit, so a reader that
/// sees it clear is one the commit had not reached. It is not lowered here: the
/// transaction may be given up ([`Meta::lower_deleg_any`]).
pub(crate) fn note_table_tx(meta: &Meta, table: &DelegationTable) {
    if table.is_empty() {
        meta.deleg_emptied.store(true, Ordering::Release);
    } else {
        meta.deleg_any.store(true, Ordering::Release);
    }
}

pub(crate) fn write_table_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    dirty: ns::Dirty<'_>,
    table: &DelegationTable,
) -> Result<(), MetaError> {
    note_table_tx(meta, table);
    if table.is_empty() && table.max_gen() == 0 {
        ns::ns_remove(tx, &meta.ns, dirty, table_key())
    } else {
        ns::ns_insert(tx, &meta.ns, dirty, table_key(), table.encode())
    }
}

/// Plan 43 C2: the configuration of one delegation generation as this
/// replica's table records it: the latest [`LogRecord::DelegateNodeGroup`] applied
/// (`version` 0: none, the group is the delegate and the root), and every
/// backup any record of the generation ever named (`named`, sorted: the
/// seal's best-effort set at the generation's end, C2e). A separate key per
/// generation beside the table's row, so the table's persisted form does
/// not change; written in the same funnel (dirty-tracked, captured, rolled
/// back with the table) and deleted with the generation.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeGroupRow {
    pub version: u64,
    pub backups: Vec<NodeId>,
    pub named: Vec<NodeId>,
}

/// `0x30 | Delegation | "group/" | gen` (big endian).
pub fn group_key(gen: Gen) -> Vec<u8> {
    let mut id = b"group/".to_vec();
    id.extend_from_slice(&gen.to_be_bytes());
    keys::subsystem(keys::Subsystem::Delegation, &id)
}

pub(crate) fn read_group_tx(
    r: &impl Readable,
    meta: &Meta,
    gen: Gen,
) -> Result<Option<NodeGroupRow>, MetaError> {
    match r.get(&meta.ns, group_key(gen))? {
        Some(v) => Ok(Some(crate::record::from_bytes_exact(&v).map_err(|e| {
            MetaError::Invalid(format!("delegation group row: {e}"))
        })?)),
        None => Ok(None),
    }
}

/// Apply a `DelegateNodeGroup` record: a version above the row's replaces it; a
/// replayed or stale one is ignored. `true`: the row changed.
pub(crate) fn apply_group_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    dirty: ns::Dirty<'_>,
    gen: Gen,
    version: u64,
    backups: &[NodeId],
) -> Result<bool, MetaError> {
    let old = read_group_tx(&*tx, meta, gen)?.unwrap_or_default();
    if version <= old.version {
        return Ok(false);
    }
    let mut named = old.named;
    named.extend_from_slice(backups);
    named.sort_unstable();
    named.dedup();
    let row = NodeGroupRow {
        version,
        backups: backups.to_vec(),
        named,
    };
    let bytes = postcard::to_allocvec(&row)
        .map_err(|e| MetaError::Invalid(format!("delegation group row: {e}")))?;
    ns::ns_insert(tx, &meta.ns, dirty, group_key(gen), bytes)?;
    #[cfg(any(test, feature = "test-util"))]
    {
        let mut top = meta.deleg_group_top.lock().unwrap();
        let t = top.entry(gen).or_default();
        *t = (*t).max(version);
        let next = crate::store::journal::peek_next_seq(&*tx, &meta.local)?;
        meta.deleg_group_history
            .lock()
            .unwrap()
            .entry(gen)
            .or_default()
            .push((version, next));
    }
    Ok(true)
}

/// WP6.3: one node's leave as this replica's log carries it: the latest
/// [`LogRecord::NodeLeaving`] row applied (log order wins). A `leaving: false`
/// row stays (it keeps `req`, so a predecessor's older `true` is stale), and
/// the row of a retired node stays for good.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaveRow {
    pub req: u64,
    pub leaving: bool,
}

const LEAVE_PREFIX: &[u8] = b"leave/";

/// `0x30 | Delegation | "leave/" | node` (big endian).
pub fn leave_key(node: NodeId) -> Vec<u8> {
    let mut id = LEAVE_PREFIX.to_vec();
    id.extend_from_slice(&node.to_be_bytes());
    keys::subsystem(keys::Subsystem::Delegation, &id)
}

/// Apply a `NodeLeaving` record: the row is replaced, in log order (the
/// latest row wins, whatever its `req`).
pub(crate) fn apply_leave_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    dirty: ns::Dirty<'_>,
    node: NodeId,
    req: u64,
    leaving: bool,
) -> Result<(), MetaError> {
    let bytes = postcard::to_allocvec(&LeaveRow { req, leaving })
        .map_err(|e| MetaError::Invalid(format!("delegation leave row: {e}")))?;
    ns::ns_insert(tx, &meta.ns, dirty, leave_key(node), bytes)?;
    Ok(())
}

/// The generation ended: its group row goes with its table row.
pub(crate) fn remove_group_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    dirty: ns::Dirty<'_>,
    gen: Gen,
) -> Result<(), MetaError> {
    if tx.get(&meta.ns, group_key(gen))?.is_some() {
        ns::ns_remove(tx, &meta.ns, dirty, group_key(gen))?;
    }
    Ok(())
}

impl Meta {
    /// The live delegation table as this replica knows it: the fold of
    /// every `DelegateNode`/`SubtreeReleased`/`StreamReleased`/
    /// `DelegateNodeEnded` record it applied (its journal
    /// included, on the root), **less the subtrees this node's own stream
    /// cut** (plan 46 M1.3 step 15b, ADR-64): from the `ReleaseCut` row the
    /// holder stopped executing there, so its own view forgets them as its
    /// release row would, while every other replica's table still lists them
    /// as the stream's until the release row. One point read of a small key,
    /// and no look at the node-local cut keys while none was ever written.
    ///
    /// Waits out a failed read ([`Meta::must_read`]); a caller that can
    /// refuse, and any off the core, uses [`Self::ownership_read`].
    pub fn delegation_table(&self) -> DelegationTable {
        self.must_own(|view| view.table())
    }

    /// The raw fold: [`Self::delegation_table`] with this node's own cut
    /// subtrees still listed as its stream's, and the marks of every
    /// stream's cut. For tests, the holder's re-drive and the store fence.
    pub fn delegation_table_folded(&self) -> DelegationTable {
        self.must_own(|view| view.table_folded())
    }

    /// A fresh snapshot to decide ownership in.
    pub(crate) fn ownership_view(&self) -> OwnershipView<'_> {
        OwnershipView {
            meta: self,
            r: self.db.read_tx(),
            fault: Default::default(),
        }
    }

    /// `decide` on one snapshot, once: the failure when any of its reads
    /// failed, or once the store is fenced. Never waits, so it may be called
    /// under a lock; except on a store that takes no more writes, where it
    /// waits for the abort. The caller refuses on an error.
    pub fn ownership_read<T>(
        &self,
        decide: impl FnOnce(&OwnershipView<'_>) -> T,
    ) -> Result<T, ReadFault> {
        self.check_fence().map_err(|error| ReadFault {
            row: FaultRow::DelegationTable,
            error,
        })?;
        let view = self.ownership_view();
        let no_wait = crate::NoWait::enter();
        let answer = decide(&view);
        drop(no_wait);
        let done = view.done(answer);
        if let Err(fault) = &done {
            self.note_read_fault(fault);
        }
        done
    }

    /// `decide` on one snapshot, for a caller that cannot refuse: a failure
    /// decides again on a fresh one ([`Meta::must_read`]).
    pub(crate) fn must_own<T>(&self, mut decide: impl FnMut(&OwnershipView<'_>) -> T) -> T {
        self.must_read(|| {
            let view = self.ownership_view();
            let _no_wait = crate::NoWait::enter();
            let answer = decide(&view);
            view.done(answer)
        })
    }

    /// The inode `name` names in `parent`, for an ownership check's keys
    /// ([`TouchSet::from_op_in_names`]): the dentry's, whether or not the
    /// inode's own row can be read. A name that cannot be read is not an
    /// absent name ([`Meta::must_read`]).
    pub fn owned_child_ino(&self, parent: Ino, name: &str) -> Option<Ino> {
        self.must_own(|view| view.child_ino(parent, name))
    }

    /// The inode of the entry `name` of `parent` and its attributes (`None`:
    /// the inode has no row), where a read error must not read as "no such
    /// entry" ([`Meta::must_read`]).
    pub fn must_entry(
        &self,
        parent: Ino,
        name: &str,
    ) -> Option<(Ino, Option<constellation_fs_core::FileAttr>)> {
        self.must_read(|| {
            #[cfg(any(test, feature = "test-util"))]
            let faulted = self.injected_ownership_fault();
            #[cfg(not(any(test, feature = "test-util")))]
            let faulted: Result<(), MetaError> = Ok(());
            let read = faulted.and_then(|()| self.entry_or_none(parent, name));
            read.map_err(|error| ReadFault {
                row: FaultRow::Entry {
                    parent,
                    name: name.to_string(),
                },
                error,
            })
        })
    }

    /// `lookup`, with a name whose inode has no row as such: that was read,
    /// and is no fault.
    #[allow(clippy::type_complexity)]
    pub(crate) fn entry_or_none(
        &self,
        parent: Ino,
        name: &str,
    ) -> Result<Option<(Ino, Option<constellation_fs_core::FileAttr>)>, MetaError> {
        match crate::MetaStore::lookup(self, parent, name) {
            Err(MetaError::NoEnt(_)) => Ok(self.child_ino(parent, name)?.map(|ino| (ino, None))),
            read => Ok(read?.map(|attr| (attr.ino, Some(attr)))),
        }
    }

    /// The manifest of `ino`, where a read error must not read as "no
    /// manifest" ([`Meta::must_read`]).
    pub fn must_manifest(&self, ino: Ino) -> Option<Vec<u8>> {
        self.must_read(|| {
            #[cfg(any(test, feature = "test-util"))]
            let faulted = self.injected_ownership_fault();
            #[cfg(not(any(test, feature = "test-util")))]
            let faulted: Result<(), MetaError> = Ok(());
            let read = faulted.and_then(|()| crate::MetaStore::manifest(self, ino));
            read.map_err(|error| ReadFault {
                row: FaultRow::Manifest { ino },
                error,
            })
        })
    }

    /// Whether `ino` is `dir` or below it, by its primary names.
    pub fn is_under(&self, ino: Ino, dir: Ino) -> bool {
        self.must_own(|view| {
            let mut cur = ino;
            for _ in 0..4096 {
                if cur == dir {
                    return true;
                }
                match view.primary_parent(cur) {
                    Some(p) if p != cur => cur = p,
                    _ => return false,
                }
            }
            false
        })
    }

    /// ADR-64: whether a settle on `keys` is answered at a cut, on this
    /// replica's view of the table.
    pub fn settle_at_cut(&self, keys: &TouchSet) -> bool {
        self.must_own(|view| view.table().settle_at_cut(view, keys))
    }

    /// Plan 43 C2: generation `gen`'s configuration as this replica's table
    /// records it (`None`: no `DelegateNodeGroup` record applied, version 0).
    pub fn deleg_group(&self, gen: Gen) -> Result<Option<NodeGroupRow>, MetaError> {
        #[cfg(any(test, feature = "test-util"))]
        crate::store::backup::injected_read_fault()?;
        let r = self.db.read_tx();
        read_group_tx(&r, self, gen)
    }

    /// WP6.3: every node's latest `NodeLeaving` row on this replica.
    pub fn deleg_leaves(&self) -> Result<BTreeMap<NodeId, LeaveRow>, MetaError> {
        #[cfg(any(test, feature = "test-util"))]
        crate::store::backup::injected_read_fault()?;
        let r = self.db.read_tx();
        let prefix = keys::subsystem(keys::Subsystem::Delegation, LEAVE_PREFIX);
        let mut out = BTreeMap::new();
        for guard in r.prefix(&self.ns, prefix.as_slice()) {
            let (k, v) = guard.into_inner()?;
            let id = &k[prefix.len()..];
            let node =
                NodeId::from_be_bytes(id.try_into().map_err(|_| {
                    MetaError::Invalid("a delegation leave key with no node".into())
                })?);
            let row = crate::record::from_bytes_exact(&v)
                .map_err(|e| MetaError::Invalid(format!("delegation leave row: {e}")))?;
            out.insert(node, row);
        }
        Ok(out)
    }

    /// Simulation oracle: the highest `DelegateNodeGroup` version of `gen` this
    /// replica ever applied (0: none), kept after the generation ends.
    #[cfg(any(test, feature = "test-util"))]
    pub fn deleg_group_top(&self, gen: Gen) -> u64 {
        self.deleg_group_top
            .lock()
            .unwrap()
            .get(&gen)
            .copied()
            .unwrap_or(0)
    }

    /// Simulation oracle: the `DelegateNodeGroup` version of `gen` in force at the
    /// journal position of the row whose first seq is `first`: the latest
    /// version this replica applied while the journal's next seq was at or
    /// below `first`; `Some(0)` when every recorded version was applied after
    /// that position (the row was journaled while no record was applied: "no
    /// group"). `None`: no version of `gen` was recorded on this replica (none
    /// applied yet, or a replica rebuilt from the log, whose records went
    /// into the rebuilt copy's history).
    #[cfg(any(test, feature = "test-util"))]
    pub fn deleg_group_at(&self, gen: Gen, first: u64) -> Option<u64> {
        let history = self.deleg_group_history.lock().unwrap();
        let applied = history.get(&gen)?;
        Some(
            applied
                .iter()
                .rev()
                .find(|(_, next)| *next <= first)
                .map_or(0, |(v, _)| *v),
        )
    }

    /// Plan 30 §M12: false only when the table names no live delegation
    /// (an atomic: the FUSE fast path's pre-check).
    pub fn delegations_any(&self) -> bool {
        self.deleg_any.load(Ordering::Acquire)
    }

    /// Lower [`Self::delegations_any`] after the commit of a transaction that
    /// emptied the table. The table is read as the single writer: a grant that
    /// raises the flag comes wholly before or wholly after. One atomic read
    /// where no transaction emptied it.
    pub(crate) fn lower_deleg_any(&self) {
        if !self.deleg_emptied.swap(false, Ordering::AcqRel) {
            return;
        }
        let tx = self.db.write_tx();
        // (Unreadable: it stays up, which costs the ownership check.)
        if read_table_tx(&tx, self).is_ok_and(|table| table.is_empty()) {
            self.deleg_any.store(false, Ordering::Release);
        }
    }

    /// The delegation gate held exclusively, for a transaction that journals a
    /// grant or an end: nothing waits for a failed read under it.
    pub(crate) fn hold_deleg_gate(&self) -> (std::sync::RwLockWriteGuard<'_, ()>, crate::NoWait) {
        let gate = self.deleg_gate.write().unwrap_or_else(|e| e.into_inner());
        (gate, crate::NoWait::enter())
    }

    /// Plan 30 §M12: the lock the root's FUSE fast path holds shared
    /// across its ownership check and execution, and a `DelegateNode`/
    /// `DelegateNodeEnded` transaction holds exclusively (see `Meta::deleg_gate`).
    pub fn delegation_gate(&self) -> &std::sync::RwLock<()> {
        &self.deleg_gate
    }

    /// Plan 30 §M12: the root's fast path admission — `Some` (the
    /// delegation gate held shared until dropped) when no live delegation
    /// owns any key of `op`, so the root may execute it locally; `None`
    /// when one does (the op goes through the core: a forward to its
    /// delegate, or a recall). The check and the execution happen under
    /// the same shared hold, and a grant's transaction takes the gate
    /// exclusively, so the execution is either journaled before the
    /// grant's record or refused here. Costs one atomic load while the
    /// table is empty. The FUSE fast path and the simulation's model of
    /// it both go through here.
    pub fn root_fast_path(&self, op: &crate::mutate::MutateOp) -> Option<RootAdmission<'_>> {
        let guard = self.deleg_gate.read().unwrap_or_else(|e| e.into_inner());
        let no_wait = crate::NoWait::enter();
        if self.store_fenced() {
            return None;
        }
        if self.delegations_any() {
            // Under the gate, so it never waits: a read that fails sends the
            // op to the core.
            let owner = self.ownership_read(|view| view.owner_of(&view.keys_of(op)));
            if !matches!(owner, Ok(Ownership::Root)) {
                return None;
            }
        }
        // Plan 46 M0.2 review: not ahead of a replay-queue entry on its
        // keys (a dropped row's placeholder, or an acknowledged op queued
        // behind one): the core parks the op behind the queue.
        if self.queue_overlaps_op(op) {
            return None;
        }
        Some(RootAdmission(guard, no_wait))
    }

    /// Plan 30 §M8 under §M11: whether a live delegation owns what a
    /// strict read of `ino` (or of the entry `name` in it) reads, so the
    /// root's replica is not its index: the delegate acknowledges its own
    /// writes once its group holds them, before the root applies its
    /// stream. The keys are the core's (`Core::read_keys`). Costs one
    /// atomic load while the table is empty.
    pub fn read_delegated(&self, ino: Ino, name: Option<&str>) -> bool {
        if !self.delegations_any() {
            return false;
        }
        let mut keys = TouchSet::default();
        match name {
            Some(n) => {
                keys.dentries.insert((ino, n.to_string()));
            }
            None => {
                keys.inos.insert(ino);
            }
        }
        // A read error answers "delegated": the core routes the read.
        !matches!(
            self.ownership_read(|view| view.owner_of(&keys)),
            Ok(Ownership::Root)
        )
    }

    /// Who executes an op touching `keys` (see the module doc).
    pub fn resolve_ownership(&self, keys: &TouchSet) -> Ownership {
        self.must_own(|view| view.owner_of(keys))
    }

    /// Mint the next delegation generation number (ADR-43): `epoch << 32 | n`,
    /// `epoch` the lease epoch of the tenure that grants it (the caller's
    /// held S3 lease, one holder per epoch), `n` this node's persisted
    /// counter. Two tenures therefore never mint the same number, in either
    /// direction, even when one of them was deposed without knowing it and
    /// both see the same log: a number names its grant for good, whatever
    /// a node kept of a grant the log never carried.
    ///
    /// A root mints only in its own epoch's block. `at_least` is the floor
    /// the caller knows of (the log's highest number plus one): it covers a
    /// counter this store lost (a wiped state directory re-adopting its
    /// epoch), and a number it, or the persisted counter, names outside the
    /// block — from any source — is refused rather than minted: this
    /// replica's table already names a later tenure's grant, so the caller
    /// is deposed. The counter is on stable storage before the number is
    /// returned: one epoch spans a restart of its holder (a node
    /// re-claiming its own lease keeps its epoch) and a number reached the
    /// stream could otherwise be minted again.
    pub fn next_delegation_gen(&self, epoch: u64, at_least: u64) -> Result<u64, MetaError> {
        if epoch == 0 || epoch > GEN_MAX_EPOCH {
            return Err(MetaError::Invalid(format!(
                "epoch {epoch} cannot mint a generation number"
            )));
        }
        let base = epoch << GEN_EPOCH_SHIFT;
        let top = base | u64::from(u32::MAX);
        let mut tx = self.db.write_tx();
        let cur = crate::store::kv_get_tx(&tx, &self.local, KV_NEXT_DELEG_GEN)?
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0);
        let gen = cur.max(at_least).max(base + 1);
        if gen_epoch(gen) != epoch {
            return Err(MetaError::Invalid(format!(
                "generation {gen} is outside epoch {epoch}'s block: not minting"
            )));
        }
        if gen >= top {
            return Err(MetaError::Invalid(format!(
                "the generation numbers of epoch {epoch} are exhausted"
            )));
        }
        crate::store::kv_set_tx(
            &mut tx,
            &self.local,
            KV_NEXT_DELEG_GEN,
            &(gen + 1).to_string(),
        );
        tx.commit()?;
        self.sync()?;
        #[cfg(any(test, feature = "test-util"))]
        mint_hook::fire(gen);
        Ok(gen)
    }
}

/// Tests only (`test-util`): raw rows replaced under the store's readers, to
/// stand for a row that cannot be read. Each returns the bytes that were
/// there, to put back.
#[cfg(any(test, feature = "test-util"))]
impl Meta {
    fn swap_row_for_tests(
        &self,
        space: &fjall::SingleWriterTxKeyspace,
        key: &[u8],
        value: &[u8],
    ) -> Vec<u8> {
        let mut tx = self.db.write_tx();
        let old = tx.get(space, key).expect("the row's read");
        let old = old.expect("a row to replace").to_vec();
        tx.insert(space, key, value);
        tx.commit().expect("the row's write");
        old
    }

    pub fn swap_table_row_for_tests(&self, value: &[u8]) -> Vec<u8> {
        self.swap_row_for_tests(&self.ns, &table_key(), value)
    }

    pub fn swap_dentry_row_for_tests(&self, parent: Ino, name: &str, value: &[u8]) -> Vec<u8> {
        self.swap_row_for_tests(&self.ns, &keys::dentry(parent, name.as_bytes()), value)
    }

    pub fn drop_inode_row_for_tests(&self, ino: Ino) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        tx.remove(&self.ns, keys::inode(ino));
        Ok(tx.commit()?)
    }

    pub fn swap_primary_row_for_tests(&self, ino: Ino, value: &[u8]) -> Vec<u8> {
        self.swap_row_for_tests(&self.primaries, &ino.to_be_bytes(), value)
    }
}

/// Tests only (`test-util`): a hook run on the calling thread with every
/// generation number [`Meta::next_delegation_gen`] mints, after its counter
/// is synced: the simulation's uniqueness oracle ("no generation number is
/// minted twice", ADR-43) records them per run (the sim runs a seed on one
/// thread).
#[cfg(any(test, feature = "test-util"))]
pub mod mint_hook {
    use std::cell::RefCell;

    type Hook = Box<dyn FnMut(u64)>;

    thread_local! {
        static HOOK: RefCell<Option<Hook>> = const { RefCell::new(None) };
    }

    /// Install (or, `None`, remove) this thread's hook.
    pub fn set(hook: Option<Hook>) {
        HOOK.with(|h| *h.borrow_mut() = hook);
    }

    pub(crate) fn fire(gen: u64) {
        let hook = HOOK.with(|h| h.borrow_mut().take());
        if let Some(mut hook) = hook {
            hook(gen);
            HOOK.with(|h| *h.borrow_mut() = Some(hook));
        }
    }
}

/// A generation number's epoch block (ADR-43): `gen = epoch << GEN_EPOCH_SHIFT | n`,
/// `n` the minting node's counter within the tenure.
pub const GEN_EPOCH_SHIFT: u32 = 32;

/// The highest lease epoch that can mint a generation number. The number
/// then stays below `2^61`, so every id space built on `BASE + gen` stays
/// inside its own range and below `2^63`: the delegate backup tail's
/// `1 << 62` (`store::backup`, past the member copies' `2 << 48`), the
/// parked-wait ids' `1 << 62` and the delegates' read-delegation epochs'
/// `1 << 48`. Lease epochs grow by one per acquisition: unreachable.
pub const GEN_MAX_EPOCH: u64 = (1 << 29) - 1;

/// The epoch of the tenure that minted generation number `gen`.
pub fn gen_epoch(gen: Gen) -> u64 {
    gen >> GEN_EPOCH_SHIFT
}

/// A generation number for a log line (ADR-43): `epoch:n` (a plain `n` for
/// an old-mint number, epoch 0), the minting
/// tenure's epoch and its counter within the tenure, where the raw `u64`
/// (`epoch << 32 | n`) reads as noise. `GenLabel::of` takes the number or a
/// reference to it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GenLabel(pub Gen);

impl GenLabel {
    pub fn of(gen: impl std::borrow::Borrow<Gen>) -> Self {
        GenLabel(*gen.borrow())
    }
}

impl std::fmt::Display for GenLabel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if gen_epoch(self.0) == 0 {
            // An old-mint number is the plain counter, as the CLI shows it.
            return write!(f, "{}", self.0);
        }
        write!(
            f,
            "{}:{}",
            gen_epoch(self.0),
            self.0 & ((1 << GEN_EPOCH_SHIFT) - 1)
        )
    }
}

/// `local` kv: the root's next delegation generation.
pub(crate) const KV_NEXT_DELEG_GEN: &str = "next_deleg_gen";

impl Meta {
    /// The first `limit` names of `ino` as `(parent, name)`, in key order
    /// (the first is its primary one: [`Namespace::primary_parent`]); fewer
    /// than `limit` means that is all of them. Nothing while no delegation
    /// exists, when every key is the root's and a name that leaves cannot
    /// move an inode between owners ([`TouchSet::from_op_in_names`], which
    /// asks for as many names as its outcome needs).
    ///
    /// The inode's primary row ([`crate::store::primaries`]) answers a
    /// single-name inode in one point get, and otherwise says where the
    /// scan starts: at the primary name, not at the start of the range, so
    /// the tombstones that unlinked names left below it are not stepped
    /// over. The scan stops at the `limit`th name, and a `String` is made
    /// only for the names returned.
    ///
    /// `complete` says the names are all of them: the row's `ONE` flag, or
    /// the range ended before the `limit`th name (an inode whose row is not
    /// `ONE` with exactly `limit` names left reads incomplete: the names
    /// that remain after a removed one are only known to be all by one more
    /// read).
    pub fn names_of_ino(&self, ino: Ino, limit: usize) -> crate::replay::NamePrefix {
        // (An empty or short answer reads as "these are all the names".)
        self.must_own(|view| view.names_of_ino(ino, limit))
    }

    pub(crate) fn names_prefix_at(
        &self,
        r: &impl Readable,
        ino: Ino,
        limit: usize,
    ) -> Result<crate::replay::NamePrefix, MetaError> {
        use crate::replay::NamePrefix;
        use crate::store::primaries;
        let Some(row) = primaries::primary_of(r, &self.primaries, ino)? else {
            return Ok(NamePrefix::none());
        };
        if row.is_one() {
            return Ok(NamePrefix {
                names: vec![(row.parent(), row.name_lossy())],
                complete: true,
            });
        }
        let end = keys::names_of(ino).end().to_vec();
        let at = row.key(ino);
        // I-P: the row is the inode's first key, so the seek lands on it.
        // One that does not (a store whose rows are not its names', such as
        // a half-built one) reads from the start of the range instead.
        let names = match self.scan_names(r, at.clone(), &end, limit, Some(&at))? {
            Some(names) => names,
            None => {
                tracing::error!(
                    ino,
                    "the primary row is not the inode's first 0x04 key; reading from the start"
                );
                let start = keys::names_of(ino).start().to_vec();
                self.scan_names(r, start, &end, limit, None)?
                    .unwrap_or_default()
            }
        };
        let complete = names.len() < limit;
        Ok(NamePrefix { names, complete })
    }

    /// The first `limit` names of the `0x04` keys in `start..end`. With
    /// `first`, `None` when the range's first key is not it.
    fn scan_names(
        &self,
        r: &impl Readable,
        start: Vec<u8>,
        end: &[u8],
        limit: usize,
        first: Option<&[u8]>,
    ) -> Result<Option<Vec<(u64, String)>>, MetaError> {
        let mut names = Vec::with_capacity(limit.min(8));
        for (i, guard) in r.range(&self.ns, start..end.to_vec()).enumerate() {
            let (k, _) = guard.into_inner()?;
            if i == 0 && first.is_some_and(|f| *k != *f) {
                return Ok(None);
            }
            if let keys::Key::RDentry {
                parent_ino, name, ..
            } = keys::Key::parse(&k)?
            {
                // (Key order is `(u64, String)` order only while names are valid
                // UTF-8, as the store's `String` names are: the bounded
                // computation in `TouchSet::from_op_in_names` relies on it.)
                names.push((parent_ino, String::from_utf8_lossy(name).into_owned()));
                if names.len() >= limit {
                    break;
                }
            }
        }
        // A row whose seek finds no key at all is as wrong as one that finds
        // another.
        if first.is_some() && names.is_empty() {
            return Ok(None);
        }
        Ok(Some(names))
    }

    /// Test-util cross-check on the reader's own snapshot: the names are the
    /// first `min(limit, n)` of the from-start scan, `complete` only when
    /// the scan has no more, and the row is the scan's first key.
    #[cfg(any(test, feature = "test-util"))]
    fn assert_names_prefix_is_scan(
        &self,
        r: &impl Readable,
        ino: Ino,
        limit: usize,
        got: &crate::replay::NamePrefix,
    ) {
        use crate::store::primaries;
        let scan = primaries::scan_tails(r, &self.ns, ino, limit.saturating_add(1))
            .expect("the scan of the cross-check");
        let names_of = |tails: &[Vec<u8>]| -> Vec<(Ino, String)> {
            tails
                .iter()
                .map(|t| {
                    let parent = Ino::from_be_bytes(t[..8].try_into().expect("a parent"));
                    (parent, String::from_utf8_lossy(&t[8..]).into_owned())
                })
                .collect()
        };
        let scanned = names_of(&scan);
        let want = &scanned[..scanned.len().min(limit)];
        assert_eq!(
            got.names, want,
            "the primary row of {ino} disagrees with the 0x04 scan (names_of_ino, limit {limit})"
        );
        assert!(
            !got.complete || scanned.len() <= limit,
            "the primary row of {ino} disagrees with the 0x04 scan (names_of_ino, limit {limit}): \
             complete with more names after {:?}",
            got.names
        );
        let row = primaries::primary_of(r, &self.primaries, ino).expect("the row");
        primaries::assert_row_is_first_key(r, &self.ns, ino, row.as_ref(), "names_of_ino");
    }
}

impl Namespace for Meta {
    fn parent_of(&self, dir: Ino) -> Option<Ino> {
        if dir == ROOT_INO {
            return None;
        }
        self.primary_parent(dir)
    }

    fn primary_parent(&self, ino: Ino) -> Option<Ino> {
        if ino == ROOT_INO {
            return None;
        }
        // `None` reads as "no parent": the ownership walk would stop there
        // and answer the root.
        self.must_own(|view| view.primary_parent(ino))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::LogRecord;
    use std::collections::HashMap;

    /// The end of the last stream goes away again, by a rollback or because its
    /// transaction is given up: the root's fast path must look at the table.
    #[test]
    fn an_end_that_is_undone_leaves_the_ownership_check_on() {
        let meta = Meta::open_in_memory().unwrap();
        let grant = |gen| LogRecord::delegate_one(3, gen, ROOT_INO, SubtreeKind::Placed);
        let end = |gen| LogRecord::DelegateNodeEnded {
            node: 3,
            gen,
            through: 0,
        };
        let checked = |why| {
            assert!(!meta.delegation_table().is_empty(), "{why}: no stream");
            assert!(meta.delegations_any(), "{why}: flag");
            assert!(meta.read_delegated(ROOT_INO, Some("f")), "{why}: read");
            let op = crate::mutate::MutateOp::Unlink {
                parent: ROOT_INO,
                name: "f".into(),
            };
            assert!(meta.root_fast_path(&op).is_none(), "{why}: fast path");
        };
        meta.apply_segment(1, 1, &[grant(5)], &Default::default())
            .unwrap();
        checked("after the grant");

        meta.set_holder_epoch(1);
        meta.apply_records_journaled(&[end(5)]).unwrap();
        assert!(!meta.delegations_any(), "after the journaled end");
        meta.set_holder_epoch(0);
        meta.strand_deposed(2).unwrap();
        checked("after the rollback");

        {
            let mut tx = meta.db.write_tx();
            let table = DelegationTable::default();
            write_table_tx(&mut tx, &meta, meta.dirty_for_ns(), &table).unwrap();
        }
        checked("after a transaction that was given up");

        meta.apply_segment(2, 1, &[end(5)], &Default::default())
            .unwrap();
        assert!(!meta.delegations_any(), "after the end in the log");
        meta.apply_records(&[grant(6)]).unwrap();
        checked("after the next grant");
        meta.apply_records(&[end(6)]).unwrap();
        assert!(!meta.delegations_any(), "after its end");
    }

    /// Whether the flag is still up once a segment was applied to a store whose table
    /// was emptied without an end. While it is up the lock lane does not renew the
    /// root's locks.
    fn flag_after_a_segment(meta: &Meta, seq: u64) -> bool {
        assert!(meta.delegation_table().is_empty(), "premise");
        meta.apply_segment(seq, 1, &[], &Default::default())
            .unwrap();
        meta.delegations_any()
    }

    #[test]
    fn a_rolled_back_first_grant_lets_the_flag_down() {
        let meta = Meta::open_in_memory().unwrap();
        meta.set_holder_epoch(1);
        let grant = LogRecord::delegate_one(3, 5, ROOT_INO, SubtreeKind::Placed);
        meta.apply_records_journaled(&[grant]).unwrap();
        assert!(meta.delegations_any(), "premise");
        meta.set_holder_epoch(0);
        meta.strand_deposed(2).unwrap();
        assert!(!flag_after_a_segment(&meta, 1));
    }

    #[test]
    fn a_rebuilt_table_without_streams_lets_the_flag_down() {
        let meta = Meta::open_in_memory().unwrap();
        let grant = LogRecord::delegate_one(3, 5, ROOT_INO, SubtreeKind::Placed);
        meta.apply_segment(1, 1, &[grant], &Default::default())
            .unwrap();
        let side = Meta::open_in_memory().unwrap();
        side.apply_segment(1, 1, &[], &Default::default()).unwrap();
        meta.replace_ns_from_rebuilt(&side, &Default::default())
            .unwrap();
        assert!(!flag_after_a_segment(&meta, 2));
    }

    /// A table row of an older shape (a rows-of-dirs layout) is refused,
    /// not decoded shifted.
    #[test]
    fn old_shape_table_row_is_refused() {
        let new = DelegationTable::default();
        assert!(DelegationTable::decode(&new.encode()).is_ok());
        let old_rows: Vec<(Ino, NodeId, Gen, bool, u8, u32)> =
            vec![(7, 2, 5, false, 0, 0), (9, 3, 6, true, 0, 0)];
        let old = postcard::to_allocvec(&(old_rows, 6u64)).unwrap();
        assert!(DelegationTable::decode(&old).is_err());
        let mut trailing = new.encode();
        trailing.push(0);
        assert!(DelegationTable::decode(&trailing).is_err());
    }

    /// Bytes no row decodes from.
    const BAD: &[u8] = &[0xff; 3];

    /// `/d` delegated to node 3 (generation 5), with `/d/sub` under it; the
    /// file `/f` also linked as `/d/g`.
    fn delegated_store(meta: &Meta) -> (Ino, Ino, Ino) {
        let d = meta.allocate_ino(ROOT_INO).unwrap();
        let sub = meta.allocate_ino(d).unwrap();
        let f = meta.allocate_ino(ROOT_INO).unwrap();
        let mkdir = |parent, name: &str, ino| LogRecord::Mkdir {
            parent,
            name: name.into(),
            ino,
            mode: 0o755,
            uid: 0,
            gid: 0,
            time_ns: 1,
        };
        meta.apply_records(&[
            mkdir(ROOT_INO, "d", d),
            mkdir(d, "sub", sub),
            LogRecord::Create {
                parent: ROOT_INO,
                name: "f".into(),
                ino: f,
                mode: 0o644,
                uid: 0,
                gid: 0,
                time_ns: 1,
            },
            LogRecord::Link {
                parent: d,
                name: "g".into(),
                ino: f,
                time_ns: 1,
            },
            LogRecord::delegate_one(3, 5, d, SubtreeKind::Placed),
        ])
        .unwrap();
        (d, sub, f)
    }

    fn name_key(parent: Ino) -> TouchSet {
        let mut keys = TouchSet::default();
        keys.dentries.insert((parent, "x".to_string()));
        keys
    }

    fn delegated_to_3(o: &Ownership) -> bool {
        matches!(o, Ownership::Delegated(d) if d.node == 3 && d.gen == 5)
    }

    /// The store fault `call` ends in (a panic in tests, an abort in the
    /// daemon).
    fn store_fault_of<T>(meta: &Meta, call: impl FnOnce() -> T) -> String {
        meta.panic_on_store_fault_for_tests();
        let end = std::panic::catch_unwind(std::panic::AssertUnwindSafe(call));
        let panic = end.err().expect("answered from a row that cannot be read");
        let why = panic.downcast_ref::<String>().expect("a message").clone();
        assert!(why.starts_with("store fault:"), "{why}");
        why
    }

    /// Each read the core cannot refuse on waits a transient error out and
    /// then answers from the row, not from the failure.
    #[test]
    fn a_transient_ownership_error_is_read_again() {
        let meta = Meta::open_in_memory().unwrap();
        let (d, sub, f) = delegated_store(&meta);
        let failed = |skip: u32, check: &dyn Fn()| {
            let before = meta.read_fault_stats().errors;
            meta.fail_ownership_reads_for_tests(skip, 3);
            check();
            let stats = meta.read_fault_stats();
            assert_eq!(stats.errors, before + 3, "the reads did not fail");
            assert!(stats.waiting.is_none(), "{stats:?}");
        };
        failed(0, &|| {
            assert!(delegated_to_3(&meta.resolve_ownership(&name_key(d))))
        });
        // The walk's read, after the table's.
        failed(1, &|| {
            assert!(delegated_to_3(&meta.resolve_ownership(&name_key(sub))))
        });
        failed(0, &|| assert!(meta.delegation_table_folded().has_gen(5)));
        failed(0, &|| assert!(meta.delegation_table().has_gen(5)));
        failed(0, &|| assert_eq!(meta.names_of_ino(f, 8).names.len(), 2));
        failed(0, &|| assert_eq!(meta.primary_parent(sub), Some(d)));
        failed(0, &|| assert!(meta.is_under(sub, d)));
        failed(0, &|| {
            assert_eq!(meta.owned_child_ino(ROOT_INO, "d"), Some(d))
        });
        failed(0, &|| {
            let (ino, attr) = meta.must_entry(d, "g").expect("linked");
            assert_eq!((ino, attr.map(|a| a.ino)), (f, Some(f)));
        });
        // A name whose inode has no row was read: no fault.
        meta.drop_inode_row_for_tests(f).unwrap();
        assert_eq!(meta.must_entry(d, "g"), Some((f, None)));
        assert_eq!(meta.must_entry(d, "none"), None);
        assert_eq!(meta.owned_child_ino(d, "g"), Some(f));
        assert!(!meta.store_fenced());
    }

    /// A row that never decodes is not waited for: the store is fenced, the
    /// fault recorded, and nothing is admitted, journaled or synced after.
    #[test]
    fn an_undecodable_row_fences_the_store() {
        let meta = Meta::open_in_memory().unwrap();
        let (d, sub, f) = delegated_store(&meta);
        let create = crate::mutate::MutateOp::Mkdir {
            parent: ROOT_INO,
            name: "new".into(),
            ino: meta.allocate_ino(ROOT_INO).unwrap(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        };
        assert!(meta.root_fast_path(&create).is_some());
        meta.swap_primary_row_for_tests(sub, BAD);
        let why = store_fault_of(&meta, || meta.resolve_ownership(&name_key(sub)));
        assert!(why.contains(&format!("the parent of inode {sub}")), "{why}");
        assert_eq!(meta.read_fault_stats().errors, 1, "read again");
        assert!(meta.store_fenced());
        assert!(meta.root_fast_path(&create).is_none());
        assert!(meta.read_delegated(d, None));
        assert!(meta.ownership_read(|v| v.table()).is_err());
        assert!(matches!(meta.sync(), Err(MetaError::StoreFault(_))));
        assert!(matches!(
            crate::execute_mutate(&meta, &create, None),
            Err(MetaError::StoreFault(_))
        ));
        assert_eq!(meta.child_ino(ROOT_INO, "new").unwrap(), None);
        // With no delegation the fast path reads no row: the fence is all.
        let plain = Meta::open_in_memory().unwrap();
        assert!(plain.root_fast_path(&create).is_some());
        plain.fail_ownership_reads_for_tests(0, u32::MAX);
        store_fault_of(&plain, || plain.owned_child_ino(ROOT_INO, "d"));
        assert!(plain.root_fast_path(&create).is_none());
        // The other rows of the walk and the keys, each on a store of its own.
        for (what, swap) in [
            ("the delegation table", 0),
            ("the names of inode", 1),
            ("the dentry", 2),
        ] {
            let meta = Meta::open_in_memory().unwrap();
            let (d2, _, f2) = delegated_store(&meta);
            assert_eq!((d2, f2), (d, f));
            let why = match swap {
                0 => {
                    meta.swap_table_row_for_tests(BAD);
                    store_fault_of(&meta, || meta.resolve_ownership(&name_key(d)))
                }
                1 => {
                    meta.swap_primary_row_for_tests(f, BAD);
                    store_fault_of(&meta, || meta.names_of_ino(f, 8))
                }
                _ => {
                    meta.swap_dentry_row_for_tests(ROOT_INO, "d", BAD);
                    store_fault_of(&meta, || meta.owned_child_ino(ROOT_INO, "d"))
                }
            };
            assert!(why.contains(what), "{why}");
        }
    }

    /// An I/O error that lasts ends the wait at the step's bound, which all
    /// the waits of a step share; outside a step each wait has its own.
    #[test]
    fn a_wait_ends_at_the_steps_bound() {
        use crate::StepWaits;
        let ms = std::time::Duration::from_millis;
        let meta = Meta::open_in_memory().unwrap();
        let (d, ..) = delegated_store(&meta);
        let why = {
            let _step = StepWaits::begin(ms(20), 0);
            meta.fail_ownership_reads_for_tests(0, u32::MAX);
            store_fault_of(&meta, || meta.resolve_ownership(&name_key(d)))
        };
        assert!(why.contains("bound here: 20ms"), "{why}");
        assert!(meta.store_fenced());
        // Outside a step: the store's own bound.
        let meta = Meta::open_in_memory().unwrap();
        let (d, ..) = delegated_store(&meta);
        drop(StepWaits::begin(ms(20), 0));
        meta.set_ownership_wait(ms(30));
        meta.fail_ownership_reads_for_tests(0, u32::MAX);
        let why = store_fault_of(&meta, || meta.resolve_ownership(&name_key(d)));
        assert!(why.contains("bound here: 30ms"), "{why}");
    }

    /// Whichever read of the admission fails, the op goes to the core at
    /// once: a delegated op never passes for the root's, and no read waits.
    #[test]
    fn no_failed_read_admits_an_op_to_the_fast_path() {
        let meta = Meta::open_in_memory().unwrap();
        let (d, sub, _) = delegated_store(&meta);
        let unlink = |parent, name: &str| crate::mutate::MutateOp::Unlink {
            parent,
            name: name.into(),
        };
        for (op, roots) in [
            (unlink(sub, "x"), false),
            (unlink(d, "g"), false),
            // (Its next name is in `/d`: read through the names of the file.)
            (unlink(ROOT_INO, "f"), false),
            (unlink(ROOT_INO, "none"), true),
        ] {
            assert_eq!(meta.root_fast_path(&op).is_some(), roots, "{op:?}");
            let mut reads = 0;
            loop {
                let before = meta.read_fault_stats().errors;
                meta.fail_ownership_reads_for_tests(reads, 1);
                let admitted = meta.root_fast_path(&op).is_some();
                let failed = meta.read_fault_stats().errors - before;
                meta.fail_ownership_reads_for_tests(0, 0);
                if failed == 0 {
                    assert_eq!(admitted, roots);
                    break;
                }
                assert!(!admitted, "read {reads} of {op:?} failed");
                reads += 1;
            }
            assert!(reads >= 2, "{reads} reads of {op:?}");
        }
        assert!(!meta.store_fenced());
    }

    /// The root's fast path holds the delegation gate: a read that fails
    /// sends the op to the core at once, and a grant gets the gate.
    #[test]
    fn the_fast_path_never_waits_under_the_gate() {
        let meta = Meta::open_in_memory().unwrap();
        delegated_store(&meta);
        let e = meta.allocate_ino(ROOT_INO).unwrap();
        // The root's own, so admitted while the rows can be read.
        let op = crate::mutate::MutateOp::Mkdir {
            parent: ROOT_INO,
            name: "e".into(),
            ino: e,
            mode: 0o755,
            uid: 0,
            gid: 0,
        };
        assert!(meta.root_fast_path(&op).is_some());
        meta.fail_ownership_reads_for_tests(0, u32::MAX);
        assert!(meta.root_fast_path(&op).is_none());
        // One read of one attempt: it did not wait.
        assert_eq!(meta.read_fault_stats().errors, 1);
        assert!(!meta.store_fenced());
        // A grant beside fast paths that keep failing.
        let stop = std::sync::atomic::AtomicBool::new(false);
        std::thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(|| {
                    while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                        assert!(meta.root_fast_path(&op).is_none());
                    }
                });
            }
            let (tx, rx) = std::sync::mpsc::channel();
            let meta = &meta;
            scope.spawn(move || {
                let grant = LogRecord::delegate_one(4, 6, ROOT_INO, SubtreeKind::Placed);
                let _ = tx.send(meta.apply_adopted_records(&[grant], None));
            });
            let granted = rx.recv_timeout(std::time::Duration::from_secs(60));
            stop.store(true, std::sync::atomic::Ordering::Relaxed);
            granted.expect("the grant waits for the gate").unwrap();
        });
        meta.fail_ownership_reads_for_tests(0, 0);
        assert!(meta.delegation_table().has_gen(6));
    }

    /// A strict read of a name whose owner cannot be read is not the root's
    /// to serve.
    #[test]
    fn a_read_of_an_unknown_owner_is_routed() {
        let meta = Meta::open_in_memory().unwrap();
        delegated_store(&meta);
        assert!(!meta.read_delegated(ROOT_INO, Some("f")));
        meta.fail_ownership_reads_for_tests(0, 1);
        assert!(meta.read_delegated(ROOT_INO, Some("f")));
        assert!(!meta.read_delegated(ROOT_INO, Some("f")));
    }

    #[test]
    fn an_unreadable_table_fails_the_open() {
        let dir = tempfile::tempdir().unwrap();
        let row = {
            let meta = Meta::open(dir.path()).unwrap();
            delegated_store(&meta);
            meta.swap_table_row_for_tests(BAD)
        };
        let Err(MetaError::StoreFault(why)) = Meta::open(dir.path()).map(drop) else {
            panic!("opened with the table's check off");
        };
        assert!(
            why.contains("the delegation table") && why.contains("no command repairs"),
            "{why}"
        );
        assert!(row.len() > BAD.len());
    }

    /// `/` (1), `/D1` (2), `/D2` (3), `/D1/D3` (4); file 10 under D3,
    /// file 11 under `/`.
    struct Tree {
        parent: HashMap<Ino, Ino>,
    }

    impl Tree {
        fn new() -> Self {
            let parent = [(2, 1), (3, 1), (4, 2), (10, 4), (11, 1)]
                .into_iter()
                .collect();
            Tree { parent }
        }
    }

    impl Namespace for Tree {
        fn parent_of(&self, dir: Ino) -> Option<Ino> {
            self.parent.get(&dir).copied()
        }
        fn primary_parent(&self, ino: Ino) -> Option<Ino> {
            self.parent.get(&ino).copied()
        }
    }

    fn grant(node: NodeId, gen: Gen, dir: Ino) -> DelegationRecord {
        DelegationRecord::DelegateNode {
            node,
            gen,
            dirs: vec![SubtreeGrant {
                dir,
                kind: SubtreeKind::Placed,
            }],
        }
    }

    fn table() -> DelegationTable {
        let mut t = DelegationTable::default();
        t.apply(grant(7, 1, 2));
        t.apply(grant(8, 2, 3));
        t
    }

    fn dentry(parent: Ino, name: &str) -> TouchSet {
        let mut k = TouchSet::default();
        k.dentries.insert((parent, name.to_string()));
        k
    }

    #[test]
    fn the_walk_finds_the_innermost_containing_delegation() {
        let ns = Tree::new();
        let t = table();
        assert_eq!(t.covering(&ns, 4).map(|d| d.gen), Some(1));
        assert_eq!(t.covering(&ns, 2).map(|d| d.gen), Some(1));
        assert_eq!(t.covering(&ns, 1), None);
        // A nested delegation is innermost.
        let mut t2 = t.clone();
        t2.apply(grant(9, 3, 4));
        assert_eq!(t2.covering(&ns, 4).map(|d| d.gen), Some(3));
    }

    #[test]
    fn keys_resolve_to_root_one_delegation_or_cross_subtree() {
        let ns = Tree::new();
        let t = table();
        assert_eq!(t.resolve(&ns, &dentry(1, "x")), Ownership::Root);
        assert!(matches!(
            t.resolve(&ns, &dentry(4, "x")),
            Ownership::Delegated(Delegation { gen: 1, .. })
        ));
        // An inode key follows its primary link's parent.
        let mut inode = TouchSet::default();
        inode.inos.insert(10);
        assert!(matches!(
            t.resolve(&ns, &inode),
            Ownership::Delegated(Delegation { gen: 1, .. })
        ));
        // A rename inside one subtree stays with it; across two, or into
        // the root directory, it is cross-subtree.
        let mut inside = dentry(2, "a");
        inside.dentries.insert((4, "b".into()));
        assert!(matches!(t.resolve(&ns, &inside), Ownership::Delegated(_)));
        let mut across = dentry(2, "a");
        across.dentries.insert((3, "b".into()));
        match t.resolve(&ns, &across) {
            Ownership::CrossSubtree {
                involved,
                root_owned,
            } => {
                assert_eq!(involved.len(), 2);
                assert!(!root_owned);
            }
            o => panic!("{o:?}"),
        }
        let mut up = dentry(2, "a");
        up.dentries.insert((1, "b".into()));
        match t.resolve(&ns, &up) {
            Ownership::CrossSubtree {
                involved,
                root_owned,
            } => {
                assert_eq!(involved.len(), 1);
                assert!(root_owned);
            }
            o => panic!("{o:?}"),
        }
    }

    #[test]
    fn an_end_ends_only_its_generation_and_an_empty_table_is_free() {
        let ns = Tree::new();
        let mut t = table();
        t.apply(DelegationRecord::DelegateNodeEnded { node: 7, gen: 0 });
        assert!(t.get(2).is_some(), "a stale end changes nothing");
        t.apply(DelegationRecord::DelegateNodeEnded { node: 7, gen: 1 });
        assert!(t.get(2).is_none());
        assert_eq!(t.resolve(&ns, &dentry(4, "x")), Ownership::Root);
        let empty = DelegationTable::default();
        assert_eq!(empty.resolve(&ns, &dentry(4, "x")), Ownership::Root);
    }

    fn grow(node: NodeId, gen: Gen, dirs: &[(Ino, SubtreeKind)]) -> DelegationRecord {
        DelegationRecord::DelegateNode {
            node,
            gen,
            dirs: dirs
                .iter()
                .map(|&(dir, kind)| SubtreeGrant { dir, kind })
                .collect(),
        }
    }

    /// M1.2 step 8a: a node holds subtrees `/D1` (2) and `/D2` (3) in one
    /// stream. A grow adds a subtree to the live stream (same gen), a
    /// partial release shrinks it, an end removes it; the walk resolves a
    /// dentry under either subtree to the one stream, and an op between the
    /// two subtrees is the stream's own (not cross-subtree).
    #[test]
    fn the_table_folds_a_grow_a_partial_release_and_an_end() {
        use SubtreeKind::{Designated, Placed, Sticky};
        let ns = Tree::new();
        let mut t = DelegationTable::default();
        t.apply(grow(7, 5, &[(2, Placed)]));
        assert_eq!(t.stream(7, 5).unwrap().subtrees, vec![(2, Placed)]);
        // The grow: same node, same gen, one more subtree.
        t.apply(grow(7, 5, &[(3, Designated)]));
        assert_eq!(
            t.stream(7, 5).unwrap().subtrees,
            vec![(2, Placed), (3, Designated)]
        );
        assert_eq!(t.streams().count(), 1, "one stream, not two");
        assert_eq!(t.max_gen(), 5);
        // The walk: a dentry under either subtree is the one stream's.
        let under_d3 = t.covering(&ns, 4).unwrap();
        assert_eq!((under_d3.node, under_d3.gen, under_d3.dir), (7, 5, 2));
        assert!(!under_d3.designated());
        let under_d2 = t.covering(&ns, 3).unwrap();
        assert_eq!((under_d2.node, under_d2.gen, under_d2.dir), (7, 5, 3));
        assert!(under_d2.designated());
        assert_eq!(t.owner_of_dir(&ns, 4), Some((7, 5)));
        assert_eq!(t.owner_of_dentry(&ns, 3), Some((7, 5)));
        assert!(matches!(
            t.resolve(&ns, &dentry(4, "x")),
            Ownership::Delegated(Delegation {
                node: 7,
                gen: 5,
                ..
            })
        ));
        // A rename between the two subtrees is one owner: no recall.
        let mut between = dentry(4, "a");
        between.dentries.insert((3, "b".into()));
        assert!(matches!(
            t.resolve(&ns, &between),
            Ownership::Delegated(Delegation {
                node: 7,
                gen: 5,
                ..
            })
        ));
        // Into the root directory it is still cross-subtree.
        let mut up = dentry(4, "a");
        up.dentries.insert((1, "b".into()));
        assert!(matches!(
            t.resolve(&ns, &up),
            Ownership::CrossSubtree {
                root_owned: true,
                ..
            }
        ));
        // A release by another stream, or of a subtree the stream does not
        // hold, changes nothing.
        t.apply(DelegationRecord::SubtreeReleased {
            node: 8,
            gen: 5,
            dir: 2,
        });
        t.apply(DelegationRecord::SubtreeReleased {
            node: 7,
            gen: 5,
            dir: 9,
        });
        assert_eq!(t.stream(7, 5).unwrap().subtrees.len(), 2);
        // The partial release: only `/D1` leaves; the walk finds the root
        // there and the stream under `/D2`.
        t.apply(DelegationRecord::SubtreeReleased {
            node: 7,
            gen: 5,
            dir: 2,
        });
        assert_eq!(t.stream(7, 5).unwrap().subtrees, vec![(3, Designated)]);
        assert_eq!(t.resolve(&ns, &dentry(4, "x")), Ownership::Root);
        assert!(matches!(
            t.resolve(&ns, &dentry(3, "x")),
            Ownership::Delegated(Delegation {
                node: 7,
                gen: 5,
                ..
            })
        ));
        // A release of everything leaves the stream live, with no subtree,
        // until the root ends it.
        t.apply(DelegationRecord::StreamReleased { node: 7, gen: 5 });
        assert!(t.stream(7, 5).unwrap().subtrees.is_empty());
        assert!(!t.is_empty());
        assert_eq!(t.resolve(&ns, &dentry(3, "x")), Ownership::Root);
        t.apply(grow(7, 5, &[(2, Placed)]));
        assert!(t.get(2).is_some(), "a stream grows again after a release");
        // The end removes the stream and its subtrees; the number stays
        // minted.
        t.apply(DelegationRecord::DelegateNodeEnded { node: 7, gen: 5 });
        assert!(t.is_empty());
        assert!(t.get(2).is_none());
        assert_eq!(t.max_gen(), 5);
        // The persisted row round-trips a multi-subtree stream.
        let mut t = DelegationTable::default();
        t.apply(grow(7, 5, &[(2, Placed), (3, Designated), (4, Sticky)]));
        t.apply(grow(8, 6, &[]));
        let sticky = t.get(4).unwrap();
        assert_eq!(sticky.kind, Sticky);
        assert!(!sticky.designated());
        assert!(sticky.non_stealable());
        assert!(t.get(3).unwrap().non_stealable());
        assert!(!t.get(2).unwrap().non_stealable());
        assert_eq!(DelegationTable::decode(&t.encode()).unwrap(), t);
    }

    /// M1.2 step 8a fix: a re-grant of a directory to another stream drops
    /// the losing stream once its set is empty (as the old fold did), so
    /// `is_empty`, `stream` and the walk's `iter` agree; a stream that
    /// *released* its set stays live, and the generation readers
    /// (`gens`, `has_gen`) list it although `iter` lists none of its
    /// subtrees.
    #[test]
    fn a_regrant_drops_the_empty_loser_and_a_released_stream_stays_live() {
        use SubtreeKind::Placed;
        let mut t = DelegationTable::default();
        t.apply(grow(7, 5, &[(2, Placed)]));
        t.apply(grow(8, 6, &[(2, Placed)]));
        assert!(t.stream(7, 5).is_none(), "the loser is gone, not empty");
        assert!(!t.has_gen(5));
        assert_eq!(t.streams().count(), 1);
        assert_eq!(t.gens().collect::<Vec<_>>(), vec![6]);
        // A loser that still holds another subtree stays.
        t.apply(grow(8, 6, &[(3, Placed)]));
        t.apply(grow(9, 7, &[(3, Placed)]));
        assert_eq!(t.stream(8, 6).unwrap().subtrees, vec![(2, Placed)]);
        // Every subtree released one by one: the stream is live, empty.
        t.apply(DelegationRecord::SubtreeReleased {
            node: 8,
            gen: 6,
            dir: 2,
        });
        t.apply(DelegationRecord::StreamReleased { node: 9, gen: 7 });
        assert!(t.iter().next().is_none(), "no subtree is held");
        assert!(!t.is_empty());
        assert_eq!(t.gens().collect::<Vec<_>>(), vec![6, 7]);
        assert!(t.has_gen(6) && t.has_gen(7) && !t.has_gen(5));
        // The end matches by generation alone: `has_gen` and the fold agree
        // whatever node the record names.
        t.apply(DelegationRecord::DelegateNodeEnded { node: 1, gen: 6 });
        assert!(!t.has_gen(6));
        assert!(t.stream(8, 6).is_none());
        assert_eq!(t.gens().collect::<Vec<_>>(), vec![7]);
    }

    fn cut(node: NodeId, gen: Gen, dirs: &[Ino]) -> DelegationRecord {
        DelegationRecord::ReleaseCut {
            node,
            gen,
            dirs: dirs.to_vec(),
        }
    }

    /// ADR-64: a cut marks the subtrees the stream holds and changes no other
    /// view; its release, the stream's whole release, the stream's end and a
    /// re-grant to another stream each clear the mark; a directory the stream
    /// does not hold is not marked.
    #[test]
    fn release_cut_marks_and_release_clears() {
        use SubtreeKind::Placed;
        let ns = Tree::new();
        let mut t = DelegationTable::default();
        t.apply(grow(7, 5, &[(2, Placed), (3, Placed)]));
        let before = t.clone();
        // Not held by this stream: ignored.
        t.apply(cut(7, 5, &[9]));
        t.apply(cut(8, 6, &[2]));
        assert_eq!(t, before);
        t.apply(cut(7, 5, &[2]));
        assert_eq!(t.cut_of(2), Some((7, 5)));
        assert_eq!(t.cut_of(3), None);
        assert_eq!(t.cut_dirs(7, 5), BTreeSet::from([2]));
        // Every other view is unchanged: the subtree is still the stream's.
        assert_eq!(t.get(2), before.get(2));
        assert_eq!(t.stream(7, 5), before.stream(7, 5));
        assert_eq!(t.owner_of_dir(&ns, 4), Some((7, 5)));
        assert!(matches!(
            t.resolve(&ns, &dentry(4, "x")),
            Ownership::Delegated(Delegation { gen: 5, .. })
        ));
        assert_eq!(t.gens().collect::<Vec<_>>(), vec![5]);
        // A release of another subtree leaves the cut.
        t.apply(DelegationRecord::SubtreeReleased {
            node: 7,
            gen: 5,
            dir: 3,
        });
        assert_eq!(t.cut_of(2), Some((7, 5)));
        // Its own release clears it.
        t.apply(DelegationRecord::SubtreeReleased {
            node: 7,
            gen: 5,
            dir: 2,
        });
        assert_eq!(t.cut_of(2), None);
        // The whole release clears every cut of the stream, not another's.
        let mut t = DelegationTable::default();
        t.apply(grow(7, 5, &[(2, Placed), (3, Placed)]));
        t.apply(grow(8, 6, &[(4, Placed)]));
        t.apply(cut(7, 5, &[2, 3]));
        t.apply(cut(8, 6, &[4]));
        t.apply(DelegationRecord::StreamReleased { node: 7, gen: 5 });
        assert!(t.cut_dirs(7, 5).is_empty());
        assert_eq!(t.cut_of(4), Some((8, 6)));
        // The end clears it.
        t.apply(DelegationRecord::DelegateNodeEnded { node: 8, gen: 6 });
        assert_eq!(t.cut_of(4), None);
        // A regrant to another stream drops the old holder's cut.
        let mut t = DelegationTable::default();
        t.apply(grow(7, 5, &[(2, Placed)]));
        t.apply(cut(7, 5, &[2]));
        t.apply(grow(9, 7, &[(2, Placed)]));
        assert_eq!(t.cut_of(2), None);
        t.apply(DelegationRecord::DelegateNodeEnded { node: 9, gen: 7 });
        assert!(t.cut_dirs(7, 5).is_empty());
    }

    #[test]
    fn the_table_row_round_trips_its_cuts() {
        use SubtreeKind::Placed;
        let mut t = DelegationTable::default();
        t.apply(grow(7, 5, &[(2, Placed), (3, Placed)]));
        t.apply(grow(8, 6, &[(4, Placed)]));
        t.apply(cut(7, 5, &[3, 2]));
        t.apply(cut(8, 6, &[4]));
        let back = DelegationTable::decode(&t.encode()).unwrap();
        assert_eq!(back, t);
        assert_eq!(back.cut_of(2), Some((7, 5)));
        assert_eq!(back.cut_dirs(7, 5), BTreeSet::from([2, 3]));
        assert_eq!(back.cut_of(4), Some((8, 6)));
        // The encoding is canonical: a decoded table encodes to the same row.
        assert_eq!(back.encode(), t.encode());
        // A table with no cut is unchanged by the field.
        let plain = table();
        assert_eq!(DelegationTable::decode(&plain.encode()).unwrap(), plain);
    }

    /// ADR-64: a settle is answered at the cut when at least one key is under
    /// a cut subtree and every key is the root's or under a cut one.
    #[test]
    fn settle_at_cut_needs_every_key_cut_or_root() {
        use SubtreeKind::Placed;
        let ns = Tree::new();
        let mut t = DelegationTable::default();
        t.apply(grow(7, 5, &[(2, Placed)]));
        t.apply(grow(8, 6, &[(3, Placed)]));
        // No cut at all.
        assert!(!t.settle_at_cut(&ns, &dentry(4, "x")));
        t.apply(cut(7, 5, &[2]));
        // Under the cut subtree (a nested dir and a file in it).
        assert!(t.settle_at_cut(&ns, &dentry(4, "x")));
        let mut file = TouchSet::default();
        file.inos.insert(10);
        assert!(t.settle_at_cut(&ns, &file));
        // The root's keys alone are not a cut.
        assert!(!t.settle_at_cut(&ns, &dentry(1, "x")));
        // A cut key and a root key.
        let mut mixed = dentry(4, "a");
        mixed.dentries.insert((1, "b".into()));
        assert!(t.settle_at_cut(&ns, &mixed));
        // A key under a live, uncut delegation makes it false.
        let mut live = dentry(4, "a");
        live.dentries.insert((3, "b".into()));
        assert!(!t.settle_at_cut(&ns, &live));
        // Both cut: true.
        t.apply(cut(8, 6, &[3]));
        assert!(t.settle_at_cut(&ns, &live));
        // After the release row the subtree is the root's: no cut left.
        t.apply(DelegationRecord::SubtreeReleased {
            node: 7,
            gen: 5,
            dir: 2,
        });
        assert!(!t.settle_at_cut(&ns, &dentry(4, "x")));
        assert!(!t.settle_at_cut(&ns, &mixed));
    }
}
