//! What this node knows when a row is about to leave it: which chunks S3
//! still holds, how current its replica is, and by when the row must be in
//! the log. The journal's side, with the rule for a file's base, is
//! `constellation_meta::store::ship_gate`.
//!
//! # Why a row's chunks are judged when it leaves
//!
//! `s3_proof` shows that a round cannot delete a chunk whose proof is
//! younger than half the GC grace, *if the row that names it is in the log
//! before the whole grace has passed*. The write path checks the first half
//! when the row is made; nothing there bounds the second. So:
//!
//! - **At the ship** ([`Meta::take_journal_grouped`]) and at a delegate's
//!   stream, each chunk needs a proof that is good at that moment. Core
//!   retries never send an old payload: each attempt takes the journal, and
//!   so the check, again.
//! - **The segment's PUT** must end within the grace of the oldest stamp the
//!   batch rests on ([`put_within`]). The bound is read on the HONOUR
//!   clock, which counts a suspend, in slices, because a timer does not.
//!   When it passes, the attempt is given up and the next one judges again.
//! - **A PUT that was given up can still land**, after GC's last look at the
//!   log. The node learns of it from a tail, in this process or the next
//!   one, and before it acks the rows it enrols every chunk of theirs that
//!   has no good proof *then* (`Meta::recheck_records`). A proof good at that
//!   moment was asked for less than half a grace ago, so a round that
//!   published since has its last look at the log still ahead of it, and
//!   the row is there. The same holds for a PUT that ended after its bound.
//!
//! What is left: the PUT was given up, landed after GC's last look, and the
//! node's disk is lost before it reads the log again. Nobody then knows the
//! bytes. Closing that needs the sweep's side.
//!
//! # A proof is not renewed
//!
//! A proof that has run out is replaced by a `HEAD`, once per chunk and in
//! parallel (`upload::check_in_s3`), never by a look at the condemned
//! pointer alone. "The round is still the last one and does not list the
//! chunk" would do only if a round deleted nothing that the current pointer
//! does not list. With two collectors a delayed delete of the older round
//! breaks that, and after an outage it has had the whole outage to land; a
//! `HEAD` finds the chunk gone.
//!
//! # Forwarded and replayed operations, conflict copies
//!
//! A manifest that is sent to the sequencer is judged at the sender
//! (`upload::try_forwarded_pending_chunks`), so that the chunks are uploaded
//! again by the node that has them. The sequencer's own ship applies the
//! rule with its own proofs. The round under which the sender proved the
//! chunks makes one ([`Meta::vouch`]), as for a report of durable chunks
//! (`crate::s3_proof`, "A peer's report"): the sender's proof is good when it
//! sends, the sequencer's own look finds the same round, and the proof is
//! stamped with that look. This is weaker than a `HEAD`, which would find a
//! chunk that a delayed delete hit in between. It stays because its window is
//! short and a `HEAD` per file is what it avoids, but its premise must be
//! true, not assumed ([`crate::gc::unlisted_chunks_are_safe`]): no chunk is
//! deleted now, and deletes come back only with a design in which a key
//! leaves the condemned list only once it is tombstoned or its ETag has
//! changed. A sender whose write does not
//! reach the log for long goes on looking after its chunks
//! ([`ShipGate::overdue`]). A replay and a conflict copy go through the
//! journal or the forward like any other operation.
//!
//! # The root's backup stream
//!
//! It is not checked. Its rows reach the log only when a successor ships
//! them, and that ship is an ordinary one: the successor has no proof for
//! chunks it never uploaded, so it enrols them and asks S3 for each. A
//! chunk S3 lacks and the successor has no bytes of is recorded as lost
//! (`Meta::note_lost_chunks`): its rows are held, with an error in
//! the log and a line in `status`, and they are never shipped dangling. Its
//! uploader still has the bytes, unevictable, for as long as its own row is
//! not in the log.

use crate::s3_proof::{asked_now, is_good, is_young};
use constellation_authority::CasFailure;
use constellation_fs_core::cache::{ChunkState, DiskCache, KeepUnseen, OpenPin};
use constellation_fs_core::CoreError;
use constellation_fs_core::Ino;
use constellation_meta::store::ship_gate::{
    Holder, Proof, Round, ShipGate, ToHold, Waiting, WantList,
};
use constellation_meta::Meta;
use constellation_store_s3::ChunkStore;
use constellation_types::clock::HonourMs;
use replicix_chunkfmt::ChunkHash;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

/// The longest a PUT's wait goes without a look at the HONOUR clock.
const SUSPEND_CHECK: Duration = Duration::from_secs(1);

/// Between two attempts to insert into a cache full of held chunks.
const FULL_RETRY: Duration = Duration::from_millis(20);

/// Tests: stops on the thread that set them.
#[cfg(test)]
pub(crate) mod pause {
    use std::cell::Cell;
    type Hook = Cell<Option<Box<dyn FnOnce()>>>;

    thread_local! {
        /// The cache was full, and the holders are not counted yet.
        pub(crate) static FULL: Hook = const { Cell::new(None) };
        /// The holders are out of the map, and their pins are not dropped yet.
        pub(crate) static LET_GO: Hook = const { Cell::new(None) };
    }

    pub(super) fn at(step: &'static std::thread::LocalKey<Hook>) {
        if let Some(hook) = step.take() {
            hook()
        }
    }
}

fn plus(at: HonourMs, ms: u64) -> HonourMs {
    HonourMs(at.0.saturating_add(i64::try_from(ms).unwrap_or(i64::MAX)))
}

struct List {
    chunks: Arc<Vec<ChunkHash>>,
    used: HonourMs,
}

/// That S3 held a chunk.
#[derive(Clone, Copy, Default)]
struct Known {
    /// As good as a request of this node sent then. `None`: only a peer says
    /// so.
    asked: Option<HonourMs>,
    /// The last GC round published was this one, before the request that
    /// found the chunk was sent.
    round: Option<Round>,
    /// A peer says so, by a request sent after it had seen this round; this
    /// node's next look decides.
    vouched: Option<Round>,
}

/// What this node has seen of the condemned pointer.
struct Seen {
    round: Round,
    listed: Arc<HashSet<String>>,
    /// The first and the last request that found it so.
    since: HonourMs,
    asked: HonourMs,
}

impl Seen {
    fn lists(&self, hash: &ChunkHash) -> bool {
        self.listed.contains(&hash.to_hex())
    }
}

impl Known {
    /// A peer proved the chunk `hash` under `round`. If that is what this
    /// node has `seen`, it is a proof with the stamp of this node's look
    /// (`crate::s3_proof`, "A peer's report"), and never a later one.
    /// `unlisted_is_safe`: [`crate::gc::unlisted_chunks_are_safe`].
    fn settle(&mut self, hash: &ChunkHash, round: Round, seen: &Seen, unlisted_is_safe: bool) {
        self.vouched = None;
        if unlisted_is_safe && round == seen.round && !seen.lists(hash) {
            self.asked = self.asked.max(Some(seen.asked));
            self.round = Some(round);
        }
    }
}

struct Hold {
    since: HonourMs,
    inos: Vec<Ino>,
    pins: Vec<OpenPin>,
    unlisted: bool,
    /// For [`ToHold::unnamed`].
    _unseen: Option<KeepUnseen>,
}

#[derive(Default)]
struct State {
    /// Proofs by chunk. The cache keeps them too, for the write path, but
    /// only for chunks it holds, and gives none for one that another file
    /// still has pending.
    proofs: HashMap<ChunkHash, Known>,
    /// `proofs.len()` after the last sweep of expired ones.
    swept: usize,
    lists: HashMap<ChunkHash, List>,
    wanted: HashMap<ChunkHash, WantList>,
    tail: Option<(HonourMs, u64)>,
    bound: Option<HonourMs>,
    waiting: BTreeMap<Ino, (u64, std::time::Instant)>,
    held: HashMap<Holder, Hold>,
    seen: Option<Seen>,
    wants_round: bool,
    /// See [`ShipGate::checks`].
    checks: HashSet<ChunkHash>,
    /// The last look at the pointer failed.
    blind: bool,
    /// When [`ShipGate::overdue`] last looked.
    looked: Option<HonourMs>,
}

/// The daemon's [`ShipGate`].
pub(crate) struct Gate {
    cache: Arc<DiskCache>,
    /// Knows the grace every GC round gives ([`ChunkStore::gc_grace_ms`]).
    store: Arc<ChunkStore>,
    /// Weak: it owns the metadata store, which owns this gate.
    existence: Option<Weak<crate::existence::Existence>>,
    /// Asks the driver for a round.
    nudge: Box<dyn Fn() + Send + Sync>,
    /// A round is asked for, and no upload pass has begun since: that pass
    /// looks for whatever waits now. Rows that wait are judged on every
    /// event of a delegate, and a round is one more event: if each judgement
    /// asked for a round, their number would grow without end, and what
    /// peers send would wait behind them.
    asked: AtomicBool,
    state: Mutex<State>,
    /// Tests: how long a segment's PUT may take from here.
    #[cfg(test)]
    pub(crate) put_bound: Mutex<Option<Duration>>,
}

impl Gate {
    pub(crate) fn new(
        cache: Arc<DiskCache>,
        store: Arc<ChunkStore>,
        existence: Option<Arc<crate::existence::Existence>>,
        nudge: Box<dyn Fn() + Send + Sync>,
    ) -> Self {
        Self {
            cache,
            store,
            existence: existence.as_ref().map(Arc::downgrade),
            nudge,
            asked: AtomicBool::new(false),
            state: Mutex::default(),
            #[cfg(test)]
            put_bound: Mutex::default(),
        }
    }

    /// Make everything this gate knows `by_ms` older.
    #[cfg(test)]
    pub(crate) fn age(&self, by_ms: i64) {
        let older = |at: HonourMs| HonourMs(at.0.saturating_sub(by_ms));
        let mut st = self.state.lock().unwrap();
        for known in st.proofs.values_mut() {
            known.asked = known.asked.map(older);
        }
        if let Some(seen) = &mut st.seen {
            (seen.since, seen.asked) = (older(seen.since), older(seen.asked));
        }
        for hold in st.held.values_mut() {
            hold.since = older(hold.since);
        }
        st.looked = st.looked.map(older);
        st.tail = st.tail.map(|(at, head)| (older(at), head));
        st.bound = st.bound.map(older);
    }
}

impl ShipGate for Gate {
    fn proof(&self, hash: &ChunkHash) -> Proof {
        let cached = self.cache.last_s3_proof(hash);
        let st = self.state.lock().unwrap();
        let known = st.proofs.get(hash).copied().unwrap_or_default();
        let asked = cached.max(known.asked);
        if let Some(asked) = asked.filter(|asked| is_good(*asked, &self.store)) {
            return Proof::Good(asked);
        }
        if !st.blind && known.vouched.is_some() {
            return Proof::Vouched;
        }
        Proof::None
    }

    fn proven(&self, hash: &ChunkHash, asked: HonourMs) {
        let mut st = self.state.lock().unwrap();
        st.checks.remove(hash);
        let round = st
            .seen
            .as_ref()
            .filter(|seen| seen.since <= asked)
            .map(|seen| seen.round);
        let entry = st.proofs.entry(*hash).or_default();
        if entry.asked <= Some(asked) {
            *entry = Known {
                asked: Some(asked),
                round,
                vouched: None,
            };
        }
        self.sweep(&mut st);
    }

    fn vouch(&self, chunks: &HashSet<ChunkHash>) -> Option<Round> {
        if chunks.is_empty() {
            return None;
        }
        let mut st = self.state.lock().unwrap();
        let seen = st.seen.as_ref()?;
        // (Only a proof that is good now: the older it is, the longer a late
        // delete has had to land unnoticed.)
        let all = chunks.iter().all(|hash| {
            st.proofs.get(hash).is_some_and(|known| {
                known.round == Some(seen.round)
                    && known.asked.is_some_and(|at| is_good(at, &self.store))
                    && !seen.lists(hash)
            })
        });
        // Look again now and then: once a round has run, a peer that knows
        // of it can do nothing with the old one.
        let (round, stale) = (seen.round, !is_good(seen.asked, &self.store));
        st.wants_round |= stale;
        all.then_some(round)
    }

    fn vouched(&self, chunks: &HashSet<ChunkHash>, round: Round) {
        let mut st = self.state.lock().unwrap();
        let State {
            seen,
            proofs,
            wants_round,
            ..
        } = &mut *st;
        // A look that is young enough, and not older than what the peer saw.
        let seen = seen
            .as_ref()
            .filter(|seen| is_young(seen.asked, &self.store) && seen.round.0 >= round.0);
        let safe = crate::gc::unlisted_chunks_are_safe(&self.store);
        for hash in chunks {
            let entry = proofs.entry(*hash).or_default();
            match seen {
                Some(seen) => entry.settle(hash, round, seen, safe),
                None => entry.vouched = Some(round),
            }
        }
        // The rows ship in the next round: have the look they need in its
        // upload pass, not in one more.
        *wants_round |= seen.is_none();
        self.sweep(&mut st);
    }

    fn want_round(&self) {
        self.state.lock().unwrap().wants_round = true;
    }

    fn look_failed(&self) {
        self.state.lock().unwrap().blind = true;
    }

    fn wants_round(&self) -> bool {
        let st = self.state.lock().unwrap();
        // The first look comes before the first upload: only what is proven
        // after a look can be vouched for.
        st.wants_round || st.seen.is_none()
    }

    fn observed(&self, round: Round, listed: Arc<HashSet<String>>, asked: HonourMs) {
        let mut st = self.state.lock().unwrap();
        let st = &mut *st;
        st.wants_round = false;
        st.blind = false;
        match &mut st.seen {
            Some(seen) if seen.round == round => seen.asked = seen.asked.max(asked),
            // (An answer that overtook a later one.)
            Some(seen) if seen.asked > asked => {}
            seen => {
                *seen = Some(Seen {
                    round,
                    listed,
                    since: asked,
                    asked,
                });
            }
        }
        let Some(seen) = &st.seen else {
            return;
        };
        let safe = crate::gc::unlisted_chunks_are_safe(&self.store);
        for (hash, known) in &mut st.proofs {
            if let Some(round) = known.vouched {
                known.settle(hash, round, seen, safe);
            }
        }
    }

    fn tailed(&self, applied: u64) -> Option<HonourMs> {
        let (asked, head) = self.state.lock().unwrap().tail?;
        (applied >= head && is_good(asked, &self.store)).then_some(asked)
    }

    fn note_tail(&self, asked: HonourMs, head: u64) {
        let mut st = self.state.lock().unwrap();
        // The later request wins. Its head is never the lower one: the log
        // only grows.
        if st.tail.is_none_or(|(at, _)| at <= asked) {
            st.tail = Some((asked, head));
        }
    }

    fn chunk_list(&self, blob: &ChunkHash) -> Option<Arc<Vec<ChunkHash>>> {
        if let Some(list) = self.state.lock().unwrap().lists.get_mut(blob) {
            list.used = asked_now();
            return Some(list.chunks.clone());
        }
        // The flush that spilled it left it in the cache.
        let bytes = match self.cache.get_verified(blob) {
            Ok(bytes) => bytes?,
            Err(error) => {
                tracing::warn!(%blob, %error, "a chunk list could not be read from the cache");
                return None;
            }
        };
        match constellation_fs_core::manifest::decode_chunk_list(&bytes) {
            Ok(list) => Some(self.learned(blob, list.into_values().collect())),
            Err(error) => {
                tracing::warn!(%blob, %error, "a cached chunk list is undecodable");
                None
            }
        }
    }

    fn want_list(&self, blob: &ChunkHash, want: WantList) {
        let mut st = self.state.lock().unwrap();
        let entry = st.wanted.entry(*blob).or_insert(want);
        if want == WantList::Enrol || *entry == WantList::Base {
            *entry = want;
        }
    }

    fn wanted_lists(&self) -> Vec<(ChunkHash, WantList)> {
        let st = self.state.lock().unwrap();
        st.wanted.iter().map(|(b, w)| (*b, *w)).collect()
    }

    fn list_read(&self, blob: &ChunkHash, chunks: Vec<ChunkHash>) {
        self.learned(blob, chunks);
    }

    fn set_ship_bound(&self, oldest: Option<HonourMs>) {
        self.state.lock().unwrap().bound = oldest;
    }

    fn take_put_deadline(&self) -> Option<HonourMs> {
        let oldest = self.state.lock().unwrap().bound.take()?;
        #[cfg(test)]
        if let Some(bound) = *self.put_bound.lock().unwrap() {
            return Some(plus(asked_now(), bound.as_millis() as u64));
        }
        let margin = crate::lease::expiry_margin_ms().unsigned_abs();
        // (`None`: nothing is a proof, so no batch rests on one.)
        let grace = 2 * crate::s3_proof::life_ms(&self.store).unwrap_or(0);
        Some(plus(oldest, grace.saturating_sub(margin)))
    }

    fn checks(&self) -> Vec<ChunkHash> {
        self.state.lock().unwrap().checks.iter().copied().collect()
    }

    fn checked(&self, hash: &ChunkHash) {
        self.state.lock().unwrap().checks.remove(hash);
    }

    fn held_back(&self, enrolled: &[(Ino, ChunkHash)]) {
        if !enrolled.is_empty() {
            // Not evictable while a row waits for it.
            self.cache
                .restore_dirty(enrolled.iter().map(|(_, hash)| *hash));
            let existence = self.existence.as_ref().and_then(Weak::upgrade);
            let now = std::time::Instant::now();
            let mut st = self.state.lock().unwrap();
            for (ino, hash) in enrolled {
                // S3 most likely has it: ask before sending the bytes.
                if let Some(existence) = &existence {
                    existence.insert(hash);
                }
                st.checks.insert(*hash);
                st.waiting.entry(*ino).or_insert((0, now)).0 += 1;
            }
            tracing::info!(
                chunks = enrolled.len(),
                ino = enrolled[0].0,
                "rows wait until their chunks are checked in S3 again"
            );
        }
        if !self.asked.swap(true, Ordering::AcqRel) {
            (self.nudge)();
        }
    }

    fn pass_begins(&self) {
        self.asked.store(false, Ordering::Release);
    }

    fn can_ship(&self) {
        (self.nudge)();
    }

    fn passed(&self, inos: &[Ino]) {
        let mut st = self.state.lock().unwrap();
        if st.waiting.is_empty() {
            return;
        }
        for ino in inos {
            st.waiting.remove(ino);
        }
    }

    fn waiting(&self) -> Vec<Waiting> {
        let mut out: Vec<Waiting> = self
            .state
            .lock()
            .unwrap()
            .waiting
            .iter()
            .map(|(ino, (chunks, since))| Waiting {
                ino: *ino,
                chunks: *chunks,
                since: *since,
            })
            .collect();
        out.sort_by_key(|w| w.since);
        out
    }

    fn hold(&self, holder: Holder, what: ToHold) {
        let mut hold = Hold {
            since: asked_now(),
            inos: what.chunks.iter().map(|(ino, _)| *ino).collect(),
            pins: (what.chunks.iter())
                .map(|(_, h)| self.cache.hold(h))
                .collect(),
            unlisted: what.unlisted,
            _unseen: what.unnamed.then(|| self.cache.keep_unseen()),
        };
        let mut st = self.state.lock().unwrap();
        if let Some(before) = st.held.get(&holder) {
            hold.since = hold.since.min(before.since);
        }
        let before = st.held.insert(holder, hold);
        drop(st);
        // (Outside the lock: a pin's drop takes the cache's.)
        drop(before);
    }

    fn unlisted(&self) -> Vec<Holder> {
        let st = self.state.lock().unwrap();
        let unlisted = st.held.iter().filter(|(_, hold)| hold.unlisted);
        unlisted.map(|(holder, _)| *holder).collect()
    }

    fn release(&self, holders: Vec<Holder>) {
        let mut st = self.state.lock().unwrap();
        let pins: Vec<_> = holders.iter().filter_map(|h| st.held.remove(h)).collect();
        #[cfg(test)]
        pause::at(&pause::LET_GO);
        // Under the lock: whoever finds no holder ([`insert_dirty_within`]) also finds the
        // chunks free. A pin's drop takes the cache's lock, so the order is this one first;
        // the cache calls nothing under its own that takes this one.
        drop(pins);
        drop(st);
    }

    fn overdue(&self) -> Vec<(Holder, Vec<(Ino, ChunkHash)>)> {
        let long_ago = |at: HonourMs| !is_good(at, &self.store);
        let mut st = self.state.lock().unwrap();
        if st.held.is_empty() || !st.looked.is_none_or(long_ago) {
            return Vec::new();
        }
        st.looked = Some(asked_now());
        let held: Vec<(Holder, Vec<(Ino, ChunkHash)>)> = st
            .held
            .iter()
            .filter(|(_, hold)| long_ago(hold.since))
            .map(|(holder, hold)| {
                let pins = hold.pins.iter().map(OpenPin::hash);
                (*holder, hold.inos.iter().copied().zip(pins).collect())
            })
            .collect();
        drop(st);
        held.into_iter()
            .filter_map(|(holder, mut chunks)| {
                chunks.retain(|(_, hash)| match self.proof(hash) {
                    Proof::Good(_) => false,
                    Proof::Vouched => {
                        self.want_round();
                        false
                    }
                    Proof::None => true,
                });
                (!chunks.is_empty()).then_some((holder, chunks))
            })
            .collect()
    }

    fn holders(&self) -> Vec<Holder> {
        self.state.lock().unwrap().held.keys().copied().collect()
    }
}

impl Gate {
    /// Forget what no longer says anything, once the map has doubled: O(1)
    /// per proof.
    fn sweep(&self, st: &mut State) {
        if st.proofs.len() <= (2 * st.swept).max(1024) {
            return;
        }
        st.proofs.retain(|_, known| {
            // (The next look settles what is vouched for.)
            known.vouched.is_some() || known.asked.is_some_and(|at| is_good(at, &self.store))
        });
        st.swept = st.proofs.len();
    }

    fn learned(&self, blob: &ChunkHash, chunks: Vec<ChunkHash>) -> Arc<Vec<ChunkHash>> {
        let chunks = Arc::new(chunks);
        let now = asked_now();
        let mut st = self.state.lock().unwrap();
        // A list no ship has asked for lately is read again if one does.
        st.lists.retain(|_, list| is_good(list.used, &self.store));
        st.wanted.remove(blob);
        st.lists.insert(
            *blob,
            List {
                chunks: chunks.clone(),
                used: now,
            },
        );
        chunks
    }
}

/// Install the gate on `meta`, before its first round, and enrol the chunks
/// of what an earlier process left unshipped.
pub(crate) fn install(
    meta: &Meta,
    cache: Arc<DiskCache>,
    store: Arc<ChunkStore>,
    existence: Option<Arc<crate::existence::Existence>>,
    nudge: Box<dyn Fn() + Send + Sync>,
) -> Arc<Gate> {
    let gate = Arc::new(Gate::new(cache, store, existence, nudge));
    meta.set_ship_gate(gate.clone());
    match meta.enrol_unshipped() {
        Ok(0) => {}
        Ok(chunks) => {
            tracing::info!(
                chunks,
                "the chunks of unshipped rows are checked in S3 again"
            );
        }
        // Every ship still judges its rows.
        Err(error) => tracing::warn!(%error, "unshipped rows could not be read at the start"),
    }
    gate
}

/// Run the segment PUT `put`, unless and until `deadline` passes. Once it
/// has, the attempt counts as failed; it may still land (module doc).
/// `payload`: the segment, for the check after a PUT that ended too late.
pub(crate) async fn put_within(
    meta: &Meta,
    deadline: Option<HonourMs>,
    payload: &[u8],
    put: impl std::future::Future<Output = Result<(), CasFailure>>,
) -> Result<(), CasFailure> {
    let Some(deadline) = deadline else {
        return put.await;
    };
    tokio::pin!(put);
    let result = loop {
        let left = deadline.0.saturating_sub(asked_now().0);
        let Ok(left @ 1..) = u64::try_from(left) else {
            tracing::warn!(
                "a segment's PUT outlived the proofs of its chunks; given up, to be checked again"
            );
            return Err(CasFailure::Failed(
                "the segment PUT took longer than the proofs that S3 holds its chunks last".into(),
            ));
        };
        tokio::select! {
            biased;
            result = &mut put => break result,
            () = tokio::time::sleep(SUSPEND_CHECK.min(Duration::from_millis(left))) => {}
        }
    };
    if result.is_ok() && asked_now() >= deadline {
        // It landed, but when is not known: a suspend may lie in between.
        recheck(meta, payload).await.map_err(|error| {
            // The next attempt finds the segment, and checks it there.
            CasFailure::Failed(format!("checking a late segment's chunks: {error:#}"))
        })?;
    }
    result
}

async fn recheck(meta: &Meta, payload: &[u8]) -> anyhow::Result<()> {
    let segment = constellation_authority::segment::decode(payload)?;
    if crate::store_io::store_call(|| meta.recheck_records(&segment.records)).await? {
        tracing::warn!("a segment landed after its bound; its chunks are checked again");
    }
    Ok(())
}

/// PUT the segment `seq` within `deadline` ([`put_within`]).
pub(crate) async fn put_segment(
    meta: &Meta,
    log: &constellation_store_s3::LogStore,
    deadline: Option<HonourMs>,
    seq: u64,
    payload: &[u8],
) -> Result<(), CasFailure> {
    let asked = asked_now();
    let put = async {
        if let Some(delay) = crate::fault::ship_delay() {
            tokio::time::sleep(delay).await;
        }
        log.put_segment(seq, payload)
            .await
            .map_err(crate::authority_driver::cas_failure)
    };
    let result = put_within(meta, deadline, payload, put).await;
    if result.is_ok() {
        // Created at `seq`, so nothing was behind it.
        if let Some(gate) = meta.ship_gate() {
            gate.note_tail(asked, seq);
        }
    }
    result
}

/// An upload pass over all files begins: look at the condemned pointer, if
/// the gate asks for it.
pub(crate) async fn look_at_rounds(gate: &dyn ShipGate, store: &ChunkStore) {
    // (Before the look: what waits from here on may need another one.)
    gate.pass_begins();
    if !gate.wants_round() {
        return;
    }
    let asked = asked_now();
    match store.condemned_now().await {
        Ok((round, listed)) => gate.observed(round.to_parts(), listed, asked),
        Err(error) => {
            tracing::debug!(%error, "could not read the condemned pointer");
            gate.look_failed();
        }
    }
}

/// Insert a written chunk as `Dirty`. If the cache is full while rows hold
/// chunks in it, wait for a ship to let them go: they are up already, and
/// before rows held anything they would have been evicted. The wait ends
/// when nothing is held and one more try after that fails too, or when a
/// proof's life has passed without the number of holders falling: then the
/// rows cannot leave (an outage), and a full cache is what it always was,
/// `ENOSPC`.
pub(crate) fn insert_dirty(
    cache: &DiskCache,
    meta: &Meta,
    hash: &ChunkHash,
    data: &[u8],
) -> Result<(), CoreError> {
    insert_dirty_within(cache, meta, hash, data, crate::lease::lease_ttl_ms() / 2)
}

/// [`insert_dirty`] with the time without progress it bears.
pub(crate) fn insert_dirty_within(
    cache: &DiskCache,
    meta: &Meta,
    hash: &ChunkHash,
    data: &[u8],
    patience_ms: u64,
) -> Result<(), CoreError> {
    let patience = i64::try_from(patience_ms).unwrap_or(i64::MAX);
    let mut fewest = usize::MAX;
    let mut since = asked_now();
    let mut unheld = false;
    loop {
        let full = match cache.insert(hash, data, ChunkState::Dirty) {
            Err(error @ CoreError::CacheFull { .. }) => error,
            done => return done,
        };
        let Some(gate) = meta.ship_gate() else {
            return Err(full);
        };
        #[cfg(test)]
        pause::at(&pause::FULL);
        let holders = gate.holders().len();
        if holders < fewest {
            fewest = holders;
            since = asked_now();
            gate.can_ship();
        }
        if unheld && holders == 0 || asked_now().0.saturating_sub(since.0) >= patience {
            return Err(full);
        }
        // (The last one may have gone since the insert, and made room.)
        unheld = holders == 0;
        if unheld {
            continue;
        }
        constellation_vfs::watch::stage("cache full of chunks whose rows have not shipped");
        std::thread::sleep(FULL_RETRY);
    }
}

/// The log's head as a run of segment reads shows it: `from` on, `width` at
/// most, sent at `asked`. A full run may have more behind it.
pub(crate) async fn note_run(
    meta: &Meta,
    asked: HonourMs,
    from: u64,
    width: usize,
    run: &Result<Vec<(u64, Vec<u8>)>, constellation_authority::SegmentRunFailure>,
) {
    if let (Ok(segments), Some(gate)) = (run, meta.ship_gate()) {
        if segments.len() < width {
            let head = segments
                .last()
                .map_or(from.saturating_sub(1), |(seq, _)| *seq);
            gate.note_tail(asked, head);
        }
    }
    // (What the reads before this one brought has been applied.)
    if let Err(error) = crate::store_io::store_call(|| meta.settle_ship_holds()).await {
        tracing::warn!(%error, "chunks of shipped rows stay in the cache for now");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_vouch_counts_only_while_an_unlisted_chunk_is_safe() {
        let hash = ChunkHash::of(b"x");
        let seen = Seen {
            round: (3, 1),
            listed: Arc::default(),
            since: HonourMs(5),
            asked: HonourMs(7),
        };
        for safe in [true, false] {
            let mut known = Known {
                vouched: Some((3, 1)),
                ..Known::default()
            };
            known.settle(&hash, (3, 1), &seen, safe);
            assert_eq!(known.asked, safe.then_some(HonourMs(7)));
            assert_eq!(known.vouched, None, "decided either way");
        }
    }
}
