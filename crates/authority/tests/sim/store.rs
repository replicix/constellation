//! The simulated bucket: an in-memory store ([`ContentTags`]) behind seeded
//! latency, scripted error codes shaped like `object_store`'s S3 client's
//! (plan 30 M4's `faulty.rs` rules, shared by idea rather than by file so
//! this crate does not depend on an unmerged milestone), per-node
//! reachability and per-request fault probabilities.
//!
//! Every node gets its own [`NodeStore`] handle over the one shared
//! [`Bucket`], so a partition between one node and S3 is a per-handle
//! switch while the bucket's contents stay shared and real: the real
//! `LogStore`/`LeaseStore`/`CommitChain` run on top, CAS semantics
//! included.

use super::tags::ContentTags;
use async_trait::async_trait;
use futures::stream::BoxStream;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OpKind {
    Put,
    Get,
    List,
}

/// What a firing rule does (M4's `Fault`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fault {
    /// Answer with this HTTP status; the operation does not take effect.
    Status(u16),
    /// The operation times out without taking effect.
    Timeout,
    /// The operation takes effect, then the caller sees this status.
    AppliedThen(u16),
    /// The operation takes effect, then the caller sees a timeout.
    AppliedThenTimeout,
    /// The caller sees a timeout now and the request is applied `after_ms`
    /// later, if its precondition still holds then: the request left the
    /// node, the node gave up on it, and it reached S3 late (a send error
    /// after written bytes, the orphaned retransmission of a closed
    /// connection). A read behaves as for `Timeout`.
    TimeoutThenApplied { after_ms: u64 },
    /// As `TimeoutThenApplied`, and the node's path to the bucket is cut
    /// from the timeout on for `cut_ms`: the request is orphaned in flight
    /// while the node is cut, and lands when the path heals.
    TimeoutThenAppliedCut { after_ms: u64, cut_ms: u64 },
    /// As `TimeoutThenAppliedCut`, with the delay drawn per request from
    /// `0..=max_ms` (the seed's rng) and a cut of `cut_ms` (none when 0): the
    /// request lands before the cut ends, after it, after the node gave up
    /// on it, or after a successor claimed.
    TimeoutThenAppliedRand { max_ms: u64, cut_ms: u64 },
    /// A lease CAS the store's client sends twice, around a node that only
    /// reaches S3 and registers in the lease for a while (`PASSER_BY`). It has
    /// registered when the second attempt arrives, so the caller sees that
    /// one's conflict; it withdraws `gone_ms` later, which brings the earlier
    /// body and its tag back; the first attempt arrives after that, within
    /// `max_ms`. Any other PUT is applied.
    SentTwice { gone_ms: u64, max_ms: u64 },
}

/// The node of [`Fault::SentTwice`], no member of the cluster.
const PASSER_BY: u64 = 90;

/// A scripted rule: `op` calls on paths containing `pattern`, from `node`
/// (or any), fire `fault` on the n-th matching call (`Nth`) or with
/// probability `p` (`Random`).
#[derive(Debug, Clone)]
pub struct Rule {
    pub node: Option<u64>,
    pub op: OpKind,
    pub pattern: String,
    pub when: When,
    pub fault: Fault,
    /// Only PUTs whose body is a released lease (`"released":true`) match.
    pub releases_only: bool,
    seen: usize,
}

#[derive(Debug, Clone, Copy)]
pub enum When {
    Nth(usize),
    /// The n-th matching call and every later one.
    From(usize),
    Random(f64),
}

impl Rule {
    pub fn new(node: Option<u64>, op: OpKind, pattern: &str, when: When, fault: Fault) -> Self {
        Self {
            node,
            op,
            pattern: pattern.to_string(),
            when,
            fault,
            releases_only: false,
            seen: 0,
        }
    }

    /// The rule matches only the PUTs that release the lease.
    pub fn releases_only(mut self) -> Self {
        self.releases_only = true;
        self
    }
}

#[derive(Debug)]
struct HttpStatus(u16);

impl std::fmt::Display for HttpStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Error performing request (injected) - Server returned non-2xx status code: {}",
            self.0
        )
    }
}

impl std::error::Error for HttpStatus {}

#[derive(Debug)]
struct Timeout;

impl std::fmt::Display for Timeout {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "error sending request (injected): operation timed out")
    }
}

impl std::error::Error for Timeout {}

#[derive(Debug)]
struct Unreachable;

impl std::fmt::Display for Unreachable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "error sending request (simulated): S3 unreachable from this node"
        )
    }
}

impl std::error::Error for Unreachable {}

/// The error `object_store` 0.14's S3 client returns for `status` on a
/// PUT in `mode` (M4's table).
fn s3_error(path: &str, status: u16, mode: &PutMode) -> object_store::Error {
    let path = path.to_string();
    let http = || Box::new(HttpStatus(status)) as Box<dyn std::error::Error + Send + Sync>;
    match (status, mode) {
        (412, PutMode::Create) => object_store::Error::AlreadyExists {
            path: path.clone(),
            source: Box::new(object_store::Error::Precondition {
                path,
                source: http(),
            }),
        },
        (412, _) => object_store::Error::Precondition {
            path,
            source: http(),
        },
        (409, _) => object_store::Error::AlreadyExists {
            path,
            source: http(),
        },
        (404, PutMode::Update(_)) => object_store::Error::Precondition {
            path,
            source: http(),
        },
        (404, _) => object_store::Error::NotFound {
            path,
            source: http(),
        },
        _ => object_store::Error::Generic {
            store: "S3",
            source: http(),
        },
    }
}

fn timeout_error() -> object_store::Error {
    object_store::Error::Generic {
        store: "S3",
        source: Box::new(Timeout),
    }
}

fn unreachable_error() -> object_store::Error {
    object_store::Error::Generic {
        store: "S3",
        source: Box::new(Unreachable),
    }
}

/// Request counts, per kind (the plan's "S3 requests per op").
#[derive(Debug, Default, Clone, Copy)]
pub struct Counts {
    pub puts: u64,
    pub gets: u64,
    pub lists: u64,
}

/// Plan 43 C7b: called with `(writer node, the lease body replaced, the body
/// written)` when a CAS of the lease object lands.
pub type LeaseHook =
    Arc<dyn Fn(u64, Option<replicix_objcas::Lease>, replicix_objcas::Lease) + Send + Sync>;

pub struct Bucket {
    inner: Arc<ContentTags>,
    /// Plan 43 C7b: the lease-claim oracle's tap on the lease object.
    lease_hook: Mutex<Option<LeaseHook>>,
    /// Fence C9 (`FaultKind::CutS3OnClaim`): armed with a node, the first lease
    /// body that node writes naming itself as holder cuts it from the bucket
    /// at once (as the put lands) and wakes the fault's task.
    claim_cut: Mutex<Option<(u64, Arc<tokio::sync::Notify>)>>,
    /// Plan 43 C0: what the log's segments carry, noted as they land (the
    /// I1 oracle judges an answer synchronously and cannot await the bucket).
    pub archive: super::oracle::ArchiveIndex,
    rng: Mutex<StdRng>,
    /// Per-request latency range, ms.
    latency: (u64, u64),
    rules: Mutex<Vec<Rule>>,
    cut: Mutex<HashSet<u64>>,
    counts: Mutex<Counts>,
    /// Plan 41 D3 review: lane answers decided on the root's own proof of
    /// liveness after the lease object already named a successor
    /// (`node::note_probe_race`): the race the send-time dating exists for.
    pub probe_races: std::sync::atomic::AtomicU64,
    /// Plan 41 D3 review, the probe-dating oracle: when each tenure `(holder,
    /// epoch)` was taken over (the instant the CAS that replaced it landed),
    /// and the lane answers decided on the root's own proof a freshness
    /// window or more after it (`node::note_probe_race`). A proof dated at
    /// its read's send cannot justify one: the read was served before the
    /// CAS, so the send precedes it, and the proof is good for one window
    /// from the send.
    taken_over: Mutex<std::collections::HashMap<(u64, u64), tokio::time::Instant>>,
    pub probe_late: Mutex<Vec<String>>,
    /// How much slower the lease GETs of every node's handle are than the
    /// bucket's latency (`SimConfig::lease_reads`).
    lease_reads: Mutex<SlowReads>,
    /// The same for the inbox batches' GETs (`SimConfig::inbox_reads`).
    inbox_reads: Mutex<SlowReads>,
    /// Plan 46 M0.3: the run's reachability history (the cuts of a node's
    /// path to S3 and the lease bodies that land are recorded here; the bus
    /// and the nodes record the rest).
    reach: Arc<super::reach::Reach>,
}

impl Bucket {
    pub fn new(seed: u64, latency: (u64, u64)) -> Arc<Self> {
        Arc::new(Self {
            inner: Arc::<ContentTags>::default(),
            lease_hook: Mutex::new(None),
            claim_cut: Mutex::new(None),
            archive: super::oracle::ArchiveIndex::default(),
            rng: Mutex::new(StdRng::seed_from_u64(seed ^ 0x5335_5335)),
            latency,
            rules: Mutex::new(Vec::new()),
            cut: Mutex::new(HashSet::new()),
            counts: Mutex::new(Counts::default()),
            probe_races: std::sync::atomic::AtomicU64::new(0),
            taken_over: Mutex::new(std::collections::HashMap::new()),
            probe_late: Mutex::new(Vec::new()),
            lease_reads: Mutex::new(SlowReads::default()),
            inbox_reads: Mutex::new(SlowReads::default()),
            reach: Arc::new(super::reach::Reach::default()),
        })
    }

    /// The run's reachability history (plan 46 M0.3).
    pub fn reach(&self) -> Arc<super::reach::Reach> {
        self.reach.clone()
    }

    /// Slow the lease GETs of every node's handle by `reads`.
    pub fn set_lease_reads(&self, reads: SlowReads) {
        *self.lease_reads.lock().unwrap() = reads;
    }

    /// Slow the inbox batch GETs of every node's handle by `reads`.
    pub fn set_inbox_reads(&self, reads: SlowReads) {
        *self.inbox_reads.lock().unwrap() = reads;
    }

    /// The backing store, for the checkers (never faulted).
    pub fn raw(&self) -> Arc<dyn ObjectStore> {
        self.inner.clone()
    }

    /// The lease object as it is in the bucket this instant, read
    /// synchronously (plan 43 C0's I1 oracle: the configuration a
    /// reconfigurer would read). The backing store never waits.
    pub fn peek_lease(&self) -> Option<replicix_objcas::Lease> {
        let leases =
            replicix_objcas::LeaseStore::new(self.raw(), "p0", replicix_objcas::LeaseMode::Cas);
        futures::executor::block_on(leases.get())
            .ok()
            .flatten()
            .map(|(l, _)| l)
    }

    /// Fence C9: arm the cut of `node` at its next lease claim; the returned
    /// handle is notified once the cut is made.
    pub fn arm_claim_cut(&self, node: u64) -> Arc<tokio::sync::Notify> {
        let notify = Arc::new(tokio::sync::Notify::new());
        *self.claim_cut.lock().unwrap() = Some((node, notify.clone()));
        notify
    }

    /// Disarm a claim cut that never landed (`FaultKind::CutS3OnClaim`
    /// gave up waiting): a claim that comes later must not cut the node from
    /// S3 for good, with nobody left to heal it.
    pub fn disarm_claim_cut(&self) {
        *self.claim_cut.lock().unwrap() = None;
    }

    /// Install the tap on the lease object (the oracles' plumbing).
    pub fn set_lease_hook(&self, hook: LeaseHook) {
        *self.lease_hook.lock().unwrap() = Some(hook);
    }

    /// The lease body in the bucket right before a put to `location`, when
    /// it is the lease object and a tap is installed (read synchronously:
    /// the in-memory store does not wait, so nothing lands in between).
    fn lease_before(&self, location: &Path) -> Option<Option<replicix_objcas::Lease>> {
        if location.as_ref() != "leases/p0.json" || self.lease_hook.lock().unwrap().is_none() {
            return None;
        }
        Some(self.peek_lease())
    }

    /// A put that took effect: a log segment goes to the archive index.
    fn put_landed(
        &self,
        node: u64,
        prev: Option<Option<replicix_objcas::Lease>>,
        location: &Path,
        payload: &PutPayload,
    ) {
        if location.as_ref() == "leases/p0.json" {
            let armed = self.claim_cut.lock().unwrap().clone();
            if let Some((who, notify)) = armed {
                let body: bytes::Bytes = payload.clone().into();
                let took = serde_json::from_slice::<replicix_objcas::Lease>(&body)
                    .is_ok_and(|l| l.holder == who);
                // A claim: the writer names itself, and did not hold it before
                // (where the tap shows the body replaced).
                let held = prev
                    .as_ref()
                    .is_some_and(|p| p.as_ref().is_some_and(|p| p.holder == who));
                if node == who && took && !held {
                    *self.claim_cut.lock().unwrap() = None;
                    self.set_cut(who, true);
                    notify.notify_one();
                }
            }
        }
        if let Some(prev) = prev {
            let hook = self.lease_hook.lock().unwrap().clone();
            let body: bytes::Bytes = payload.clone().into();
            if let (Some(hook), Ok(new)) = (
                hook,
                serde_json::from_slice::<replicix_objcas::Lease>(&body),
            ) {
                if let Some(old) = &prev {
                    if old.holder != new.holder || old.epoch != new.epoch {
                        self.taken_over
                            .lock()
                            .unwrap()
                            .entry((old.holder, old.epoch))
                            .or_insert_with(tokio::time::Instant::now);
                    }
                }
                hook(node, prev, new);
            }
        }
        let name = location.as_ref();
        if let Some(seq) = name
            .strip_prefix("log/p0/")
            .and_then(|n| n.strip_suffix(".zst"))
            .and_then(|n| u64::from_str_radix(n, 16).ok())
        {
            let body: bytes::Bytes = payload.clone().into();
            self.archive.note(seq, &body);
        }
    }

    /// How long ago the tenure `(holder, epoch)` was taken over, if it was.
    pub fn since_takeover(&self, holder: u64, epoch: u64) -> Option<Duration> {
        self.taken_over
            .lock()
            .unwrap()
            .get(&(holder, epoch))
            .map(|t| t.elapsed())
    }

    pub fn handle(self: &Arc<Self>, node: u64) -> Arc<dyn ObjectStore> {
        Arc::new(NodeStore {
            bucket: self.clone(),
            node,
            reads: SlowReads::default(),
        })
    }

    /// A handle for `node`'s root probe, whose GETs are slower than the
    /// bucket's by `reads`: held up before they are served, and, once
    /// served, held back on their way to the caller (plan 41 D3 review).
    pub fn probe_handle(self: &Arc<Self>, node: u64, reads: SlowReads) -> Arc<dyn ObjectStore> {
        Arc::new(NodeStore {
            bucket: self.clone(),
            node,
            reads,
        })
    }

    /// [`PASSER_BY`] registers in the lease, or withdraws. (The store never
    /// waits, so the CAS can't lose.)
    async fn pass_by(&self, wants: bool) {
        let leases =
            replicix_objcas::LeaseStore::new(self.raw(), "p0", replicix_objcas::LeaseMode::Cas);
        let Ok(Some((lease, tag))) = leases.get().await else {
            return;
        };
        let mut to = lease.clone();
        to.wanted_by.retain(|n| *n != PASSER_BY);
        if wants {
            to = to.wanting(PASSER_BY);
        }
        if to != lease {
            leases.try_swap(&to, &tag).await.expect("nothing between");
        }
    }

    fn draw(&self, (lo, hi): (u64, u64)) -> Option<Duration> {
        if hi == 0 {
            return None;
        }
        let ms = if hi > lo {
            self.rng.lock().unwrap().random_range(lo..=hi)
        } else {
            lo
        };
        Some(Duration::from_millis(ms))
    }

    pub fn script(&self, rule: Rule) {
        self.rules.lock().unwrap().push(rule);
    }

    /// Drop every scripted rule on `op` calls on paths containing
    /// `pattern` from `node` (`FaultKind::S3RuleFor`).
    pub fn unscript(&self, node: Option<u64>, op: OpKind, pattern: &str) {
        self.rules
            .lock()
            .unwrap()
            .retain(|r| !(r.node == node && r.op == op && r.pattern == pattern));
    }

    /// Cut or heal one node's path to the bucket.
    pub fn set_cut(&self, node: u64, cut: bool) {
        self.reach.s3_cut(node, cut);
        let mut set = self.cut.lock().unwrap();
        if cut {
            set.insert(node);
        } else {
            set.remove(&node);
        }
    }

    /// Whether `node`'s path to the bucket is cut.
    pub fn is_cut(&self, node: u64) -> bool {
        self.cut.lock().unwrap().contains(&node)
    }

    pub fn counts(&self) -> Counts {
        *self.counts.lock().unwrap()
    }

    fn latency(&self) -> Duration {
        let (lo, hi) = self.latency;
        let ms = if hi > lo {
            self.rng.lock().unwrap().random_range(lo..=hi)
        } else {
            lo
        };
        Duration::from_millis(ms)
    }

    fn fault_for(&self, node: u64, op: OpKind, path: &Path, body: Option<&[u8]>) -> Option<Fault> {
        {
            let mut counts = self.counts.lock().unwrap();
            match op {
                OpKind::Put => counts.puts += 1,
                OpKind::Get => counts.gets += 1,
                OpKind::List => counts.lists += 1,
            }
        }
        let path = path.as_ref();
        let mut rules = self.rules.lock().unwrap();
        let mut fired = None;
        for rule in rules.iter_mut() {
            if rule.op != op
                || !path.contains(&rule.pattern)
                || rule.node.is_some_and(|n| n != node)
                || (rule.releases_only
                    && !body.is_some_and(|b| {
                        std::str::from_utf8(b).is_ok_and(|b| b.contains("\"released\":true"))
                    }))
            {
                continue;
            }
            rule.seen += 1;
            if fired.is_some() {
                continue;
            }
            let fires = match rule.when {
                When::Nth(k) => rule.seen == k,
                When::From(k) => rule.seen >= k,
                When::Random(p) => self.rng.lock().unwrap().random_bool(p),
            };
            if fires {
                fired = Some(rule.fault);
            }
        }
        fired
    }
}

/// How much slower than the bucket's latency a handle's GETs are (ms, ranges;
/// `(0, 0)`: not at all): `before` is added ahead of the request being served,
/// `reply` holds the response back after it was served. A response carries the
/// state of the serving instant, whatever has happened to the object since,
/// which is what makes the time a read is dated at matter (plan 41 D3).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SlowReads {
    pub before: (u64, u64),
    pub reply: (u64, u64),
}

/// One node's view of the bucket.
pub struct NodeStore {
    bucket: Arc<Bucket>,
    node: u64,
    reads: SlowReads,
}

impl std::fmt::Debug for NodeStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "NodeStore({})", self.node)
    }
}

impl std::fmt::Display for NodeStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "NodeStore({})", self.node)
    }
}

impl NodeStore {
    /// The request leaves for S3 and its caller gives up: it is applied
    /// `after_ms` later if its precondition still holds then, and the node's
    /// path is cut meanwhile for `cut_ms` when asked.
    fn apply_later(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
        after_ms: u64,
        cut_ms: Option<u64>,
    ) {
        let bucket = self.bucket.clone();
        let node = self.node;
        let location = location.clone();
        if let Some(cut_ms) = cut_ms {
            bucket.set_cut(node, true);
            let bucket = bucket.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(cut_ms)).await;
                bucket.set_cut(node, false);
            });
        }
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(after_ms)).await;
            // Late delivery: the node's path may be cut by now, the request
            // is already in S3's hands. It applies only if its precondition
            // (the tag it was built on) still holds.
            let landed = payload.clone();
            let before = bucket.lease_before(&location);
            if bucket
                .inner
                .put_opts(&location, payload, opts)
                .await
                .is_ok()
            {
                bucket.put_landed(node, before, &location, &landed);
            }
        });
    }

    /// [`Fault::SentTwice`]: what the caller sees.
    async fn send_twice(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
        gone_ms: u64,
        max_ms: u64,
    ) -> object_store::Result<PutResult> {
        if matches!(opts.mode, PutMode::Update(_)) {
            let after_ms = self
                .bucket
                .rng
                .lock()
                .unwrap()
                .random_range(gone_ms..=max_ms);
            self.apply_later(location, payload.clone(), opts.clone(), after_ms, None);
            self.bucket.pass_by(true).await;
            let bucket = self.bucket.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(gone_ms)).await;
                bucket.pass_by(false).await;
            });
        }
        let landed = payload.clone();
        let before = self.bucket.lease_before(location);
        let r = self.bucket.inner.put_opts(location, payload, opts).await?;
        self.bucket.put_landed(self.node, before, location, &landed);
        Ok(r)
    }

    async fn admit(
        &self,
        op: OpKind,
        path: &Path,
        body: Option<&[u8]>,
    ) -> object_store::Result<Option<Fault>> {
        tokio::time::sleep(self.bucket.latency()).await;
        if self.bucket.cut.lock().unwrap().contains(&self.node) {
            return Err(unreachable_error());
        }
        Ok(self.bucket.fault_for(self.node, op, path, body))
    }
}

#[async_trait]
impl ObjectStore for NodeStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        let mode = opts.mode.clone();
        let body: bytes::Bytes = payload.clone().into();
        match self.admit(OpKind::Put, location, Some(&body)).await? {
            None => {
                let landed = payload.clone();
                let before = self.bucket.lease_before(location);
                let r = self.bucket.inner.put_opts(location, payload, opts).await?;
                self.bucket.put_landed(self.node, before, location, &landed);
                Ok(r)
            }
            Some(Fault::Status(status)) => Err(s3_error(location.as_ref(), status, &mode)),
            Some(Fault::Timeout) => Err(timeout_error()),
            Some(Fault::AppliedThen(status)) => {
                let landed = payload.clone();
                let before = self.bucket.lease_before(location);
                self.bucket.inner.put_opts(location, payload, opts).await?;
                self.bucket.put_landed(self.node, before, location, &landed);
                Err(s3_error(location.as_ref(), status, &mode))
            }
            Some(Fault::AppliedThenTimeout) => {
                let landed = payload.clone();
                let before = self.bucket.lease_before(location);
                self.bucket.inner.put_opts(location, payload, opts).await?;
                self.bucket.put_landed(self.node, before, location, &landed);
                Err(timeout_error())
            }
            Some(Fault::TimeoutThenApplied { after_ms }) => {
                self.apply_later(location, payload, opts, after_ms, None);
                Err(timeout_error())
            }
            Some(Fault::TimeoutThenAppliedCut { after_ms, cut_ms }) => {
                self.apply_later(location, payload, opts, after_ms, Some(cut_ms));
                Err(timeout_error())
            }
            Some(Fault::TimeoutThenAppliedRand { max_ms, cut_ms }) => {
                let after_ms = self.bucket.rng.lock().unwrap().random_range(0..=max_ms);
                self.apply_later(
                    location,
                    payload,
                    opts,
                    after_ms,
                    (cut_ms > 0).then_some(cut_ms),
                );
                Err(timeout_error())
            }
            Some(Fault::SentTwice { gone_ms, max_ms }) => {
                self.send_twice(location, payload, opts, gone_ms, max_ms)
                    .await
            }
        }
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.bucket.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        // (When the node's handle issued the read: the claim's fresh read is
        // judged by its own transit, plan 46 M0.3.)
        let sent_at = self.bucket.reach.now_ms();
        let reads = if self.reads == SlowReads::default() && location.as_ref() == "leases/p0.json" {
            *self.bucket.lease_reads.lock().unwrap()
        } else if self.reads == SlowReads::default() && location.as_ref().starts_with("inbox/") {
            *self.bucket.inbox_reads.lock().unwrap()
        } else {
            self.reads
        };
        if let Some(d) = self.bucket.draw(reads.before) {
            tokio::time::sleep(d).await;
        }
        match self.admit(OpKind::Get, location, None).await? {
            None
            | Some(Fault::AppliedThen(_))
            | Some(Fault::AppliedThenTimeout)
            | Some(Fault::SentTwice { .. }) => {
                // Served now; the response is on its way back for a while
                // (the object may change meanwhile, the caller sees the
                // state of the serving instant).
                let served_at = self.bucket.reach.now_ms();
                let served = self.bucket.inner.get_opts(location, options).await;
                if let Some(d) = self.bucket.draw(reads.reply) {
                    tokio::time::sleep(d).await;
                }
                // Plan 46 M0.3: the claimant's first sight of a lease body.
                if served.is_ok() && location.as_ref() == "leases/p0.json" {
                    self.bucket.reach.lease_read_sent(
                        self.node,
                        sent_at,
                        served_at,
                        self.bucket.reach.now_ms(),
                    );
                }
                served
            }
            Some(Fault::Status(404)) => Err(object_store::Error::NotFound {
                path: location.to_string(),
                source: Box::new(HttpStatus(404)),
            }),
            Some(Fault::Status(status)) => {
                Err(s3_error(location.as_ref(), status, &PutMode::Overwrite))
            }
            Some(Fault::Timeout)
            | Some(Fault::TimeoutThenApplied { .. })
            | Some(Fault::TimeoutThenAppliedCut { .. })
            | Some(Fault::TimeoutThenAppliedRand { .. }) => Err(timeout_error()),
        }
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.bucket.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let path = prefix.cloned().unwrap_or_else(|| Path::from(""));
        let bucket = self.bucket.clone();
        let node = self.node;
        let inner = self.bucket.inner.clone();
        Box::pin(async_stream_list(bucket, node, path, inner))
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        let path = prefix.cloned().unwrap_or_else(|| Path::from(""));
        match self.admit(OpKind::List, &path, None).await? {
            None
            | Some(Fault::AppliedThen(_))
            | Some(Fault::AppliedThenTimeout)
            | Some(Fault::SentTwice { .. }) => self.bucket.inner.list_with_delimiter(prefix).await,
            Some(Fault::Status(status)) => {
                Err(s3_error(path.as_ref(), status, &PutMode::Overwrite))
            }
            Some(Fault::Timeout)
            | Some(Fault::TimeoutThenApplied { .. })
            | Some(Fault::TimeoutThenAppliedCut { .. })
            | Some(Fault::TimeoutThenAppliedRand { .. }) => Err(timeout_error()),
        }
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.bucket.inner.copy_opts(from, to, options).await
    }
}

/// A LIST as one delayed, faultable request whose page is the backing
/// store's listing.
fn async_stream_list(
    bucket: Arc<Bucket>,
    node: u64,
    prefix: Path,
    inner: Arc<ContentTags>,
) -> impl futures::Stream<Item = object_store::Result<ObjectMeta>> + Send + 'static {
    use futures::StreamExt;
    futures::stream::once(async move {
        tokio::time::sleep(bucket.latency()).await;
        if bucket.cut.lock().unwrap().contains(&node) {
            return vec![Err(unreachable_error())];
        }
        match bucket.fault_for(node, OpKind::List, &prefix, None) {
            Some(Fault::Status(status)) => {
                return vec![Err(s3_error(prefix.as_ref(), status, &PutMode::Overwrite))]
            }
            Some(Fault::Timeout)
            | Some(Fault::TimeoutThenApplied { .. })
            | Some(Fault::TimeoutThenAppliedCut { .. })
            | Some(Fault::TimeoutThenAppliedRand { .. }) => return vec![Err(timeout_error())],
            _ => {}
        }
        inner.list(Some(&prefix)).collect::<Vec<_>>().await
    })
    .flat_map(futures::stream::iter)
}
