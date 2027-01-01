//! ADR-92 (Q-LOCK-KERNEL-BUFFERED): a page dirtied through a shared writable
//! mapping while this node held a file's grant is published only under that
//! grant, or never. Each test runs a view with cluster locks over a fake
//! kernel (`Kernel`): folios dirtied by stores, a whole-file invalidation
//! that writes the dirty ones back through `View::write` as page writebacks
//! (`OpCtx::page_writeback`) on the invalidation thread and drops them, and a
//! flusher that writes back on demand and keeps the folio. The kernel's
//! answer to a refused writeback is the real one (K3): the folio stays clean
//! and uptodate with the refused bytes until something drops it.
use super::durable_ack_tests::holder_fs;
use super::*;
use crate::kernel_inval::KernelInvalidator;
use crate::locks::LockFlush;
use crate::view::lock_gate::Waiter;
use constellation_fs_core::types::ROOT_INO;
use constellation_meta::locks::{EndHeld, GrantId, HeldGrant, LocalLock, LocalOutcome, LockMode};
use constellation_vfs::{
    Blocking, Caller, FrontendEvents, Invalidation, LaunderPurpose, Laundered, OpCtx, OpKind, Vfs,
    WriteData,
};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering as O};
use std::time::{Duration, Instant};

const GF: GrantId = GrantId { node: 9, seq: 1 };
const GG: GrantId = GrantId { node: 9, seq: 2 };
const GH: GrantId = GrantId { node: 9, seq: 3 };
const PAGE: u64 = 4096;
const HOLDER: u64 = 5;

/// How long a test waits for something another thread does.
const WAIT: Duration = Duration::from_secs(60);

fn wait_for(what: &str, mut done: impl FnMut() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(start.elapsed() < WAIT, "timed out waiting for {what}");
        std::thread::yield_now();
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Delivery {
    Deliver,
    Never,
}

/// Run by a launder with its ordinal, before it walks.
type LaunderHook = Box<dyn Fn(usize) + Send + Sync>;
type PageHook = Box<dyn Fn(u64) + Send + Sync>;

struct Folio {
    bytes: Vec<u8>,
    dirty: bool,
    /// Clean, holding bytes a writeback of it was refused for.
    refused: bool,
}

/// The kernel's page cache of the file, and its half of the frontend.
struct Kernel {
    view: std::sync::Mutex<Option<std::sync::Weak<View>>>,
    folios: std::sync::Mutex<BTreeMap<u64, Folio>>,
    delivery: std::sync::Mutex<Delivery>,
    /// What each `launder` was asked, in order.
    calls: std::sync::Mutex<Vec<LaunderPurpose>>,
    /// Write handles the sink's page-cache table knows of.
    handles: AtomicU32,
    /// Whole-file invalidations written (a `Clean` answer writes none).
    inval_writes: AtomicUsize,
    /// Plain `invalidate` batches (a lock grant's, a discard's).
    plain: AtomicUsize,
    /// Run by every launder before it walks (the test's turn on the file).
    on_launder: std::sync::Mutex<Option<LaunderHook>>,
    /// Run by a delivered launder after it walked, before it answers.
    after_launder: std::sync::Mutex<Option<LaunderHook>>,
    /// Run by the walk before it writes a page back, with the page's offset:
    /// the kernel waiting for the page's folio lock.
    before_page: std::sync::Mutex<Option<PageHook>>,
}

impl Kernel {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            view: std::sync::Mutex::new(None),
            folios: std::sync::Mutex::new(BTreeMap::new()),
            delivery: std::sync::Mutex::new(Delivery::Deliver),
            calls: std::sync::Mutex::new(Vec::new()),
            handles: AtomicU32::new(0),
            inval_writes: AtomicUsize::new(0),
            plain: AtomicUsize::new(0),
            on_launder: std::sync::Mutex::new(None),
            after_launder: std::sync::Mutex::new(None),
            before_page: std::sync::Mutex::new(None),
        })
    }

    fn view(&self) -> Arc<View> {
        self.view
            .lock()
            .unwrap()
            .as_ref()
            .and_then(std::sync::Weak::upgrade)
            .expect("the view is alive")
    }

    /// A store through the mapping: the page is faulted in from what a read
    /// answers, the bytes land, the folio is dirty.
    fn store(&self, ino: Ino, off: u64, bytes: &[u8]) {
        let page = off / PAGE * PAGE;
        let fault = self.folios.lock().unwrap().contains_key(&page).not();
        let current = if fault {
            Some(
                self.view()
                    .do_read(ino, page, PAGE)
                    .expect("fault in the page"),
            )
        } else {
            None
        };
        let mut folios = self.folios.lock().unwrap();
        let folio = folios.entry(page).or_insert_with(|| {
            let mut bytes = vec![0u8; PAGE as usize];
            if let Some(read) = &current {
                let got = read.contiguous().unwrap();
                bytes[..got.len()].copy_from_slice(&got);
            }
            Folio {
                bytes,
                dirty: false,
                refused: false,
            }
        });
        let at = (off - page) as usize;
        folio.bytes[at..at + bytes.len()].copy_from_slice(bytes);
        folio.dirty = true;
    }

    fn writeback(&self, ino: Ino, page: u64, bytes: Vec<u8>) -> Result<(), Code> {
        let view = self.view();
        // Any process: a page writeback names no lock owner.
        let caller = Caller::new(0, 0, Some(4242));
        Blocking::run(|r| {
            view.write(
                &OpCtx::new(OpKind::Write, &caller).with_page_writeback(true),
                ino,
                constellation_vfs::Fh(1),
                page,
                WriteData::Shared(bytes::Bytes::from(bytes)),
                OpenFlags::WRITE,
                r,
            )
        })
        .map(|_| ())
        .map_err(|e| e.code())
    }

    /// The kernel's flusher: dirty folios written back, kept clean; a
    /// refused one stays with its bytes (K3). Returns the answers, by page.
    fn flusher(&self, ino: Ino) -> Vec<(u64, Result<(), Code>)> {
        // A folio is clean from the moment its writeback starts (the kernel
        // clears the dirty bit before it calls the daemon): an invalidation
        // walk the daemon's refusal queues must not write the same bytes
        // back a second time.
        let pages: Vec<u64> = self
            .folios
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, f)| f.dirty)
            .map(|(p, _)| *p)
            .collect();
        let mut out = Vec::new();
        for page in pages {
            let bytes = {
                let mut folios = self.folios.lock().unwrap();
                match folios.get_mut(&page).filter(|f| f.dirty) {
                    Some(f) => {
                        f.dirty = false;
                        f.bytes.clone()
                    }
                    None => continue,
                }
            };
            let r = self.writeback(ino, page, bytes);
            let mut folios = self.folios.lock().unwrap();
            if let Some(f) = folios.get_mut(&page) {
                f.refused = r.is_err();
            }
            out.push((page, r));
        }
        out
    }

    /// `invalidate_inode_pages2_range` over the whole file: each folio in
    /// turn is written back when dirty (through the daemon) and dropped.
    fn walk(&self, ino: Ino) {
        let pages: Vec<u64> = self.folios.lock().unwrap().keys().copied().collect();
        for page in pages {
            if let Some(hook) = self.before_page.lock().unwrap().as_ref() {
                hook(page);
            }
            let dirty = self
                .folios
                .lock()
                .unwrap()
                .get(&page)
                .filter(|f| f.dirty)
                .map(|f| f.bytes.clone());
            if let Some(bytes) = dirty {
                // Launder: a refusal is the folio's to forget, as the kernel
                // drops it either way.
                let _ = self.writeback(ino, page, bytes);
            }
            self.folios.lock().unwrap().remove(&page);
        }
    }

    fn dirty_pages(&self) -> Vec<u64> {
        self.folios
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, f)| f.dirty)
            .map(|(p, _)| *p)
            .collect()
    }

    fn folio_count(&self) -> usize {
        self.folios.lock().unwrap().len()
    }

    fn refused_folios(&self) -> usize {
        self.folios
            .lock()
            .unwrap()
            .values()
            .filter(|f| f.refused)
            .count()
    }

    fn deliver(&self, d: Delivery) {
        *self.delivery.lock().unwrap() = d;
    }

    fn calls(&self) -> Vec<LaunderPurpose> {
        self.calls.lock().unwrap().clone()
    }
}

trait NotExt {
    fn not(self) -> bool;
}

impl NotExt for bool {
    fn not(self) -> bool {
        !self
    }
}

impl FrontendEvents for Kernel {
    fn invalidate(&self, batch: &[Invalidation]) {
        for inv in batch {
            if let Invalidation::Data {
                ino, range: None, ..
            } = inv
            {
                // A kernel that cannot be reached writes nothing back.
                if *self.delivery.lock().unwrap() == Delivery::Never {
                    continue;
                }
                self.plain.fetch_add(1, O::SeqCst);
                self.walk(*ino);
            }
        }
    }

    fn launder(&self, ino: Ino, purpose: LaunderPurpose) -> Laundered {
        let n = {
            let mut calls = self.calls.lock().unwrap();
            calls.push(purpose);
            calls.len()
        };
        if let Some(hook) = self.on_launder.lock().unwrap().as_ref() {
            hook(n);
        }
        if purpose == LaunderPurpose::Release && self.handles.load(O::SeqCst) == 0 {
            return Laundered::Clean;
        }
        if *self.delivery.lock().unwrap() == Delivery::Never {
            return Laundered::NotDelivered;
        }
        self.inval_writes.fetch_add(1, O::SeqCst);
        self.walk(ino);
        if let Some(hook) = self.after_launder.lock().unwrap().as_ref() {
            hook(n);
        }
        Laundered::Delivered
    }
}

struct Env {
    fs: Arc<View>,
    meta: Arc<Meta>,
    kernel: Arc<Kernel>,
    inval: KernelInvalidator,
    file: Ino,
    _dir: tempfile::TempDir,
    _locks_core: tokio::sync::mpsc::UnboundedReceiver<SyncRequest>,
}

fn env() -> Env {
    env_with(true, None)
}

fn env_staging(limit: Option<u64>) -> Env {
    env_with(true, limit)
}

/// `cluster`: `--locks cluster` (else the view has no cluster locks).
/// `staging`: the view's own staging limit (`ViewQos::max_staging_bytes`).
fn env_with(cluster: bool, staging: Option<u64>) -> Env {
    let meta = Arc::new(Meta::open_in_memory().unwrap());
    let (mut fs, dir, core) = holder_fs(meta.clone(), false);
    let inval = KernelInvalidator::start_with(Duration::from_millis(600));
    let (tx, locks_core) = tokio::sync::mpsc::unbounded_channel();
    if cluster {
        fs.sync.as_mut().unwrap().locks = Some(Arc::new(crate::locks::ClusterLocks {
            meta: meta.clone(),
            tx,
            inval: Some(inval.inodes()),
            lineage: Default::default(),
            owner_wait_max: Duration::from_millis(100),
            poll_hint: Duration::from_millis(50),
            waits: Default::default(),
            orphans: Default::default(),
            kq: Default::default(),
        }));
        fs.caps.cluster_locks = true;
    }
    fs.inflight = inval.inflight();
    fs.admission = admission::Admission::new(
        &ViewQos {
            max_staging_bytes: staging,
            ..Default::default()
        },
        &fs.staging_budget,
    );
    let file = meta.create(ROOT_INO, "f", 0o644, 0, 0).unwrap().ino;
    let fs = Arc::new(fs);
    let kernel = Kernel::new();
    *kernel.view.lock().unwrap() = Some(Arc::downgrade(&fs));
    inval.register(1, kernel.clone(), ROOT_INO);
    answer_core(core);
    Env {
        fs,
        meta,
        kernel,
        inval,
        file,
        _dir: dir,
        _locks_core: locks_core,
    }
}

/// The core's side: the publication's drains and barriers are answered.
fn answer_core(mut core: tokio::sync::mpsc::UnboundedReceiver<SyncRequest>) {
    std::thread::spawn(move || {
        while let Some(req) = core.blocking_recv() {
            match req {
                SyncRequest::DrainInode { reply, .. } => {
                    let _ = reply.send(Ok(()));
                }
                SyncRequest::Barrier { reply, .. } => {
                    let _ = reply.send(Ok(()));
                }
                SyncRequest::Recall { reply, .. } => {
                    let _ = reply.send(());
                }
                _ => {}
            }
        }
    });
}

impl Env {
    fn locks(&self) -> &constellation_meta::locks::LockTables {
        self.meta.locks()
    }

    fn cluster(&self) -> Arc<crate::locks::ClusterLocks> {
        self.fs.cluster_locks().expect("cluster locks").clone()
    }

    /// `id` held here on the file, recalled (a release is under way).
    fn hold(&self, id: GrantId, ms: u64) {
        self.hold_on(self.file, id, ms, true)
    }

    /// A grant that no other node waits for: any program here may lock under it.
    fn grant(&self, id: GrantId) {
        self.hold_on(self.file, id, 60_000, false)
    }

    fn hold_on(&self, file: Ino, id: GrantId, ms: u64, recalled: bool) {
        let now = crate::locks::now().honour;
        let until = now.plus(ms);
        self.locks().install_held(
            file,
            HeldGrant {
                id,
                mode: LockMode::Exclusive,
                until,
                renew_at: until,
                owner: 9,
                recalled,
                position: constellation_meta::Position::ZERO,
                renewing: None,
                releasing: recalled,
                first_use: false,
                idle_since: None,
                installed: now,
                lapsing: None,
                written: false,
                route: None,
                turns: 0,
                laundered: None,
                relaunders: 0,
            },
        );
    }

    fn lock(&self, owner: u64) {
        assert_eq!(
            self.locks().local_set(
                self.file,
                LocalLock {
                    owner,
                    pid: 0,
                    pid_start: 0,
                    write: true,
                    start: 0,
                    end: u64::MAX,
                },
                crate::locks::now(),
            ),
            LocalOutcome::Done
        );
    }

    fn unlock(&self, owner: u64) {
        let _ = self
            .locks()
            .local_unlock(self.file, owner, 0, u64::MAX, crate::locks::now());
    }

    /// One local turn: lock, unlock.
    fn turn(&self) {
        self.lock(HOLDER);
        self.unlock(HOLDER);
    }

    /// The kernel has been told of everything queued so far: a turn's
    /// invalidation walk would otherwise run on the invalidator thread at
    /// any later point, under load inside a test's writeback window.
    fn settle(&self) {
        assert!(
            self.inval.wait_idle(Duration::from_secs(30)),
            "the invalidator went idle"
        );
    }

    /// A `write(2)`.
    fn write(&self, off: u64, data: &[u8]) {
        assert_eq!(
            self.fs.do_write(self.file, off, data),
            Ok(data.len() as u32)
        );
    }

    fn release(&self) -> crate::locks::LockFlushOutcome {
        self.fs.flush_for_lock(self.file, GF)
    }

    fn publish(&self) {
        self.fs.flush_inode(self.file, true).expect("flush");
        self.fs.drain_inode(self.file).expect("drain");
    }

    /// What a read answers.
    fn content(&self, off: u64, len: u64) -> Vec<u8> {
        let mut out = self
            .fs
            .do_read(self.file, off, len)
            .expect("read")
            .contiguous()
            .unwrap()
            .into_owned();
        out.resize(len as usize, 0);
        out
    }

    fn kq(&self) -> bool {
        self.locks().kq_has(self.file)
    }

    fn lapse(&self, id: GrantId) {
        assert!(self.locks().drop_held(self.file, id), "the grant was held");
    }

    /// The fence a close takes: the taint is consumed.
    fn consume_taint(&self) {
        let _ = self
            .locks()
            .take_discard(self.file, crate::locks::now(), false);
    }
}

// ---------------------------------------------------------------- engine

/// K1: a grant lapsed, its taint consumed by a close; the kernel's flusher
/// writes the dirty page back afterwards: refused, nothing committed.
#[test]
fn k1_a_late_writeback_after_a_lapse_is_refused_and_nothing_is_committed() {
    let e = env();
    e.hold(GF, 20_000);
    e.turn();
    e.kernel.store(e.file, 0, b"late");
    e.lapse(GF);
    assert!(e.kq(), "the lapse quarantines the file");
    e.consume_taint();
    let answers = e.kernel.flusher(e.file);
    assert_eq!(answers.len(), 1, "one dirty page was written back");
    assert_eq!(answers[0].1, Err(Code::Io), "refused");
    e.publish();
    assert_eq!(e.content(0, 4), vec![0u8; 4], "nothing of it was committed");
    assert_eq!(e.locks().stats().writeback_refused, 1);
}

/// K2: the lapsed grant's file was granted here to another owner (GG): the
/// late writeback is refused before it stages anything, and what the new
/// holder wrote with `write(2)` survives.
#[test]
fn k2_a_refused_writeback_stages_nothing_and_leaves_other_staged_writes() {
    let e = env();
    e.hold(GF, 20_000);
    e.turn();
    e.kernel.store(e.file, 0, b"late");
    e.lapse(GF);
    e.consume_taint();
    e.hold(GG, 20_000);
    e.write(100, b"new holder");
    let answers = e.kernel.flusher(e.file);
    assert_eq!(answers[0].1, Err(Code::Io));
    e.publish();
    assert_eq!(
        e.content(100, 10),
        b"new holder".to_vec(),
        "the new holder's staged write(2) was not discarded with the refusal"
    );
    assert_eq!(e.content(0, 4), vec![0u8; 4]);
}

/// K3: a release writes the dirty page back under the grant: the commit
/// carries the mapping's bytes, and nothing is dirty after the end.
#[test]
fn k3_a_release_launders_the_mapping_under_the_grant_and_publishes_it() {
    let e = env();
    e.hold(GF, 20_000);
    e.kernel.handles.store(1, O::SeqCst);
    e.turn();
    e.kernel.store(e.file, 0, b"A");
    let out = e.release();
    assert!(out.ok, "the flush published");
    assert_eq!(out.kernel, constellation_authority::KernelState::Clean);
    assert_eq!(e.content(0, 1), b"A".to_vec(), "published under the grant");
    assert!(e.kernel.dirty_pages().is_empty(), "nothing dirty after");
    assert_eq!(e.kernel.folio_count(), 0, "every page dropped");
    assert_eq!(e.locks().end_release(e.file, GF), EndHeld::Ended);
    assert!(!e.kq());
}

/// K4: the kernel's launder is never delivered while the grant is held: the
/// data the grant covers is published, and the release ends with the file
/// quarantined, its writebacks refused.
#[test]
fn k4_an_undelivered_launder_publishes_under_the_grant_and_quarantines() {
    let e = env();
    e.hold(GF, 20_000);
    e.kernel.handles.store(1, O::SeqCst);
    e.kernel.deliver(Delivery::Never);
    e.turn();
    e.write(0, b"W");
    e.kernel.store(e.file, 8, b"A");
    let out = e.release();
    assert!(out.ok, "write(2) data is published for a kernel failure");
    assert_eq!(
        out.kernel,
        constellation_authority::KernelState::Unlaundered
    );
    assert_eq!(e.content(0, 1), b"W".to_vec());
    assert_eq!(e.locks().end_release_kq(e.file, GF), EndHeld::Ended);
    assert!(e.kq());
    let answers = e.kernel.flusher(e.file);
    assert_eq!(
        answers[0].1,
        Err(Code::Io),
        "the mapping's bytes are refused"
    );
    e.publish();
    assert_eq!(e.content(8, 1), vec![0u8], "never published");
}

/// K5: a local turn between the mark and the end: the release launders again
/// (the second launder under the same grant), and the late store is
/// published too.
#[test]
fn k5_a_turn_after_the_launder_launders_again() {
    let e = env();
    e.hold(GF, 20_000);
    e.kernel.handles.store(1, O::SeqCst);
    e.turn();
    e.kernel.store(e.file, 0, b"A");
    let (meta, file) = (e.meta.clone(), e.file);
    *e.kernel.on_launder.lock().unwrap() = Some(Box::new(move |n| {
        if n == 1 {
            // Between the mark and the end: a local turn began under the
            // grant (the table admits none under a recalled grant, so the
            // test counts it as the insert would).
            meta.locks().note_turn_for_tests(file);
        }
    }));
    let first = e.release();
    assert!(first.ok);
    assert_eq!(
        e.locks().end_release(e.file, GF),
        EndHeld::Relaunder,
        "the turn voided the confirmed launder"
    );
    e.kernel.store(e.file, 16, b"B");
    let second = e.release();
    assert!(second.ok);
    assert_eq!(e.locks().end_release(e.file, GF), EndHeld::Ended);
    assert_eq!(e.content(0, 1), b"A".to_vec());
    assert_eq!(e.content(16, 1), b"B".to_vec(), "the second launder's page");
    assert_eq!(e.kernel.calls().len(), 2);
}

/// K6: `--locks off` (no cluster locks): a page writeback is accepted as
/// before and nothing launders.
#[test]
fn k6_without_cluster_locks_a_writeback_is_accepted_and_nothing_launders() {
    let e = env_with(false, None);
    // A quarantine in the table (a handover of a cluster-locks daemon) is not
    // consulted without cluster locks.
    e.locks().kq_seed_handover(e.file, 1);
    e.kernel.store(e.file, 0, b"plain");
    let answers = e.kernel.flusher(e.file);
    assert_eq!(answers.len(), 1);
    assert_eq!(answers[0].1, Ok(()));
    e.publish();
    assert_eq!(e.content(0, 5), b"plain".to_vec());
    assert!(e.kernel.calls().is_empty(), "launder() is never called");
}

/// K7: a release of a file with no write handle is `Clean` and writes no
/// invalidation.
#[test]
fn k7_a_release_with_no_write_handle_writes_no_invalidation() {
    let e = env();
    e.hold(GF, 20_000);
    e.turn();
    e.write(0, b"x");
    let out = e.release();
    assert!(out.ok);
    assert_eq!(out.kernel, constellation_authority::KernelState::Clean);
    assert_eq!(e.kernel.calls(), vec![LaunderPurpose::Release]);
    assert_eq!(e.kernel.inval_writes.load(O::SeqCst), 0, "no INVAL written");
    assert_eq!(e.locks().end_release(e.file, GF), EndHeld::Ended);
}

/// K8: the quarantine of a file whose fenced owner still has its lock is not
/// cleared; after the unlock a delivered whole-file invalidation clears it,
/// the refused folio is dropped and the next writeback is accepted.
#[test]
fn k8_a_clear_waits_for_the_captured_owner_then_drops_the_refused_folio() {
    let e = env();
    e.hold(GF, 20_000);
    e.lock(HOLDER);
    // The grant lapses under the owner's lock.
    e.lapse(GF);
    assert!(matches!(
        e.locks().take_discard(e.file, crate::locks::now(), false),
        constellation_meta::locks::Discard::Discard { .. }
    ));
    assert!(e.kq() && e.locks().captured_on(e.file));
    e.kernel.store(e.file, 0, b"x");
    assert_eq!(e.kernel.flusher(e.file)[0].1, Err(Code::Io));
    assert_eq!(
        e.kernel.refused_folios(),
        1,
        "clean, with the refused bytes"
    );
    e.cluster().kq_kick(e.file);
    // The job is looked at and let go (nothing to wait for: its precondition
    // fails), not run.
    wait_for("the job to be looked at", || {
        e.cluster().kq.jobs().is_empty()
    });
    assert!(
        !e.kernel.calls().contains(&LaunderPurpose::Clear),
        "a captured owner: no clear job runs"
    );
    assert!(e.kq());
    // The owner's close: its lock goes, the clear runs.
    let _ = e.cluster().drop_owner(e.file, HOLDER);
    wait_for("the quarantine to clear", || !e.kq());
    assert_eq!(e.kernel.calls(), vec![LaunderPurpose::Clear]);
    assert_eq!(
        e.kernel.refused_folios(),
        0,
        "the refused folio was dropped"
    );
    e.kernel.store(e.file, 0, b"y");
    assert_eq!(e.kernel.flusher(e.file)[0].1, Ok(()), "accepted again");
}

/// K9: a lapse between the quarantine check and the staging: the bytes are
/// discarded and refused (the check after the write sees the change).
#[test]
fn k9_a_lapse_between_the_check_and_the_staging_discards_the_writeback() {
    let e = env();
    e.hold(GF, 20_000);
    e.turn();
    e.kernel.store(e.file, 0, b"race");
    let (meta, file) = (e.meta.clone(), e.file);
    *e.fs.writeback_window.lock().unwrap() = Some(Box::new(move || {
        assert!(meta.locks().drop_held(file, GF));
    }));
    let answers = e.kernel.flusher(e.file);
    assert_eq!(answers[0].1, Err(Code::Io));
    *e.fs.writeback_window.lock().unwrap() = None;
    e.consume_taint();
    e.publish();
    assert_eq!(e.content(0, 4), vec![0u8; 4], "nothing was committed");
    assert_eq!(e.locks().stats().kq_race_discards, 1);
}

/// K31: the grant ends between the check and the staging, and a publication that
/// waits for the file's operation lock has it as soon as the bytes are staged: they
/// carry no grant any more, and would be committed as if none had been needed.
#[test]
fn k31_a_publication_right_after_a_late_writeback_does_not_commit_it() {
    let e = env();
    e.hold(GF, 20_000);
    e.turn();
    e.settle();
    e.kernel.store(e.file, 0, b"race");
    let told = e.locks().error_seq(e.file);
    let (meta, file) = (e.meta.clone(), e.file);
    *e.fs.writeback_window.lock().unwrap() = Some(Box::new(move || {
        assert!(meta.locks().drop_held(file, GF));
    }));
    let fs = Arc::downgrade(&e.fs);
    *e.fs.writeback_staged.lock().unwrap() = Some(Box::new(move || {
        let _ = fs.upgrade().unwrap().flush_inode(file, true);
    }));
    let answers = e.kernel.flusher(e.file);
    *e.fs.writeback_window.lock().unwrap() = None;
    *e.fs.writeback_staged.lock().unwrap() = None;
    assert_eq!(answers[0].1, Err(Code::Io));
    assert_ne!(
        e.locks().error_seq(e.file),
        told,
        "`fsync` and `close` tell"
    );
    assert_eq!(
        e.meta.getattr(e.file).unwrap().unwrap().size,
        0,
        "nothing was committed"
    );
}

/// What changes a file's bytes, but for a page's writeback.
#[derive(Clone, Copy, Debug)]
enum Change {
    Write,
    Truncate,
    Allocate,
    Copy,
}

const CHANGES: [Change; 4] = [
    Change::Write,
    Change::Truncate,
    Change::Allocate,
    Change::Copy,
];

impl Env {
    /// `change` of the file by a program with the lock owner `owner`. Returns once
    /// it is past its fence; the caller holds the file's operation lock, and a grant.
    fn begin_change(
        &self,
        change: Change,
        owner: Option<u64>,
    ) -> std::thread::JoinHandle<Result<(), Code>> {
        use constellation_vfs::{CopyFlags, FallocateMode, OpenOwner, SetAttr};
        let caller = Caller::new(0, 0, Some(777));
        let from = self.meta.create(ROOT_INO, "from", 0o644, 0, 0).unwrap().ino;
        self.fs.do_write(from, 0, b"copy").unwrap();
        self.fs.flush_inode(from, true).unwrap();
        let open = |ino, flags| {
            let cx = OpCtx::new(OpKind::Open, &caller);
            let opened = Blocking::run(|r| self.fs.open(&cx, ino, flags, OpenOwner::NONE, r));
            opened.expect("open").fh
        };
        let source = open(from, OpenFlags::READ);
        let fh = open(self.file, OpenFlags::READ | OpenFlags::WRITE);
        let written = || self.locks().held(self.file).expect("held").written;
        assert!(!written());
        let (fs, file) = (self.fs.clone(), self.file);
        let changed = std::thread::spawn(move || {
            let caller = Caller::new(0, 0, Some(777));
            let cx = |kind| OpCtx {
                lock_owner: owner,
                ..OpCtx::new(kind, &caller)
            };
            let len = 4;
            match change {
                Change::Write => Blocking::run(|r| {
                    let data = WriteData::Shared(bytes::Bytes::from_static(b"late"));
                    fs.write(&cx(OpKind::Write), file, fh, 0, data, OpenFlags::WRITE, r)
                })
                .map(drop),
                Change::Truncate => Blocking::run(|r| {
                    let set = SetAttr {
                        size: Some(len),
                        ..SetAttr::default()
                    };
                    fs.setattr(&cx(OpKind::Setattr), file, Some(fh), &set, r)
                })
                .map(drop),
                Change::Allocate => Blocking::run(|r| {
                    let mode = FallocateMode::empty();
                    fs.fallocate(&cx(OpKind::Fallocate), file, fh, 0, len, mode, r)
                }),
                Change::Copy => Blocking::run(|r| {
                    let (cx, none) = (cx(OpKind::CopyFileRange), CopyFlags::default());
                    fs.copy_file_range(&cx, from, source, 0, file, fh, 0, len, none, r)
                })
                .map(drop),
            }
            .map_err(|error| error.code())
        });
        wait_for("the change to be past its fence", written);
        changed
    }
}

/// K32: a write, truncate, allocation or copy is past its fence and waits for the
/// file's operation lock while the grant ends, and so does another program's `fsync`
/// past its own fence. The change is refused: staged without a grant, that `fsync`
/// would commit it over what the next holder wrote.
#[test]
fn k32_a_change_that_outlives_its_grant_before_it_is_staged_is_refused() {
    use constellation_vfs::{Durability, Fh};
    for change in CHANGES {
        let e = env();
        e.hold(GF, 60_000);
        e.turn();
        e.settle();
        let op = e.fs.inode_ops.lock(e.file);
        let changed = e.begin_change(change, None);
        let (fs, file) = (e.fs.clone(), e.file);
        let synced = std::thread::spawn(move || {
            let caller = Caller::new(0, 0, Some(778));
            let cx = OpCtx::new(OpKind::Fsync, &caller);
            Blocking::run(|r| fs.fsync(&cx, file, Fh(4), Durability::Configured, r))
                .map_err(|error| error.code())
        });
        // (It shows nowhere that it waits for the lock: too early, it finds the
        // grant ended, which proves less.)
        std::thread::sleep(Duration::from_millis(200));
        assert!(e.locks().drop_held(e.file, GF));
        drop(op);
        assert_eq!(changed.join().unwrap(), Err(Code::Io), "{change:?}");
        let _ = synced.join().unwrap();
        assert_eq!(e.fs.flush_inode(e.file, true), Ok(()), "{change:?}");
        let size = e.meta.getattr(e.file).unwrap().unwrap().size;
        assert_eq!(size, 0, "{change:?} was committed");
    }
}

/// K34: as K32, by a program that holds a lock. Before its change has the operation
/// lock, a second program here asks for a lock on another range: that discards what
/// the lost grant left, and brings a new grant. The change is not the new grant's:
/// another node may have held the first program's range in between. What the second
/// program writes is.
#[test]
fn k34_a_change_under_a_lost_lock_is_not_staged_under_the_files_next_grant() {
    const SECOND: u64 = 6;
    let lock = |e: &Env, owner, start| {
        let lock = LocalLock {
            owner,
            pid: 0,
            pid_start: 0,
            write: true,
            start,
            end: start + 99,
        };
        let done = e.locks().local_set(e.file, lock, crate::locks::now());
        assert_eq!(done, LocalOutcome::Done);
    };
    // The second program writes before the first one's change is staged, or after;
    // or it has unlocked by then, and the grant is held for no lock.
    let orders = |change| [(false, false), (true, false), (false, true)].map(|o| (change, o));
    for (change, (before, unlocked)) in CHANGES.into_iter().flat_map(orders) {
        let e = env();
        e.grant(GF);
        lock(&e, HOLDER, 0);
        e.settle();
        let op = e.fs.inode_ops.lock(e.file);
        let changed = e.begin_change(change, Some(HOLDER));
        assert!(e.locks().drop_held(e.file, GF));
        // (What `setlk` does; this thread has the operation lock already.)
        let mut w = lock_gate::Waiter::cancel(None);
        assert_eq!(e.fs.lock_discard_tainted(e.file, &mut w), Ok(()));
        e.grant(GG);
        lock(&e, SECOND, 100);
        if before {
            e.write(100, b"second");
        }
        if unlocked {
            e.unlock(SECOND);
        }
        drop(op);
        assert_eq!(changed.join().unwrap(), Err(Code::Io), "{change:?}");
        assert_eq!(e.fs.flush_inode(e.file, true), Ok(()), "{change:?}");
        let size = || e.meta.getattr(e.file).unwrap().unwrap().size;
        assert_eq!(size(), if before { 106 } else { 0 }, "{change:?}");
        assert_eq!(e.content(0, 4), [0; 4], "{change:?} was committed");
        // The second program's own write is not refused.
        let caller = Caller::new(0, 0, Some(778));
        let cx = OpCtx {
            lock_owner: Some(SECOND),
            ..OpCtx::new(OpKind::Write, &caller)
        };
        let data = WriteData::Shared(bytes::Bytes::from_static(b"second"));
        let fh = constellation_vfs::Fh(9);
        let wrote = Blocking::run(|r| e.fs.write(&cx, e.file, fh, 100, data, OpenFlags::WRITE, r));
        assert_eq!(wrote.map_err(|error| error.code()), Ok(6), "{change:?}");
        assert_eq!(e.fs.flush_inode(e.file, true), Ok(()), "{change:?}");
        assert_eq!(size(), 106, "{change:?}");
    }
}

/// K35: a truncate that the sequencer decides carries the token of the grant it
/// began under, not of one that came while it had no lock here.
#[test]
fn k35_a_truncate_on_its_way_to_the_sequencer_does_not_take_the_next_grant() {
    let e = env();
    e.grant(GF);
    e.lock(HOLDER);
    let l = e.fs.cluster_locks().expect("cluster locks").clone();
    let _scope = l.tag_scope(None, Some(HOLDER), None);
    let op = e.fs.inode_ops.lock(e.file);
    let truncating = e.fs.begin_truncate(e.file, 4).expect("begun");
    assert!(truncating.is_some());
    drop(op);
    assert!(e.locks().drop_held(e.file, GF));
    e.locks().take_discard(e.file, crate::locks::now(), false);
    e.grant(GG);
    let tag = crate::locks::current_tag_for(|| vec![e.file]);
    if let Ok(tag) = tag {
        assert!(!tag.is_empty());
        assert!(tag.0.iter().all(|token| token.grant != GG), "{tag:?}");
    }
}

/// K33: the other side of K32. What a program without a lock writes is staged and
/// committed, whatever grants came and went on the file before the write began, and
/// also when the file's grant is released, or another file's is lost, between the
/// write's fence and its staging.
#[test]
fn k33_a_write_without_a_lock_is_not_refused_for_a_grant_that_ended() {
    use constellation_vfs::{Durability, Fh};
    #[derive(Clone, Copy, Debug)]
    enum Before {
        NoGrant,
        Released,
        Lost,
        LostAndTakenAgain,
        ReleasedWhileItWaits,
        AnotherFilesLostWhileItWaits,
    }
    use Before::*;
    for before in [
        NoGrant,
        Released,
        Lost,
        LostAndTakenAgain,
        ReleasedWhileItWaits,
        AnotherFilesLostWhileItWaits,
    ] {
        let e = env();
        if !matches!(before, NoGrant) {
            e.hold(GF, 60_000);
            e.turn();
            e.settle();
        }
        let release = || {
            assert_eq!(e.locks().end_release_laundered(e.file, GF), EndHeld::Ended);
        };
        match before {
            NoGrant | ReleasedWhileItWaits | AnotherFilesLostWhileItWaits => {}
            Released => release(),
            Lost => assert!(e.locks().drop_held(e.file, GF)),
            LostAndTakenAgain => {
                assert!(e.locks().drop_held(e.file, GF));
                e.hold(GG, 60_000);
            }
        }
        let other = e.meta.create(ROOT_INO, "other", 0o644, 0, 0).unwrap().ino;
        e.hold_on(other, GH, 60_000, true);
        let op = e.fs.inode_ops.lock(e.file);
        let (fs, file) = (e.fs.clone(), e.file);
        let written = std::thread::spawn(move || {
            let caller = Caller::new(0, 0, Some(777));
            let cx = OpCtx::new(OpKind::Write, &caller);
            let data = WriteData::Shared(bytes::Bytes::from_static(b"unlocked"));
            Blocking::run(|r| fs.write(&cx, file, Fh(2), 0, data, OpenFlags::WRITE, r))
                .map_err(|error| error.code())
        });
        wait_for("the write", || e.fs.inflight.count(file) == 1);
        // (It shows nowhere else that it is past its fence and waits.)
        std::thread::sleep(Duration::from_millis(100));
        match before {
            ReleasedWhileItWaits => release(),
            AnotherFilesLostWhileItWaits => assert!(e.locks().drop_held(other, GH)),
            _ => {}
        }
        drop(op);
        assert_eq!(written.join().unwrap(), Ok(8), "{before:?}");
        let caller = Caller::new(0, 0, Some(777));
        let cx = OpCtx::new(OpKind::Fsync, &caller);
        let synced = Blocking::run(|r| e.fs.fsync(&cx, file, Fh(2), Durability::Configured, r));
        assert!(synced.is_ok(), "{before:?}: {synced:?}");
        let size = e.meta.getattr(file).unwrap().unwrap().size;
        assert_eq!(size, 8, "{before:?}");
    }
}

/// K11: the view's staging limit is below the mapping's two dirty pages, and
/// the file is a single partial chunk, so pressure sealing frees nothing
/// (it seals whole chunks only): the second page's writeback would wait for
/// the staging only the release's own flush frees. The release completes
/// under the grant all the same (the writeback of a file being laundered is
/// not held back by the view's staging admission).
#[test]
fn k11_a_release_completes_when_the_views_staging_admission_would_block_it() {
    let e = env_staging(Some(6000));
    e.hold(GF, 20_000);
    e.kernel.handles.store(1, O::SeqCst);
    e.turn();
    e.kernel.store(e.file, 0, b"A");
    e.kernel.store(e.file, 4096, b"B");
    let (tx, rx) = std::sync::mpsc::channel();
    let (fs, file) = (e.fs.clone(), e.file);
    std::thread::spawn(move || {
        let _ = tx.send(fs.flush_for_lock(file, GF));
    });
    let out = rx
        .recv_timeout(Duration::from_secs(10))
        .expect("the release is stuck behind its own staging admission");
    assert!(out.ok);
    assert_eq!(out.kernel, constellation_authority::KernelState::Clean);
    assert_eq!(e.content(0, 1), b"A".to_vec());
    assert_eq!(e.content(4096, 1), b"B".to_vec());
    assert!(e.kernel.dirty_pages().is_empty());
}

/// K12: a lock grant while the file is quarantined clears it with a
/// `Clear` launder; the plain invalidation is not used.
#[test]
fn k12_a_grant_with_a_quarantine_runs_the_clear_job_not_the_plain_invalidation() {
    let e = env();
    e.hold(GF, 20_000);
    e.lapse(GF);
    assert!(e.kq());
    e.kernel.store(e.file, 0, b"x");
    assert_eq!(e.kernel.flusher(e.file)[0].1, Err(Code::Io));
    e.hold(GG, 20_000);
    let lock = LocalLock {
        owner: HOLDER,
        pid: 0,
        pid_start: 0,
        write: true,
        start: 0,
        end: u64::MAX,
    };
    let taken = e.cluster().lock_here(e.file, lock, true, None, None);
    assert_eq!(taken, Ok(()));
    assert_eq!(e.kernel.calls(), vec![LaunderPurpose::Clear]);
    assert_eq!(e.kernel.plain.load(O::SeqCst), 0, "no plain invalidation");
    assert!(!e.kq(), "delivered, and no captured owner: cleared");
    assert_eq!(e.kernel.refused_folios(), 0);
}

/// K12b (ADR-116): the kernel takes long to drop another file's pages for a
/// lock grant, of several files at that. The release of this one, with a dirty
/// page, does not wait behind them: the page is published under the grant, and
/// nothing is quarantined.
#[test]
fn k12b_a_release_does_not_wait_behind_a_stuck_lock_grant() {
    struct SlowFiles(std::sync::RwLock<()>);
    impl FrontendEvents for SlowFiles {
        fn invalidate(&self, _batch: &[Invalidation]) {}
        fn launder(&self, _ino: Ino, purpose: LaunderPurpose) -> Laundered {
            match purpose {
                LaunderPurpose::Release => Laundered::Clean,
                LaunderPurpose::Clear => {
                    drop(self.0.read().unwrap());
                    Laundered::Delivered
                }
            }
        }
    }
    let e = env();
    let slow = Arc::new(SlowFiles(Default::default()));
    let stuck = slow.0.write().unwrap();
    e.inval.register(2, slow.clone(), ROOT_INO);
    let grants: Vec<_> = (0..3)
        .map(|n| {
            let inodes = e.inval.inodes();
            let grant = GrantId { node: 9, seq: n };
            std::thread::spawn(move || inodes.drop_pages_for_lock(1_000 + n, grant, 0, &|| true))
        })
        .collect();
    let end = Instant::now() + Duration::from_secs(10);
    while e.kernel.calls().len() < grants.len() {
        assert!(Instant::now() < end, "a grant waits behind another's");
        std::thread::sleep(Duration::from_millis(1));
    }
    e.hold(GF, 20_000);
    e.kernel.handles.store(1, O::SeqCst);
    e.turn();
    e.kernel.store(e.file, 0, b"kept");
    let out = e.release();
    assert!(out.ok);
    assert_eq!(out.kernel, constellation_authority::KernelState::Clean);
    assert_eq!(e.content(0, 4), b"kept".to_vec());
    assert!(!e.kq());
    drop(stuck);
    for grant in grants {
        assert_eq!(grant.join().unwrap(), Laundered::Delivered);
    }
}

/// K13: the grant lapses right after the release's launder wrote the pages
/// back (accepted: the grant was held): the M14 fence that follows discards
/// them with the rest, the flush then has nothing to publish and succeeds,
/// and the file is quarantined. Laundering after the fence would publish
/// them to a stamp whose grant is gone: the flush would fail instead.
#[test]
fn k13_a_lapse_during_the_launder_discards_what_it_wrote_back() {
    let e = env();
    e.hold(GF, 20_000);
    e.kernel.handles.store(1, O::SeqCst);
    e.turn();
    e.kernel.store(e.file, 0, b"gone");
    let (meta, file) = (e.meta.clone(), e.file);
    *e.kernel.after_launder.lock().unwrap() = Some(Box::new(move |_| {
        assert!(meta.locks().drop_held(file, GF));
    }));
    let out = e.release();
    assert!(
        out.ok,
        "the fence discarded the laundered bytes before the flush"
    );
    e.publish();
    assert_eq!(
        e.content(0, 4),
        vec![0u8; 4],
        "nothing published after a lapse"
    );
    assert!(e.kq());
}

/// K14: the clear job: an undelivered launder keeps the quarantine and backs
/// off; two stuck inodes do not block a third; one job per inode.
#[test]
fn k14_a_clear_that_is_not_delivered_keeps_the_quarantine_and_blocks_no_other_inode() {
    let e = env();
    e.kernel.deliver(Delivery::Never);
    let other: Vec<Ino> = (0..3)
        .map(|n| {
            e.meta
                .create(ROOT_INO, &format!("o{n}"), 0o644, 0, 0)
                .unwrap()
                .ino
        })
        .collect();
    for ino in &other {
        e.locks().kq_seed_handover(*ino, 1);
        assert!(e.locks().handover_writer_gone(*ino));
    }
    let l = e.cluster();
    for ino in &other {
        l.kq_kick(*ino);
        l.kq_kick(*ino);
    }
    wait_for("every inode to be tried", || e.kernel.calls().len() >= 3);
    assert!(other.iter().all(|i| e.locks().kq_has(*i)), "kept");
    assert_eq!(l.kq.jobs().len(), 3, "one job per inode");
    // The third is served once the kernel delivers.
    e.kernel.deliver(Delivery::Deliver);
    wait_for("the quarantines to clear", || {
        other.iter().all(|i| !e.locks().kq_has(*i))
    });
}

/// K15: a refused writeback leaves its bytes in a clean folio; after the
/// last handle closed, a new handle's 1-byte store re-dirties the folio and
/// its writeback is the whole page: refused again, never published.
#[test]
fn k15_refused_bytes_in_a_clean_folio_never_publish() {
    let e = env();
    e.hold(GF, 20_000);
    e.turn();
    e.kernel.store(e.file, 0, b"refused");
    e.lapse(GF);
    e.consume_taint();
    assert_eq!(e.kernel.flusher(e.file)[0].1, Err(Code::Io));
    assert_eq!(e.kernel.refused_folios(), 1);
    // A new open and a 1-byte store to the same page: the whole page, the
    // refused bytes included, is written back.
    e.kernel.store(e.file, 4000, b"z");
    assert_eq!(e.kernel.flusher(e.file)[0].1, Err(Code::Io));
    e.publish();
    assert_eq!(e.content(0, 7), vec![0u8; 7]);
    assert_eq!(e.content(4000, 1), vec![0u8]);
}

/// K16: a launder not delivered, then the grant is dropped without a release
/// (a doubted release): quarantined (the mark was never confirmed).
#[test]
fn k16_an_unconfirmed_launder_then_a_dropped_release_quarantines() {
    let e = env();
    e.hold(GF, 20_000);
    e.kernel.handles.store(1, O::SeqCst);
    e.kernel.deliver(Delivery::Never);
    e.turn();
    e.kernel.store(e.file, 0, b"x");
    let out = e.release();
    assert_eq!(
        out.kernel,
        constellation_authority::KernelState::Unlaundered
    );
    assert_eq!(e.locks().drop_unreleased(e.file, GF), EndHeld::Ended);
    assert!(e.kq());
}

/// K17: a lock/unlock loop under the release: at most `LOCK_FLUSH_ATTEMPTS`
/// relaunders, then the release ends with the file quarantined.
#[test]
fn k17_a_turn_after_every_launder_ends_the_release_after_the_cap() {
    let e = env();
    e.hold(GF, 20_000);
    e.kernel.handles.store(1, O::SeqCst);
    e.turn();
    let (meta, file) = (e.meta.clone(), e.file);
    *e.kernel.on_launder.lock().unwrap() = Some(Box::new(move |_| {
        meta.locks().note_turn_for_tests(file);
    }));
    let mut relaunders = 0;
    loop {
        assert!(e.release().ok);
        match e.locks().end_release(e.file, GF) {
            EndHeld::Relaunder => relaunders += 1,
            EndHeld::Ended => break,
            EndHeld::Stays => panic!("nothing pins the grant"),
        }
        assert!(relaunders <= 100, "uncapped");
    }
    assert_eq!(relaunders, constellation_meta::locks::LOCK_FLUSH_ATTEMPTS);
    assert!(e.kq(), "the capped end quarantines");
    assert_eq!(
        e.locks().stats().release_relaunders,
        u64::from(constellation_meta::locks::LOCK_FLUSH_ATTEMPTS)
    );
}

/// K18: no view registered (the session ended): the launder is `Delivered`,
/// the release ends, and a quarantine clears.
#[test]
fn k18_with_no_view_registered_a_launder_is_delivered() {
    let e = env();
    e.inval.unregister(1);
    // Queued behind the unregister: the thread sees it first.
    let l = e.cluster();
    assert_eq!(
        l.launder(e.file, LaunderPurpose::Release),
        Laundered::Delivered
    );
    assert_eq!(
        l.launder(e.file, LaunderPurpose::Clear),
        Laundered::Delivered
    );
    e.hold(GF, 20_000);
    e.lapse(GF);
    assert!(e.kq());
    e.cluster().kq_kick(e.file);
    wait_for("the quarantine to clear", || !e.kq());
}

/// K10: a resumed view's pre-handover write handles quarantine their inode
/// until each is released, then a delivered invalidation clears it.
#[test]
fn k10_a_resumed_views_write_handles_hold_a_quarantine_until_released() {
    let e = env();
    let handle = |fh: u64| {
        (
            fh,
            crate::view::OpenHandle {
                ino: e.file,
                seen: 0,
                write: true,
                sync: false,
                gave_way: false,
            },
        )
    };
    let mut snapshot = crate::view::HandleTableSnapshot::default();
    snapshot.opens = vec![(e.file, 2)];
    snapshot.handles = vec![handle(7), handle(8)];
    snapshot.handles_next = 9;
    snapshot.writers = vec![(e.file, 2)];
    e.fs.import_handles(&snapshot);
    assert!(e.kq(), "quarantined before the first request");
    e.fs.note_pre_handover_release(e.file, constellation_vfs::Fh(7));
    assert!(e.kq(), "one pre-handover writer is left");
    e.fs.note_pre_handover_release(e.file, constellation_vfs::Fh(8));
    wait_for("the quarantine to clear", || !e.kq());
    assert_eq!(e.kernel.calls(), vec![LaunderPurpose::Clear]);
}

/// A snapshot with one write handle (`fh` 7) on `file`, naming `locked`.
fn narrow_snapshot(file: Ino, locked: Option<Vec<Ino>>) -> crate::view::HandleTableSnapshot {
    let mut snapshot = crate::view::HandleTableSnapshot::default();
    snapshot.opens = vec![(file, 1)];
    snapshot.handles = vec![(
        7,
        crate::view::OpenHandle {
            ino: file,
            seen: 0,
            write: true,
            sync: false,
            gave_way: false,
        },
    )];
    snapshot.handles_next = 8;
    snapshot.writers = vec![(file, 1)];
    snapshot.locked = locked;
    snapshot
}

/// K10n: a write handle on an inode no lock was ever granted on in the old
/// process is not quarantined by the resume: its dirty pages are non-holder
/// stores, published as a process without a handover would.
#[test]
fn k10n_a_write_handle_on_a_never_locked_inode_is_not_quarantined() {
    let e = env();
    e.fs.import_handles(&narrow_snapshot(e.file, Some(vec![])));
    assert!(!e.kq(), "no quarantine");
    assert_eq!(e.locks().stats().kq_set, 0);
    // Its release is no pre-handover release, and sets nothing.
    e.fs.note_pre_handover_release(e.file, constellation_vfs::Fh(7));
    assert!(!e.kq());
}

/// K10s: the stale-page cases stay quarantined: the inode is named in
/// `locked`, or the snapshot names nothing (`None`: all).
#[test]
fn k10s_a_locked_or_unnamed_inode_stays_quarantined() {
    let e = env();
    let other = e.file + 1000;
    e.fs.import_handles(&narrow_snapshot(e.file, Some(vec![other, e.file])));
    assert!(e.kq(), "named: quarantined");
    let e = env();
    e.fs.import_handles(&narrow_snapshot(e.file, None));
    assert!(e.kq(), "all: quarantined");
    let e = env();
    e.fs.import_handles(&narrow_snapshot(e.file, Some(vec![e.file + 1000])));
    assert!(!e.kq(), "another inode named only");
}

/// K10e: what the old process exports names every inode a stale holder page
/// can be on: a lock granted and released clean, a grant held with no local
/// lock, a lapsed grant; and not one never locked.
#[test]
fn k10e_the_export_names_the_inodes_a_grant_touched() {
    let e = env();
    let named = |e: &Env| {
        e.fs.export_handles()
            .locked
            .expect("a set")
            .contains(&e.file)
    };
    assert!(!named(&e), "never locked");
    e.hold(GF, 20_000);
    assert!(named(&e), "a grant held, no local lock");
    let e = env();
    e.hold(GF, 20_000);
    e.lapse(GF);
    assert!(named(&e), "a lapsed grant");
    let e = env();
    e.hold(GF, 20_000);
    e.turn();
    assert!(named(&e), "a lock granted and released");
}

/// K10c: a view without cluster locks names no set (a successor that runs
/// them quarantines every write handle) and seals nothing: its table is
/// the one a process without locks never asks.
#[test]
fn k10c_a_view_without_cluster_locks_exports_no_set_and_seals_nothing() {
    let e = env_with(false, None);
    assert_eq!(e.fs.export_handles().locked, None);
    e.hold(GF, 20_000);
    e.lock(HOLDER);
}

/// K19: an unlocked `write(2)` of the file (no lock owner: not a writeback,
/// so not exempt from the view's staging admission) takes the folio the walk
/// reaches next and waits in admission for the staging the release's own
/// session holds. The launder's wait sees no progress and an op of the file
/// in flight: it must not wait for that op (it would wait for itself) but
/// give up, so that the release's flush frees the staging, the write goes in
/// and the walk goes on.
#[test]
fn k19_an_unlocked_write_blocked_in_admission_ahead_of_the_walk_does_not_wedge_the_release() {
    let e = env_staging(Some(6000));
    e.hold(GF, 20_000);
    e.kernel.handles.store(1, O::SeqCst);
    e.turn();
    e.kernel.store(e.file, 0, b"A");
    e.kernel.store(e.file, 4096, b"B");
    let q_done = Arc::new(AtomicU32::new(0));
    let q_result: Arc<std::sync::Mutex<Option<Result<u32, Code>>>> = Default::default();
    let (fs, file) = (e.fs.clone(), e.file);
    let (done, result) = (q_done.clone(), q_result.clone());
    *e.kernel.before_page.lock().unwrap() = Some(Box::new(move |page| {
        if page != 4096 {
            return;
        }
        // Process Q, holding no lock: a plain write into the page the walk
        // is about to take.
        let (fs2, done2, result2) = (fs.clone(), done.clone(), result.clone());
        std::thread::spawn(move || {
            let caller = Caller::new(0, 0, Some(777));
            let r = Blocking::run(|r| {
                fs2.write(
                    &OpCtx::new(OpKind::Write, &caller),
                    file,
                    constellation_vfs::Fh(2),
                    4096,
                    WriteData::Shared(bytes::Bytes::from(vec![b'Q'; 4096])),
                    OpenFlags::WRITE,
                    r,
                )
            })
            .map_err(|e| e.code());
            *result2.lock().unwrap() = Some(r);
            done2.store(1, O::SeqCst);
        });
        // The walk waits for the folio Q holds until Q's write is answered.
        wait_for("Q's write to be in flight", || fs.inflight.count(file) >= 1);
        wait_for("Q's write to be answered", || done.load(O::SeqCst) == 1);
    }));
    let (tx, rx) = std::sync::mpsc::channel();
    let (fs, file) = (e.fs.clone(), e.file);
    std::thread::spawn(move || {
        let _ = tx.send(fs.flush_for_lock(file, GF));
    });
    let out = rx
        .recv_timeout(Duration::from_secs(20))
        .expect("the release waits for an op its own session blocks");
    assert!(out.ok, "the flush published");
    assert_eq!(
        out.kernel,
        constellation_authority::KernelState::Unlaundered,
        "the walk was stuck: not delivered, the flush goes on"
    );
    wait_for("Q's write", || q_done.load(O::SeqCst) == 1);
    assert_eq!(*q_result.lock().unwrap(), Some(Ok(4096)));
    // Q's session published, the walk's page goes in too.
    e.publish();
}

/// K21: a quarantine set and cleared on another file inside a writeback's
/// window is none of its business: it is accepted.
#[test]
fn k21_a_change_of_another_file_does_not_refuse_a_writeback() {
    let e = env();
    e.hold(GF, 20_000);
    e.turn();
    e.settle();
    let other = e.meta.create(ROOT_INO, "other", 0o644, 0, 0).unwrap().ino;
    let meta = e.meta.clone();
    *e.fs.writeback_window.lock().unwrap() = Some(Box::new(move || {
        meta.locks().kq_seed_handover(other, 1);
        assert!(meta.locks().handover_writer_gone(other));
        assert!(meta.locks().kq_clear(other, meta.locks().kq_seq()));
    }));
    e.kernel.store(e.file, 0, b"mine");
    assert_eq!(e.kernel.flusher(e.file)[0].1, Ok(()));
    *e.fs.writeback_window.lock().unwrap() = None;
    e.publish();
    assert_eq!(e.content(0, 4), b"mine".to_vec());
    assert_eq!(e.locks().stats().kq_race_discards, 0);
}

/// K22: the file's quarantine set and cleared again inside the window (a
/// set-then-clear) is seen: the writeback is refused and its staged bytes go.
#[test]
fn k22_a_set_then_clear_of_the_file_inside_the_window_is_seen() {
    let e = env();
    e.hold(GF, 20_000);
    e.turn();
    e.settle();
    let (meta, file) = (e.meta.clone(), e.file);
    *e.fs.writeback_window.lock().unwrap() = Some(Box::new(move || {
        assert!(meta.locks().drop_held(file, GF));
        assert!(meta.locks().kq_clear(file, meta.locks().kq_seq()));
        assert!(!meta.locks().kq_has(file), "cleared again");
    }));
    e.kernel.store(e.file, 0, b"late");
    assert_eq!(e.kernel.flusher(e.file)[0].1, Err(Code::Io));
    *e.fs.writeback_window.lock().unwrap() = None;
    e.consume_taint();
    e.publish();
    assert_eq!(e.content(0, 4), vec![0u8; 4]);
    assert_eq!(e.locks().stats().kq_race_discards, 1);
}

/// K23: a quarantine with a pre-handover writer left is not laundered by the
/// clear job (it could not clear it: the file's pages would go for nothing).
#[test]
fn k23_a_clear_job_does_not_launder_while_a_pre_handover_writer_is_left() {
    let e = env();
    e.locks().kq_seed_handover(e.file, 1);
    e.cluster().kq_kick(e.file);
    wait_for("the job to be looked at", || {
        e.cluster().kq.jobs().is_empty()
    });
    assert!(e.kernel.calls().is_empty(), "no launder");
    assert!(e.kq());
    assert!(e.locks().handover_writer_gone(e.file));
    e.cluster().kq_kick(e.file);
    wait_for("the quarantine to clear", || !e.kq());
    assert_eq!(e.kernel.calls(), vec![LaunderPurpose::Clear]);
}

/// K19+R: the same wedge, with a non-holder R storing and syncing other pages
/// of the file all through it (its writebacks are exempt in the phase and are
/// answered, so the launder sees "progress" forever). The wait has a hard
/// bound: the release ends, not delivered, the flush frees the staging, Q goes
/// in, and the walk finishes.
#[test]
fn k19r_progress_by_another_writer_does_not_keep_the_release_waiting() {
    let e = env_staging(Some(6000));
    e.hold(GF, 20_000);
    e.kernel.handles.store(1, O::SeqCst);
    e.turn();
    e.kernel.store(e.file, 0, b"A");
    e.kernel.store(e.file, 4096, b"B");
    let q_done = Arc::new(AtomicU32::new(0));
    let stop = Arc::new(AtomicU32::new(0));
    let (fs, file) = (e.fs.clone(), e.file);
    let (done, stop2, kernel) = (q_done.clone(), stop.clone(), e.kernel.clone());
    *e.kernel.before_page.lock().unwrap() = Some(Box::new(move |page| {
        if page != 4096 {
            return;
        }
        let (fs2, done2) = (fs.clone(), done.clone());
        std::thread::spawn(move || {
            let caller = Caller::new(0, 0, Some(777));
            let _ = Blocking::run(|r| {
                fs2.write(
                    &OpCtx::new(OpKind::Write, &caller),
                    file,
                    constellation_vfs::Fh(2),
                    4096,
                    WriteData::Shared(bytes::Bytes::from(vec![b'Q'; 4096])),
                    OpenFlags::WRITE,
                    r,
                )
            });
            done2.store(1, O::SeqCst);
        });
        // R: a writeback of another page now and then, more often than the
        // launder's wait looks, for as long as the walk is held.
        let (kernel2, stop3, file2) = (kernel.clone(), stop2.clone(), file);
        std::thread::spawn(move || {
            while stop3.load(O::SeqCst) == 0 {
                let _ = kernel2.writeback(file2, 8192, vec![b'R'; 16]);
                std::thread::sleep(Duration::from_millis(200));
            }
        });
        wait_for("Q's write to be in flight", || fs.inflight.count(file) >= 1);
        wait_for("Q's write to be answered", || done.load(O::SeqCst) == 1);
    }));
    let (tx, rx) = std::sync::mpsc::channel();
    let (fs, file) = (e.fs.clone(), e.file);
    std::thread::spawn(move || {
        let _ = tx.send(fs.flush_for_lock(file, GF));
    });
    let out = rx
        .recv_timeout(Duration::from_secs(60))
        .expect("another writer's writebacks kept the launder waiting for ever");
    stop.store(1, O::SeqCst);
    assert!(out.ok);
    assert_eq!(
        out.kernel,
        constellation_authority::KernelState::Unlaundered
    );
    wait_for("Q's write", || q_done.load(O::SeqCst) == 1);
    e.publish();
}

/// The stamp of the file's write session (`None`: no session, or none).
fn stamp(e: &Env) -> Option<GrantId> {
    let writes = e.fs.writes.lock(e.file);
    writes.get(&e.file).and_then(|ws| ws.under)
}

/// K24: a `write(2)` by a program that holds no lock, after the release's
/// flush and before the grant's end: published as any unlocked write, by the
/// next flush. It got the stamp of the grant that was just ending, and the
/// flush discarded it with everything written since.
#[test]
fn k24_an_unlocked_write_between_a_releases_flush_and_its_end_is_published() {
    let e = env();
    e.hold(GF, 20_000);
    e.turn();
    e.write(0, b"before");
    assert_eq!(stamp(&e), None, "no local lock is on the file");
    assert!(e.release().ok);
    e.write(16, b"between");
    assert_eq!(e.locks().end_release(e.file, GF), EndHeld::Ended);
    e.write(32, b"after");
    e.publish();
    assert_eq!(e.content(0, 6), b"before".to_vec());
    assert_eq!(e.content(16, 7), b"between".to_vec());
    assert_eq!(e.content(32, 5), b"after".to_vec());
    assert_eq!(e.locks().error_seq(e.file), 0, "nobody is told an error");
}

/// K25: a page of a mapping keeps the stamp of the grant held here, also
/// after the release's launder: written back, it is whole, with this node's
/// older bytes around what was stored, and published after the next holder's
/// writes it would take them back in silence. It is discarded, and reported.
#[test]
fn k25_a_page_written_back_after_the_launder_is_discarded_with_an_error() {
    let e = env();
    e.hold(GF, 20_000);
    e.kernel.handles.store(1, O::SeqCst);
    e.turn();
    e.kernel.store(e.file, 0, b"locked");
    assert!(e.release().ok);
    e.kernel.store(e.file, PAGE, b"unlocked");
    assert!(e.kernel.flusher(e.file).iter().all(|(_, r)| r.is_ok()));
    assert_eq!(stamp(&e), Some(GF));
    assert_eq!(e.locks().end_release(e.file, GF), EndHeld::Ended);
    assert_eq!(e.fs.flush_inode(e.file, true), Err(Code::Io));
    assert_ne!(e.locks().error_seq(e.file), 0, "reported");
    assert_eq!(e.content(0, 6), b"locked".to_vec());
    assert_eq!(e.content(PAGE, 8), vec![0u8; 8]);
}

/// K26: what is written while any local lock is on the file is stamped, after
/// a release's flush as before it, and never published once the grant is
/// gone.
#[test]
fn k26_a_write_under_any_local_lock_is_stamped_and_ends_with_its_grant() {
    let e = env();
    e.hold(GF, 20_000);
    e.turn();
    assert!(e.release().ok);
    // (Not recalled any more, so that it admits a lock: the release was
    // called off.)
    e.locks().drop_held(e.file, GF);
    e.consume_taint();
    e.hold_on(e.file, GG, 20_000, false);
    e.lock(HOLDER);
    e.write(0, b"locked");
    assert_eq!(stamp(&e), Some(GG));
    e.unlock(HOLDER);
    e.lapse(GG);
    e.consume_taint();
    assert_eq!(e.fs.flush_inode(e.file, true), Err(Code::Io));
    assert_ne!(e.locks().error_seq(e.file), 0, "reported");
    assert_eq!(e.content(0, 6), vec![0u8; 6], "nothing of it is published");
}

/// K27: a write under a lock that has its stamp, and not yet its bytes in the
/// session, when the lock goes and the release flushes: the flush waits for
/// it and publishes it under the grant. (Paused between the two; were the
/// stamp taken before the inode's operation lock, the flush would run past
/// the write, and the stamped bytes would be discarded after the grant's
/// end.)
#[test]
fn k27_a_write_stamped_while_its_lock_goes_is_in_what_the_release_flushes() {
    use std::sync::atomic::AtomicBool;
    let e = env();
    e.hold(GF, 20_000);
    e.lock(HOLDER);
    let paused = Arc::new(AtomicBool::new(false));
    let go = Arc::new(AtomicBool::new(false));
    let hook = {
        let (paused, go) = (paused.clone(), go.clone());
        move |_: &constellation_meta::locks::LockTables, point: &'static str| {
            if point == "stage_under" && !paused.swap(true, O::SeqCst) {
                wait_for("the release to flush", || go.load(O::SeqCst));
            }
        }
    };
    e.locks().set_gap_hook_for_tests(Some(Arc::new(hook)));
    std::thread::scope(|s| {
        let written = s.spawn(|| e.write(0, b"during"));
        wait_for("the write to stop at its stamp", || paused.load(O::SeqCst));
        e.unlock(HOLDER);
        let release = s.spawn(|| e.release());
        let laundered = || {
            let held = e.locks().held(e.file);
            held.is_some_and(|h| h.laundered == Some(h.turns))
        };
        wait_for("the launder to be confirmed", laundered);
        // Were the flush not held back by the write, it would end now.
        std::thread::sleep(Duration::from_millis(100));
        assert!(!release.is_finished(), "the flush ran past the write");
        go.store(true, O::SeqCst);
        written.join().unwrap();
        assert!(release.join().unwrap().ok);
    });
    e.locks().set_gap_hook_for_tests(None);
    assert_eq!(e.locks().end_release(e.file, GF), EndHeld::Ended);
    assert_eq!(stamp(&e), None, "nothing stamped is left behind");
    e.publish();
    assert_eq!(e.content(0, 6), b"during".to_vec());
    assert_eq!(e.locks().error_seq(e.file), 0, "nobody is told an error");
}

/// K28: a release whose flush failed every attempt leaves its session where
/// it was, stamped, and ends with the file tainted. What was written under
/// the grant is never published after it, and not dropped in silence: the
/// next fence discards it and every open description is told `EIO`.
#[test]
fn k28_what_a_failed_release_flush_left_is_discarded_with_an_error() {
    let e = env();
    e.hold(GF, 20_000);
    e.lock(HOLDER);
    e.write(0, b"locked");
    e.unlock(HOLDER);
    assert_eq!(
        e.locks().end_unflushed(e.file, GF, true),
        EndHeld::Ended,
        "the flush failed every attempt"
    );
    assert_eq!(stamp(&e), Some(GF), "the session is as it was");
    assert_eq!(e.locks().error_seq(e.file), 0);
    let fenced = e.fs.lock_discard_tainted(e.file, &mut Waiter::cancel(None));
    assert_eq!(fenced, Ok(()));
    assert_ne!(e.locks().error_seq(e.file), 0, "reported");
    e.publish();
    assert_eq!(e.content(0, 6), vec![0u8; 6], "nothing of it is published");
}

/// K29: bytes a program wrote under its lock that the kernel sends only after
/// the unlock (a page writeback, `FUSE_WRITE_CACHE`): no local lock is left,
/// and they are stamped all the same. A `write(2)` never comes that late: the
/// mount asks the kernel for no writeback cache, so it is sent before the call
/// returns. Were that ever to change, it would come with this flag.
#[test]
fn k29_what_the_kernel_sends_after_the_unlock_is_stamped() {
    let e = env();
    e.hold(GF, 20_000);
    e.lock(HOLDER);
    e.kernel.store(e.file, 0, b"locked");
    e.unlock(HOLDER);
    assert!(e.kernel.flusher(e.file).iter().all(|(_, r)| r.is_ok()));
    assert_eq!(stamp(&e), Some(GF));
    e.lapse(GF);
    e.consume_taint();
    assert_eq!(e.fs.flush_inode(e.file, true), Err(Code::Io));
    assert_ne!(e.locks().error_seq(e.file), 0, "reported");
    assert_eq!(e.content(0, 6), vec![0u8; 6], "nothing of it is published");
}

/// K30: a store without a lock into a page this node still holds in its old
/// form, written back between the release's flush and the grant's end; then
/// the next holder writes the page's first 100 bytes. The page, whole and with
/// the old bytes, does not come after it.
#[test]
fn k30_a_whole_page_from_a_release_does_not_take_back_the_next_holders_bytes() {
    let e = env();
    e.hold(GF, 20_000);
    e.kernel.handles.store(1, O::SeqCst);
    e.turn();
    e.kernel.store(e.file, 0, &[1; 300]);
    assert!(e.release().ok);
    e.kernel.store(e.file, 200, b"unlocked");
    assert!(e.kernel.flusher(e.file).iter().all(|(_, r)| r.is_ok()));
    assert_eq!(e.locks().end_release(e.file, GF), EndHeld::Ended);
    // The next holder, on another node: a view of its own over the same file.
    // (One cache for both: there is no S3 here to fetch chunks from.)
    let (mut next, _dir, core) = holder_fs(e.meta.clone(), false);
    next.cache = e.fs.cache.clone();
    answer_core(core);
    next.do_write(e.file, 0, &[2; 100]).expect("write");
    next.flush_inode(e.file, false).expect("flush");
    let theirs = e.fs.load_manifest(e.file).unwrap();
    assert_eq!(e.fs.flush_inode(e.file, false), Err(Code::Io));
    let now = e.fs.load_manifest(e.file).unwrap();
    assert_eq!(now.encode(), theirs.encode(), "nothing came after it");
    assert_ne!(e.locks().error_seq(e.file), 0, "reported");
}
