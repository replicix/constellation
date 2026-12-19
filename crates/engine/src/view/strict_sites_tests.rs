//! Q-STRICT-READ-EIO: every place a strict read (`--cto strict`) ends its
//! session wait must end `EIO` when the wait times out, never answer from a
//! replica that has not reached what the read is owed. One test per call site
//! of `strict_served` in `write_gate.rs`, each failing when that site is
//! swapped back to `served`:
//!
//! - the sequencer's own read (`reads_locally`);
//! - the read under a held read delegation;
//! - the ReadIndex round's end, reached by the answers `Holder`, `Tailed`,
//!   no answer, and a `Position` without the refuse-on-timeout flag (a
//!   `Position` with it is refused earlier, by `position_wait_refused`).
//!
//! The fixture is a view over a replica that observed a position it never
//! applies, with a session wait budget of a few milliseconds, so every wait
//! times out.

use super::durable_ack_tests::holder_fs;
use super::*;
use constellation_authority::ReadAnswer;
use constellation_fs_core::types::ROOT_INO;
use constellation_meta::{HeldDelegation, Position, ReadKey};

/// The session wait budget: every wait here runs it out.
const BUDGET_MS: u64 = 30;

/// A view (a holder's lease view, `strict`: `--cto strict`) on a replica and
/// the file it reads. `lag`: the replica has observed log sequence 1 and never
/// applies it (every wait times out); else it has observed nothing it lacks
/// (every wait is fast: only the sequencer's answer can prove freshness).
fn lagging(
    strict: bool,
    lag: bool,
) -> (
    Arc<Meta>,
    View,
    tempfile::TempDir,
    tokio::sync::mpsc::UnboundedReceiver<SyncRequest>,
    Ino,
) {
    let meta = Arc::new(Meta::open_in_memory().unwrap());
    let file = meta.create(ROOT_INO, "file", 0o644, 0, 0).unwrap().ino;
    let (mut fs, tmp, core) = holder_fs(meta.clone(), false);
    fs.sync.as_mut().unwrap().cto_strict = strict;
    meta.session().set_budget_ms(BUDGET_MS);
    if lag {
        meta.session().raise_observed(Position {
            seq: 1,
            ..Position::ZERO
        });
    }
    (meta, fs, tmp, core, file)
}

fn strict_read_of(fs: &View, ino: Ino) -> Result<bool, Code> {
    fs.strict_read(ino, false, None, &[ReadKey::Ino(ino)])
}

/// Not the sequencer: the read asks the core.
fn not_the_sequencer(fs: &mut View) {
    fs.sync.as_mut().unwrap().lease = Arc::new(crate::lease::LeaseView::default());
}

/// The sequencer's own read: a wait that times out ends `EIO`; a bounded
/// mount's wait that times out still answers from the replica.
#[test]
fn the_sequencers_own_strict_read_ends_eio_when_its_wait_times_out() {
    let (meta, fs, _tmp, mut core, file) = lagging(true, true);
    assert!(fs.sync.as_ref().unwrap().lease.reads_locally());
    assert_eq!(strict_read_of(&fs, file), Err(Code::Io));
    assert_eq!(meta.read_delegations().stats().unserved, 1);
    assert!(core.try_recv().is_err(), "the read went through the core");
}

#[test]
fn a_bounded_mounts_timed_out_wait_still_answers_from_the_replica() {
    let (_meta, fs, _tmp, _core, file) = lagging(false, true);
    assert_eq!(strict_read_of(&fs, file), Ok(true));
}

/// The read under a held delegation: the wait for the delegation's position
/// that times out ends `EIO`.
#[test]
fn a_strict_read_under_a_delegation_ends_eio_when_its_wait_times_out() {
    let (meta, mut fs, _tmp, mut core, file) = lagging(true, true);
    not_the_sequencer(&mut fs);
    let honour = constellation_platform::clock::protocol().honour();
    let held = HeldDelegation {
        until: constellation_authority::HonourMs(honour.0 + 60_000),
        position: Position {
            seq: 5,
            ..Position::ZERO
        },
        epoch: 1,
        holder: 2,
        grant: 1,
        renew_at: constellation_authority::HonourMs(honour.0 + 30_000),
    };
    let deleg = meta.read_delegations();
    assert!(deleg.install(file, held, deleg.recall_gen()));
    assert_eq!(strict_read_of(&fs, file), Err(Code::Io));
    assert_eq!(meta.read_delegations().stats().unserved, 1);
    assert!(core.try_recv().is_err(), "the read went through the core");
}

/// A strict read at a node that is not the sequencer, with the core's answer
/// to its ReadIndex (`None`: the core is gone, the reply is dropped).
fn round_answered(answer: Option<ReadAnswer>) -> Result<bool, Code> {
    round_answered_on(answer, true)
}

/// [`round_answered`] on a replica that lags (`lag`) or is caught up.
fn round_answered_on(answer: Option<ReadAnswer>, lag: bool) -> Result<bool, Code> {
    round_counted(answer, lag).0
}

/// [`round_answered_on`], and how many refusals `cto.unserved` counted.
fn round_counted(answer: Option<ReadAnswer>, lag: bool) -> (Result<bool, Code>, u64) {
    let (meta, mut fs, _tmp, mut core, file) = lagging(true, lag);
    not_the_sequencer(&mut fs);
    std::thread::scope(|scope| {
        let read = scope.spawn(|| strict_read_of(&fs, file));
        let started = std::time::Instant::now();
        loop {
            match core.try_recv() {
                Ok(SyncRequest::ReadIndex { reply, .. }) => {
                    if let Some(answer) = answer {
                        let _ = reply.send(answer);
                    }
                    break;
                }
                Ok(_) => {}
                Err(_) => {
                    assert!(
                        started.elapsed() < Duration::from_secs(10),
                        "the read never asked the core"
                    );
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
        }
        let read = read.join().unwrap();
        (read, meta.read_delegations().stats().unserved)
    })
}

/// Each refusal is counted once in `cto.unserved` (the round's end, and the
/// early refusal of a flagged position, are not both counted).
#[test]
fn every_refused_strict_read_is_counted_once_as_unserved() {
    let position = Position {
        seq: 1,
        ..Position::ZERO
    };
    for (answer, lag) in [
        (Some(ReadAnswer::Holder), true),
        (Some(ReadAnswer::Tailed), true),
        (None, true),
        (None, false),
        (
            Some(ReadAnswer::Position {
                position,
                delegated: false,
                eio_on_timeout: false,
            }),
            true,
        ),
        (
            Some(ReadAnswer::Position {
                position,
                delegated: false,
                eio_on_timeout: true,
            }),
            true,
        ),
    ] {
        assert_eq!(
            round_counted(answer, lag),
            (Err(Code::Io), 1),
            "{answer:?} lag {lag}"
        );
    }
}

#[test]
fn a_strict_read_the_sequencer_answered_for_itself_ends_eio_when_its_wait_times_out() {
    assert_eq!(round_answered(Some(ReadAnswer::Holder)), Err(Code::Io));
}

#[test]
fn a_tailed_strict_read_ends_eio_when_its_wait_times_out() {
    assert_eq!(round_answered(Some(ReadAnswer::Tailed)), Err(Code::Io));
}

#[test]
fn a_strict_read_the_core_never_answered_ends_eio_when_its_wait_times_out() {
    assert_eq!(round_answered(None), Err(Code::Io));
}

/// A position answer without the flag reaches the round's end: the same rule.
#[test]
fn an_unflagged_position_wait_that_times_out_ends_eio() {
    let position = Position {
        seq: 1,
        ..Position::ZERO
    };
    assert_eq!(
        round_answered(Some(ReadAnswer::Position {
            position,
            delegated: false,
            eio_on_timeout: false,
        })),
        Err(Code::Io)
    );
}

/// A flagged position is refused by `position_wait_refused` (the round's
/// own check, before its end).
#[test]
fn a_flagged_position_wait_that_times_out_ends_eio() {
    let position = Position {
        seq: 1,
        ..Position::ZERO
    };
    assert_eq!(
        round_answered(Some(ReadAnswer::Position {
            position,
            delegated: false,
            eio_on_timeout: true,
        })),
        Err(Code::Io)
    );
}

/// No answer is no proof of freshness: with a replica that has applied all
/// it observed, the local wait is fast, and a read the core never answered
/// (the reply dropped, as at a restart of the core) must still end `EIO`, not
/// be served from a replica that may lack another node's close.
#[test]
fn a_strict_read_the_core_never_answered_ends_eio_on_a_caught_up_replica() {
    assert_eq!(round_answered_on(None, false), Err(Code::Io));
}

/// The same when the request cannot be sent (the core's side is gone).
#[test]
fn a_strict_read_whose_request_could_not_be_sent_ends_eio_on_a_caught_up_replica() {
    let (_meta, mut fs, _tmp, core, file) = lagging(true, false);
    not_the_sequencer(&mut fs);
    drop(core);
    assert_eq!(strict_read_of(&fs, file), Err(Code::Io));
}

/// Control: the sequencer's own answer on a caught-up replica serves.
#[test]
fn a_strict_read_the_sequencer_answered_serves_on_a_caught_up_replica() {
    assert_eq!(round_answered_on(Some(ReadAnswer::Holder), false), Ok(true));
}

/// A wait that the replica's apply satisfies inside the budget is served, not
/// refused: the refusal is for a wait that ran the budget out.
#[test]
fn a_strict_wait_the_apply_satisfies_in_time_is_served() {
    let (meta, fs, _tmp, _core, file) = lagging(true, true);
    meta.session().set_budget_ms(10_000);
    let read = std::thread::scope(|scope| {
        let read = scope.spawn(|| strict_read_of(&fs, file));
        std::thread::sleep(Duration::from_millis(100));
        assert!(!read.is_finished(), "the read did not wait for the apply");
        meta.apply_segment(
            1,
            1,
            &[constellation_meta::LogRecord::Setattr {
                ino: file,
                mode: Some(0o600),
                uid: None,
                gid: None,
                size: None,
                atime_ns: None,
                mtime_ns: None,
                time_ns: 1,
            }],
            &constellation_meta::TouchSet::default(),
        )
        .unwrap();
        read.join().unwrap()
    });
    assert_eq!(read, Ok(true));
}

// ---- The metadata reads that are not themselves strict reads: under
// `--cto strict` their session wait ends `EIO` too (`View::read_wait`), and on
// a bounded mount it still answers from the replica.

use constellation_vfs::{Blocking, Caller, Name, OpCtx, OpKind, Vfs, XattrName};

fn ctx<'a>(kind: OpKind, caller: &'a Caller) -> OpCtx<'a> {
    OpCtx::new(kind, caller)
}

/// `getattr` of the file.
fn getattr_of(fs: &View, ino: Ino) -> Result<(), Code> {
    let caller = Caller::root();
    Blocking::run(|r| fs.getattr(&ctx(OpKind::Getattr, &caller), ino, None, r))
        .map(|_| ())
        .map_err(|e| e.code())
}

#[test]
fn a_strict_getattr_ends_eio_when_its_wait_times_out() {
    let (_meta, fs, _tmp, _core, file) = lagging(true, true);
    assert_eq!(getattr_of(&fs, file), Err(Code::Io));
}

#[test]
fn a_bounded_getattr_still_answers_from_the_replica() {
    let (_meta, fs, _tmp, _core, file) = lagging(false, true);
    assert_eq!(getattr_of(&fs, file), Ok(()));
}

#[test]
fn a_strict_lookup_of_dot_ends_eio_when_its_wait_times_out() {
    let (_meta, fs, _tmp, _core, _file) = lagging(true, true);
    let caller = Caller::root();
    let got =
        Blocking::run(|r| fs.lookup(&ctx(OpKind::Lookup, &caller), ROOT_INO, Name::new("."), r));
    assert_eq!(got.map(|_| ()).map_err(|e| e.code()), Err(Code::Io));
}

#[test]
fn a_strict_readlink_ends_eio_when_its_wait_times_out() {
    let (meta, fs, _tmp, _core, _file) = lagging(true, true);
    let link = meta.symlink(ROOT_INO, "ln", "file", 0, 0).unwrap().ino;
    let caller = Caller::root();
    let got = Blocking::run(|r| fs.readlink(&ctx(OpKind::Readlink, &caller), link, r));
    assert_eq!(got.map(|_| ()).map_err(|e| e.code()), Err(Code::Io));
}

#[test]
fn a_strict_getxattr_and_listxattr_end_eio_when_their_wait_times_out() {
    let (_meta, fs, _tmp, _core, file) = lagging(true, true);
    let caller = Caller::root();
    let got = Blocking::run(|r| {
        fs.getxattr(
            &ctx(OpKind::Getxattr, &caller),
            file,
            XattrName::new("user.x"),
            r,
        )
    });
    assert_eq!(got.map(|_| ()).map_err(|e| e.code()), Err(Code::Io));
    let got = Blocking::run(|r| fs.listxattr(&ctx(OpKind::Listxattr, &caller), file, r));
    assert_eq!(got.map(|_| ()).map_err(|e| e.code()), Err(Code::Io));
}

/// A later chunk of a listing waits for its entries (`plus::PlusPage::wait`).
#[test]
fn a_strict_later_listing_chunk_ends_eio_when_its_wait_times_out() {
    let (meta, fs, _tmp, _core, _file) = lagging(true, true);
    let d = meta.mkdir(ROOT_INO, "d", 0o755, 0, 0).unwrap().ino;
    for name in ["a", "b", "c"] {
        meta.create(d, name, 0o644, 0, 0).unwrap();
    }
    let page = super::plus::testing::plus_page(&fs, d, 2, 100);
    assert_eq!(page.map(|_| ()).map_err(|e| e.code()), Err(Code::Io));
}

/// The attributes of the child a lookup returns: the strict read of the
/// dentry is covered by speculation, the child's inode is not, and its wait
/// times out.
#[test]
fn a_strict_lookups_child_wait_ends_eio_when_it_times_out() {
    let (meta, fs, _tmp, _core, _file) = lagging(true, true);
    meta.session().note_covering(
        constellation_meta::KeySet {
            dentries: vec![(ROOT_INO, "file".to_string())],
            inos: Vec::new(),
        },
        Position {
            seq: 1,
            ..Position::ZERO
        },
    );
    let caller = Caller::root();
    let got = Blocking::run(|r| {
        fs.lookup(
            &ctx(OpKind::Lookup, &caller),
            ROOT_INO,
            Name::new("file"),
            r,
        )
    });
    assert_eq!(got.map(|_| ()).map_err(|e| e.code()), Err(Code::Io));
}

// ---- The strict wait is longer than the session wait, up to the span.

/// A wait of 3 s that the apply satisfies is served when the strict span is
/// longer than the session budget; one that outlasts the span ends `EIO`.
#[test]
fn a_strict_wait_runs_to_the_span_not_the_session_budget() {
    let (meta, fs, _tmp, _core, file) = lagging(true, true);
    meta.session().set_budget_ms(50);
    meta.set_strict_wait_span(Duration::from_millis(1_500));
    // Applied after 400 ms: past the session budget, inside the span.
    let served = std::thread::scope(|scope| {
        let read = scope.spawn(|| strict_read_of(&fs, file));
        std::thread::sleep(Duration::from_millis(400));
        meta.apply_segment(
            1,
            1,
            &[constellation_meta::LogRecord::Setattr {
                ino: file,
                mode: Some(0o600),
                uid: None,
                gid: None,
                size: None,
                atime_ns: None,
                mtime_ns: None,
                time_ns: 1,
            }],
            &constellation_meta::TouchSet::default(),
        )
        .unwrap();
        read.join().unwrap()
    });
    assert_eq!(
        served,
        Ok(true),
        "a wait satisfied inside the span is served"
    );
    // Never applied: EIO, and only after the span, not the session budget.
    let (meta, fs, _tmp, _core, file) = lagging(true, true);
    meta.session().set_budget_ms(50);
    meta.set_strict_wait_span(Duration::from_millis(600));
    let started = std::time::Instant::now();
    assert_eq!(strict_read_of(&fs, file), Err(Code::Io));
    assert!(
        started.elapsed() >= Duration::from_millis(550),
        "ended after {:?}, before the span",
        started.elapsed()
    );
}

/// A bounded mount's wait stays the session budget.
#[test]
fn a_bounded_wait_is_not_lengthened() {
    let (meta, fs, _tmp, _core, file) = lagging(false, true);
    meta.session().set_budget_ms(50);
    meta.set_strict_wait_span(Duration::from_millis(5_000));
    let started = std::time::Instant::now();
    assert_eq!(strict_read_of(&fs, file), Ok(true));
    assert!(started.elapsed() < Duration::from_millis(1_000));
}

fn apply_setattr(meta: &Meta, ino: Ino) {
    meta.apply_segment(
        1,
        1,
        &[constellation_meta::LogRecord::Setattr {
            ino,
            mode: Some(0o600),
            uid: None,
            gid: None,
            size: None,
            atime_ns: None,
            mtime_ns: None,
            time_ns: 1,
        }],
        &constellation_meta::TouchSet::default(),
    )
    .unwrap();
}

/// A `read_wait` site (`getattr`) waits the span, not the session budget: a
/// wait the apply satisfies at 400 ms is served, and the read sees the
/// applied mode (a read that answered at the budget would see the old one).
#[test]
fn a_strict_getattr_waits_the_span_and_sees_the_applied_value() {
    let (meta, fs, _tmp, _core, file) = lagging(true, true);
    meta.session().set_budget_ms(50);
    meta.set_strict_wait_span(Duration::from_millis(1_500));
    let caller = Caller::root();
    let (got, started) = std::thread::scope(|scope| {
        let started = std::time::Instant::now();
        let read = scope
            .spawn(|| Blocking::run(|r| fs.getattr(&ctx(OpKind::Getattr, &caller), file, None, r)));
        std::thread::sleep(Duration::from_millis(400));
        apply_setattr(&meta, file);
        (read.join().unwrap(), started)
    });
    let attr = got.expect("a wait the apply satisfies inside the span is served");
    assert!(started.elapsed() >= Duration::from_millis(350));
    assert_eq!(attr.mode & 0o7777, 0o600, "the read saw the apply");
}

/// `lookup ..` of a strict mount ends EIO like `lookup .`.
#[test]
fn a_strict_lookup_of_dotdot_ends_eio_when_its_wait_times_out() {
    let (_meta, fs, _tmp, _core, _file) = lagging(true, true);
    let caller = Caller::root();
    let got =
        Blocking::run(|r| fs.lookup(&ctx(OpKind::Lookup, &caller), ROOT_INO, Name::new(".."), r));
    assert_eq!(got.map(|_| ()).map_err(|e| e.code()), Err(Code::Io));
}

/// S2: an interrupt reaches a strict wait that has run past the session
/// budget; the op ends `EINTR` at once, not `EIO` after the whole span.
#[test]
fn an_interrupt_ends_a_strict_wait_before_the_span() {
    let (meta, fs, _tmp, _core, file) = lagging(true, true);
    meta.session().set_budget_ms(50);
    meta.set_strict_wait_span(Duration::from_millis(8_000));
    let caller = Caller::root();
    let cancel = constellation_vfs::CancelToken::new();
    let started = std::time::Instant::now();
    let got = std::thread::scope(|scope| {
        let read = scope.spawn(|| {
            Blocking::run(|r| {
                fs.getattr(
                    &ctx(OpKind::Getattr, &caller).with_cancel(&cancel),
                    file,
                    None,
                    r,
                )
            })
        });
        std::thread::sleep(Duration::from_millis(300));
        cancel.cancel();
        read.join().unwrap()
    });
    assert_eq!(got.map(|_| ()).map_err(|e| e.code()), Err(Code::Intr));
    assert!(started.elapsed() < Duration::from_millis(3_000));
}

/// The node's shutdown ends a strict wait that has run past the session
/// budget with `EIO` at once, not after the whole span (and never as a
/// served read).
#[test]
fn a_shutdown_ends_a_strict_wait_before_the_span() {
    let (meta, fs, _tmp, _core, file) = lagging(true, true);
    meta.session().set_budget_ms(50);
    meta.set_strict_wait_span(Duration::from_millis(8_000));
    let abort = fs.sync.as_ref().expect("a sync handle").reads_abort.clone();
    let started = std::time::Instant::now();
    let got = std::thread::scope(|scope| {
        let read = scope.spawn(|| strict_read_of(&fs, file));
        std::thread::sleep(Duration::from_millis(300));
        abort.store(true, std::sync::atomic::Ordering::Relaxed);
        read.join().unwrap()
    });
    assert_eq!(got, Err(Code::Io));
    assert!(
        started.elapsed() < Duration::from_millis(3_000),
        "ended after {:?}",
        started.elapsed()
    );
}

/// The abort flag only ends a wait: a read whose replica is already at the
/// position it is owed is served, flag or not.
#[test]
fn an_abort_does_not_refuse_a_read_the_replica_already_satisfies() {
    let (_meta, fs, _tmp, _core, file) = lagging(true, false);
    fs.sync
        .as_ref()
        .expect("a sync handle")
        .reads_abort
        .store(true, std::sync::atomic::Ordering::Relaxed);
    assert_eq!(strict_read_of(&fs, file), Ok(true));
}

/// A caller's interrupt that came with the abort stays `EINTR`, not `EIO`.
#[test]
fn an_interrupt_with_an_abort_ends_eintr() {
    let (meta, fs, _tmp, _core, file) = lagging(true, true);
    meta.session().set_budget_ms(50);
    meta.set_strict_wait_span(Duration::from_millis(8_000));
    fs.sync
        .as_ref()
        .expect("a sync handle")
        .reads_abort
        .store(true, std::sync::atomic::Ordering::Relaxed);
    let caller = Caller::root();
    let cancel = constellation_vfs::CancelToken::new();
    cancel.cancel();
    let got = Blocking::run(|r| {
        fs.getattr(
            &ctx(OpKind::Getattr, &caller).with_cancel(&cancel),
            file,
            None,
            r,
        )
    });
    assert_eq!(got.map(|_| ()).map_err(|e| e.code()), Err(Code::Intr));
}
