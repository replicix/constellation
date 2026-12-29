//! A committed change of another node that no claim carried is kept aside, not lost.

use constellation_fs_core::types::ROOT_INO;
use constellation_meta::{BackupTx, LogRecord, Meta, Rid, TailArgs, TouchSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

/// A committed row without a request cannot be queued: it goes to the kept changes at the
/// takeover itself.
#[test]
fn a_committed_streamed_row_without_a_request_is_kept() {
    let meta = Meta::open_in_memory().unwrap();
    let records = [LogRecord::Create {
        parent: ROOT_INO,
        name: "no-request".into(),
        ino: (1u64 << 40) | 7,
        mode: 0o644,
        uid: 0,
        gid: 0,
        time_ns: 1,
    }];
    meta.install_streamed_committed(1, 1, 2, 2, &records, true, (0, 0))
        .unwrap();
    meta.strand_for_takeover(2, &[], None).unwrap();
    assert!(meta.pending_replays().unwrap().is_empty());
    assert_eq!(meta.child_ino(ROOT_INO, "no-request").unwrap(), None);
    let kept = meta.kept_aside().unwrap();
    assert_eq!(kept.len(), 1, "{kept:?}");
    assert_eq!(
        meta.kept_aside_records(&kept[0].id).unwrap().as_deref(),
        Some(records.as_slice())
    );
}

/// Counts the events at ERROR.
struct Errors(Arc<AtomicUsize>);

impl tracing::Subscriber for Errors {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        if *event.metadata().level() == tracing::Level::ERROR {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

/// A root's own bookkeeping rows are streamed as committed and name no request. A takeover
/// without a tail keeps none of them and reports nothing.
#[test]
fn a_bookkeeping_row_is_neither_kept_nor_reported() {
    let meta = Meta::open_in_memory().unwrap();
    let records = [LogRecord::DelegateNode {
        node: 3,
        gen: 7,
        dirs: Vec::new(),
    }];
    meta.install_streamed_committed(1, 1, 2, 2, &records, true, (0, 0))
        .unwrap();
    let errors = Arc::new(AtomicUsize::new(0));
    tracing::subscriber::with_default(Errors(errors.clone()), || {
        meta.strand_for_takeover(2, &[], None).unwrap();
    });
    assert_eq!(meta.kept_aside().unwrap(), []);
    assert_eq!(errors.load(Ordering::Relaxed), 0);
}

fn create(name: &str, ino: u64) -> LogRecord {
    LogRecord::Create {
        parent: ROOT_INO,
        name: name.into(),
        ino,
        mode: 0o644,
        uid: 0,
        gid: 0,
        time_ns: 1,
    }
}

/// A row without a request is known by its place alone: it has to keep it, or it stays listed
/// when a later claim ships it.
#[test]
fn a_kept_row_without_a_request_goes_when_a_claim_ships_it() {
    let meta = Meta::open_in_memory().unwrap();
    let record = create("shipped-later", (1u64 << 40) | 9);
    meta.install_streamed_committed(1, 1, 2, 2, std::slice::from_ref(&record), true, (0, 0))
        .unwrap();
    meta.strand_for_takeover(2, &[], None).unwrap();
    let kept = meta.kept_aside().unwrap();
    assert_eq!((kept[0].epoch, kept[0].first), (1, 2), "{kept:?}");
    let reshipped = [
        LogRecord::TailOf {
            epoch: 1,
            jseq: 2,
            last: 2,
        },
        record,
    ];
    meta.apply_segment(1, 2, &reshipped, &TouchSet::default())
        .unwrap();
    assert_eq!(meta.kept_aside().unwrap(), []);
}

/// One change, kept from the replay queue (no place) and from a backup's tail (its place): one
/// entry, the one with the place, in either order.
#[test]
fn a_change_kept_twice_is_listed_once() {
    for queue_first in [true, false] {
        let meta = Meta::open_in_memory().unwrap();
        let rid = Rid {
            node: 4,
            incarnation: 1,
            seq: 1,
        };
        let records = [
            create("twice", (1u64 << 40) | 10),
            LogRecord::Completed { rid },
        ];
        let from_queue = || {
            meta.install_streamed_committed(1, 1, 2, 2, &records, true, (0, 0))
                .unwrap();
            meta.strand_for_takeover(2, &[], None).unwrap();
            let queued = meta.pending_replays().unwrap();
            meta.forget_replay(queued[0].queue_seq).unwrap();
        };
        let from_tail = || {
            let row = |first, records: Vec<LogRecord>| BackupTx {
                first,
                last: first,
                records,
                origin: (0, 0),
            };
            meta.backup_append(1001, &[row(2, records.to_vec())])
                .unwrap();
            meta.backup_append(1002, &[row(3, Vec::new())]).unwrap();
            meta.backup_trim(1002, 0, &[]).unwrap();
        };
        if queue_first {
            from_queue();
            from_tail();
        } else {
            from_tail();
            from_queue();
        }
        let kept = meta.kept_aside().unwrap();
        assert_eq!(kept.len(), 1, "queue first {queue_first}: {kept:?}");
        assert_eq!(kept[0].first, 2, "queue first {queue_first}: {kept:?}");
    }
}

/// A live delegate's row goes aside, and ends when the delegate's row is appended after all.
#[test]
fn a_kept_delegate_row_goes_when_it_is_appended_after_all() {
    let meta = Meta::open_in_memory().unwrap();
    let rid = Rid {
        node: 4,
        incarnation: 1,
        seq: 2,
    };
    let records = [
        create("appended", (1u64 << 40) | 11),
        LogRecord::Completed { rid },
    ];
    meta.install_streamed_committed(1, 1, 2, 2, &records, true, (7, 1))
        .unwrap();
    meta.strand_for_takeover(2, &[], None).unwrap();
    let queued = meta.pending_replays().unwrap();
    meta.forget_replay(queued[0].queue_seq).unwrap();
    assert_eq!(meta.kept_aside().unwrap().len(), 1);
    meta.apply_segment(1, 2, &records, &TouchSet::default())
        .unwrap();
    assert_eq!(meta.kept_aside().unwrap(), []);
    assert!(meta.child_ino(ROOT_INO, "appended").unwrap().is_some());
}

/// A kept row without a request, epoch 1, number 2.
fn kept_without_a_request(record: &LogRecord) -> Meta {
    let meta = Meta::open_in_memory().unwrap();
    meta.install_streamed_committed(1, 1, 2, 2, std::slice::from_ref(record), true, (0, 0))
        .unwrap();
    meta.strand_for_takeover(2, &[], None).unwrap();
    assert_eq!(meta.kept_aside().unwrap().len(), 1);
    meta
}

/// The log gives the number again with other records: the row stays.
#[test]
fn a_number_given_again_does_not_end_a_kept_row() {
    let meta = kept_without_a_request(&create("kept", (1u64 << 40) | 12));
    let others = [
        LogRecord::TailOf {
            epoch: 1,
            jseq: 2,
            last: 2,
        },
        create("other", (1u64 << 40) | 13),
    ];
    meta.apply_segment(1, 2, &others, &TouchSet::default())
        .unwrap();
    assert_eq!(meta.kept_aside().unwrap().len(), 1);
}

/// The node itself claims later with the row in a tail, and ships it: no segment of it is
/// applied here.
#[test]
fn a_kept_row_without_a_request_goes_when_this_node_ships_it() {
    let record = create("own-ship", (1u64 << 40) | 14);
    let meta = kept_without_a_request(&record);
    meta.backup_append(
        1,
        &[BackupTx {
            first: 2,
            last: 2,
            records: vec![record],
            origin: (0, 0),
        }],
    )
    .unwrap();
    let tail = TailArgs {
        epoch: 1,
        through: 2,
        config_version: 1,
        class: None,
    };
    meta.reship_at_takeover(None, Some(tail)).unwrap();
    let seqs: Vec<u64> = meta
        .take_journal_grouped(64)
        .unwrap()
        .into_iter()
        .flat_map(|(_, batch)| batch.into_iter().map(|(seq, _)| seq))
        .collect();
    assert!(!seqs.is_empty(), "set-up: the tail is journaled");
    meta.ack_shipped(&seqs, 1, None).unwrap();
    assert_eq!(meta.kept_aside().unwrap(), []);
}
