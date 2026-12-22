//! `Meta::outcome_row`, `outcome_row_tx`, `holder_appends_from` and
//! `deleg_gens_awaiting_end` against the reads they replaced, over random
//! journals (holes, whole and partial acks, strands, epoch changes, dropped
//! transactions), where their reads start, and readers parked inside them.

use crate::mutate::{execute, MutateOp};
use crate::record::LogRecord;
use crate::rid::Rid;
use crate::session::Position;
use crate::store::inbox::InboxAck;
use crate::store::local::{self, probe, JournalTxHead};
use crate::store::{journal, Meta};
use crate::MetaStore;
use constellation_fs_core::types::ROOT_INO;
use constellation_types::Code;
use fjall::Readable;
use std::collections::BTreeSet;
use std::sync::mpsc;
use std::sync::Arc;
use std::time::Duration;

const GENS: [u64; 3] = [3, 7, 9];

fn rid(seq: u64) -> Rid {
    Rid {
        node: 7,
        incarnation: 1,
        seq,
    }
}

fn root_create(meta: &Meta, n: u64) {
    let op = MutateOp::Create {
        parent: ROOT_INO,
        name: format!("r{n}"),
        ino: (7 << 40) | n,
        mode: 0o644,
        uid: 0,
        gid: 0,
    };
    execute(meta, &op, Some(rid(n))).expect("create");
}

/// A root's append of generation `gen`'s transaction `idx`.
fn append(meta: &Meta, gen: u64, idx: u64, n: u64) {
    let records = [
        LogRecord::Create {
            parent: ROOT_INO,
            name: format!("d{n}"),
            ino: (2 << 40) | n,
            mode: 0o644,
            uid: 0,
            gid: 0,
            time_ns: 5,
        },
        LogRecord::Completed { rid: rid(n) },
    ];
    meta.apply_delegate_tx(&records, Some(rid(n)), gen, idx, Position::ZERO)
        .expect("append");
}

fn heads(meta: &Meta) -> Vec<(u64, JournalTxHead)> {
    local::read_journal_tx_heads(&meta.db.read_tx(), meta).expect("heads")
}

fn ship(meta: &Meta, txs: &[(u64, u64)], seg: &mut u64) {
    let seqs: Vec<u64> = txs.iter().flat_map(|(a, b)| *a..=*b).collect();
    *seg += 1;
    meta.ack_journal_rows_at(&seqs, *seg).expect("ack");
}

/// A delegate transaction of `records` alone, no op.
fn append_records(meta: &Meta, gen: u64, idx: u64, rid: Option<Rid>, records: &[LogRecord]) {
    meta.apply_delegate_tx(records, rid, gen, idx, Position::ZERO)
        .expect("append");
}

fn atime(n: u64) -> LogRecord {
    LogRecord::Atime {
        ino: (2 << 40) | n,
        atime_ns: 7,
        time_ns: 7,
    }
}

fn inbox_ack(n: u64) -> InboxAck {
    InboxAck {
        epoch: 1,
        node: 7,
        n,
        i: 0,
    }
}

/// Every journal seq of the outstanding transactions.
fn seqs(meta: &Meta) -> Vec<u64> {
    let r = meta.db.read_tx();
    r.iter(&meta.journal_ks)
        .map(|g| u64::from_be_bytes(g.key().expect("row")[..].try_into().expect("seq")))
        .collect()
}

/// The `completed` rows of `rids` that sit at a journal position, and those
/// of them that carry their transaction's first seq.
fn positioned(meta: &Meta, rids: u64) -> (u64, u64) {
    let r = meta.db.read_tx();
    (1..=rids)
        .filter_map(|n| r.get(&meta.completed, rid(n).to_key()).expect("row"))
        .filter(|v| v[..8] != [0; 8])
        .fold((0, 0), |(all, first), v| {
            (all + 1, first + u64::from(matches!(v.len(), 24 | 27)))
        })
}

/// The head lookup as it was: the reverse seek alone.
fn old_head(r: &impl Readable, meta: &Meta, r_id: Rid) -> Option<(u64, JournalTxHead)> {
    let v = r.get(&meta.completed, r_id.to_key()).expect("completed")?;
    let position = u64::from_be_bytes(v[0..8].try_into().expect("8 bytes"));
    if position == 0 {
        return None;
    }
    let guard = r
        .range(&meta.journal_tx, ..=local::tx_key(position))
        .next_back()?;
    let (k, v) = guard.into_inner().expect("head");
    let head: JournalTxHead = postcard::from_bytes(&v).expect("decode");
    (head.last >= position).then(|| {
        (
            u64::from_be_bytes(k.as_ref().try_into().expect("key")),
            head,
        )
    })
}

/// Every `journal_origin` key live in `r` above the acked watermark, from
/// the start of the keyspace.
fn old_origins(r: &impl Readable, meta: &Meta) -> Vec<(u64, u64, u64)> {
    let acked = journal::acked_watermark(r, &meta.local).expect("watermark");
    r.iter(&meta.journal_origin)
        .map(|g| {
            let k = g.key().expect("origin");
            let word =
                |i: usize| u64::from_be_bytes(k[i * 8..i * 8 + 8].try_into().expect("8 bytes"));
            (word(0), word(1), word(2))
        })
        .filter(|(_, _, first)| *first > acked)
        .collect()
}

fn old_appends(meta: &Meta, gen: u64, from: u64) -> Vec<(u64, u64)> {
    let r = meta.db.read_tx();
    old_origins(&r, meta)
        .into_iter()
        .filter(|(g, idx, _)| *g == gen && *idx >= from)
        .filter_map(|(_, idx, first)| {
            local::get_journal_tx_head(&r, meta, first)
                .expect("head")
                .filter(|h| h.appended)
                .map(|h| (idx, h.last))
        })
        .collect()
}

fn old_awaiting(r: &impl Readable, meta: &Meta, live: &BTreeSet<u64>) -> Vec<u64> {
    let gens: BTreeSet<u64> = old_origins(r, meta).into_iter().map(|o| o.0).collect();
    gens.into_iter()
        .filter(|g| !live.contains(g))
        .filter(|g| {
            r.get(&meta.local, local::deleg_void_cut_key(*g))
                .expect("cut")
                .is_none()
        })
        .collect()
}

#[derive(Default)]
struct Seen {
    held: u64,
    cut: u64,
    rows: u64,
    no_rows: u64,
    appends: u64,
    awaiting: u64,
}

/// The oracle that asks no head: a rid whose completion is still a journal
/// row, written by a transaction that had a head (every one but `headless`),
/// is answered with a transaction at or below it.
fn check_held(meta: &Meta, headless: &BTreeSet<Rid>, seen: &mut Seen, at: &str) {
    let r = meta.db.read_tx();
    for g in r.iter(&meta.journal_ks) {
        let (k, v) = g.into_inner().expect("row");
        let seq = u64::from_be_bytes(k[..].try_into().expect("seq"));
        let (LogRecord::Completed { rid } | LogRecord::Refused { rid, .. }) =
            LogRecord::from_postcard(&v).expect("record")
        else {
            continue;
        };
        if headless.contains(&rid) || meta.completed_position(rid).expect("row") != Some(seq) {
            continue;
        }
        let got = meta.outcome_row(rid).expect("outcome_row");
        assert!(
            got.is_some_and(|o| o.jseq <= seq),
            "{at}: {rid:?} is a journal row at {seq} and not held"
        );
        seen.held += 1;
    }
}

fn check(meta: &Meta, rids: u64, seen: &mut Seen, at: &str) {
    for n in 1..=rids {
        let r = meta.db.read_tx();
        let old = old_head(&r, meta, rid(n));
        let got = meta.outcome_row(rid(n)).expect("outcome_row");
        assert_eq!(
            got.map(|o| (o.jseq, o.gen, o.idx, o.class)),
            old.as_ref().map(|(f, h)| (*f, h.gen, h.idx, h.class)),
            "{at}: outcome_row({n})"
        );
        assert_eq!(
            crate::store::inbox::outcome_row_tx(&r, meta, rid(n)).expect("outcome_row_tx"),
            old.as_ref().map(|(f, h)| (*f, h.epoch, h.last)),
            "{at}: outcome_row_tx({n})"
        );
        if old.is_some() {
            seen.rows += 1;
        } else {
            seen.no_rows += 1;
        }
    }
    for gen in [0, 1].into_iter().chain(GENS) {
        for from in [0, 1, 4, 11, 40, u64::MAX] {
            let old = if gen == 0 {
                Vec::new()
            } else {
                old_appends(meta, gen, from)
            };
            seen.appends += old.len() as u64;
            assert_eq!(
                meta.holder_appends_from(gen, from).expect("appends"),
                old,
                "{at}: holder_appends_from({gen}, {from})"
            );
        }
    }
    for live in [BTreeSet::new(), BTreeSet::from([7])] {
        let r = meta.db.read_tx();
        let old = old_awaiting(&r, meta, &live);
        seen.awaiting += old.len() as u64;
        assert_eq!(
            meta.deleg_gens_awaiting_end(&live).expect("awaiting"),
            old,
            "{at}: deleg_gens_awaiting_end({live:?})"
        );
        let tx = meta.db.write_tx();
        assert_eq!(
            local::deleg_gens_awaiting_end_tx(&tx, meta, &live).expect("awaiting"),
            old,
            "{at}: deleg_gens_awaiting_end_tx({live:?})"
        );
    }
}

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

#[test]
fn the_bounded_reads_answer_what_the_walks_answered() {
    let mut seen = Seen::default();
    for seed in 1..=24u64 {
        let dir = tempfile::tempdir().expect("dir");
        let mut meta = Meta::open(dir.path()).expect("open");
        let mut rng = Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15));
        let (mut n, mut seg, mut epoch) = (0u64, 0u64, 1u64);
        let mut next_idx = [1u64; 3];
        meta.set_holder_epoch(epoch);
        let mut headless = BTreeSet::new();
        for step in 0..80 {
            match rng.below(22) {
                0 | 1 => {
                    n += 1;
                    root_create(&meta, n);
                }
                2..=6 => {
                    n += 1;
                    let g = rng.below(3) as usize;
                    append(&meta, GENS[g], next_idx[g], n);
                    next_idx[g] += 1 + rng.below(3) / 2;
                }
                // An index below the generation's others (and below any
                // floor raised past them).
                7 => {
                    n += 1;
                    let g = rng.below(3) as usize;
                    append(&meta, GENS[g], 1 + rng.below(next_idx[g]), n);
                }
                // The journal head ships, in order.
                8 | 9 => {
                    let all = heads(&meta);
                    let k = rng.below(all.len() as u64 + 1) as usize;
                    let txs: Vec<(u64, u64)> = all[..k].iter().map(|(f, h)| (*f, h.last)).collect();
                    ship(&meta, &txs, &mut seg);
                }
                // Out of order, around held transactions.
                10 | 11 => {
                    let txs: Vec<(u64, u64)> = heads(&meta)
                        .iter()
                        .filter(|_| rng.below(3) != 0)
                        .map(|(f, h)| (*f, h.last))
                        .collect();
                    ship(&meta, &txs, &mut seg);
                }
                12 => {
                    epoch += 1;
                    meta.set_holder_epoch(epoch);
                    if rng.below(2) == 0 {
                        meta.strand_below_epoch(epoch - rng.below(2))
                            .expect("strand");
                    }
                }
                // A journal row with no transaction over it.
                13 => {
                    let mut tx = meta.db.write_tx();
                    n += 1;
                    headless.insert(rid(n));
                    journal::append_completion_tx(
                        &mut tx,
                        &meta.journal_ks,
                        &meta.local,
                        &meta.completed,
                        &meta.recent_pos,
                        rid(n),
                    )
                    .expect("row");
                    tx.commit().expect("commit");
                }
                // A transaction that removes keys and is dropped, with the
                // floors raised inside it.
                14 => {
                    let mut tx = meta.db.write_tx();
                    for (first, h) in heads(&meta) {
                        local::remove_journal_origin(&mut tx, &meta, h.gen, h.idx, first);
                    }
                    drop(tx);
                    meta.raise_origin_floors();
                }
                // A partial ack: any of the journal's rows.
                15 => {
                    let some: Vec<u64> = seqs(&meta)
                        .into_iter()
                        .filter(|_| rng.below(3) == 0)
                        .collect();
                    meta.ack_journal_rows_at(&some, seg + 1).expect("ack");
                    seg += 1;
                }
                // The watermark moves, mid-transaction or not.
                16 => {
                    let all = seqs(&meta);
                    if !all.is_empty() {
                        let upto = all[rng.below(all.len() as u64) as usize];
                        meta.ack_journal(upto).expect("ack");
                        meta.report_rolled_back();
                    }
                }
                // Transactions of atime rows only, of an inbox ack only, and
                // with several completions.
                17 => {
                    n += 1;
                    let g = rng.below(3) as usize;
                    let records = match rng.below(3) {
                        0 => vec![atime(n)],
                        1 => vec![inbox_ack(n).record()],
                        _ => vec![
                            LogRecord::Completed { rid: rid(n) },
                            atime(n),
                            LogRecord::Completed { rid: rid(n + 1) },
                            inbox_ack(n).record(),
                        ],
                    };
                    let with = (records.len() > 1).then(|| rid(n));
                    append_records(&meta, GENS[g], next_idx[g], with, &records);
                    next_idx[g] += 1;
                    n += 1;
                }
                18 => {
                    n += 1;
                    meta.journal_inbox_ack(inbox_ack(n), None)
                        .expect("inbox ack");
                    let mut tx = meta.db.write_tx();
                    meta.journal_refusal_tx(&mut tx, rid(n), Code::from_wire(2))
                        .expect("refusal");
                    tx.commit().expect("commit");
                }
                // A generation ends.
                19 => {
                    let g = GENS[rng.below(3) as usize];
                    let mut tx = meta.db.write_tx();
                    local::bump_void_cut_tx(&mut tx, &meta.local, g, 1).expect("cut");
                    tx.commit().expect("commit");
                    seen.cut += 1;
                }
                // A put in a dropped transaction.
                20 => {
                    let mut tx = meta.db.write_tx();
                    local::put_journal_origin(&mut tx, &meta, 11, 4, 1 << 40);
                }
                _ => {
                    drop(meta);
                    meta = Meta::open(dir.path()).expect("reopen");
                    meta.set_holder_epoch(epoch);
                }
            }
            check(&meta, n, &mut seen, &format!("seed {seed} step {step}"));
            check_held(
                &meta,
                &headless,
                &mut seen,
                &format!("seed {seed} step {step}"),
            );
        }
    }
    assert!(
        seen.rows > 1000
            && seen.no_rows > 1000
            && seen.appends > 1000
            && seen.awaiting > 100
            && seen.cut > 20
            && seen.held > 1000,
        "the journals were too thin: {} held, {} rows, {} without, {} appends, {} awaiting",
        seen.held,
        seen.rows,
        seen.no_rows,
        seen.appends,
        seen.awaiting
    );
}

/// A partial ack that takes the completion's own row, its neighbour, or the
/// transaction's first and a later one, leaves the head: the answer stays
/// "wait for that transaction".
#[test]
fn a_partial_ack_keeps_the_answer() {
    for case in 0..4 {
        let meta = Meta::open_in_memory().expect("open");
        root_create(&meta, 1);
        meta.journal_inbox_ack(inbox_ack(1), None).expect("ack row");
        let all = heads(&meta);
        let (first, head) = (all[0].0, all[0].1.last);
        let position = meta.completed_position(rid(1)).expect("row").expect("run");
        assert!(first < position && position <= head);
        match case {
            0 => meta.ack_journal_rows_at(&[position], 1),
            1 => meta.ack_journal_rows_at(&[first + 1], 1),
            // The set names the head's key and not the completion.
            2 => meta.ack_journal_rows_at(&[first, all[1].0], 1),
            _ => meta.ack_journal(position - 1),
        }
        .expect("ack");
        assert!(heads_at(&meta, first), "case {case}");
        let row = meta.outcome_row(rid(1)).expect("read");
        assert_eq!(row.map(|o| o.jseq), Some(first), "case {case}");
    }
}

fn heads_at(meta: &Meta, first: u64) -> bool {
    meta.db
        .read_tx()
        .get(&meta.journal_tx, local::tx_key(first))
        .expect("head")
        .is_some()
}

/// Every production writer of a positioned row records its transaction.
#[test]
fn a_journaled_completion_names_its_transaction() {
    let meta = Meta::open_in_memory().expect("open");
    root_create(&meta, 1);
    append(&meta, 7, 1, 2);
    let mut tx = meta.db.write_tx();
    meta.journal_refusal_tx(&mut tx, rid(3), Code::from_wire(2))
        .expect("refusal");
    tx.commit().expect("commit");
    append_records(
        &meta,
        7,
        2,
        Some(rid(4)),
        &[
            LogRecord::Completed { rid: rid(4) },
            LogRecord::Completed { rid: rid(5) },
            LogRecord::Refused {
                rid: rid(6),
                code: Code::from_wire(2),
            },
        ],
    );
    assert_eq!(positioned(&meta, 6), (6, 6));
    let all = heads(&meta);
    for n in 1..=6 {
        let row = completed(&meta, rid(n));
        let position = u64::from_be_bytes(row[..8].try_into().expect("position"));
        let holds = all
            .iter()
            .find(|(f, h)| *f <= position && position <= h.last);
        assert_eq!(
            row[row.len() - 8..],
            holds.expect("head").0.to_be_bytes(),
            "rid {n}"
        );
    }
    assert_eq!(
        meta.refused_code(rid(6)).expect("code"),
        Some(Code::from_wire(2))
    );
    assert_eq!(meta.refused_code(rid(1)).expect("code"), None);
}

/// Rows with their transaction's seq are answered by a point read, shipped
/// or held.
#[test]
fn outcome_row_seeks_for_no_head() {
    let meta = Meta::open_in_memory().expect("open");
    let mut seg = 0;
    for n in 1..=20 {
        root_create(&meta, n);
    }
    let all = heads(&meta);
    let txs: Vec<(u64, u64)> = all[1..].iter().map(|(f, h)| (*f, h.last)).collect();
    ship(&meta, &txs, &mut seg);
    probe::HEAD_SEEKS.with(|c| c.set(0));
    assert!(meta.outcome_row(rid(1)).expect("held").is_some());
    for n in 2..=20 {
        assert_eq!(meta.outcome_row(rid(n)).expect("shipped"), None);
    }
    assert_eq!(probe::HEAD_SEEKS.with(|c| c.get()), 0);
}

fn floor_of(meta: &Meta, gen: u64) -> Option<u64> {
    meta.origin_floors
        .lock()
        .expect("floors")
        .get(&gen)
        .map(|f| f.floor)
}

fn walks() -> Vec<(u64, u64)> {
    probe::WALKS.with(|w| std::mem::take(&mut *w.borrow_mut()))
}

/// The walks start at the lowest live key as soon as the ack has committed.
#[test]
fn the_origin_reads_start_at_the_lowest_live_key() {
    let meta = Meta::open_in_memory().expect("open");
    let mut seg = 0;
    for idx in 1..=20 {
        append(&meta, 7, idx, idx);
    }
    let all = heads(&meta);
    let txs: Vec<(u64, u64)> = all[..19].iter().map(|(f, h)| (*f, h.last)).collect();
    ship(&meta, &txs, &mut seg);
    assert_eq!(floor_of(&meta, 7), Some(20));
    walks();
    assert_eq!(meta.holder_appends(7).expect("appends").len(), 1);
    assert_eq!(
        meta.deleg_gens_awaiting_end(&BTreeSet::new())
            .expect("awaiting"),
        vec![7]
    );
    assert_eq!(walks(), vec![(7, 20), (7, 20)]);
    let last = &all[19];
    ship(&meta, &[(last.0, last.1.last)], &mut seg);
    assert_eq!(floor_of(&meta, 7), None);
}

/// A strand with no later ack leaves no floor behind.
#[test]
fn a_strand_raises_the_floors() {
    let meta = Meta::open_in_memory().expect("open");
    meta.set_holder_epoch(1);
    for idx in 1..=5 {
        append(&meta, 7, idx, idx);
    }
    meta.strand_deposed(2).expect("strand");
    assert!(heads(&meta).is_empty(), "the strand took the rows");
    assert_eq!(floor_of(&meta, 7), None);
}

/// A generation whose only put was dropped goes with the next raise.
#[test]
fn a_dropped_put_leaves_no_entry() {
    let meta = Meta::open_in_memory().expect("open");
    let mut tx = meta.db.write_tx();
    local::put_journal_origin(&mut tx, &meta, 11, 4, 100);
    drop(tx);
    assert_eq!(floor_of(&meta, 11), Some(4));
    meta.raise_origin_floors();
    assert_eq!(floor_of(&meta, 11), None);
}

/// The open reads one key per generation.
#[test]
fn the_open_seeks_once_per_generation() {
    let dir = tempfile::tempdir().expect("dir");
    let meta = Meta::open(dir.path()).expect("open");
    for (n, gen) in GENS.iter().enumerate() {
        for idx in 1..=30 {
            append(&meta, *gen, idx, n as u64 * 100 + idx);
        }
    }
    drop(meta);
    probe::LOAD_SEEKS.with(|c| c.set(0));
    let meta = Meta::open(dir.path()).expect("reopen");
    assert_eq!(probe::LOAD_SEEKS.with(|c| c.get()), 4);
    assert!(GENS.iter().all(|g| floor_of(&meta, *g) == Some(1)));
}

#[test]
#[cfg(debug_assertions)]
#[should_panic(expected = "has keys and no floor")]
fn a_missing_floor_is_caught_in_debug() {
    let meta = Meta::open_in_memory().expect("open");
    append(&meta, 7, 1, 1);
    meta.origin_floors.lock().expect("floors").clear();
    let _ = meta.holder_appends(7);
}

/// Runs `writer` while `holder_appends(7)` is parked between its snapshot
/// and its floor read (the writer blocks on the floors mutex, or, were the
/// two not under one lock, finishes), and returns what the reader saw.
fn parked_read(meta: &Arc<Meta>, writer: impl FnOnce(&Meta) + Send + 'static) -> Vec<u64> {
    let (parked_tx, parked_rx) = mpsc::channel();
    let (go_tx, go_rx) = mpsc::channel::<()>();
    let reader = {
        let meta = meta.clone();
        std::thread::spawn(move || {
            probe::SNAPSHOT_GAP.with(|h| {
                *h.borrow_mut() = Some(Box::new(move || {
                    parked_tx.send(()).expect("parked");
                    go_rx.recv_timeout(Duration::from_secs(20)).expect("go");
                }))
            });
            meta.holder_appends(7).expect("appends")
        })
    };
    parked_rx
        .recv_timeout(Duration::from_secs(20))
        .expect("the reader parks");
    let (done_tx, done_rx) = mpsc::channel();
    let writer = {
        let meta = meta.clone();
        std::thread::spawn(move || {
            writer(&meta);
            done_tx.send(()).expect("done");
        })
    };
    let _ = done_rx.recv_timeout(Duration::from_secs(2));
    go_tx.send(()).expect("go");
    let seen = reader.join().expect("reader");
    writer.join().expect("writer");
    seen.into_iter().map(|(idx, _)| idx).collect()
}

fn ship_idx(meta: &Meta, idx: u64, seg: u64) {
    let (first, head) = heads(meta)
        .into_iter()
        .find(|(_, h)| h.idx == idx)
        .expect("the transaction");
    let seqs: Vec<u64> = (first..=head.last).collect();
    meta.ack_journal_rows_at(&seqs, seg).expect("ack");
}

/// A floor raised past a row the reader's snapshot holds.
#[test]
fn a_parked_reader_keeps_the_rows_of_its_snapshot_over_two_acks() {
    let meta = Arc::new(Meta::open_in_memory().expect("open"));
    for idx in [5, 9] {
        append(&meta, 7, idx, idx);
    }
    let seen = parked_read(&meta, |meta| {
        ship_idx(meta, 5, 1);
        ship_idx(meta, 9, 2);
    });
    assert_eq!(seen, vec![5, 9]);
}

/// A floor read before a lower key was put, with a snapshot that holds it.
#[test]
fn a_parked_reader_never_mixes_an_old_floor_with_a_new_snapshot() {
    let meta = Arc::new(Meta::open_in_memory().expect("open"));
    for idx in [5, 9] {
        append(&meta, 7, idx, idx);
    }
    let seen = parked_read(&meta, |meta| {
        append(meta, 7, 3, 3);
        ship_idx(meta, 9, 1);
    });
    assert_eq!(seen, vec![5, 9]);
}

fn completed(meta: &Meta, r_id: Rid) -> Vec<u8> {
    meta.db
        .read_tx()
        .get(&meta.completed, r_id.to_key())
        .expect("read")
        .expect("row")
        .to_vec()
}

fn put_completed(meta: &Meta, r_id: Rid, row: Vec<u8>) {
    let mut tx = meta.db.write_tx();
    tx.insert(&meta.completed, r_id.to_key(), row);
    tx.commit().expect("commit");
}

/// Rows from before the transaction's key was recorded, and rows of an
/// unknown length.
#[test]
fn a_row_without_the_key_is_found_by_the_seek() {
    let meta = Meta::open_in_memory().expect("open");
    root_create(&meta, 1);
    let mut tx = meta.db.write_tx();
    meta.journal_refusal_tx(&mut tx, rid(2), Code::from_wire(2))
        .expect("refusal");
    tx.commit().expect("commit");
    for (n, len) in [(1, 16), (2, 19)] {
        let mut row = completed(&meta, rid(n));
        let want = meta.outcome_row(rid(n)).expect("read");
        assert!(want.is_some());
        row.truncate(len);
        put_completed(&meta, rid(n), row);
        probe::HEAD_SEEKS.with(|c| c.set(0));
        assert_eq!(meta.outcome_row(rid(n)).expect("read"), want, "{len}");
        assert_eq!(probe::HEAD_SEEKS.with(|c| c.get()), 1, "{len}");
    }
    let mut row = completed(&meta, rid(1));
    row.push(0);
    put_completed(&meta, rid(1), row);
    assert!(meta.outcome_row(rid(1)).is_err());
    assert!(meta.refused_code(rid(1)).is_err());
}

/// Rid 2's row naming the older transaction's head, or a key with none.
fn forged(shift_to_older: bool) -> (Meta, Option<u64>) {
    let meta = Meta::open_in_memory().expect("open");
    root_create(&meta, 1);
    root_create(&meta, 2);
    let all = heads(&meta);
    let mut row = completed(&meta, rid(2));
    let key = if shift_to_older {
        all[0].0
    } else {
        all[1].0 + 1
    };
    row.truncate(16);
    row.extend_from_slice(&key.to_be_bytes());
    put_completed(&meta, rid(2), row);
    (meta, Some(all[1].0))
}

#[test]
fn a_recorded_key_that_does_not_answer_falls_back_to_the_seek() {
    for older in [false, true] {
        let answer = std::panic::catch_unwind(|| {
            let (meta, want) = forged(older);
            let got = meta.outcome_row(rid(2)).expect("read").map(|o| o.jseq);
            (got, want)
        });
        if cfg!(debug_assertions) {
            assert!(answer.is_err(), "older {older}: not caught");
        } else {
            let (got, want) = answer.expect("no panic");
            assert_eq!(got, want, "older {older}");
        }
    }
}

/// The lookup reads the row and its head from one snapshot.
#[test]
fn a_lookup_parked_before_its_head_keeps_its_snapshot() {
    let meta = Arc::new(Meta::open_in_memory().expect("open"));
    root_create(&meta, 1);
    let all = heads(&meta);
    let (first, last) = (all[0].0, all[0].1.last);
    let writer = meta.clone();
    probe::HEAD_GAP.with(|h| {
        *h.borrow_mut() = Some(Box::new(move || {
            let writer = writer.clone();
            std::thread::spawn(move || ship(&writer, &[(first, last)], &mut 0))
                .join()
                .expect("ship");
        }))
    });
    let got = meta.outcome_row(rid(1)).expect("read");
    assert_eq!(got.map(|o| o.jseq), Some(first));
    assert!(!heads_at(&meta, first), "the ship ran");
}

/// A strand gives no journal seq back.
#[test]
fn a_stranded_seq_is_not_used_again() {
    let meta = Meta::open_in_memory().expect("open");
    meta.set_holder_epoch(1);
    for idx in 1..=5 {
        append(&meta, 7, idx, idx);
    }
    let top = seqs(&meta).into_iter().max().expect("rows");
    meta.strand_deposed(2).expect("strand");
    assert!(seqs(&meta).is_empty());
    let next = journal::peek_next_seq(&meta.db.read_tx(), &meta.local).expect("next");
    assert!(next > top, "{next} <= {top}");
    assert_eq!(positioned(&meta, 5), (0, 0));
}

/// A bracket stamps the rows of its own store only.
#[test]
fn a_bracket_of_another_store_stamps_nothing() {
    let (a, b) = (
        Meta::open_in_memory().expect("open"),
        Meta::open_in_memory().expect("open"),
    );
    let _bracket = journal::TxFirstGuard::set(&a.local, 1);
    assert_eq!(Meta::encode_completed_row(5, 0, &b.local).len(), 16);
    assert_eq!(Meta::encode_completed_row(5, 0, &a.local).len(), 24);
}

/// A rebuild's copy leaves the other journal's key behind.
#[test]
fn a_rebuild_copies_no_transaction_key() {
    let side = Meta::open_in_memory().expect("open");
    root_create(&side, 1);
    let mut tx = side.db.write_tx();
    side.journal_refusal_tx(&mut tx, rid(2), Code::from_wire(2))
        .expect("refusal");
    tx.commit().expect("commit");
    let meta = Meta::open_in_memory().expect("open");
    meta.replace_ns_from_rebuilt(&side, &Default::default())
        .expect("rebuild");
    for (n, len) in [(1, 16), (2, 19)] {
        assert_eq!(completed(&meta, rid(n)).len(), len, "rid {n}");
    }
}

/// The floors rise when a delegate's own transactions come back in a segment.
#[test]
fn the_apply_of_its_own_rows_raises_the_floors() {
    let meta = Meta::open_in_memory().expect("open");
    let (mut records, mut origins) = (Vec::new(), Vec::new());
    for n in 1..=5 {
        let op = MutateOp::Create {
            parent: ROOT_INO,
            name: format!("f{n}"),
            ino: (2 << 40) | n,
            mode: 0o644,
            uid: 0,
            gid: 0,
        };
        let (recs, idx) = meta
            .delegate_execute(
                &op,
                Some(rid(n)),
                7,
                Default::default(),
                &Default::default(),
                constellation_types::clock::Now::same(0),
            )
            .expect("execute");
        if n < 5 {
            origins.extend(recs.iter().map(|_| (7, idx)));
            records.extend(recs);
        }
    }
    let rows: Vec<u64> = (1000..1000 + records.len() as u64).collect();
    let through = *rows.last().expect("rows");
    meta.apply_segment_rows(
        1,
        1,
        through,
        &rows,
        &origins,
        &records,
        &Default::default(),
    )
    .expect("apply");
    walks();
    assert_eq!(floor_of(&meta, 7), Some(5));
    let _ = meta.holder_appends(7).expect("appends");
    assert_eq!(walks(), vec![(7, 5)]);
}
