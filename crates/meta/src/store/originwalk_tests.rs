//! `Meta::outcome_row`, `outcome_row_tx`, `holder_appends_from` and
//! `deleg_gens_awaiting_end` against the reads they replaced, over random
//! journals (holes, shipped and stranded rows, epoch changes, dropped
//! transactions), and their cost against the shipped history's length.

use crate::mutate::{execute, MutateOp};
use crate::record::LogRecord;
use crate::rid::Rid;
use crate::session::Position;
use crate::store::local::{self, JournalTxHead};
use crate::store::{journal, Meta};
use constellation_fs_core::types::ROOT_INO;
use constellation_types::Code;
use fjall::Readable;
use std::collections::BTreeSet;
use std::time::{Duration, Instant};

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
            r.get(&meta.local, format!("deleg_void_cut:{g:016x}"))
                .expect("cut")
                .is_none()
        })
        .collect()
}

#[derive(Default)]
struct Seen {
    rows: u64,
    no_rows: u64,
    appends: u64,
    awaiting: u64,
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
        for step in 0..60 {
            match rng.below(16) {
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
                    local::raise_origin_floors(&tx, &meta).expect("raise");
                }
                _ => {
                    drop(meta);
                    meta = Meta::open(dir.path()).expect("reopen");
                    meta.set_holder_epoch(epoch);
                }
            }
            check(&meta, n, &mut seen, &format!("seed {seed} step {step}"));
        }
    }
    assert!(
        seen.rows > 1000 && seen.no_rows > 1000 && seen.appends > 1000 && seen.awaiting > 100,
        "the journals were too thin: {} rows, {} without, {} appends, {} awaiting",
        seen.rows,
        seen.no_rows,
        seen.appends,
        seen.awaiting
    );
}

/// A floor raised in a transaction that also appended keeps the new row.
#[test]
fn a_raise_keeps_the_rows_its_own_transaction_put() {
    let meta = Meta::open_in_memory().expect("open");
    let mut seg = 0;
    append(&meta, 7, 5, 1);
    let all = heads(&meta);
    ship(&meta, &[(all[0].0, all[0].1.last)], &mut seg);
    let mut tx = meta.db.write_tx();
    local::put_journal_origin(&mut tx, &meta, 7, 6, 1000);
    local::raise_origin_floors(&tx, &meta).expect("raise");
    tx.commit().expect("commit");
    assert_eq!(
        meta.deleg_gens_awaiting_end(&BTreeSet::new())
            .expect("awaiting"),
        vec![7]
    );
}

/// Rows per ship, and the ships before each of the two measurements: 500
/// shipped rows, then 20,500.
const BATCH: u64 = 100;
const EARLY: u64 = 5;
const LATE: u64 = 200;

fn median(mut f: impl FnMut()) -> Duration {
    let mut t: Vec<Duration> = (0..31)
        .map(|_| {
            let at = Instant::now();
            f();
            at.elapsed()
        })
        .collect();
    t.sort_unstable();
    t[t.len() / 2]
}

fn assert_flat(what: &str, early: Duration, late: Duration) {
    assert!(
        late <= early * 4 + Duration::from_micros(300),
        "{what} grew with the shipped history: {early:?} after 500, {late:?} after 20,500"
    );
}

/// One held transaction at the bottom of the journal; everything above it
/// ships. The lookup of a shipped rid walked every retired head down to the
/// held one.
#[test]
fn outcome_row_costs_the_transaction_not_the_retired_heads_above_a_held_one() {
    let meta = Meta::open_in_memory().expect("open");
    let (mut n, mut seg) = (1, 0);
    root_create(&meta, n);
    // Shipped in batches: with a held row the ack itself walks what is
    // above it.
    let churn = |batches: u64, n: &mut u64, seg: &mut u64| {
        for _ in 0..batches {
            for _ in 0..BATCH {
                *n += 1;
                root_create(&meta, *n);
            }
            let all = heads(&meta);
            let txs: Vec<(u64, u64)> = all[1..].iter().map(|(f, h)| (*f, h.last)).collect();
            ship(&meta, &txs, seg);
        }
    };
    let cost = |n: u64| {
        assert!(meta.completed_position(rid(n)).expect("row") > Some(0));
        assert_eq!(meta.outcome_row(rid(n)).expect("shipped"), None);
        median(|| {
            meta.outcome_row(rid(n)).expect("read");
        })
    };
    churn(EARLY, &mut n, &mut seg);
    let early = cost(n);
    churn(LATE, &mut n, &mut seg);
    let late = cost(n);
    assert!(meta.outcome_row(rid(1)).expect("held").is_some());
    assert_flat("outcome_row", early, late);
}

/// A delegate's stream shipped in order: both walks stepped over every
/// shipped row's deleted key.
#[test]
fn the_origin_reads_cost_the_live_rows_not_the_shipped_stream() {
    let meta = Meta::open_in_memory().expect("open");
    let (mut n, mut seg) = (0, 0);
    let churn = |batches: u64, n: &mut u64, seg: &mut u64| {
        for _ in 0..batches {
            for _ in 0..BATCH {
                *n += 1;
                append(&meta, 7, *n, *n);
            }
            let all = heads(&meta);
            let txs: Vec<(u64, u64)> = all.iter().map(|(f, h)| (*f, h.last)).collect();
            ship(&meta, &txs, seg);
        }
    };
    let cost = || {
        assert!(meta.holder_appends(7).expect("appends").is_empty());
        assert!(meta
            .deleg_gens_awaiting_end(&BTreeSet::new())
            .expect("awaiting")
            .is_empty());
        (
            median(|| {
                meta.holder_appends(7).expect("read");
            }),
            median(|| {
                meta.deleg_gens_awaiting_end(&BTreeSet::new())
                    .expect("read");
            }),
        )
    };
    churn(EARLY, &mut n, &mut seg);
    let early = cost();
    churn(LATE, &mut n, &mut seg);
    let late = cost();
    assert_flat("holder_appends", early.0, late.0);
    assert_flat("deleg_gens_awaiting_end", early.1, late.1);
}

/// A refused row is read like any other.
#[test]
fn a_refused_row_is_found_while_it_is_journaled() {
    let meta = Meta::open_in_memory().expect("open");
    let mut tx = meta.db.write_tx();
    meta.journal_refusal_tx(&mut tx, rid(1), Code::from_wire(2))
        .expect("refusal");
    tx.commit().expect("commit");
    let mut seg = 0;
    let mut seen = Seen::default();
    check(&meta, 1, &mut seen, "refused");
    assert_eq!(seen.rows, 1);
    let all = heads(&meta);
    ship(&meta, &[(all[0].0, all[0].1.last)], &mut seg);
    check(&meta, 1, &mut seen, "refused, shipped");
    assert_eq!(seen.no_rows, 1);
}
