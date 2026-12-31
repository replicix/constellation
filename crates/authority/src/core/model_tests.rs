//! The cases of the exhaustive model of ADR-144 (a journal that lost its end and gave the
//! numbers again), each as a list of steps against the real core and store: nodes that hear the
//! root's stream, a log, a claim with its messages, and what every node has once it has read the
//! log to its end. What must come out is from the story of the case, not from the code.
//!
//! In a list of rows `4A` is the change A under number 4, `4A'` the same request that was run
//! again with another result, and `4-` a number that was sent empty.

// (The cases of the rules that are still to come take the other steps.)
#![allow(dead_code)]

use super::backup_crash::backup_lease;
use super::backupgap::{Bucket, Put};
use super::*;
use constellation_meta::BackupTx;

const ROOT: NodeId = 1;

/// `(process of the root, the first number it could give)`.
type Starts = &'static [(u32, u64)];

#[derive(Debug, Clone, Copy)]
enum Step {
    /// `at` hears a batch of process `by`. No rows: only its starts.
    Frame {
        at: NodeId,
        by: u32,
        starts: Starts,
        rows: &'static str,
        committed: bool,
    },
    /// The root ships, and `at` reads it. Numbers up to `through` that are not in `rows` were
    /// empty.
    Segment {
        at: NodeId,
        starts: Starts,
        rows: &'static str,
        through: u64,
    },
    /// The node's process ends, and a new one starts on its store.
    Restart { at: NodeId },
    /// `drop-held` took `rows` out of the root's journal, and the log says so.
    Dropped { rows: &'static str, through: u64 },
}

use Step::{Dropped, Restart, Segment};

fn frame(at: NodeId, by: u32, starts: Starts, rows: &'static str) -> Step {
    Step::Frame {
        at,
        by,
        starts,
        rows,
        committed: true,
    }
}

fn unconfirmed(at: NodeId, by: u32, starts: Starts, rows: &'static str) -> Step {
    Step::Frame {
        at,
        by,
        starts,
        rows,
        committed: false,
    }
}

/// What is there once the root is gone, a node has claimed and all have read the log.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
struct End {
    /// The changes that the claim put in the log, by the number they had.
    ships: String,
    /// Kept aside at some node, and not in the log.
    aside: String,
    /// Queued at some node to run again.
    queued: String,
    /// In force at some node, not in the log and not queued.
    view: String,
    /// The number that the claim waits for.
    waits: Option<u64>,
}

struct Case<'a> {
    /// Numbers below this one are in the log.
    lowest: u64,
    steps: &'a [Step],
    claimant: NodeId,
    /// These don't answer the claim. Every other node of the steps does.
    silent: &'a [NodeId],
}

/// How many numbers of the journal one of the model stands for: a change of so many records less
/// one, and its outcome.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Width(u64);

impl Width {
    const ALL: [Width; 2] = [Width(2), Width(3)];

    fn first_of(self, number: u64) -> u64 {
        self.last_of(number - 1) + 1
    }

    fn last_of(self, number: u64) -> u64 {
        self.0 * number
    }

    fn number_of(self, jseq: u64) -> u64 {
        jseq.div_ceil(self.0)
    }
}

/// `(number, change, has the other result)`, `None` for an empty number.
type Row = (u64, Option<(char, bool)>);

fn parse(rows: &str) -> Vec<Row> {
    let row = |s: &str| {
        let digits = s.find(|c: char| !c.is_ascii_digit()).expect("a change");
        let (number, change) = s.split_at(digits);
        let letter = change.chars().next().filter(|c| *c != '-');
        let change = letter.map(|c| (c, change.ends_with('\'')));
        (number.parse().expect("a number"), change)
    };
    rows.split_whitespace().map(row).collect()
}

const NORMAL: u32 = 0o644;
const RERUN: u32 = 0o600;

fn request(change: char) -> u64 {
    u64::from(u32::from(change))
}

fn rid(change: char) -> Rid {
    Rid {
        node: ROOT,
        incarnation: 1,
        seq: request(change),
    }
}

impl Width {
    fn tx(self, (number, change): Row) -> BackupTx {
        let records = change.map(|(c, rerun)| {
            let create = |name: String, ino| LogRecord::Create {
                parent: ROOT_INO,
                name,
                ino,
                mode: if rerun { RERUN } else { NORMAL },
                uid: 0,
                gid: 0,
                time_ns: 1,
            };
            let mut records = vec![create(c.to_string(), 1000 + request(c))];
            for more in 2..self.0 {
                records.push(create(format!("{c}{more}"), 1000 * more + request(c)));
            }
            records.push(LogRecord::Completed { rid: rid(c) });
            records
        });
        BackupTx {
            first: self.first_of(number),
            last: self.last_of(number),
            records: records.unwrap_or_default(),
            origin: (0, 0),
        }
    }

    /// The segment as the root ships it.
    /// (The starts are part of the case: no record of the log carries them yet.)
    fn segment(self, _starts: Starts, rows: &str, through: u64) -> Vec<u8> {
        let txs: Vec<BackupTx> = (parse(rows).into_iter())
            .filter(|(_, change)| change.is_some())
            .map(|row| self.tx(row))
            .collect();
        let numbers: Vec<u64> = txs.iter().flat_map(|t| t.first..=t.last).collect();
        let records: Vec<LogRecord> = txs.into_iter().flat_map(|t| t.records).collect();
        crate::segment::encode(ROOT, 1, self.last_of(through), &numbers, &[], &records).unwrap()
    }
}

impl Width {
    /// The segment of a `drop-held`: its own row comes after all numbers of the cases.
    fn dropped(self, rows: &str, through: u64) -> Vec<u8> {
        let gone = |(number, change): Row| {
            let (change, _) = change.expect("a change");
            ((1, self.first_of(number)), Some(rid(change)))
        };
        let record = LogRecord::DropHeld {
            ino: 1,
            chunks: Vec::new(),
            rolled_back: parse(rows).into_iter().map(gone).collect(),
            fills: Vec::new(),
            queued: Vec::new(),
        };
        let spans = parse(rows).into_iter();
        let spans = spans.map(|(number, _)| ((1, self.first_of(number)), self.last_of(number)));
        let records = [
            record,
            LogRecord::DropHeldSpans {
                spans: spans.collect(),
            },
        ];
        let own = self.first_of(9);
        let through = self.last_of(through);
        crate::segment::encode(ROOT, 1, through, &[own, own + 1], &[], &records).unwrap()
    }
}

/// How a claim ends.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Claim {
    Holds,
    /// It waits for this number.
    LacksNumber(u64),
    /// It waits for these nodes.
    LacksNodes(Vec<NodeId>),
}

struct Cluster {
    nodes: Vec<Harness>,
    bucket: Bucket,
    silent: Vec<NodeId>,
    width: Width,
}

impl Cluster {
    fn node(&mut self, id: NodeId) -> &mut Harness {
        let node = self.nodes.iter_mut().find(|n| n.core.node_id() == id);
        node.expect("a node of the case")
    }

    fn new(case: &Case, width: Width) -> Cluster {
        let mut ids: BTreeSet<NodeId> = [case.claimant].into();
        ids.extend(case.steps.iter().filter_map(|s| match s {
            Step::Frame { at, .. } | Segment { at, .. } | Restart { at } => Some(*at),
            Dropped { .. } => None,
        }));
        let members: Vec<NodeId> = [ROOT].into_iter().chain(ids.iter().copied()).collect();
        let nodes = ids.iter().map(|id| {
            let mut n = Harness::new(*id);
            n.core.cfg.takeover_promise_check = false;
            // (As a mount runs: a claim collects the kept rows first.)
            n.core.cfg.kept_fetch_skipped = false;
            n.meta
                .persist_epoch(
                    "1-1",
                    &members,
                    &Default::default(),
                    0,
                    "active",
                    Some((ROOT, 1)),
                )
                .unwrap();
            join(&mut n, &members);
            n
        });
        let mut c = Cluster {
            nodes: nodes.collect(),
            bucket: Bucket {
                lease: backup_lease(ROOT, 1, 0, Vec::new()),
                log: Vec::new(),
                late: Vec::new(),
            },
            silent: case.silent.to_vec(),
            width,
        };
        if case.lowest > 1 {
            // Changes of their own, in small letters.
            let old = (1..case.lowest).zip('a'..).map(|(n, l)| format!("{n}{l}"));
            let old = old.collect::<Vec<_>>().join(" ");
            c.ship(width.segment(&[], &old, case.lowest - 1));
            for id in ids {
                c.read(id);
            }
        }
        c
    }

    fn ship(&mut self, payload: Vec<u8>) {
        let seq = self.bucket.log.len() as u64 + 1;
        self.bucket.log.push((seq, payload));
    }

    /// Node `id` reads the log to its end.
    fn read(&mut self, id: NodeId) {
        let log = self.bucket.log.clone();
        let n = self.node(id);
        for (seq, payload) in log {
            let (now, mut out) = (n.clk(), Vec::new());
            n.core
                .apply_incoming(now, seq, &payload, &n.meta, &mut out)
                .unwrap();
        }
    }

    fn take(&mut self, step: Step, members: &[NodeId]) {
        let width = self.width;
        match step {
            Step::Frame {
                at,
                by: _,
                starts: _,
                rows,
                committed,
            } => {
                let n = self.node(at);
                let msg = PeerMsg::StreamAhead {
                    epoch: 1,
                    base: 0,
                    txs: parse(rows).into_iter().map(|row| width.tx(row)).collect(),
                    committed: committed.into(),
                };
                n.step(Event::Peer { from: ROOT, msg });
            }
            Segment {
                at,
                starts,
                rows,
                through,
            } => {
                self.ship(width.segment(starts, rows, through));
                self.read(at);
            }
            Dropped { rows, through } => self.ship(self.width.dropped(rows, through)),
            Restart { at } => {
                let n = self.node(at);
                n.meta.reload_tail_for_tests();
                n.core = Core::new(n.core.cfg.clone());
                let mut out = Vec::new();
                n.core.start(n.clk(), &n.meta, &mut out);
                join(n, members);
            }
        }
    }

    /// Node `id` claims the lease of the root, which is gone, and ships what it carries.
    fn claim(&mut self, id: NodeId) -> Claim {
        let place = self.nodes.iter().position(|n| n.core.node_id() == id);
        let mut c = self.nodes.remove(place.expect("a node of the case"));
        for n in self.nodes.iter_mut().chain([&mut c]) {
            // The epoch is over.
            (n.core.epoch.open, n.core.epoch.active) = (false, false);
            n.advance(5_000);
        }
        self.bucket.lease.expires_unix_ms = c.now.0 - 1;
        c.watch(&self.bucket.lease);
        let acquire = |op| Event::Control {
            op: OpId(op),
            req: Control::Acquire,
        };
        let mut out = c.step(acquire(700));
        let holds = |c: &Harness| c.core.lease.held.is_some() && c.core.lease.gate.is_none();
        for op in 701..720 {
            let rest = self.bucket.serve(&mut c, out, |_| Put::Stored);
            if holds(&c) {
                break;
            }
            out = Vec::new();
            for (to, msg) in sends(&rest) {
                let PeerMsg::SealTail { req, .. } = msg else {
                    continue;
                };
                let other = self.nodes.iter_mut().find(|n| n.core.node_id() == to);
                let Some(other) = other.filter(|_| !self.silent.contains(&to)) else {
                    let (req, outage) = (*req, true);
                    out.extend(c.step(Event::PeerFailed { req, to, outage }));
                    continue;
                };
                let msg = msg.clone();
                for (_, back) in sends(&other.step(Event::Peer { from: id, msg })) {
                    let msg = back.clone();
                    out.extend(c.step(Event::Peer { from: to, msg }));
                }
            }
            if out.is_empty() {
                c.advance(c.core.cfg.backup_takeover_ms);
                for id in timers(&rest, TimerKind::JobRequestTimeout) {
                    out.extend(c.step(Event::Timer { id }));
                }
                c.advance(500);
                out.extend(c.step(acquire(op)));
            }
        }
        let how = if holds(&c) {
            let publish = || Event::Control {
                op: OpId(800),
                req: Control::PublishNow,
            };
            let mut out = c.step(publish());
            for _ in 0..5 {
                let rest = self.bucket.serve(&mut c, out, |_| Put::Stored);
                c.advance(1_000);
                let polls = timers(&rest, TimerKind::Poll);
                out = (polls.into_iter())
                    .flat_map(|id| c.step(Event::Timer { id }))
                    .collect();
                out.extend(c.step(publish()));
            }
            let logged = self.logged().1;
            let journal = c.meta.journal_txs_from(1, usize::MAX).unwrap();
            let unshipped = |r: &LogRecord| match r {
                LogRecord::Create { name, .. } => !name
                    .chars()
                    .all(|c| logged.contains(&c) || c.is_ascii_digit()),
                _ => false,
            };
            let left: Vec<_> = journal
                .iter()
                .filter(|t| t.records.iter().any(unshipped))
                .collect();
            assert!(
                left.is_empty(),
                "the claimant ships all that it carries: {left:?}, {:?}",
                self.bucket.log.len()
            );
            Claim::Holds
        } else {
            let wait = c.core.bk.group_wait.as_ref().expect("no lease: it waits");
            match &wait.gap {
                Some(gap) => {
                    let lacking = gap.lacking.first().expect("a missing number").1;
                    Claim::LacksNumber(self.width.number_of(lacking))
                }
                None => Claim::LacksNodes(wait.silent.clone()),
            }
        };
        self.nodes.push(c);
        how
    }

    /// The changes in the log that a claim carried there, and the names of all in the log.
    fn logged(&self) -> (Vec<(u64, String)>, BTreeSet<char>) {
        let (mut carried, mut all) = (Vec::new(), BTreeSet::new());
        for (_, payload) in &self.bucket.log {
            let segment = crate::segment::decode(payload).unwrap();
            let mut of = None;
            for record in &segment.records {
                match record {
                    LogRecord::TailOf { epoch: 1, jseq, .. } => of = Some(*jseq),
                    LogRecord::Create { name, mode, .. } => {
                        if name.len() > 1 {
                            continue;
                        }
                        all.extend(name.chars());
                        if segment.node != ROOT {
                            let was = of.take().map_or(0, |first| self.width.number_of(first));
                            let rerun = if *mode == RERUN { "'" } else { "" };
                            carried.push((was, format!("{was}{name}{rerun}")));
                        }
                    }
                    _ => {}
                }
            }
        }
        (carried, all)
    }

    /// What the nodes have. All of them have read the log.
    fn end(&self, waits: Option<u64>) -> End {
        let (carried, logged) = self.logged();
        let letters = |set: BTreeSet<char>| set.into_iter().collect::<String>();
        let letter = |rid: &Rid| {
            let code = u32::try_from(rid.seq).ok();
            code.and_then(char::from_u32).expect("a change of the case")
        };
        let of = |f: &dyn Fn(&Harness) -> Vec<char>| {
            let there: BTreeSet<char> = self.nodes.iter().flat_map(f).collect();
            there.difference(&logged).copied().collect::<BTreeSet<_>>()
        };
        let aside = of(&|n| {
            n.meta
                .aside_rids_for_tests()
                .unwrap()
                .iter()
                .map(letter)
                .collect()
        });
        let queued = of(&|n| {
            let pending = n.meta.pending_replays().unwrap();
            pending.iter().map(|s| letter(&s.rid)).collect()
        });
        let shows = of(&|n| {
            let there = |c: &char| n.meta.lookup(ROOT_INO, &c.to_string()).unwrap().is_some();
            ('A'..='Z').filter(there).collect()
        });
        let view = shows.difference(&queued).copied().collect();
        let ships: Vec<String> = carried.into_iter().map(|(_, change)| change).collect();
        End {
            ships: ships.join(" "),
            aside: letters(aside),
            queued: letters(queued),
            // (While the claim waits, all that it has collected is in force.)
            view: if waits.is_some() {
                String::new()
            } else {
                letters(view)
            },
            waits,
        }
    }
}

/// `n` follows the root's stream in the epoch.
fn join(n: &mut Harness, members: &[NodeId]) {
    n.core.pr.epoch_id = Some("1-1".into());
    n.core.pr.epoch_members = members.to_vec();
    (n.core.epoch.open, n.core.epoch.active) = (true, true);
    n.core.ship.max_epoch = 1;
    n.core.lease.cached_holder = Some(ROOT);
}

/// All steps, then the claim.
fn played(case: &Case, width: Width) -> (Cluster, Claim) {
    let mut cluster = Cluster::new(case, width);
    let ids: Vec<NodeId> = cluster.nodes.iter().map(|n| n.core.node_id()).collect();
    let members: Vec<NodeId> = [ROOT].into_iter().chain(ids.iter().copied()).collect();
    for step in case.steps {
        cluster.take(*step, &members);
    }
    let how = cluster.claim(case.claimant);
    if how == Claim::Holds {
        for id in ids {
            cluster.read(id);
        }
    }
    (cluster, how)
}

fn play(case: &Case, width: Width) -> End {
    let (cluster, how) = played(case, width);
    cluster.end(match how {
        Claim::Holds => None,
        Claim::LacksNumber(n) => Some(n),
        Claim::LacksNodes(nodes) => panic!("{width:?}: waits for nodes {nodes:?}"),
    })
}

fn ships(ships: &str, aside: &str) -> End {
    End {
        ships: ships.into(),
        aside: aside.into(),
        ..End::default()
    }
}

fn waits(number: u64) -> End {
    End {
        waits: Some(number),
        ..End::default()
    }
}

/// `name: "story", lowest number, claimant, [steps] => end;`
macro_rules! cases {
    ($($(#[$doc:meta])* $name:ident: $lowest:literal, $claimant:literal, [$($step:expr),* $(,)?] => $want:expr;)*) => {
        $($(#[$doc])* #[test] fn $name() {
            let steps = [$($step),*];
            let case = Case {
                lowest: $lowest,
                steps: &steps,
                claimant: $claimant,
                silent: &[],
            };
            let found = Width::ALL.map(|width| (width, play(&case, width)));
            assert_eq!(found, Width::ALL.map(|width| (width, $want)));
        })*
    };
}

const P1: Starts = &[(1, 1)];

// Whoever dropped a change told its program so only after the log had the drop.
// The dropper is gone right after that: no request that it dropped has an outcome in the log,
// so the changes are kept aside.
cases! {
    /// The member missed the drop of A and of B, which needs A.
    d_drop_both: 1, 2, [
        frame(2, 1, P1, "1A 2B"),
        Dropped { rows: "1A 2B", through: 0 },
    ] => ships("", "AB");

    /// The claimant heard of it, another member did not.
    d_drop_heard: 1, 3, [
        frame(2, 1, P1, "1A 2B"),
        frame(3, 1, P1, "1- 2-"),
        Dropped { rows: "1A 2B", through: 0 },
    ] => ships("", "AB");

    /// The segment ends above them.
    d_drop_passed: 1, 2, [
        frame(2, 1, P1, "1A 2B"),
        Dropped { rows: "1A 2B", through: 2 },
    ] => ships("", "AB");

    /// A was lost in a power cut, given again as 2, and dropped there. The member has it as 1.
    d_drop_other_number: 1, 2, [
        frame(2, 1, P1, "1A"),
        Dropped { rows: "2A", through: 0 },
    ] => ships("", "A");

    /// The dropped 2 was given after a power cut that lost B: B was never dropped.
    d_drop_other_change: 1, 2, [
        frame(2, 1, P1, "1A 2B"),
        Dropped { rows: "2X", through: 0 },
    ] => ships("1A", "B");

    /// The same, another node claims.
    d_drop_other_change_member: 1, 3, [
        frame(2, 1, P1, "1A 2B"),
        frame(3, 1, P1, "1A"),
        Dropped { rows: "2X", through: 0 },
    ] => ships("1A", "B");

    /// The dropper ran B again under the same request, once the log had the drop.
    d_drop_rerun: 1, 2, [
        frame(2, 1, P1, "1A 2B"),
        Dropped { rows: "1A 2B", through: 9 },
        // (9 is the drop's own.)
        frame(2, 1, P1, "3- 4- 5- 6- 7- 8- 9- 10B"),
    ] => ships("10B", "A");

    /// What does not need A ships.
    d_drop_one: 1, 2, [
        frame(2, 1, P1, "1A 2B 3D"),
        Dropped { rows: "1A", through: 0 },
    ] => ships("2B 3D", "A");
}
