//! Plan 43 C0's `ack-latency`: what an acknowledgement costs per topology,
//! actor and op — the baseline the commit rule's milestones are measured
//! against (`bench/commit-rule/run.sh`, `docs/plans/v1/done/43-commit-rule.md`
//! §7 C0 and §9). Measure-only: nothing is asserted about the numbers; the
//! scenario fails only when a topology is not what it claims (the
//! acknowledgement mode it is supposed to measure is not the one the node
//! reports), or an op fails.
//!
//! `ACK_LATENCY_TOPOLOGIES` (a comma-separated list of the numbers below)
//! runs only those topologies.
//!
//! Per topology, actor and op, `ACK_LATENCY_SAMPLES` (default 300) samples
//! of `create` (`O_CREAT|O_EXCL`), `write` (4 KiB + `fsync`), `rename`,
//! `unlink` and `chmod`, each on a target prepared untimed; and the first
//! `flock(LOCK_EX)` on a fresh file from a node that is not the file's
//! sequencer (then `LOCK_UN`; not in topology 1). Topologies:
//!
//! 1. `1-single`: one node;
//! 2. `2-backup`: two nodes, the holder's own ops and the other node's
//!    (forwarded) ops, after the holder listed its backup (placement off in
//!    every topology with a second node: otherwise the dominant writer is
//!    handed the directory and its ops stop being forwards);
//! 3. `3-delegated`: two nodes listed `b, a` (b holds the root), placement
//!    off, a directory delegated to a: a's own ops, and b's forwards into it
//!    — the delegate has no backup (a is the root's only peer);
//! 4. `4-delegated-backup`: three nodes, a directory delegated to b, which
//!    has a backup: b's own ops;
//! 5. `5-wan`: two nodes under `CONSTELLATION_HARNESS_LOAD=net-wan` (the load
//!    profile is process-global, so this topology runs *only* then): the
//!    root's own ops and a forwarded op (no backup in budget, and b a
//!    write-eligible peer: the root's answers wait for the archive);
//! 6. `6-ack-s3`: `CONSTELLATION_ACK=s3`, the holder's own ops.
//! 7. `7-wan-sticky`: as 5, with the placement and sticky placement on
//!    (plan 46 M1.3 step 7): `b` creates files in `/t7` until the
//!    placement has granted it the subtree (`first_op_to_sticky_ms`); then
//!    `b`'s own ops (`sticky`: a local commit, no WAN round trip), `a`'s
//!    forwards into the subtree (`forward-to-sticky`: final at the WAN
//!    round trip) and the first `flock`. Runs under net-wan, like 5; off it
//!    only when `ACK_LATENCY_TOPOLOGIES` names it (a LAN run of the same
//!    grant path).
//! 8. `8-wan-root-own`: as 5, with the placement on and the root writing
//!    `/t8` dominantly with a peer and no backup (plan 46 M1.3 step 9): `a`
//!    is granted the subtree as its own sticky grant (`root-own`: the holder
//!    and a local commit, the bound of topology 3's delegate; `first_op`: the
//!    record's archive wait, once per subtree) and its ops in `/`
//!    (`root-slash`: the archive wait, documented). Runs under net-wan only.
//! 9. `9-two-subtrees`: three nodes, `/d1` and `/d2` delegated to `b` (one
//!    grant, one stream over two subtrees; plan 46 M1.2 step 15, the
//!    successor of plan 30's `two-gens-ack-cost`) with a backup: four threads
//!    on `b` create files, two per subtree (`delegate-4w-two-subtrees`), then
//!    four in `/d1` alone (`delegate-4w-one-subtree`, a reference and not a
//!    bound: four writers in one directory); and a rename of a file from
//!    `/d1` into `/d2` (`delegate` `rename-across`, which no cross-subtree
//!    hazard delays: the stream owns both parents). Nothing is asserted
//!    about the numbers; a node's rows no longer wait for another
//!    generation's (ADR-39's cost is gone with the generations).
//! 10. `10-epoch-outage`: two nodes, S3 cut until both are in the
//!     continuation epoch (plan 46 M1.4 step 7): the holder's own ops and the
//!     member's forwards (no `write` row: its `fsync` waits for the data's
//!     upload, which the cut never lets finish). A hold with a member answers
//!     after the member's `StreamAheadAck`, one LAN round trip more than the
//!     pre-M1.4 answer from the owner's disk. Runs only when
//!     `ACK_LATENCY_TOPOLOGIES` names it.
//!
//! One JSON document on stdout:
//! `{"scenario":"ack-latency","load":…,"results":[{"topology","actor","op","n","p50_us","p90_us","p99_us"}]}`.

use super::m11::{delegate, wait_installed};
use super::m14::flock_timed;
use super::m8::pct;
use super::m9::{ack_of, cluster, node_id, unmount_all, wait_for_backup};
use super::{eventually, lease_of};
use crate::client::Client;
use anyhow::{bail, ensure, Context, Result};
use serde_json::json;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

fn samples() -> usize {
    std::env::var("ACK_LATENCY_SAMPLES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(300)
}

/// `ACK_LATENCY_TOPOLOGIES` (e.g. `2,3`): run only these topologies, by
/// number (G1 compares topology 3's delegate with topology 2's holder);
/// unset, every topology the load profile allows. A name that isn't a number
/// of `known`, the profile's topologies, or an empty list, is an error: the run
/// would pass without having measured what was asked for.
fn topologies(named: Option<&str>, known: &[u32]) -> Result<Option<Vec<u32>>> {
    let Some(named) = named else {
        return Ok(None);
    };
    named
        .split(',')
        .map(|t| match t.trim().parse() {
            Ok(n) if known.contains(&n) => Ok(n),
            _ => bail!(
                "ACK_LATENCY_TOPOLOGIES={named:?}: {t:?} is not a topology of this load \
                 profile, which has {known:?}"
            ),
        })
        .collect::<Result<_>>()
        .map(Some)
}

/// A topology's run: its rows for `n` samples per op and actor.
type Topology = fn(usize) -> Result<Rows>;

/// One topology's results, accumulated as JSON rows.
struct Rows {
    topology: &'static str,
    rows: Vec<serde_json::Value>,
}

impl Rows {
    fn new(topology: &'static str) -> Self {
        eprintln!("    ack-latency: topology {topology}");
        Self {
            topology,
            rows: Vec::new(),
        }
    }

    fn add(&mut self, actor: &str, op: &str, mut lat: Vec<Duration>) {
        lat.sort();
        let us = |p: f64| pct(&lat, p).as_micros() as u64;
        eprintln!(
            "    ack-latency: {} {actor} {op}: n={} p50={}us p90={}us p99={}us",
            self.topology,
            lat.len(),
            us(0.5),
            us(0.9),
            us(0.99)
        );
        self.rows.push(json!({
            "topology": self.topology,
            "actor": actor,
            "op": op,
            "n": lat.len(),
            "p50_us": us(0.5),
            "p90_us": us(0.9),
            "p99_us": us(0.99),
        }));
    }
}

/// Create `count` empty files `<tag>-<i>` in `dir`, untimed.
fn prepare(dir: &Path, tag: &str, count: usize) -> Result<Vec<PathBuf>> {
    (0..count)
        .map(|i| {
            let p = dir.join(format!("{tag}-{i}"));
            std::fs::write(&p, b"").with_context(|| format!("preparing {}", p.display()))?;
            Ok(p)
        })
        .collect()
}

fn timed<T>(f: impl FnOnce() -> std::io::Result<T>, what: &str) -> Result<Duration> {
    let t = Instant::now();
    f().with_context(|| what.to_string())?;
    Ok(t.elapsed())
}

/// The five ops of one actor on its own mount, in the directory `dir` (a
/// path on that actor's mount): `n` samples each.
fn measure_ops(rows: &mut Rows, actor: &str, dir: &Path, n: usize) -> Result<()> {
    measure_ops_with(rows, actor, dir, n, true)
}

/// [`measure_ops`], with or without the `write` row: its `fsync` waits for
/// the data's upload, which a cut S3 never completes (topology 10).
fn measure_ops_with(
    rows: &mut Rows,
    actor: &str,
    dir: &Path,
    n: usize,
    with_write: bool,
) -> Result<()> {
    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    // create: O_CREAT|O_EXCL on a fresh name; the descriptor closes after
    // the clock stops.
    let mut create = Vec::with_capacity(n);
    for i in 0..n {
        let p = dir.join(format!("create-{i}"));
        let t = Instant::now();
        let f = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&p)
            .with_context(|| format!("creating {}", p.display()))?;
        create.push(t.elapsed());
        drop(f);
    }
    rows.add(actor, "create", create);
    if with_write {
        // write: 4 KiB and fsync on a prepared file.
        let block = vec![0xa5u8; 4096];
        let targets = prepare(dir, "write", n)?;
        let mut write = Vec::with_capacity(n);
        for p in &targets {
            use std::io::Write;
            let mut f = std::fs::OpenOptions::new()
                .write(true)
                .open(p)
                .with_context(|| format!("opening {}", p.display()))?;
            let t = Instant::now();
            f.write_all(&block)?;
            f.sync_all()?;
            write.push(t.elapsed());
        }
        rows.add(actor, "write", write);
    }
    // rename.
    let targets = prepare(dir, "rename", n)?;
    let mut rename = Vec::with_capacity(n);
    for (i, p) in targets.iter().enumerate() {
        let to = dir.join(format!("renamed-{i}"));
        rename.push(timed(|| std::fs::rename(p, &to), "rename")?);
    }
    rows.add(actor, "rename", rename);
    // unlink.
    let targets = prepare(dir, "unlink", n)?;
    let mut unlink = Vec::with_capacity(n);
    for p in &targets {
        unlink.push(timed(|| std::fs::remove_file(p), "unlink")?);
    }
    rows.add(actor, "unlink", unlink);
    // chmod: alternate the mode so every call changes something.
    let targets = prepare(dir, "chmod", n)?;
    let mut chmod = Vec::with_capacity(n);
    for (i, p) in targets.iter().enumerate() {
        use std::os::unix::fs::PermissionsExt;
        let mode = if i % 2 == 0 { 0o600 } else { 0o640 };
        chmod.push(timed(
            || std::fs::set_permissions(p, std::fs::Permissions::from_mode(mode)),
            "chmod",
        )?);
    }
    rows.add(actor, "chmod", chmod);
    Ok(())
}

/// The first `flock(LOCK_EX)` of `n` fresh files, taken from `other` (not
/// their sequencer) on files `creator` made in `creator_dir`
/// (`other_dir` is the same directory as `other`'s mount shows it).
fn measure_flock(
    rows: &mut Rows,
    actor: &str,
    creator_dir: &Path,
    other_dir: &Path,
    n: usize,
) -> Result<()> {
    std::fs::create_dir_all(creator_dir)?;
    let mut lat = Vec::with_capacity(n);
    for i in 0..n {
        let name = format!("flock-{i}");
        std::fs::write(creator_dir.join(&name), b"").with_context(|| format!("creating {name}"))?;
        // The other node opens it once its replica has the entry.
        let p = other_dir.join(&name);
        let mut f = None;
        eventually(&format!("{name} visible"), Duration::from_secs(30), || {
            // (No `O_CREAT`: a node that has not applied the creator's
            // entry yet must not create the file itself.)
            f = Some(
                std::fs::OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(&p)
                    .with_context(|| format!("opening {}", p.display()))?,
            );
            Ok(())
        })?;
        let f = f.expect("opened");
        let (r, d) = flock_timed(&f, libc::LOCK_EX);
        r.map_err(|c| anyhow::anyhow!("flock {name}: {c:?}"))?;
        lat.push(d);
        let (r, _) = flock_timed(&f, libc::LOCK_UN);
        r.map_err(|c| anyhow::anyhow!("unlock {name}: {c:?}"))?;
    }
    rows.add(actor, "flock", lat);
    Ok(())
}

/// A topology that is not what it claims fails the scenario.
fn assert_policy(c: &Client, want: &str, topology: &str) -> Result<()> {
    let a = ack_of(c)?;
    ensure!(
        a["policy"] == want,
        "{topology}: {} is under policy {} (wanted {want}): {a}",
        c.name,
        a["policy"]
    );
    Ok(())
}

fn finish(mut all: Vec<Rows>, load: Option<String>) {
    let results: Vec<serde_json::Value> = all.drain(..).flat_map(|r| r.rows).collect();
    println!(
        "{}",
        json!({
            "scenario": "ack-latency",
            "load": load.unwrap_or_else(|| "none".into()),
            "results": results,
        })
    );
}

/// `ack-latency`: see the module doc.
pub fn ack_latency(_seed: u64) -> Result<()> {
    let n = samples();
    let load = crate::load::label();
    let wan = load.as_deref() == Some("net-wan");
    let known: &[u32] = if wan {
        &[5, 7, 8]
    } else {
        &[1, 2, 3, 4, 6, 7, 9, 10]
    };
    let named = std::env::var("ACK_LATENCY_TOPOLOGIES").ok();
    let only = topologies(named.as_deref(), known)?;
    let want = |t: u32| only.as_ref().is_none_or(|o| o.contains(&t));
    let mut all: Vec<Rows> = Vec::new();
    if wan {
        if want(5) {
            all.push(topology_wan(n)?);
        }
        if want(7) {
            all.push(topology_wan_sticky(n)?);
        }
        if want(8) {
            all.push(topology_wan_root_own(n)?);
        }
    } else {
        let runs: [(u32, Topology); 6] = [
            (1, topology_single),
            (2, topology_backup),
            (3, topology_delegated),
            (4, topology_delegated_backup),
            (6, topology_ack_s3),
            (9, topology_two_subtrees),
        ];
        for (t, run) in runs {
            if want(t) {
                all.push(run(n)?);
            }
        }
        // Topology 7 off the WAN profile only when named: a budget of 0 makes
        // every connected writer far, so the sticky grant is made on a LAN
        // too (the local commit against the forward; no WAN round trip).
        if only.as_ref().is_some_and(|o| o.contains(&7)) {
            all.push(topology_wan_sticky(n)?);
        }
        if only.as_ref().is_some_and(|o| o.contains(&10)) {
            all.push(topology_epoch_outage(n)?);
        }
    }
    finish(all, load);
    Ok(())
}

fn topology_epoch_outage(n: usize) -> Result<Rows> {
    let (env, root) = super::setup("ack-latency-10-epoch-outage")?;
    let proxy = env.s3_proxy()?;
    let backend = format!("s3://{}/epoch-lat-{}", crate::s3env::BUCKET, super::ts());
    let (mut c0, mut c1) = super::epoch_clients(&env, root.path(), &backend)?;
    c0.fs_create()?;
    c0.mount()?;
    c1.mount()?;
    let mut clients = vec![c0, c1];
    let result = (|| -> Result<Rows> {
        let (a, b) = (&clients[0], &clients[1]);
        super::wait_for_p2p(&[a, b])?;
        std::fs::create_dir_all(a.mnt.join("t10"))?;
        eventually("t10 visible on b", Duration::from_secs(30), || {
            ensure!(b.mnt.join("t10").is_dir());
            Ok(())
        })?;
        proxy.cut()?;
        super::wait_for_epoch([a, b])?;
        let mut rows = Rows::new("10-epoch-outage");
        measure_ops_with(&mut rows, "holder", &a.mnt.join("t10/own"), n, false)?;
        measure_ops_with(&mut rows, "forward", &b.mnt.join("t10/fwd"), n, false)?;
        ensure!(
            a.control_status()?["epoch"]["active"] == true,
            "the epoch ended during the measurement"
        );
        proxy.heal()?;
        Ok(rows)
    })();
    unmount_all(&mut clients);
    result
}

fn topology_single(n: usize) -> Result<Rows> {
    const NAME: &str = "ack-latency-1-single";
    let (_env, _root, mut clients, _) = cluster(NAME, &["a"], &[], 0)?;
    let result = (|| -> Result<Rows> {
        let mut rows = Rows::new("1-single");
        let a = &clients[0];
        assert_policy(a, "local", "1-single")?;
        measure_ops(&mut rows, "holder", &a.mnt.join("t1"), n)?;
        Ok(rows)
    })();
    unmount_all(&mut clients);
    result
}

fn topology_backup(n: usize) -> Result<Rows> {
    const NAME: &str = "ack-latency-2-backup";
    let (_env, _root, mut clients, _) = cluster(
        NAME,
        &["a", "b"],
        &[("CONSTELLATION_DELEGATION_PLACEMENT", "off")],
        0,
    )?;
    let result = (|| -> Result<Rows> {
        let mut rows = Rows::new("2-backup");
        let (a, b) = (&clients[0], &clients[1]);
        wait_for_backup(a, Duration::from_secs(60))?;
        assert_policy(a, "backup", "2-backup")?;
        std::fs::create_dir_all(a.mnt.join("t2"))?;
        let (da, db) = (a.mnt.join("t2"), b.mnt.join("t2"));
        eventually("t2 visible on b", Duration::from_secs(30), || {
            ensure!(db.is_dir());
            Ok(())
        })?;
        measure_ops(&mut rows, "holder", &da.join("own"), n)?;
        measure_ops(&mut rows, "forward", &db.join("fwd"), n)?;
        measure_flock(&mut rows, "forward", &da.join("lk"), &db.join("lk"), n)?;
        Ok(rows)
    })();
    unmount_all(&mut clients);
    result
}

fn topology_delegated(n: usize) -> Result<Rows> {
    const NAME: &str = "ack-latency-3-delegated";
    // `b` listed first: it holds the root; `a` is the delegate of `/d1`.
    let (_env, _root, mut clients, _) = cluster(
        NAME,
        &["b", "a"],
        &[("CONSTELLATION_DELEGATION_PLACEMENT", "off")],
        0,
    )?;
    let result = (|| -> Result<Rows> {
        let mut rows = Rows::new("3-delegated");
        let (b, a) = (&clients[0], &clients[1]);
        wait_for_backup(b, Duration::from_secs(60))?;
        assert_policy(b, "backup", "3-delegated")?;
        std::fs::create_dir(b.mnt.join("d1"))?;
        eventually("d1 visible on a", Duration::from_secs(30), || {
            ensure!(a.mnt.join("d1").is_dir());
            Ok(())
        })?;
        delegate(b, "/d1", node_id(a)?)?;
        wait_installed(a, "/d1", Duration::from_secs(30))?;
        // The delegate has no backup of its own: its only peer is the root.
        let d = a.control_status()?["delegation"].clone();
        ensure!(
            d["backups"].as_array().is_none_or(|v| v.is_empty()),
            "3-delegated: the delegate has a backup: {d}"
        );
        measure_ops(&mut rows, "delegate", &a.mnt.join("d1/own"), n)?;
        measure_ops(&mut rows, "forward", &b.mnt.join("d1/fwd"), n)?;
        measure_flock(
            &mut rows,
            "forward",
            &a.mnt.join("d1/lk"),
            &b.mnt.join("d1/lk"),
            n,
        )?;
        Ok(rows)
    })();
    unmount_all(&mut clients);
    result
}

fn topology_delegated_backup(n: usize) -> Result<Rows> {
    const NAME: &str = "ack-latency-4-delegated-backup";
    let (_env, _root, mut clients, _) = cluster(
        NAME,
        &["a", "b", "c"],
        &[("CONSTELLATION_DELEGATION_PLACEMENT", "off")],
        0,
    )?;
    let result = (|| -> Result<Rows> {
        let mut rows = Rows::new("4-delegated-backup");
        let (a, b, c) = (&clients[0], &clients[1], &clients[2]);
        wait_for_backup(a, Duration::from_secs(60))?;
        std::fs::create_dir(a.mnt.join("d1"))?;
        for x in [b, c] {
            eventually("d1 visible", Duration::from_secs(30), || {
                ensure!(x.mnt.join("d1").is_dir());
                Ok(())
            })?;
        }
        delegate(a, "/d1", node_id(b)?)?;
        wait_installed(b, "/d1", Duration::from_secs(30))?;
        eventually("b chose a backup", Duration::from_secs(30), || {
            let d = b.control_status()?["delegation"].clone();
            ensure!(
                d["backups"].as_array().is_some_and(|v| !v.is_empty()),
                "4-delegated-backup: the delegate has no backup yet: {d}"
            );
            Ok(())
        })?;
        measure_ops(&mut rows, "delegate", &b.mnt.join("d1/own"), n)?;
        measure_flock(
            &mut rows,
            "forward",
            &b.mnt.join("d1/lk"),
            &c.mnt.join("d1/lk"),
            n,
        )?;
        Ok(rows)
    })();
    unmount_all(&mut clients);
    result
}

fn topology_two_subtrees(n: usize) -> Result<Rows> {
    const NAME: &str = "ack-latency-9-two-subtrees";
    const WRITERS: usize = 4;
    let (_env, _root, mut clients, _) = cluster(
        NAME,
        &["a", "b", "c"],
        &[("CONSTELLATION_DELEGATION_PLACEMENT", "off")],
        0,
    )?;
    let result = (|| -> Result<Rows> {
        let mut rows = Rows::new("9-two-subtrees");
        let (a, b, c) = (&clients[0], &clients[1], &clients[2]);
        wait_for_backup(a, Duration::from_secs(60))?;
        for d in ["d1", "d2"] {
            std::fs::create_dir(a.mnt.join(d))?;
        }
        for x in [b, c] {
            eventually("dirs visible", Duration::from_secs(30), || {
                ensure!(x.mnt.join("d1").is_dir() && x.mnt.join("d2").is_dir());
                Ok(())
            })?;
        }
        let b_id = node_id(b)?;
        delegate(a, "/d1", b_id)?;
        delegate(a, "/d2", b_id)?;
        let g1 = wait_installed(b, "/d1", Duration::from_secs(30))?;
        let g2 = wait_installed(b, "/d2", Duration::from_secs(30))?;
        ensure!(g1 == g2, "9-two-subtrees: /d1 is generation {g1}, /d2 {g2}");
        eventually(
            "b has one stream and a backup",
            Duration::from_secs(30),
            || {
                super::onestream::one_stream(b)?;
                let d = b.control_status()?["delegation"].clone();
                ensure!(
                    d["backups"].as_array().is_some_and(|v| !v.is_empty()),
                    "9-two-subtrees: the delegate has no backup yet: {d}"
                );
                Ok(())
            },
        )?;
        // `n` creates per writer, four writers at once.
        let run = |dirs: [&str; WRITERS], tag: &str| -> Result<Vec<Duration>> {
            let handles: Vec<_> = dirs
                .iter()
                .enumerate()
                .map(|(w, dir)| {
                    let dir = b.mnt.join(dir);
                    let tag = format!("{tag}{w}");
                    std::thread::spawn(move || -> Result<Vec<Duration>> {
                        let mut lat = Vec::with_capacity(n);
                        for i in 0..n {
                            let p = dir.join(format!("{tag}-{i}"));
                            let t = Instant::now();
                            let f = std::fs::OpenOptions::new()
                                .write(true)
                                .create_new(true)
                                .open(&p)
                                .with_context(|| format!("creating {}", p.display()))?;
                            lat.push(t.elapsed());
                            drop(f);
                        }
                        Ok(lat)
                    })
                })
                .collect();
            let mut all = Vec::new();
            for h in handles {
                all.extend(h.join().map_err(|_| anyhow::anyhow!("writer panicked"))??);
            }
            Ok(all)
        };
        rows.add(
            "delegate-4w-two-subtrees",
            "create",
            run(["d1", "d2", "d1", "d2"], "x")?,
        );
        rows.add(
            "delegate-4w-one-subtree",
            "create",
            run(["d1", "d1", "d1", "d1"], "y")?,
        );
        let targets = prepare(&b.mnt.join("d1"), "across", n)?;
        let mut across = Vec::with_capacity(n);
        for (i, p) in targets.iter().enumerate() {
            let to = b.mnt.join("d2").join(format!("across-{i}"));
            across.push(timed(|| std::fs::rename(p, &to), "rename across")?);
        }
        rows.add("delegate", "rename-across", across);
        Ok(rows)
    })();
    unmount_all(&mut clients);
    result
}

fn topology_wan(n: usize) -> Result<Rows> {
    const NAME: &str = "ack-latency-5-wan";
    let (_env, _root, mut clients, _) = cluster(
        NAME,
        &["a", "b"],
        &[("CONSTELLATION_DELEGATION_PLACEMENT", "off")],
        0,
    )?;
    let result = (|| -> Result<Rows> {
        let mut rows = Rows::new("5-wan");
        let (a, b) = (&clients[0], &clients[1]);
        // b is beyond the RTT budget, so a lists no backup; b is a
        // write-eligible peer, so a is no singleton either (ADR-50): its own
        // ops and b's forwards wait for the archive, one ship each (a nudged
        // round: one S3 PUT, not the sync interval).
        let mut chosen = None;
        eventually("a has no backup", Duration::from_secs(60), || {
            chosen = Some(no_backup(a, "before the phases")?);
            Ok(())
        })?;
        let chosen = chosen.context("5-wan: no count of backup choices read")?;
        let unchanged = |when: &str| -> Result<()> {
            let now = no_backup(a, when)?;
            ensure!(
                now == chosen,
                "5-wan: a chose a backup {when}: {chosen} chosen before the phases, then {now}"
            );
            Ok(())
        };
        let lease = lease_of(a)?;
        ensure!(
            lease["held"] == true,
            "5-wan: a does not hold the root: {lease}"
        );
        std::fs::create_dir_all(a.mnt.join("t5"))?;
        eventually("t5 visible on b", Duration::from_secs(60), || {
            ensure!(b.mnt.join("t5").is_dir());
            Ok(())
        })?;
        // Checked after every phase, not only before them: a backup chosen
        // while the ops ran would make the numbers that of another topology.
        // One chosen and dropped inside a phase shows in the count.
        measure_ops(&mut rows, "root", &a.mnt.join("t5/own"), n)?;
        unchanged("after the root's ops")?;
        measure_ops(&mut rows, "forward", &b.mnt.join("t5/fwd"), n)?;
        unchanged("after the forwarded ops")?;
        measure_flock(
            &mut rows,
            "forward",
            &a.mnt.join("t5/lk"),
            &b.mnt.join("t5/lk"),
            n,
        )?;
        unchanged("after the flocks")?;
        Ok(rows)
    })();
    unmount_all(&mut clients);
    result
}

/// Topology 5's claim: the root answers under policy `local` with no
/// backup, and not as a lone sequencer. Returns how many backups it has
/// chosen since the mount.
fn no_backup(c: &Client, when: &str) -> Result<u64> {
    let a = ack_of(c)?;
    ensure!(
        a["policy"] == "local"
            && a["backups"].as_array().is_some_and(|v| v.is_empty())
            && a["lone"] == false,
        "5-wan: {} has a backup or no peer {when}: {a}",
        c.name
    );
    a["backups_added"]
        .as_u64()
        .with_context(|| format!("5-wan: no backups_added {when}: {a}"))
}

/// Whether `c` holds a live grant on `path` (its table lists it and its own
/// grants include the generation): what `wait_installed` waits for.
fn holds_grant(c: &Client, path: &str) -> Result<bool> {
    let d = c.control_status()?["delegation"].clone();
    let n = |v: &serde_json::Value, k: &str| v[k].as_u64().unwrap_or(0);
    let Some(entry) = d["table"]
        .as_array()
        .and_then(|t| t.iter().find(|e| e["path"] == path))
    else {
        return Ok(false);
    };
    let g = n(entry, "gen");
    Ok(d["mine"]
        .as_array()
        .is_some_and(|m| m.iter().any(|m| m[1].as_u64() == Some(g) && m[3] == false)))
}

fn topology_wan_sticky(n: usize) -> Result<Rows> {
    const NAME: &str = "ack-latency-7-wan-sticky";
    let (_env, _root, mut clients, _) = cluster(
        NAME,
        &["a", "b"],
        &[
            ("CONSTELLATION_DELEGATION_PLACEMENT", ""),
            // Under net-wan a forwarded create takes ~120 ms, so the writer
            // does 4 to 8 ops/s: the floor must lie below that (2 ops/s
            // here), or the placement never sees a dominant writer.
            ("CONSTELLATION_DELEGATION_MIN_OPS", "10"),
            ("CONSTELLATION_DELEGATION_WINDOW_MS", "5000"),
            ("CONSTELLATION_DELEGATION_FAR_DWELL_MS", "5000"),
            ("CONSTELLATION_DELEGATION_STICKY_PLACEMENT", "on"),
        ],
        0,
    )?;
    let result = (|| -> Result<Rows> {
        let mut rows = Rows::new("7-wan-sticky");
        let (a, b) = (&clients[0], &clients[1]);
        let lease = lease_of(a)?;
        ensure!(
            lease["held"] == true,
            "7-wan-sticky: a does not hold the root: {lease}"
        );
        std::fs::create_dir_all(a.mnt.join("t7"))?;
        eventually("t7 visible on b", Duration::from_secs(60), || {
            ensure!(b.mnt.join("t7").is_dir());
            Ok(())
        })?;
        // b is the dominant writer of /t7 until the placement grants it.
        let started = Instant::now();
        let mut i = 0usize;
        let mut first_op = None;
        loop {
            let t = Instant::now();
            std::fs::write(b.mnt.join(format!("t7/warm-{i}")), b"")
                .with_context(|| "7-wan-sticky: b creating a warm-up file")?;
            if first_op.is_none() {
                first_op = Some(t.elapsed());
            }
            i += 1;
            if holds_grant(b, "/t7")? {
                break;
            }
            ensure!(
                started.elapsed() < Duration::from_secs(180),
                "7-wan-sticky: b was not granted /t7 within 180 s ({i} creates)"
            );
        }
        let to_sticky = started.elapsed();
        eprintln!(
            "    ack-latency: 7-wan-sticky first_op_to_sticky_ms={} (after {i} creates; the first create took {:?})",
            to_sticky.as_millis(),
            first_op.unwrap_or_default()
        );
        rows.rows.push(json!({
            "topology": "7-wan-sticky",
            "actor": "sticky",
            "op": "first_op_to_sticky_ms",
            "n": i,
            "p50_us": to_sticky.as_micros() as u64,
            "p90_us": to_sticky.as_micros() as u64,
            "p99_us": to_sticky.as_micros() as u64,
        }));
        // The first op under the grant waits for the grant record's archive.
        let t = Instant::now();
        std::fs::write(b.mnt.join("t7/first-under-grant"), b"")?;
        let first_under = t.elapsed();
        eprintln!("    ack-latency: 7-wan-sticky first op under the grant {first_under:?}");
        rows.rows.push(json!({
            "topology": "7-wan-sticky",
            "actor": "sticky",
            "op": "first_under_grant",
            "n": 1,
            "p50_us": first_under.as_micros() as u64,
            "p90_us": first_under.as_micros() as u64,
            "p99_us": first_under.as_micros() as u64,
        }));
        std::fs::create_dir_all(b.mnt.join("t7/own"))?;
        measure_ops(&mut rows, "sticky", &b.mnt.join("t7/own"), n)?;
        eventually("t7/fwd path on a", Duration::from_secs(60), || {
            ensure!(a.mnt.join("t7").is_dir());
            Ok(())
        })?;
        measure_ops(&mut rows, "forward-to-sticky", &a.mnt.join("t7/fwd"), n)?;
        measure_flock(
            &mut rows,
            "forward",
            &b.mnt.join("t7/lk"),
            &a.mnt.join("t7/lk"),
            n,
        )?;
        Ok(rows)
    })();
    unmount_all(&mut clients);
    result
}

fn topology_wan_root_own(n: usize) -> Result<Rows> {
    const NAME: &str = "ack-latency-8-wan-root-own";
    let (_env, _root, mut clients, _) = cluster(
        NAME,
        &["a", "b"],
        &[
            ("CONSTELLATION_DELEGATION_PLACEMENT", ""),
            ("CONSTELLATION_DELEGATION_MIN_OPS", "10"),
            ("CONSTELLATION_DELEGATION_WINDOW_MS", "5000"),
            ("CONSTELLATION_DELEGATION_STICKY_PLACEMENT", "on"),
            ("CONSTELLATION_DELEGATION_ROOT_STICKY", "on"),
            ("CONSTELLATION_BACKUPS", "0"),
        ],
        0,
    )?;
    let result = (|| -> Result<Rows> {
        let mut rows = Rows::new("8-wan-root-own");
        let (a, b) = (&clients[0], &clients[1]);
        let lease = lease_of(a)?;
        ensure!(
            lease["held"] == true,
            "8-wan-root-own: a does not hold the root: {lease}"
        );
        std::fs::create_dir_all(a.mnt.join("t8"))?;
        eventually("t8 visible on b", Duration::from_secs(60), || {
            ensure!(b.mnt.join("t8").is_dir());
            Ok(())
        })?;
        // The root is the dominant writer of /t8 until the placement grants
        // it as its own.
        let started = Instant::now();
        let mut i = 0usize;
        loop {
            std::fs::write(a.mnt.join(format!("t8/warm-{i}")), b"")
                .with_context(|| "8-wan-root-own: a creating a warm-up file")?;
            i += 1;
            if holds_grant(a, "/t8")? {
                break;
            }
            ensure!(
                started.elapsed() < Duration::from_secs(180),
                "8-wan-root-own: a was not granted /t8 within 180 s ({i} creates)"
            );
        }
        let to_own = started.elapsed();
        eprintln!(
            "    ack-latency: 8-wan-root-own first_op_to_own_ms={} (after {i} creates)",
            to_own.as_millis()
        );
        // The first op under the grant waits for the record's archive, once.
        let t = Instant::now();
        std::fs::write(a.mnt.join("t8/first-under-grant"), b"")?;
        let first = t.elapsed();
        eprintln!("    ack-latency: 8-wan-root-own first op under the grant {first:?}");
        rows.rows.push(json!({
            "topology": "8-wan-root-own",
            "actor": "first-op",
            "op": "first_under_grant",
            "n": 1,
            "p50_us": first.as_micros() as u64,
            "p90_us": first.as_micros() as u64,
            "p99_us": first.as_micros() as u64,
        }));
        std::fs::create_dir_all(a.mnt.join("t8/own"))?;
        // `ACK_LATENCY_SLASH_LOAD=1`: step 9's gate (ADR-55, R-H): two writers
        // load `/` while the root-own ops are measured, one on the root (its
        // own rows in `/`) and one on b (forwarded to the root). The own
        // stream's ops must stay at local speed whatever the journal of `/`
        // holds: no root row of `/` is a premise of the stream.
        let slash_load = std::env::var_os("ACK_LATENCY_SLASH_LOAD").is_some();
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut loaders = Vec::new();
        if slash_load {
            for (tag, mnt) in [("a", a.mnt.clone()), ("b", b.mnt.clone())] {
                let stop = stop.clone();
                loaders.push(std::thread::spawn(move || {
                    let mut i = 0u64;
                    while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                        let _ = std::fs::write(mnt.join(format!("slash-load-{tag}-{i}")), b"");
                        i += 1;
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    i
                }));
            }
        }
        let own = measure_ops(&mut rows, "root-own", &a.mnt.join("t8/own"), n);
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        for l in loaders {
            if let Ok(done) = l.join() {
                eprintln!("    ack-latency: 8-wan-root-own slash load wrote {done} files");
            }
        }
        own?;
        // The root's ops in `/` (not in a subtree it holds) wait for the
        // archive.
        measure_ops(&mut rows, "root-slash", &a.mnt, n)?;
        Ok(rows)
    })();
    unmount_all(&mut clients);
    result
}

fn topology_ack_s3(n: usize) -> Result<Rows> {
    const NAME: &str = "ack-latency-6-ack-s3";
    let (_env, _root, mut clients, _) = cluster(
        NAME,
        &["a", "b"],
        &[
            ("CONSTELLATION_ACK", "s3"),
            ("CONSTELLATION_DELEGATION_PLACEMENT", "off"),
        ],
        0,
    )?;
    let result = (|| -> Result<Rows> {
        let mut rows = Rows::new("6-ack-s3");
        let (a, b) = (&clients[0], &clients[1]);
        assert_policy(a, "s3", "6-ack-s3")?;
        measure_ops(&mut rows, "holder", &a.mnt.join("t6"), n)?;
        measure_flock(
            &mut rows,
            "forward",
            &a.mnt.join("t6/lk"),
            &b.mnt.join("t6/lk"),
            n,
        )?;
        Ok(rows)
    })();
    unmount_all(&mut clients);
    result
}

#[cfg(test)]
mod tests {
    use super::topologies;

    /// Fails before: a topology the load profile doesn't have was dropped, and
    /// the scenario passed without a measurement.
    #[test]
    fn a_topology_that_would_not_run_is_an_error() {
        let known = [1, 2, 7];
        assert_eq!(topologies(None, &known).unwrap(), None);
        assert_eq!(topologies(Some("2, 7"), &known).unwrap(), Some(vec![2, 7]));
        for named in ["8", "2,8", "", "2,", "two"] {
            assert!(topologies(Some(named), &known).is_err(), "{named:?}");
        }
    }
}
