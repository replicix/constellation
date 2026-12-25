//! Constellation test harness: orchestrates S3 (floci) + toxiproxy in
//! docker, runs constellation clients on the host, injects faults, and
//! verifies reality against a filesystem model (Jepsen-style oracle).
//!
//!   harness list
//!   harness run [scenario ...] [--seed N] [--shard i/n] [--results-json PATH [--lane NAME]]
//!               [--s3-backend docker|process] [--frontend fuse] [--exclude NAME]
//!   harness smoke [BACKEND]
//!   harness interop write|verify --bucket-dir DIR
//!   harness k8s-scenario <name>...|--all|--parity [--kubeconfig PATH] [--chart DIR]
//!                        [--image IMG] [--repeat N]
//!
//! Requires: fusermount3, a release `constellation` binary
//! (CONSTELLATION_BIN or target/release/constellation), and for the default
//! `--s3-backend docker` docker; `--s3-backend process` needs native
//! versitygw + toxiproxy-server instead (tests/ci/install-native-s3.sh).

use anyhow::{bail, Result};
use clap::{Parser, Subcommand};
use constellation_harness::bench;
use constellation_harness::caps;
use constellation_harness::corpus;
use constellation_harness::csi_meta_ladder;
use constellation_harness::interop;
use constellation_harness::k8s;
use constellation_harness::metabench;
use constellation_harness::results::{self, Outcome, RunResults, Shard};
use constellation_harness::s3env::{self, S3Backend};
use constellation_harness::scenarios::{self, SCENARIOS};
use constellation_harness::smoke;
use constellation_harness::snapchurn;
use constellation_harness::suites;

#[derive(Parser)]
#[command(name = "harness", about = "Constellation fault-injection test harness")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// List available scenarios.
    List,
    /// Run scenarios (all when none are named).
    Run {
        /// Scenario names (see `list`).
        names: Vec<String>,
        /// Workload seed; failures reproduce with the same seed.
        #[arg(long, default_value_t = 42)]
        seed: u64,
        /// Replay a snapshot-churn JSONL audit trail.
        #[arg(long)]
        replay: Option<std::path::PathBuf>,
        /// Replay without preserving recorded inter-operation timing.
        #[arg(long, requires = "replay")]
        replay_no_sleep: bool,
        /// Run only shard `i` of `n` (1-based, e.g. `2/4`) of the selected
        /// scenarios: the scenario at position `idx` (after name filtering)
        /// belongs to shard `idx % n + 1`.
        #[arg(long, value_name = "i/n")]
        shard: Option<String>,
        /// Write a machine-readable result file (see `results` module docs)
        /// after the run, also when scenarios failed.
        #[arg(long, value_name = "PATH")]
        results_json: Option<std::path::PathBuf>,
        /// Lane name recorded in the results file. Default:
        /// `<os>-<frontend>`, plus `-process` under `--s3-backend process`
        /// (e.g. `linux-fuse`, `linux-fuse-process`).
        #[arg(long)]
        lane: Option<String>,
        /// S3 server the scenarios run against: `docker` (floci + toxiproxy
        /// containers, the default) or `process` (native versitygw +
        /// toxiproxy-server; see tests/ci/install-native-s3.sh). Falls back
        /// to $CONSTELLATION_HARNESS_S3_BACKEND.
        #[arg(long, value_enum)]
        s3_backend: Option<S3Backend>,
        /// Filesystem frontend the clients mount through. Only `fuse`
        /// exists so far.
        #[arg(long, default_value = "fuse")]
        frontend: String,
        /// Run as a frontend that lacks this capability (repeatable; a
        /// `Cap` name such as `Xattrs`): the scenarios that need it are
        /// skipped by name, exactly as on a real frontend without it. A
        /// way to exercise the capability-skip path (and the parity
        /// checker's wildcard for it) without a second frontend.
        #[arg(long = "without-cap", value_name = "CAP")]
        without_caps: Vec<caps::Cap>,
        /// Skip a scenario by name (repeatable), reported SKIPPED with the
        /// reason "excluded for this run (--exclude)" — for a scenario this
        /// host is unsuited to (not a missing capability or tool), e.g. a
        /// throughput measurement a shared, small runner's own load would
        /// fail outright rather than just make noisy.
        #[arg(long = "exclude", value_name = "NAME")]
        exclude: Vec<String>,
        /// Report a scenario whose only problem is an inconclusive latency
        /// bound (the host was starved, `constellation_harness::hostlag`)
        /// as FAILED, as before the outcome existed. Also
        /// `CONSTELLATION_HARNESS_INCONCLUSIVE=fail`.
        #[arg(long)]
        fail_inconclusive: bool,
    },
    /// The host-lag probe alone (`constellation_harness::hostlag`): sleep
    /// 50 ms in a loop for --seconds and print the overshoot distribution
    /// and `/proc/pressure` averages as JSON; with --stream, print every
    /// sample (`<mono_ns> <late_us>`) until killed (the per-cgroup probe
    /// of the load profiles).
    HostLag {
        #[arg(long, default_value_t = 10)]
        seconds: u64,
        #[arg(long)]
        stream: bool,
    },
    /// Plan 37 §12: scenarios driven through a kind cluster running the
    /// CSI driver (`kubectl`/`helm`; see the `k8s` module docs). Reuses
    /// the kind cluster `--kubeconfig`/$KUBECONFIG names, else creates
    /// `kind-harness` and deletes it afterwards. SKIPs loudly without
    /// kubectl, helm, docker or kind ($KIND_BIN).
    K8sScenario {
        /// Scenario names (see `--list`).
        names: Vec<String>,
        /// Run every k8s scenario.
        #[arg(long)]
        all: bool,
        /// List the k8s scenarios (they are not in `harness list`, whose
        /// names are all `harness run`'s), and the `--parity` lane's
        /// ported ones.
        #[arg(long)]
        list: bool,
        /// Run the `linux-csi` parity lane (plan 37 §12, `k8s::parity`):
        /// the `harness run` scenarios ported to pods, under their own
        /// names, and every other `harness run` scenario reported skipped
        /// with the reason, so `tests/parity.py` compares the whole
        /// catalog against `linux-fuse`. Lane default: linux-csi.
        #[arg(long, conflicts_with_all = ["names", "all"])]
        parity: bool,
        /// Kubeconfig of an existing kind cluster to reuse (default:
        /// $KUBECONFIG; neither: create one).
        #[arg(long)]
        kubeconfig: Option<std::path::PathBuf>,
        /// Context within --kubeconfig (default: its current context).
        #[arg(long)]
        context: Option<String>,
        /// The Helm chart (default: deploy/helm/constellation-csi).
        #[arg(long)]
        chart: Option<std::path::PathBuf>,
        /// The driver image; built with `make csi-image` when absent from
        /// the local docker (or with --build), then `kind load`ed.
        #[arg(long, default_value = "constellation-csi:dev")]
        image: String,
        /// Rebuild --image even when it exists.
        #[arg(long)]
        build: bool,
        /// The driver's namespace.
        #[arg(long, default_value = "constellation-csi")]
        namespace: String,
        /// Workload seed.
        #[arg(long, default_value_t = 42)]
        seed: u64,
        /// Write a results file (the `harness run` format).
        #[arg(long, value_name = "PATH")]
        results_json: Option<std::path::PathBuf>,
        /// Lane recorded in the results file (default: linux-k8s-kind;
        /// linux-csi with --parity).
        #[arg(long)]
        lane: Option<String>,
        /// Keep a cluster this run created (its kubeconfig path is printed).
        #[arg(long)]
        keep: bool,
        /// Run the selected scenarios this many times in a row on the one
        /// cluster (plan 37 K5's 20 consecutive handoffs); every round is
        /// reported, and a scenario's gated measurement (the writer's
        /// pause across the handoff) has its p99 taken across all of them,
        /// failed rounds included.
        #[arg(long, default_value_t = 1, value_parser = clap::value_parser!(u32).range(1..))]
        repeat: u32,
    },
    /// Port of tests/smoke.sh: create a fs, mount, exercise POSIX ops,
    /// remount and verify persistence. BACKEND is a local directory (the
    /// default: a temp dir) or s3://bucket/prefix with AWS_* in the
    /// environment. Uses $CONSTELLATION_BIN (default
    /// $CARGO_TARGET_DIR/debug/constellation).
    Smoke {
        /// Backend: a directory or an s3:// URL.
        backend: Option<String>,
    },
    /// Cross-OS interop: `write` a deterministic seeded tree into a fresh
    /// bucket directory, `verify` a bucket directory (possibly written on
    /// another OS) by mounting it and checking every item.
    Interop {
        #[command(subcommand)]
        action: InteropAction,
    },
    /// Census-scale import benchmark (many small files).
    Bench {
        /// S3 backend (see `run --s3-backend`).
        #[arg(long, value_enum)]
        s3_backend: Option<S3Backend>,
        /// Number of files to import.
        #[arg(long, default_value_t = 20_000)]
        files: u64,
        /// Size of each file in bytes.
        #[arg(long, default_value_t = 4096)]
        file_size: u64,
        /// Number of directories the files spread across.
        #[arg(long, default_value_t = 100)]
        fanout: u64,
        /// Fail when durable import exceeds this many seconds.
        #[arg(long)]
        budget_s: Option<u64>,
        /// Benchmark an E2E passphrase filesystem.
        #[arg(long)]
        e2e: bool,
        /// Deterministic seed for synthetic dataset generation.
        #[arg(long, default_value_t = 42)]
        seed: u64,
        /// Replay the bundled anonymized corpus manifest.
        #[arg(long)]
        corpus_shape: bool,
        /// Explicit corpus manifest (zstd JSONL of hashed paths + sizes).
        #[arg(long)]
        corpus_manifest: Option<std::path::PathBuf>,
        /// Replay at most this many files from the manifest.
        #[arg(long)]
        corpus_limit: Option<u64>,
        /// Cap each staged file's payload (directory shape is unchanged).
        #[arg(long)]
        max_file_bytes: Option<u64>,
        /// Add S3 latency via toxiproxy (applies both directions).
        #[arg(long)]
        s3_latency_ms: Option<u64>,
        /// Limit S3 link throughput via toxiproxy (megabits/s).
        #[arg(long)]
        s3_bandwidth_mbps: Option<u64>,
        /// Label embedded into the JSON report.
        #[arg(long)]
        label: Option<String>,
        /// Emit the measured rates as a JSON object on stdout.
        #[arg(long)]
        json: bool,
    },
    /// Plan 29 M4: single- and multi-node metadata-op throughput/latency
    /// matrix (creates lease-serialization vs forwarding vs S3 CAS
    /// measurements). Prints one JSON report per configuration.
    MetaBench {
        /// S3 backend (see `run --s3-backend`).
        #[arg(long, value_enum)]
        s3_backend: Option<S3Backend>,
        /// Emit each report as a JSON object on stdout (one per line),
        /// in addition to the human-readable summary on stderr.
        #[arg(long)]
        json: bool,
    },
    /// Plan 37 K0 Track B: `Controller.CreateVolume`'s metadata-op
    /// sequence (`browse.mkdir` + 6x `browse.xattr{set}` + `quota.set`)
    /// against one unsharded pool filesystem's control socket, at rising
    /// concurrency and cumulative subtree count, plus a `node.ping`
    /// control-overhead ladder on the same grid. Prints one JSON report
    /// per data point.
    CsiMetaLadder {
        /// S3 backend (see `run --s3-backend`).
        #[arg(long, value_enum)]
        s3_backend: Option<S3Backend>,
        /// Emit each report as a JSON object on stdout (one per line), in
        /// addition to the human-readable summary on stderr.
        #[arg(long)]
        json: bool,
    },
    /// Test helper for `stale-daemon-lock`: hold `daemon.lock` and a
    /// control-socket listener for STATE_DIR (recorded in its `control.path`) that accepts connections and
    /// never answers, until killed (a stand-in for a daemon the kernel has
    /// killed whose last thread is stuck in the kernel).
    #[command(hide = true)]
    MuteDaemon { state_dir: std::path::PathBuf },
    /// (internal) One process of `transport-lock-wait-budget`: `holder`
    /// write-locks FILE, says `locked`, and on a line from stdin writes and
    /// unlocks; `waiter` blocks in `F_SETLKW` on FILE and says `granted`
    /// (exit 0) or `enolck` (exit 3).
    #[command(hide = true)]
    LockProbe {
        role: String,
        file: std::path::PathBuf,
        #[arg(default_value_t = 0)]
        index: u64,
    },
    /// Snapshot a local directory into an anonymized corpus manifest.
    CorpusSnapshot {
        /// Directory to walk (`.git` / `.hg` / `.svn` skipped).
        #[arg(long)]
        src: std::path::PathBuf,
        /// Output path (`.jsonl.zst`).
        #[arg(long)]
        out: std::path::PathBuf,
        /// Keyed-hash seed baked into path tokens.
        #[arg(long, default_value_t = 42)]
        seed: u64,
    },
}

#[derive(Subcommand)]
enum InteropAction {
    /// Mount a fresh fs, write the seeded tree, unmount, leave the bucket
    /// in --bucket-dir (which must be empty or absent).
    Write {
        /// Where the bucket ends up (the CI artifact).
        #[arg(long)]
        bucket_dir: std::path::PathBuf,
        /// `file` (local file backend, the default) or `process` (versitygw,
        /// exported through the S3 API).
        #[arg(long, value_enum, default_value = "file")]
        backend: interop::Backend,
        /// Seed of the tree (recorded in the bucket; `verify` reads it).
        #[arg(long, default_value_t = 42)]
        seed: u64,
    },
    /// Mount the bucket in --bucket-dir with a fresh state dir and check
    /// every item of the tree.
    Verify {
        #[arg(long)]
        bucket_dir: std::path::PathBuf,
        #[arg(long, value_enum, default_value = "file")]
        backend: interop::Backend,
    },
}

fn main() -> Result<()> {
    // Exec'd as `fusermount3` by a sandboxed daemon (`sandbox`'s relay).
    if let Some(code) = constellation_harness::sandbox::relay_main() {
        std::process::exit(code);
    }
    constellation_store_s3::adapters::install();
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
    match Cli::parse().command {
        Command::List => {
            for s in SCENARIOS {
                println!("{:22} {}{}", s.name, s.desc, needs(s));
            }
            println!();
            println!("known-bug reproductions (expected to FAIL until fixed):");
            for s in scenarios::KNOWN_BUG_REPROS {
                println!("{:22} {}{}", s.name, s.desc, needs(s));
            }
            println!();
            println!("load campaign scenarios (run by name only; tools/load-campaign):");
            for s in scenarios::CAMPAIGN {
                println!("{:22} {}{}", s.name, s.desc, needs(s));
            }
            Ok(())
        }
        Command::HostLag { seconds, stream } => {
            constellation_harness::hostlag::host_lag_cmd(seconds, stream)
        }
        Command::Run {
            names,
            seed,
            replay,
            replay_no_sleep,
            shard,
            results_json,
            lane,
            s3_backend,
            frontend,
            without_caps,
            exclude,
            fail_inconclusive,
        } => run(RunOpts {
            names,
            seed,
            replay,
            replay_no_sleep,
            shard,
            results_json,
            lane,
            s3_backend,
            frontend,
            without_caps,
            exclude,
            fail_inconclusive,
        }),
        Command::K8sScenario { list: true, .. } => {
            for s in k8s::K8S_SCENARIOS {
                println!("{:28} {}", s.name, s.desc);
            }
            println!(
                "\n--parity (lane {}), ported harness scenarios:",
                k8s::parity::LANE
            );
            for s in k8s::parity::PORTED {
                println!("{:28} {}", s.name, s.desc);
            }
            Ok(())
        }
        Command::K8sScenario {
            names,
            all,
            list: false,
            parity,
            kubeconfig,
            context,
            chart,
            image,
            build,
            namespace,
            seed,
            results_json,
            lane,
            keep,
            repeat,
        } => k8s::run(k8s::Opts {
            names,
            all,
            parity,
            kubeconfig,
            context,
            chart,
            image,
            build,
            namespace,
            seed,
            results_json,
            lane,
            keep,
            repeat,
        }),
        Command::Smoke { backend } => smoke::run(backend),
        Command::Interop { action } => match action {
            InteropAction::Write {
                bucket_dir,
                backend,
                seed,
            } => interop::write_cmd(&interop::Opts {
                bucket_dir,
                backend,
                seed,
            }),
            InteropAction::Verify {
                bucket_dir,
                backend,
            } => interop::verify_cmd(&interop::Opts {
                bucket_dir,
                backend,
                seed: 0, // read from the bucket's INTEROP.json
            }),
        },
        Command::Bench {
            s3_backend,
            files,
            file_size,
            fanout,
            budget_s,
            e2e,
            seed,
            corpus_shape,
            corpus_manifest,
            corpus_limit,
            max_file_bytes,
            s3_latency_ms,
            s3_bandwidth_mbps,
            label,
            json,
        } => {
            s3env::select_backend(s3_backend)?;
            let cfg = bench::BenchConfig {
                files,
                file_size,
                fanout,
                budget_s,
                e2e,
                seed,
                corpus_shape,
                corpus_manifest,
                corpus_limit,
                max_file_bytes,
                s3_latency_ms,
                s3_bandwidth_mbps,
                label,
                json,
            };
            cfg.validate()?;
            let report = bench::run(&cfg)?;
            if cfg.json {
                println!("{}", serde_json::to_string_pretty(&report)?);
            }
            Ok(())
        }
        Command::MetaBench { s3_backend, json } => {
            s3env::select_backend(s3_backend)?;
            let (reports, raw) = metabench::run_matrix()?;
            if json {
                for r in &reports {
                    println!("{}", serde_json::to_string(r)?);
                }
                for r in &raw {
                    println!("{}", serde_json::to_string(r)?);
                }
            }
            eprintln!("\n=== metabench summary ===");
            for r in &reports {
                eprintln!(
                    "{:28} nodes={} p2p={:<5} layout={:<14} agg={:>8.0} ops/s p50={:>7.2}ms p99={:>7.2}ms fwd_ok={:>5} fwd_p50={:>5?} handoffs={:>3} errors={}",
                    r.label,
                    r.nodes,
                    r.p2p,
                    r.layout,
                    r.aggregate_ops_per_sec,
                    r.p50_ms,
                    r.p99_ms,
                    r.forwarded_ok_total,
                    r.forward_p50_ms,
                    r.handoffs,
                    r.errors,
                );
            }
            for r in &raw {
                eprintln!(
                    "raw S3 @ {}ms latency: PUT p50={:.2}ms CAS-create p50={:.2}ms GET p50={:.2}ms",
                    r.latency_ms, r.put_p50_ms, r.cas_create_p50_ms, r.get_p50_ms
                );
            }
            Ok(())
        }
        Command::CsiMetaLadder { s3_backend, json } => {
            s3env::select_backend(s3_backend)?;
            let results = csi_meta_ladder::run_all()?;
            if json {
                for r in &results.createvolume {
                    println!("{}", serde_json::to_string(r)?);
                }
                for r in &results.ping {
                    println!("{}", serde_json::to_string(r)?);
                }
                for r in &csi_meta_ladder::summarize(&results.createvolume) {
                    println!("{}", serde_json::to_string(r)?);
                }
            }
            csi_meta_ladder::print_summary(&results);
            Ok(())
        }
        Command::CorpusSnapshot { src, out, seed } => corpus::snapshot_cmd(src, out, seed),
        Command::MuteDaemon { state_dir } => mute_daemon(&state_dir),
        Command::LockProbe { role, file, index } => std::process::exit(
            constellation_harness::scenarios::transport::lock_probe(&role, &file, index),
        ),
    }
}

/// ` [needs: A, B]` for a scenario that needs frontend capabilities, else
/// nothing.
fn needs(s: &scenarios::Scenario) -> String {
    if s.caps.is_empty() {
        String::new()
    } else {
        let names: Vec<&str> = s.caps.iter().map(|c| c.name()).collect();
        format!(" [needs: {}]", names.join(", "))
    }
}

struct RunOpts {
    names: Vec<String>,
    seed: u64,
    replay: Option<std::path::PathBuf>,
    replay_no_sleep: bool,
    shard: Option<String>,
    results_json: Option<std::path::PathBuf>,
    lane: Option<String>,
    s3_backend: Option<S3Backend>,
    frontend: String,
    without_caps: Vec<caps::Cap>,
    exclude: Vec<String>,
    fail_inconclusive: bool,
}

fn run(opts: RunOpts) -> Result<()> {
    let RunOpts {
        names,
        seed,
        replay,
        replay_no_sleep,
        shard,
        results_json,
        lane,
        s3_backend,
        frontend,
        without_caps,
        exclude,
        fail_inconclusive,
    } = opts;
    let fail_inconclusive = fail_inconclusive
        || std::env::var("CONSTELLATION_HARNESS_INCONCLUSIVE").is_ok_and(|v| v.trim() == "fail");
    for n in &exclude {
        if !SCENARIOS
            .iter()
            .chain(scenarios::KNOWN_BUG_REPROS.iter())
            .chain(scenarios::CAMPAIGN.iter())
            .any(|s| s.name == n)
        {
            bail!("unknown scenario {n:?} in --exclude (try `harness list`)");
        }
    }
    results::check_frontend(&frontend)?;
    // Before any scenario: a census that cannot be written fails the run
    // now, not as an empty file noticed after an hour of scenarios.
    constellation_harness::client::check_transport_census()?;
    let mut frontend_caps = caps::caps_of(&caps::frontend_caps(&frontend)?);
    frontend_caps.retain(|c| !without_caps.contains(c));
    // The load campaign's profile and checkers (`load`, `verify`): a
    // profile that cannot be applied fails the run here, not as a
    // silently unloaded run.
    constellation_harness::load::init()?;
    constellation_harness::verify::start_watch();
    // Set once, before any scenario starts an S3Env.
    let backend = s3env::select_backend(s3_backend)?;
    let lane = lane.unwrap_or_else(|| results::default_lane(&frontend, backend));
    eprintln!("=== lane {lane} (S3 backend: {backend}, frontend: {frontend})");
    let shard = shard.as_deref().map(Shard::parse).transpose()?;
    if replay.is_some() && names.as_slice() != ["snapshot-churn"] {
        bail!("--replay is valid only with exactly one scenario: snapshot-churn");
    }
    snapchurn::set_replay(replay, replay_no_sleep)?;
    let selected: Vec<&scenarios::Scenario> = if names.is_empty() {
        SCENARIOS.iter().collect()
    } else {
        let mut v = Vec::new();
        for n in &names {
            match SCENARIOS
                .iter()
                .chain(scenarios::KNOWN_BUG_REPROS.iter())
                .chain(scenarios::CAMPAIGN.iter())
                .find(|s| s.name == n)
            {
                Some(s) => v.push(s),
                None if k8s::K8S_SCENARIOS.iter().any(|k| k.name == n) => {
                    bail!("{n:?} is a Kubernetes scenario: `harness k8s-scenario {n}`")
                }
                None => bail!("unknown scenario {n:?} (try `harness list`)"),
            }
        }
        v
    };
    let selected = match shard {
        Some(sh) => {
            let total = selected.len();
            let part = sh.partition(selected);
            eprintln!("=== shard {sh}: {} of {total} scenario(s)", part.len());
            part
        }
        None => selected,
    };
    if selected.is_empty() {
        bail!("no scenario selected: a run of none is not a pass");
    }

    let mut report = RunResults::new(&lane, seed, shard).with_setup(backend, &frontend);
    report.load = constellation_harness::load::label();
    let mut failures = Vec::new();
    let mut skipped = Vec::new();
    let mut inconclusive = Vec::new();
    let order: Vec<&'static str> = selected.iter().map(|s| s.name).collect();
    for (index, s) in selected.into_iter().enumerate() {
        if exclude.iter().any(|e| e == s.name) {
            let reason = "excluded for this run (--exclude)";
            eprintln!("=== {} SKIPPED ({reason})", s.name);
            report.push(s.name, Outcome::Skipped, 0.0, Some(reason.to_string()));
            skipped.push(s.name);
            continue;
        }
        // A capability the frontend lacks is a skip that names it (the
        // parity checker lets those differ across lanes; a missing tool
        // it does not).
        if let Some(reason) = caps::skip_reason(s.caps, &frontend_caps) {
            eprintln!("=== {} SKIPPED ({reason})", s.name);
            report.push(s.name, Outcome::Skipped, 0.0, Some(reason));
            skipped.push(s.name);
            continue;
        }
        // A missing tool, or a kernel/build/privilege requirement (plan 38
        // Z2a/Z3b), is a skip that names it.
        if let Some(missing) = s.requires.iter().find_map(|r| suites::missing(r)) {
            eprintln!("=== {} SKIPPED ({missing})", s.name);
            report.push(s.name, Outcome::Skipped, 0.0, Some(missing));
            skipped.push(s.name);
            continue;
        }
        let t0 = std::time::Instant::now();
        constellation_harness::client::set_scenario(s.name);
        eprintln!("=== {} (seed {seed}) ===", s.name);
        constellation_harness::hostlag::begin(s.name);
        constellation_harness::load::begin(s.name);
        constellation_harness::results::take_unchecked();
        let ran = run_one(s, seed);
        let unchecked = constellation_harness::results::take_unchecked().join("; ");
        let load = constellation_harness::load::end();
        let (host_lag, notes) = constellation_harness::hostlag::end();
        let mut violations = constellation_harness::verify::after_scenario(s.name);
        violations.extend(
            load.errors
                .into_iter()
                .map(|e| format!("load injector: {e}")),
        );
        for u in &load.unapplied {
            eprintln!("!!! load item applied to no daemon: {u}");
        }
        let (mut outcome, mut reason) = verdict(&ran, &violations, &notes);
        if outcome == Outcome::Inconclusive && fail_inconclusive {
            outcome = Outcome::Failed;
            reason = reason.map(|r| format!("inconclusive (--fail-inconclusive): {r}"));
        }
        let secs = t0.elapsed().as_secs_f64();
        match outcome {
            Outcome::Passed if unchecked.is_empty() => {
                eprintln!("=== {} PASSED in {:.1?}", s.name, t0.elapsed());
            }
            Outcome::Passed => {
                eprintln!(
                    "=== {} PASSED in {:.1?}, not checked: {unchecked}",
                    s.name,
                    t0.elapsed()
                );
                reason = Some(format!("not checked: {unchecked}"));
            }
            Outcome::Inconclusive => {
                eprintln!(
                    "=== {} INCONCLUSIVE in {:.1?}: {}",
                    s.name,
                    t0.elapsed(),
                    reason.as_deref().unwrap_or_default()
                );
                inconclusive.push(s.name);
            }
            _ => {
                eprintln!(
                    "=== {} FAILED in {:.1?}: {}",
                    s.name,
                    t0.elapsed(),
                    reason.as_deref().unwrap_or_default()
                );
                failures.push(s.name);
            }
        }
        report.push(s.name, outcome, secs, reason);
        report.set_host_lag(host_lag);
        report.set_load_unapplied(load.unapplied);
        if let Err(Ran::Wedged(_)) = &ran {
            // The scenario's thread is still blocked: nothing after it can
            // run in this process. Say so for the rest, write the results
            // and leave (the daemons die with the harness).
            for rest in &order[index + 1..] {
                report.push(
                    rest,
                    Outcome::Skipped,
                    0.0,
                    Some(format!("not run: {} wedged the harness", s.name)),
                );
            }
            if let Some(path) = &results_json {
                report.write(path)?;
                eprintln!("results written to {}", path.display());
            }
            bail!("{} did not finish: the run was abandoned", s.name);
        }
    }
    if let Some(path) = &results_json {
        report.write(path)?;
        eprintln!("results written to {}", path.display());
    }
    // Killed daemons that stayed zombies and that their own reapers did
    // not release (each was printed as it happened): never silent.
    let released = constellation_harness::client::released_by_harness();
    if !released.is_empty() {
        eprintln!(
            "!!! the harness had to release {} wedged daemon(s) its zombie reaper did not:",
            released.len()
        );
        for line in &released {
            eprintln!("!!!   {line}");
        }
    }
    // An append to the transport census failed mid-run (each failure was
    // reported as it happened): the census is incomplete, so the run
    // fails even if every scenario passed.
    let census = constellation_harness::client::transport_census_failed().then(|| {
        format!(
            "the transport census ({}) is incomplete: an append failed (see the \
             TRANSPORT CENSUS errors above)",
            constellation_harness::client::TRANSPORT_CENSUS_ENV
        )
    });
    if !failures.is_empty() {
        bail!(
            "{} scenario(s) failed: {}{}",
            failures.len(),
            failures.join(", "),
            census.map(|c| format!("; also {c}")).unwrap_or_default()
        );
    }
    if let Some(census) = census {
        bail!("{census}");
    }
    if !inconclusive.is_empty() {
        eprintln!(
            "{} scenario(s) INCONCLUSIVE (correct; a latency bound could not be judged on a \
             starved host): {}",
            inconclusive.len(),
            inconclusive.join(", ")
        );
    }
    if !inconclusive.is_empty() {
        // Not a pass: no scenario failed, but these were not judged (exit
        // status 0 as before; the results file and the campaign runner count
        // them, and fail a batch with too many).
        eprintln!(
            "NO SCENARIO FAILED, {} INCONCLUSIVE (not passed){}",
            inconclusive.len(),
            if skipped.is_empty() {
                String::new()
            } else {
                format!(", {} skipped: {}", skipped.len(), skipped.join(", "))
            }
        );
    } else if skipped.is_empty() {
        eprintln!("ALL SCENARIOS PASSED");
    } else if skipped.len() == order.len() {
        bail!(
            "no scenario ran, {} skipped: {}",
            skipped.len(),
            skipped.join(", ")
        );
    } else {
        eprintln!(
            "ALL RUN SCENARIOS PASSED ({} skipped: {})",
            skipped.len(),
            skipped.join(", ")
        );
    }
    Ok(())
}

/// How a scenario's run ended, short of returning.
enum Ran {
    Failed(anyhow::Error),
    Panicked(String),
    /// Past `CONSTELLATION_HARNESS_SCENARIO_TIMEOUT_S` and the grace after
    /// its daemons' FUSE connections were aborted: its thread is stuck.
    Wedged(String),
}

/// `CONSTELLATION_HARNESS_SCENARIO_TIMEOUT_S`: a scenario still running
/// this long is a hang (the load campaign's runner sets it; unset, a
/// scenario runs as long as it takes).
fn scenario_timeout() -> Option<std::time::Duration> {
    std::env::var("CONSTELLATION_HARNESS_SCENARIO_TIMEOUT_S")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .filter(|v| *v > 0)
        .map(std::time::Duration::from_secs)
}

/// Run one scenario on a thread of its own: a panic is its failure (not
/// the run's end), and past [`scenario_timeout`] its daemons' backtraces
/// are kept and their FUSE connections aborted, so that what blocked on
/// them returns; if even that does not end it within a minute, the
/// scenario is reported wedged.
fn run_one(s: &scenarios::Scenario, seed: u64) -> std::result::Result<(), Ran> {
    use std::time::Duration;
    let run = s.run;
    let (tx, rx) = std::sync::mpsc::channel();
    let handle = std::thread::Builder::new()
        .name(format!("scenario-{}", s.name))
        .stack_size(64 << 20)
        .spawn(move || {
            let _ = tx.send(run(seed));
        })
        .map_err(|e| Ran::Failed(anyhow::anyhow!("spawning the scenario thread: {e}")))?;
    let panicked = |h: std::thread::JoinHandle<()>| match h.join() {
        Err(p) => p
            .downcast_ref::<String>()
            .cloned()
            .or_else(|| p.downcast_ref::<&str>().map(|s| s.to_string()))
            .unwrap_or_else(|| "a panic".into()),
        Ok(()) => "the scenario thread ended without a result".into(),
    };
    let first = match scenario_timeout() {
        None => rx.recv().map_err(|_| None),
        Some(t) => rx.recv_timeout(t).map_err(|e| match e {
            std::sync::mpsc::RecvTimeoutError::Timeout => Some(t),
            std::sync::mpsc::RecvTimeoutError::Disconnected => None,
        }),
    };
    let result = match first {
        Ok(r) => r,
        Err(None) => return Err(Ran::Panicked(panicked(handle))),
        Err(Some(t)) => {
            let what = constellation_harness::verify::abort_scenario(s.name, t);
            eprintln!("!!! {}: {what}", s.name);
            match rx.recv_timeout(Duration::from_secs(60)) {
                Ok(r) => {
                    let _ = handle.join();
                    return Err(Ran::Failed(match r {
                        Ok(()) => anyhow::anyhow!("hang: {what}"),
                        Err(e) => anyhow::anyhow!("hang: {what}; then: {e:#}"),
                    }));
                }
                Err(_) => {
                    return Err(Ran::Wedged(format!(
                        "hang: {what}; still blocked 60 s later"
                    )))
                }
            }
        }
    };
    let _ = handle.join();
    result.map_err(Ran::Failed)
}

/// A scenario's outcome: any failure, verification violation or load
/// injector problem fails it; otherwise inconclusive latency bounds make
/// it inconclusive.
fn verdict(
    ran: &std::result::Result<(), Ran>,
    violations: &[String],
    notes: &[String],
) -> (Outcome, Option<String>) {
    let mut reasons = Vec::new();
    match ran {
        Ok(()) => {}
        Err(Ran::Failed(e)) => reasons.push(format!("{e:#}")),
        Err(Ran::Panicked(p)) => reasons.push(format!("panicked: {p}")),
        Err(Ran::Wedged(w)) => reasons.push(w.clone()),
    }
    reasons.extend(violations.iter().map(|v| format!("verification: {v}")));
    if !reasons.is_empty() {
        if !notes.is_empty() {
            reasons.push(format!("also inconclusive: {}", notes.join("; ")));
        }
        return (Outcome::Failed, Some(reasons.join("; ")));
    }
    if !notes.is_empty() {
        return (Outcome::Inconclusive, Some(notes.join("; ")));
    }
    (Outcome::Passed, None)
}

/// See `Command::MuteDaemon`.
fn mute_daemon(state_dir: &std::path::Path) -> Result<()> {
    use std::os::fd::AsRawFd;
    std::fs::create_dir_all(state_dir)?;
    let lock = std::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(false)
        .open(state_dir.join("daemon.lock"))?;
    // SAFETY: `lock` owns a valid open fd for the duration of the call.
    if unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
        bail!(
            "daemon.lock is already held: {}",
            std::io::Error::last_os_error()
        );
    }
    // Where a real daemon of this state dir listens, recorded where every
    // client looks for it (plan 31 C5: `control.path`).
    let sock = constellation_control::transport::socket_path_for_state_dir(
        &*constellation_platform::native().dirs,
        state_dir,
    )?;
    let _ = std::fs::remove_file(&sock);
    let listener = std::os::unix::net::UnixListener::bind(&sock)?;
    constellation_control::transport::record_socket(state_dir, &sock)?;
    std::fs::write(state_dir.join("daemon.pid"), std::process::id().to_string())?;
    eprintln!(
        "mute daemon {} holding {}",
        std::process::id(),
        state_dir.display()
    );
    // Keep every accepted connection open (a closed one would give the
    // client EOF, which is an answer of sorts) and never read or write.
    let mut held = Vec::new();
    loop {
        match listener.accept() {
            Ok((stream, _)) => held.push(stream),
            Err(e) => bail!("accept: {e}"),
        }
    }
}
