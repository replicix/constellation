# Testing

Constellation has eight test lanes, from fastest to most realistic. The
fast lanes run on every PR (`.github/workflows/ci.yml`); the full matrix,
xfstests, performance gate, read-path cost gate, audit, and macOS build run
nightly and on manual dispatch (`.github/workflows/nightly.yml`).

| Lane | Command | Backend | Needs | Speed |
|---|---|---|---|---|
| Unit tests | `cargo test --workspace` | in-memory / tempdir | Rust | seconds |
| Vendored fjall | `cargo test --manifest-path vendor/fjall/Cargo.toml --lib` | tempdir | Rust | seconds |
| Vendored lsm-tree | `cargo test --manifest-path vendor/lsm-tree/Cargo.toml --all-features` | tempdir | Rust | seconds |
| Host smoke | `tests/smoke.sh` (= `harness smoke`) | local directory (`object_store` LocalFileSystem) | Rust, fuse3 | ~2 s |
| Host integration | `tests/integration.sh` | floci S3 (container) | + docker | ~10 s |
| Containerized | `tests/compose-test.sh` | floci S3 (container) | docker only | ~5 min cold |
| Fault injection | `cargo run -p constellation-harness -- run` | floci S3 via toxiproxy | Rust, fuse3, docker | ~3–6 min |
| xfstests | `make xfstests` | floci S3, separate test/scratch prefixes | docker | long |
| Performance | `make perf-gate` | local floci S3 | Rust, fuse3, docker | minutes |
| Read-path cost | `make read-cpu-gate` | local directory | Linux, Rust, fuse3, fio | ~5 min |

The vendored fjall is outside the workspace (`vendor/fjall/CONSTELLATION-PATCH.md`),
so its own unit tests — among them the writer lock's (`writer_lock`), the
journal's, and the journal rotation's (`journal::rotation_test`: commits
under slow rotation fsyncs, crash images around a rotation) — run only
through its manifest; run them after touching anything under
`vendor/fjall`. Its `Cargo.lock` and `target/` are
ignored. The same holds for the vendored lsm-tree, fjall's storage engine
(`vendor/lsm-tree/CONSTELLATION-PATCH.md`): run its suite after touching
anything under `vendor/lsm-tree`, or `vendor/fjall` (whose build uses it).
Its `inserts_never_wait_for_a_version_being_persisted` test is the
regression test for the version-lock freeze. Its `Cargo.lock` and `target/`
are ignored as well.

The fault-injection lane includes **`chaos-ci`**: same-path conflict races
across three local mounts of one filesystem (create/mkdir/unlink/rename
storms, overlapping writes, close-to-open checks) via
[`constellation-chaos`](../../reference/tools/chaos.md). Run it alone with
`cargo run -p constellation-harness -- run chaos-ci --seed 42`. For
multi-node hour-long soaks, see
[Run a chaos soak](run-chaos-soak.md).

The containerized lane runs three suites (all by default, or pick:
`tests/compose-test.sh smoke stress`):

| Suite | Script | What it does |
|---|---|---|
| `smoke` | `tests/smoke.sh` | end-to-end functional walkthrough |
| `compliance` | `tests/compliance.sh` | full pjdfstest POSIX suite (~8800 checks) diffed against `tests/pjdfstest-baseline.txt` |
| `stress` | `tests/stress.sh` | fio sequential + random-write with data verification, stress-ng dentry/dir/rename/symlink/open churn, post-stress mount sanity check |

## POSIX compliance (pjdfstest)

`tests/compliance.sh` runs the complete
[pjdfstest](https://github.com/pjd/pjdfstest) suite against a mounted
constellation filesystem. Current state: **all 8798 checks pass and the
baseline file is empty** — any new failure is a regression and fails CI.

Mechanics worth knowing:

- TAP lines marked `# TODO` by pjdfstest (documented Linux/POSIX
  divergences, e.g. SUID clearing on directory chown) are expected
  failures, not regressions.
- `PJDFSTEST_CATEGORIES="rename,link"` restricts the run while
  iterating on a fix; `PJDFSTEST_DETAILS=all` prints every failing
  check's expectation vs. result.
- The baseline diff is two-way: unexpected failures fail the run, and
  baselined-but-now-passing entries are reported so the baseline can be
  tightened (it stays empty until a genuinely unfixable case appears).

## The smoke test

`tests/smoke.sh [backend-url]` is the single end-to-end script all
integration lanes share. It is a thin wrapper: the test itself is
`harness smoke [backend-url]` (`crates/harness/src/smoke.rs`, a step for
step Rust port of what the script used to be). The wrapper finds the harness
binary (`CONSTELLATION_HARNESS_BIN`, else the `harness` next to
`$CONSTELLATION_BIN` (same build: `make smoke`, the suite image), else
`$CARGO_TARGET_DIR/{debug,release}/harness`, else `harness` on `PATH`, else
it builds it) and forwards
its arguments; `CONSTELLATION_BIN` still selects the binary under test
(default `$CARGO_TARGET_DIR/debug/constellation`). It creates a filesystem, runs `doctor`, mounts
it over FUSE, and exercises: namespace ops (mkdir/rename/symlink),
`snapshot policy check` (locally, an invalid expression's caret, and
`--against` a `csi:`-held snapshot through the daemon), the `snapshot policy
set/show/ls/pause/resume/rm` round trip on a directory (an invalid
expression's caret, a file refused, `--dry-run` writing nothing, `rm` and
`rm --expire` declined without `--yes`) with the
scheduler driven by hand (plan 32 M3; the smoke daemon's periodic tick is
an hour away: `snapshot sched status` shows `/dir` due with nobody leading,
`sched run --dry-run` reports `would_create`, `sched run` creates the
`auto-…` snapshot and leads, a second run has `nothing due`, `snapshot ls`
shows it `KEPT BY` `1h·1d, last` and `EXPIRES` `in …` (plan 32 M4a), after
`policy rm` the snapshot is listed as `auto (orphaned)`, and once the policy
is set again `policy rm --expire --yes` deletes it with the policy) and
`snapshot ls --orphaned`, multi-chunk files, partial in-place edits, truncate, append,
snapshot space accounting (plan 32 M5c: a 2 MiB file only one of three
snapshots keeps; `snapshot space --verify` = 0 mismatches, `snapshot ls`'s
`USED`/`WRITTEN` and footer, `-p -s used`, `snapshot delete --dry-run`'s
`would reclaim ≈ 2.0M in 2 chunks`), unlink-while-open orphan semantics (and an
unlinked file reopened read-only and read-write through its `O_PATH`
descriptor), unmount/remount persistence, and
cold-cache reads after wiping the local chunk cache.

The backend URL decides where it runs:

```bash
tests/smoke.sh                          # local file backend in a tmpdir
tests/smoke.sh s3://bucket/prefix       # any S3 backend (AWS_* env applies)
```

## POSIX compliance: pjdfstest

`tests/compliance.sh` runs the full [pjdfstest](https://github.com/pjd/pjdfstest)
suite (~8800 checks: errno correctness for every namespace syscall,
sticky-bit and permission semantics, hard links, special nodes) against
a constellation mount and diffs failures against
`tests/pjdfstest-baseline.txt`:

- a failure **not** in the baseline → regression → the suite fails
- a baseline entry that now passes → improvement → warning to update
  the baseline

**The baseline is currently empty: constellation passes all 8798
applicable pjdfstest checks.** Any new failure is a regression.

The suite must run as root (pjdfstest switches uids), so it lives in the
containerized lane; the mount uses `--allow-other`. pjdfstest is built
from a pinned commit in the runner image. For fast iteration, restrict
categories: `PJDFSTEST_ONLY="rename chown" tests/compliance.sh`; dump
all failure detail lines with `PJDFSTEST_DETAILS=all`.

## Stress: fio + stress-ng

`tests/stress.sh` runs on a live mount:

- **fio with end-to-end verification** (catches data corruption):
  sequential write + sha1 verify, random 4k–256k writes + crc32c
  verify, two concurrent writers + verify. `STRESS_SIZE` (default 32M)
  scales the files.
- **stress-ng metadata churn**: `dentry`, `dir`, `rename`, `symlink`,
  `open` stressors, 2 workers each, `STRESS_TIMEOUT` (default 15s) per
  stressor.
- a post-stress canary write verifies the mount survived.

## Stress: every stress-ng filesystem stressor (`stress-ng-fs`)

`tests/stress.sh` runs five stress-ng stressors one at a time. The
`stress-ng-fs` harness lane (`crates/harness/src/scenarios/stressfs.rs`)
runs **all** applicable filesystem stressors (`stress-ng --class
filesystem?`, 0.22 has 60) **at once**, one instance each, with `--verify`,
for 120 s, against a live mount behind the harness's fault proxy:

| Scenario | What |
|---|---|
| `stress-ng-fs` | one node, one mount; accounting snapshots on, a few seed files written first, two snapshots of `/` taken mid-run |
| `stress-ng-fs-faults` | the same under 40 ± 20 ms S3 latency and a 1.5 s S3 cut every 4–7 s; no snapshots. In the default set (a close retries like an `fsync`, ADR-66; an S3 cut does not lower the upload concurrency target; an epoch's flush keeps its own re-claimed lease, ADR-67) |
| `stress-ng-fs-nodes` | the same on three P2P nodes of one filesystem at once, each in its own directory; snapshots from a non-holder. A **known-bug reproduction** (`KNOWN_BUG_REPROS`): run it by name |

A run passes when all of these hold:

- stress-ng's verdict for each stressor, read from its own `passed:` /
  `failed:` / `skipped:` summary lines rather than the exit code, is pass
  or skip. A failure is allowed only if the baseline lists the stressor.
  A failure whose log mentions verification, a mismatch or corruption is
  never baselined, and a stressor with no verdict (killed) fails.
- stress-ng finishes within its timeout plus 120 s. Otherwise the stuck
  processes are printed with their `wchan`, the daemon's `fuse_requests`
  and each mount's ring counters (`ring_stranded_commits`,
  `ring_entries_held_long`), the process group is killed, and the mount's
  FUSE connection is aborted if they survive `SIGKILL`.
- The daemon logged no panic, and no `ERROR` line except in the faults
  scenario. No non-lock FUSE request stalled past the watchdog threshold;
  on a ring, no entry is held in userspace past it either (a request still
  queued for a worker, which `fuse_requests` cannot see) and no reply was
  flushed only by a ring thread's bounded wait.
- No cluster lock grant lapsed and nothing was fenced for it:
  `status.locks` `lost`, `fenced_io`, `owners_fenced` and
  `owner_fenced_ops` are all 0. stress-ng tolerates some of the `EIO`s a
  lapse causes, so its verdicts alone would miss one.
- Afterwards the mount answers `stat` and `ls`, and a 1 MiB write, fsync
  and read round trip works. On `-nodes`, every node also reads every
  other node's file.
- The spool drains (`journal_backlog` and `pending_uploads` reach 0).
- With snapshots on, `snapshot space --verify` reports no mismatch.
- No kernel message since the start reports a hung task (`blocked for
  more than`/`hung_task`, whichever process it names — this is
  process-name-agnostic, so a stall in our FUSE path is still caught). A
  bare mention of stress-ng or FUSE is printed but does not fail the run:
  the kernel logs routine notices against stress-ng's own threads
  regardless of the filesystem under them (e.g. the LOCK_MAND deprecation
  notice its `flock` stressor trips on every run), and a FUSE message may
  belong to another agent's mount on the same host. The log is read with
  `dmesg`, or `journalctl -k` when `dmesg` is restricted. If neither is
  readable the check is skipped, and the run says so.

Each run prints a table of stressor, verdict, bogo-ops and note.
`STRESS_NG_FS_REPORT=<file>` appends it as TSV (scenario, transport, node,
stressor, verdict, bogo-ops).

**Two-way baseline**, in the style of xfstests:

- `tests/stress-ng-exclude.txt` lists the stressors that do not run, each
  with a reason. Some never touch the mount: `getdent`, `handle`,
  `procfs`, `statmount`, `eventfd` and `fd-fork`; the evidence is that
  the daemon's `vfs_ops` saw only stress-ng's `statfs`. Others need a
  root-only kernel feature or a different filesystem. `io` calls
  `sync(2)` for the whole host. A `name@root` entry applies only to root
  runs: as root, `iomix` writes `vm.drop_caches`. `fstat` stats `/dev` by
  default, so the run points it at a directory of 32 files on the mount
  (`--fstat-dir`). The stressors that only skip on FUSE (`acl`, `chattr`,
  `fiemap`, `verity`) are not excluded: they run and report `skip`, so one
  that starts to pass shows in the table.
- `tests/stress-ng-baseline.txt` lists reproducible failures that are
  known semantic gaps, each with a reason (none today: `filename` was
  listed until non-UTF-8 names round-tripped). A failure not listed fails the
  run. A listed stressor that passes is printed as
  `IMPROVEMENTS (remove from tests/stress-ng-baseline.txt)`.
- Both lists are compiled into the harness. `STRESS_NG_FS_EXCLUDE` and
  `STRESS_NG_FS_BASELINE` name other files instead. An entry naming a
  stressor this stress-ng lacks fails the run as stale.

```sh
target/release/harness run stress-ng-fs
CONSTELLATION_FUSE_TRANSPORT=dev-fuse target/release/harness run stress-ng-fs
sudo env HOME=/root PATH=$PATH \
    CONSTELLATION_FUSE_URING_ZERO_COPY=auto \
    target/release/harness run stress-ng-fs      # as root: uring_zc, passthrough too
target/release/harness run stress-ng-fs-nodes  # known-bug repro
# one stressor (or a few) through the whole harness, excluded ones included:
STRESS_NG_FS_ONLY=lockmix STRESS_NG_FS_SECS=20 target/release/harness run stress-ng-fs
# one stressor directly on a mount you made (fresh mount per stressor:
# a hang leaves processes in FUSE until the connection is aborted):
stress-ng --lockmix 1 --verify --timeout 20s --temp-path "$MNT" --metrics --seed 42
```

Other knobs: `STRESS_NG_FS_SECS` (120), `STRESS_NG_FS_INSTANCES` (1 per
stressor), `STRESS_NG_FS_ARGS` (extra stress-ng arguments),
`STRESS_NG_FS_HANG_HOOK` and `STRESS_NG_FS_TMP`. The hang hook is a shell
command run at a hang before anything is killed, with `HANG_NODE`,
`HANG_PGID`, `HANG_DAEMON_PID` and `HANG_FUSE_CONN` in its environment: the
moment to read the stuck tasks' `/proc/<pid>/stack` (root), the daemon's
threads and `/sys/fs/fuse/connections/$HANG_FUSE_CONN/waiting`. Tracing the
kernel's `fuse:fuse_request_send`/`fuse_request_sent`/`fuse_request_end`
events during the run tells a request the kernel never handed to the daemon
(`send` without `sent`) from one the daemon held (`sent`, no `end`); see
PROGRESS "ring-stress-hang". `STRESS_NG_FS_TMP` sets where the mounts and
caches live; the default is `/var/tmp`, because a run writes several
hundred MiB. File sizes
are capped at 128 MiB per stressor (`--hdd-bytes`, `--iomix-bytes`,
`--fallocate-bytes`, `--sync-file-bytes`, `--copy-file-bytes`). Root runs
must keep `HOME=/root`; afterwards check `find ~ -user root`.

## S3 emulation: floci

Integration tests use [floci](https://github.com/floci-io/floci)
(`floci/floci:1.7.0-compat`, pinned in `docker-compose.yml`) as the S3
backend: MIT-licensed, no auth token, ~90 MB image, millisecond startup.
LocalStack Community was retired in March 2026 (2026.x images require an
auth token), and floci is wire- and init-hook-compatible with it.

Critically for constellation, floci's S3 implements **both conditional
write primitives** the design depends on:

- `If-None-Match: *` (create-if-absent) — required from phase 1
  (`fs create` races, chunk immutability)
- `If-Match` etag CAS — required for leases and the ordered metadata log
  (phase 3)

`constellation doctor` probes both against any backend. The plain-file
backend supports only create-if-absent, which is fine for single-node
phase 1; the S3 lanes validate the full contract.

The `tests/docker/floci-init.sh` hook (mounted at the
LocalStack-compatible `/etc/localstack/init/ready.d/` path) pre-creates
the `constellation-ci` bucket. Each test run uses a unique
`run-<epoch>-<pid>` prefix, so reruns never collide even with the
emulator left running.

## Containerized lane (what CI runs)

`tests/compose-test.sh` runs *everything* in containers — including the
FUSE mount itself. The `smoke` compose service (profile `test`) gets:

- `/dev/fuse` device passthrough
- `CAP_SYS_ADMIN` (mount syscall)
- `apparmor:unconfined` (default docker profile denies mount)
- `label:disable` (SELinux; see below)

The runner image (`tests/docker/Dockerfile`) is a two-stage build:
`rust:1-bookworm` compiles a release binary (with cargo cache mounts for
fast local rebuilds), and a `debian:bookworm-slim` + fuse3 stage runs it.
Only docker is needed on the host — no Rust toolchain, no fuse3.

Reasons this lane exists (vs. mounting on the host):

- **Reproducibility**: userspace (distro, fuse3, glibc) is pinned in the
  image; identical locally and in CI.
- **Isolation**: leaked mounts or hung FUSE daemons die with the
  container namespace instead of littering the host.
- **Future topology tests**: multi-node scenarios become "scale the
  mount service to N containers against one emulator", and network
  partitions become a toxiproxy container — impossible to express
  cleanly on a bare runner.

Caveats: the kernel is still shared with the host (FUSE behavior is
kernel-dependent), and hardened runners that forbid `CAP_SYS_ADMIN`
can't run this lane — use the host lanes there.

### Running the docker lanes on SELinux hosts

On an SELinux-enforcing host (Fedora, RHEL) with the default docker
labelling, two things break, neither with a logged denial (both are
`dontaudit`ed; `sudo semodule -DB` shows them, `sudo semodule -B` hides
them again):

- **floci exits 126 at startup** (`init.sh: Permission denied`): its
  init hook is a bind mount from the checkout (`user_home_t`), which a
  `container_t` process may not read. `tests/integration.sh`, the
  compose lanes and anything else that starts floci through
  `docker-compose.yml` then fail with "dependency floci failed to start".
- **pjdfstest loses 1798 checks** (7000 of 8798 pass): `container_t` may
  not create block or character devices on the FUSE mount, so every
  `mknod … b|c` gets `EACCES` and the checks after it cascade.

`docker-compose.yml` therefore runs floci and every FUSE service with
`security_opt: label:disable` (next to `apparmor:unconfined`). On hosts
without SELinux the option is a no-op. Don't replace it with `:z` on the
floci volume: that relabels the file in your checkout on the host.
Containers started with `--privileged` (the `bench/` probes) are
unlabelled already. The harness's own floci/toxiproxy containers mount
nothing from the host and need no change.

### Several checkouts on one docker host

The image build keeps cargo's `target/` in a BuildKit cache mount. Cargo
judges freshness by mtime and every checkout builds at `/src`, so two
worktrees sharing that cache can get each other's binaries. The cache id
is therefore the build arg `TARGET_CACHE_ID`, which `docker-compose.yml`
sets to `constellation-target-<compose project>` (the checkout's
directory name unless `-p`/`COMPOSE_PROJECT_NAME` says otherwise). Also
give each checkout its own image tag (`SMOKE_IMAGE=constellation-smoke:<name>`):
the default `constellation-smoke:local` is shared.

## Fault injection: the harness (`crates/harness`)

`cargo run -p constellation-harness -- run [scenario ...] [--seed N]`
is the Jepsen-style lane. The harness orchestrates everything itself:

- **Topology**: floci (S3) + [toxiproxy](https://github.com/Shopify/toxiproxy)
  on a private docker network; constellation clients run on the host and
  reach S3 *through* the proxy, so every scenario can inject faults on
  the S3 path (hard cuts, latency+jitter, bandwidth caps, sliced
  packets, mid-stream timeouts).
- **Oracle**: every workload op is applied both to the real mount and to
  an in-memory filesystem model; `verify` walks the real tree and fails
  on any divergence (missing/extra entries, kind, size, content hash,
  symlink target). A divergence means constellation lost or corrupted
  data.
- **Determinism**: workloads are seeded (`--seed`); a failure reproduces
  exactly.
- **Client lifecycle**: mount, clean unmount, `kill -9` (crash), remount,
  chunk-cache wipe — all first-class scenario operations.

- **Teardown**: every process the harness starts (daemons, gc, S3 gateway,
  proxies, `stress-ng`, kubectl) is forked by one long-lived spawner thread
  with `PR_SET_PDEATHSIG` = SIGTERM (`crates/harness/src/spawn.rs`), so a
  harness killed by `timeout` or `kill -9` takes its daemons with it; a
  daemon's zombie reaper (no death signal of its own) lazily unmounts what
  the daemon left once the daemon is gone (exited, or an unreaped zombie),
  holding `daemon.lock` itself while it does. On start the harness sweeps
  (`sweep.rs`): dead FUSE mounts (`ENOTCONN`) under `<TMPDIR>/harness-*` and
  `/tmp/harness-*` that no live run has claimed (a run holds a `flock` on
  `.harness-owner` in each scenario root), and containers of its own
  `CONSTELLATION_HARNESS_DOCKER_PREFIX` (and of the default prefix when no
  live run holds its lock). Prefix locks are `/tmp/.<prefix>.lock` whatever
  `TMPDIR` says. Another prefix's containers and a live run's mounts are
  never touched. Tests:
  `cargo test -p constellation-harness --test teardown -- --ignored` (SIGKILLs
  a harness mid-scenario) and `cargo test -p constellation --test reaper --
  --ignored`. `tests/integration.sh` and `tests/compose-test.sh` tear their
  compose project down in an EXIT trap if they started its floci (one
  already up is left alone; `--keep` opts out).

Scenarios (see `harness list`): `baseline`, `latency`, `slow-network`,
`s3-outage`, `s3-flap`, `kill9-remount` (the phase-1 crash-recovery exit
criterion), `cold-cache`, `two-clients-disjoint`,
`fresh-node-bootstrap` (a brand-new node reconstructs the namespace and
data purely from S3 — the plan 28 commit chain plus log replay, or a
genesis replay of the whole log when no commit exists yet — and must
match the model exactly; also asserts `writeback.pending_uploads == 0`
so a joiner never inherits the writer's upload queue),
`commit-strips-pending-upload` (writer crashes mid-write-back after a
metadata commit exists while `pending_uploads > 0`; a fresh joiner must
bootstrap with pending == 0, no missing-chunk log spam, and readable
data once the writer finishes draining), `readahead` (cold sequential read of a
multi-chunk file under injected latency must beat the serial-fetch
floor, proving the prefetcher pipelines), `readahead-adaptive` (a
128-chunk read under 200 ms latency must expand the byte window and beat
one-sixth of the serial floor), and `scan-ahead` (200 small files read
in directory order under 60 ms latency must beat one-quarter of the
serial floor). Suite-under-fault scenarios
run the external tools from the stress lane through the same fault
injector: `fio-latency` (crc32c-verified random writes under 80 ms S3
latency), `fio-blips` (fio verify while S3 is cut for 800 ms every
~4 s — since plan 39 `fsync` waits out the blips itself instead of
leaning on the per-request retry budget, which the harness keeps tight with
`REPLICIX_S3_MAX_RETRIES=2` and `REPLICIX_S3_RETRY_TIMEOUT_MS=2000`; since
ADR-66 so does a write-through `close`), and `stress-ng-flap`
(metadata churn during S3 flapping; the mount must stay healthy and
the spool drain afterwards). Both flap from their first instruction, so
they first write and wait until the node holds the lease: a node without
it cannot take one while S3 is cut, and a continuation epoch forming
meanwhile carries none and answers every write `EROFS`
([durability-and-failover](../../reference/features/durability-and-failover.md)).
Unprivileged the mount's root-owner adoption takes the lease; as root it
is skipped (`adopt_root`), so `stress-ng-flap` failed about half its
runs as root; the
[`stress-ng-fs` lane](#stress-every-stress-ng-filesystem-stressor-stress-ng-fs)
runs every applicable stress-ng filesystem stressor at once. Scenarios declare required host binaries
and are skipped loudly when a tool is missing (CI installs fio and
stress-ng, so nothing is skipped there).

Phase-2 scenarios exercise **one filesystem mounted by two nodes**
(close-to-open through S3 alone): `two-clients-shared` (each node runs
a seeded workload in its own subtree; after every block each node's
tree is model-verified *through the other node's mount*, asserting
zero conflicts), and `git-workflow` (stage → atomic-rename publish on
A, consume+edit+restructure on B, publish back — exact content
verification in both directions). Verification points sit at block
boundaries where all files are closed, matching close-to-open
durability semantics; cross-node checks poll with a deadline because
propagation is asynchronous (sync interval + FUSE TTLs).

`git-under-flock` (EC2 campaign 4 B-1/B-2) mounts four nodes; two of
them alternately `git commit` (a note appended and three fresh files per
commit) to one repository, taking turns under `flock` on a turn file.
Under the lock each committer first checks that `refs/heads/master`
reads as the last acknowledged commit (a stale read there is the lost
update the soak found: commits based on an old `HEAD`). After the run
every node drains, a fresh node mounts from the bucket, and on every
node, the fresh one included, the repository tree (every `.git` file:
path, size, link count, content) must be identical, `git fsck --full`
clean, and every acknowledged commit present and an ancestor of `HEAD`.
`git-under-flock-gc` also runs `git gc` under the lock every 8 commits;
`git-under-flock-faults` injects `kill -9` (a random node, the lease
holder or the whole cluster), `SIGSTOP`, P2P isolation of one node and an
S3 cut of one node (each node reaches S3 through its own relay); there
a stale turn is only reported (a turn can begin before writes that a
crashed node held unshipped are replayed), and a commit it would lose
still fails the end-state check.
Every variant also checks the marker file the previous turn wrote under
the lock after its commit (campaign 5's check, done right: one marker for
the last commit by anyone), and that no two turns held the lock at once
(each turn records when it got and released it). A turn whose git, the
edit before it or its marker write failed (the workload's own writes
check `close`, where a write-back mount reports a commit the fencing
token refused) while its node counted refused
ops of a lapsed lock owner (`owner_fenced_ops` rose during the turn,
counting the fencing token's refusals too) is *fenced*. A turn
overlapping it is reported apart, not as a broken lock, when the strict
rule holds (plan 30 M14 phase 2):
- the node fenced the owner (`locks.fenced_owners[].since_ms` in
  `node.status`, the grant's lapse) at least `2 × margin` before the
  other turn got the lock;
- and it wrote nothing after the other turn got the lock, or every
  writing step that ended after that began before the fence *and* the
  executors' own log shows every operation tagged with the fenced grant
  went through before the other turn's `got` (each executor logs every
  tagged operation it lets through, target `constellation::token_exec`,
  which the scenario enables). Those are listed "in flight with
  evidence"; without the evidence the turn is an overlap.

A turn whose node's daemon was killed during it is listed apart too: its
`flock` died with the old mount, and the committer carries on through
the remounted path without any lock. The restart must be proved: the
daemon's uptime went backwards, or the harness's own kill log has a kill
of that node inside the turn; a status call that did not answer leaves
it an overlap. A turn that began stale must have read what the last
turn whose commit *landed* left — acknowledged, or visible in the final
history (matched by its subject, `<committer>-<i>`); a turn that wrote
nothing that landed is skipped, and reading an unacknowledged commit is
fine only if that commit landed — its commit without its marker, or
both; or an empty marker truncated by the last turn whose marker write
began and failed (its commit acknowledged or landed) — only if the
executors' log shows that turn's operations went through before this one
got the lock — or caught up
within its wait. A turn whose every read under the lock (the ref and
the marker, each time) was refused by the fence (`EIO`) observed no
state: no stale-read rule applies, but nothing it wrote may have landed
— no completed writing step, no commit in the final history, and no
executor let an operation tagged with its grants through at or after it
got the lock (no grant on record is no evidence); it counts as a fenced
turn. A turn with only one of its first two reads refused (the grant
lapsed between them) is judged on the other read alone, which must be
what the last landed turn left, and nothing it wrote may have landed
either. Anything else is fatal under `GIT_FLOCK_STRICT=1`. Each workload prints one "overlap classes" line
(broken, fenced, in flight with evidence, daemon killed). Each overlap
prints the earlier
turn's steps relative to the later turn's `got`, when its last write and
its failing step ended, and when it was fenced. Each workload prints the
committers' `lost`, `owners_fenced` and `owner_fenced_ops`, and every
node's `tagged_ops`, `release_waits` and `token_rejections`. Daemon logs
are kept whenever a turn overlapped, failed or not. With
`GIT_FLOCK_ENV=CONSTELLATION_LOCK_TTL_MS=2000` the faults variant
provokes real lapses, and `GIT_FLOCK_STRICT=1` makes an overlap fatal
under faults too (the fencing token's acceptance run).
`git-under-flock-b2b` is campaign 5's shape: back to back, 5–20 files per
commit (new files and appends to any tracked file), with the turn
duration reported per decile and the slowest turns broken into steps; a
turn over `GIT_FLOCK_MAX_TURN_S` (30 s) or any failed turn fails it.
`git-under-flock-rounds` runs that workload `GIT_FLOCK_ROUNDS` (3) times,
each in a new repository, against the same daemons (the stall campaign 5
saw "never on a daemon's first workload"); the last round mounts the
fresh node and checks every round's repository.
`git-under-flock-causal` (EC2 campaign 7, finding B-1) runs the b2b
workload with every node that does not commit reading through its own
mount: a reader watches the reflog and `refs/heads/master` and, for
every commit either names, checks that the commit object, its tree and
every object under it are visible, loose or packed (git writes them all
before the reflog line, and the reflog line before the ref rename, so a
reader that sees the publication must see the objects; a look that the
reader's own restart overlapped is redone on the new mount); the ref must never
move to a commit that does not descend from the previous one; every
`GIT_FLOCK_FSCK_EVERY_S` (20 s) the reader takes the turn lock, checks
that the ref is the last acknowledged commit and runs `git fsck
--full`. The lock is what makes fsck meaningful: it scans the object
directories first and reads the refs and reflogs afterwards, so run
while a commit is in flight it reports `missing blob/tree/commit` and
`invalid reflog entry` on any filesystem. A reader is killed and
remounted `GIT_FLOCK_READER_RESTARTS` (2) times and keeps checking
while it catches up; since the killed reader may be the sequencer or
its backup, the committers' turn checks (stale ref, overlapping,
failed or slow turns) are then reported as under faults, not fatal.
It needs 3–4 nodes (3 by default); with `GIT_FLOCK_COMMITTERS=last`
the sequencer is a reader.
Every git scenario runs git with an empty `HOME`, no system config and
automatic maintenance off (`maintenance.auto=false`, `gc.auto=0`):
recent git (2.55) repacks loose objects in a detached process after a
commit, outside the turn lock, which is not the workload.
`GIT_FLOCK_SECS` sets the duration (60 s; 150 s with faults, 180 s for
b2b and causal, 90 s per round), `GIT_FLOCK_NODES` the node count (2–4),
`GIT_FLOCK_COMMITTERS=last` makes the last two nodes commit (neither is
the sequencer), `GIT_FLOCK_S3_LATENCY_MS` / `GIT_FLOCK_ENV=K=V,...` add S3
latency and mount environment, and `GIT_FLOCK_RUST_LOG` sets the
daemons' `RUST_LOG`.
Every variant also reports lock fairness from its turn records: the
acquire wait per decile, the turns that followed the same committer's
turn, and the turns granted ahead of a committer that had asked earlier
(EC2 campaign 8's B-1 measured this, not staleness: its "stale local
HEAD at turn start" compared a committer's `HEAD` with the *other*
committer's marker, so it fired on every double turn; in all 795 flagged
turns the `HEAD` read was the latest commit by anyone).
Every variant polls each node's FUSE request watchdog
(`status.fuse_requests`, see `CONSTELLATION_FUSE_REQUEST_STALL_S`)
during the run and fails at the end if any request went unanswered past
the threshold (90 s there: the first write after a whole-cluster
`kill -9` legitimately waits for the dead lease to expire; EC2 campaign
7's B-2 hang was for good); its git commands and tree walks are bounded
(`GIT_FLOCK_GIT_TIMEOUT_S`, 120 s) so a hung mount fails the scenario
with the node's watchdog report instead of hanging the harness, and the
daemons' logs are kept per incarnation (`mount.log.<n>`) on failure.

`lock-grant-dead-generation` (EC2 campaign 7, finding B-2) reproduces
the hang's mechanism directly: `d1` delegated to `c` and written into
by `c` and `b`, the turn file locked and released by `b` and `a` (the
lock's floor now names the generation), the delegation ended, `b`
remounted, then `b` takes the lock. The grant raises `b`'s session
watermark to a generation that ended before its incarnation and to the
root's journal position; 21 lookups on `b` must then be fast, with no
session timeout. On a build without the fix the lookups take 126 s (69
timeouts of 2 s).

`atime-eventual` (plan 20) mounts two nodes with `--atime relatime`: a
cold read on one node must eventually advance `atime` on the holder,
and — with S3 cut via toxiproxy — reads must keep succeeding at full
speed while the atime updates are simply lost (atime never blocks a
read).

### The control plane under a blocked runtime (`control-runtime-hog`)

The daemon serves its control socket from a thread of its own
(`cst-control`, a single-threaded runtime of its own;
`crates/control/src/server.rs`), so the shared runtime being blocked must
not cost a `Hello`. `control-runtime-hog` mounts one node with
`CONSTELLATION_TOKIO_THREADS=2` and the runtime-hog fault
(`CONSTELLATION_FAULT_RUNTIME_HOG_FILE=2:12000:600000`: both workers
blocked for 12 s, confirmed from the workers' `hrtimer_nanosleep`
`wchan` in `/proc/<pid>/task`), and calls `node.status` on a fresh connection over
and over for 7 s: every call is answered, the slowest in well under 2 s,
and the node serves normally once the hog ends. Against a daemon whose
control server runs on the shared runtime (the build before this scenario:
`CONSTELLATION_BIN` of a base build) the first call after the hog starts
fails with "did not answer Hello" after its 10 s bound. The same fail-before
is a unit test in `crates/control`
(`a_server_on_the_blocked_runtime_misses_its_handshake` against
`the_control_plane_answers_while_the_engines_runtime_is_blocked`).

### Control calls that get no answer (thread snapshots)

A harness control call (`Client::control_call`, `control_status`,
`control_call_at`) that gets no answer inside its bound, or whose
handshake times out ("the daemon did not answer Hello"), names the node
and the socket in its error, and keeps what the daemon's threads were
doing: `/proc/<pid>/task/*/{comm,wchan,stat,syscall}`
(`crates/harness/src/procsnap.rs`; the pid is the socket's peer, so a
daemon that is not accepting is found too) in
`control-timeout-<method>-<unix ms>.tasks`, beside the node's `mount.log`
(under `CONSTELLATION_HARNESS_LOG_DIR/<scenario>/<node>/` when that is
set, else next to the node's work directory, which goes with the
scenario's temp dir: the error carries the summary line too). The summary
counts the threads by what they were in: `42 threads: 3 runnable, 2 write,
30 futex, 7 idle [2 tokio-rt-worker runnable, ...]`. Read it as: every
runtime worker runnable or in one call (a blocked runtime or a starved
host); threads in `write`/`fsync` or `disk-wait` (a stalled device); all
idle (the daemon was frozen with its host, or its socket is not served).
Any other failure of a control call names the node and the socket as well.
Under Yama `ptrace_scope=1` (Ubuntu's default) the harness is not an ancestor
of the daemonized daemon and cannot read `/proc/<pid>/task/*/syscall`: the
snapshot then classifies by `wchan` and the state alone, and cannot tell
`write` from `futex` (it still counts runnable, `sleep`, `disk-wait` and
idle threads). The pid lookup never blocks: the connect that reads
`SO_PEERCRED` is non-blocking, and a daemon whose listen backlog is full
(it does not accept) is looked up by its `daemon.pid`.

### Running the lanes as root

The passthrough and zero-copy scenarios need root, so a full lane is
sometimes run as root:

```bash
sudo env HOME=/root PATH=$PATH TMPDIR=/var/tmp \
    CONSTELLATION_HARNESS_DOCKER_PREFIX=me-root \
    CONSTELLATION_BIN=$PWD/target/release/constellation \
    CHAOS_BIN=$PWD/target/release/chaos \
    target/release/harness run --results-json root.json
```

`sudo` drops the environment, so every `CONSTELLATION_*`, `REPLICIX_*` and `CHAOS_*`
variable the run needs is named after `env` (a missing `CONSTELLATION_BIN`
makes the first mount fail with `ENOENT`). An unprivileged run is the
reference: `nightly.yml` runs the lanes that way, and a scenario that
passes there and fails as root has a root-only assumption.

The one the harness met so far: an unprivileged first mount of a new
filesystem takes the root lease as a side effect (`adopt_root` hands the
root directory to the mounting user, a `Setattr` through the lease path),
and a daemon with euid 0 skips that, because the root directory is already
its own. As root a mount holds no lease, and so selects no backup, until
its first mutation. That is the product's behaviour (a lease is taken on
demand, and the CSI daemon runs as root), not a bug. A scenario that waits
for the lease, or for a backup, before it writes anything must take the
lease first with `take_root_lease` (a probe file created and removed in the
mount's root), as `snapsched`, `snapsched-budget`, `snapsched-write-overhead`,
`snapsched-leader-paused`, `holder-publishes-log-prefix-backup` and
`s3-cut-create-holder-restart` do; one that cuts S3 before its first write
uses `hold_lease_before_cut` or `create_holding` (the `fsync-*`
scenarios, `stress-ng-flap`, `fio-blips`).
Before that, these failed as root with `'b holds the root lease' not
reached within 30s: holder 0`, `A has no backup yet` and `'A holds the
lease' not reached within 20s: {"held":false,"holder":0}`.

Do not run as root with `HOME` set to a real user's home: the harness's
registry file under `$HOME/.config/constellation` is created root-owned
and that user's next run cannot read it.

### Sharding and machine-readable results (plan 31 C0)

`harness run` takes three flags for CI matrices and for tools that compare
runs:

- `--shard i/n` (1-based, e.g. `--shard 2/4`) runs only every n-th scenario
  of the *selected* list: after name filtering, the scenario at position
  `idx` belongs to shard `idx % n + 1`. The partition is deterministic, so
  the n shards together run each selected scenario exactly once. Bad syntax
  (`0/4`, `5/4`, `2`, `a/b`) is rejected before anything starts.
- `--results-json <path>` writes a JSON file after the run, also when
  scenarios failed (the exit code is unchanged, and the stderr output is
  the same as without the flag). Shape (schema 1):

  ```json
  {"schema": 1, "lane": "linux-fuse", "seed": 42, "shard": "2/4",
   "started_at": 1790000000,
   "scenarios": [{"name": "baseline", "outcome": "passed", "seconds": 12.3, "reason": null}]}
  ```

  `outcome` is `passed`, `failed`, `skipped` or `inconclusive`; `reason`
  is the skip reason (`fio not installed`), the failure error text, or the
  notes of the latency bounds that could not be judged, `null` for a pass;
  `shard` is `null` for an unsharded run. `inconclusive` means every
  correctness check passed but a latency upper bound was exceeded while
  the host was demonstrably starved (see "Host-load campaign" below): the
  run's exit status treats it as a pass, and `tests/parity.py` compares it
  as one and lists it. Each scenario also carries `host_lag` (the probe's
  summary), and a run under a load profile records it as `load` (with a
scenario's `load_unapplied`: the `@node` items that matched none of its
daemons, so did not apply there). The
  format is documented in `crates/harness/src/results.rs`;
  `tests/parity.py` (plan 31) reads it.
- `--lane <name>` sets the `lane` recorded in that file. Default:
  `<os>-<frontend>`, plus `-process` under `--s3-backend process`, so a
  plain run is `linux-fuse` and a native-S3 run is `linux-fuse-process`.
  An explicit `--lane` always wins.
- The file also records `s3_backend` (`docker` or `process`) and `frontend`
  (`fuse`). They are additive; schema stays 1 and readers must not require
  them.

```sh
harness run --shard 2/4 --lane linux-fuse --results-json results-2.json
```

### Frontends and S3 backends (plan 31 C6)

Two switches select what a run is measured against; together with the OS
they name the *lane* that `tests/parity.py` compares.

- `--frontend <name>` is the filesystem frontend the clients mount through.
  Only `fuse` exists so far; any other value is rejected up front. It is
  recorded in the results file and forms the lane name.
- `--s3-backend docker|process` (also `harness bench` and `harness
  meta-bench`) picks the S3 server, with the same `S3Env` surface for
  scenarios either way (proxied endpoint for clients, direct endpoint for
  harness-side checks, the toxiproxy handle, the bucket already created,
  teardown on drop):
  - `docker` (default): today's floci 1.7.0-compat + toxiproxy 2.12.0
    containers on a private docker network.
  - `process`: a native `versitygw` (posix backend on a temp dir, credentials
    `test`/`test`) and a native `toxiproxy-server`, both on 127.0.0.1 with
    free ports. No Docker, so it runs on hosts that lack it (macOS/Windows
    CI). The temp dir and both processes are removed when the environment is
    dropped.
  - The environment variable `CONSTELLATION_HARNESS_S3_BACKEND` is the
    alternative to the flag (the flag wins).
  - Binaries: `CONSTELLATION_VERSITYGW_BIN` / `CONSTELLATION_TOXIPROXY_BIN`,
    else `PATH`, else `~/.local/bin`. A missing one is an error naming the
    install script.
  - versitygw rejects anonymous requests, so the harness's own raw bucket
    reads/writes (`crate::s3auth`) are SigV4-signed under this backend.
  - The `versitygw` used must enforce `If-None-Match: *` on PutObject (the
    daemon refuses a backend that does not); the pinned v1.8.0 does (older
    releases, including the 1.0.14 docker image, silently overwrite).

```sh
bash tests/ci/install-native-s3.sh                 # into ~/.local/bin
target/release/harness run basic-rw --s3-backend process --frontend fuse \
    --results-json results-linux-fuse-process.json
CONSTELLATION_HARNESS_S3_BACKEND=process target/release/harness run
cargo test -p constellation-harness --test s3_process_backend -- --ignored
```

`tests/ci/install-native-s3.sh [DEST]` installs the pinned `versitygw` and
`toxiproxy-server` (`NATIVE_S3_INSTALL=release|go|auto`). `release` downloads
the GitHub release archives and verifies pinned sha256 sums; those sums are
**empty in the script and must be filled in by whoever first runs it with
network access to the releases** (they were not guessable or verifiable when
it was written), and `auto` uses `go install` (integrity from the Go module
proxy/checksum database) for any platform whose sums are still empty. The
ignored `s3_process_backend` test starts each backend, does a PUT/GET
through the proxy with the daemons' own S3 client, observes a latency toxic,
a cut and a heal, exercises the signed raw helpers, and checks teardown.

### Scenario capabilities (`Cap`, plan 31 C6)

A scenario that needs something only some frontends have says so:
`Scenario::caps` (next to `requires`, default `&[]`). `Cap` is
`constellation_vfs::Cap`, **derived** from the frontend's `FrontendCaps`
declaration (`FrontendCaps::caps()`; the harness's `caps::caps_of`), never
kept as a second table: `FuseAbort` is `abortable`, `ClusterLocks` is
`cluster_locks`, `Xattrs`, `HardLinks`, `Fallocate`, `SeekHole`,
`SpecialFiles`, `PushInval`/`PushInvalFull`, `PerCloseFlush`,
`VirtualXattrsListed`, `CaseInsensitive`, `KeepOpenUnlinked`. `harness run`
skips a scenario whose caps the selected `--frontend` lacks with the reason
`requires capability <Cap>` (the cap as a whole word, which is what the
parity file's `cap = "<Cap>"` wildcard entries and `tests/parity.py`'s
`is_cap_skip` match; a missing tool, `... not installed`, never counts), and
`harness list` shows `[needs: ...]`. Today's tags are deliberately few: the
lock scenarios (`ClusterLocks`), `fuse-inval-storm` and
`git-under-flock-faults` (`FuseAbort`), `xattr-roundtrip` (`Xattrs`),
`fallocate-sparse` (`Fallocate`, `SeekHole`), the open-orphan scenarios
(`KeepOpenUnlinked`), `subtree-confinement` (`HardLinks`, `Xattrs`).
A run in which no scenario ran (an empty `--shard`, everything excluded or
skipped) fails, whatever the reason, as does a scenario whose own filter
(`ACK_LATENCY_TOPOLOGIES`, `NONOWNER_ONLY`, `NONOWNER_NODES`,
`CHAOS_DEDUP_STORM_MODES`, `STRESS_NG_FS_ONLY`) names nothing to measure or
whose count (`ACK_LATENCY_SAMPLES`, `SQLITE_ROUNDS`, ...) is 0 or no number. A
scenario that passed although this host couldn't run part of its checks says
so: `=== NAME PASSED in 1.2s, not checked: <part>; <part>`. `--without-cap <Cap>` (repeatable) runs as a frontend lacking that
capability, to exercise the skip path and the parity wildcard without a
second frontend:

```sh
target/release/harness run xattr-roundtrip --without-cap Xattrs \
    --results-json /tmp/r.json      # skipped: "requires capability Xattrs"; nothing ran: exit 1
```

`Client` no longer shells out to `fusermount3` or calls `kill(2)`: unmount,
lazy detach, FUSE abort, `SIGSTOP`/`SIGCONT` (`pause`/`resume`) and the
`kill -9` of `kill9`/`kill9_within` go through `constellation-platform`
(`mounts.unmount`/`abort_fuse`, `process.suspend`/`resume`/`kill`), so a
macOS or Windows lane drives the same scenarios; Linux behaviour is
unchanged (the platform unmount runs the same `fusermount3 -u` / `-uz`).

### `harness smoke`

`harness smoke [backend]` is `tests/smoke.sh` ported to Rust (see above):
create + `doctor`, refused double create, mount, namespace ops,
`snapshot policy check` (local, caret, `--against`), the `snapshot policy
set/show/ls/pause/resume/rm` round trip with `snapshot sched status/run`, a 3.5 MiB
multi-chunk file, partial edit, truncate, append, snapshot sizes (`snapshot
space --verify`, `snapshot ls` size columns, `delete --dry-run`'s reclaim
estimate), unlink-while-open,
rm/rmdir, remount, cold-cache read, `status`. The backend is a directory
(default: a fresh temp dir) or `s3://bucket/prefix` with `AWS_*` in the
environment.

### `harness interop write|verify`

The cross-OS interop lane (plan 34's macOS lanes use it): the bucket a fs
was written into on one OS is mounted and checked on another.

```sh
harness interop write  --bucket-dir bucket/ [--backend file|process] [--seed 42]
harness interop verify --bucket-dir bucket/ [--backend file|process]
```

`write` mounts a **fresh** filesystem and writes a deterministic tree
derived from the seed: small files around the 4 KiB/1 MiB boundaries, a
24 MiB multi-chunk file, a 96 MiB sparse file, patched/shrunk/grown files,
non-ASCII and 255-byte names, nested directories with modes (`0700`, sticky),
a 200-entry directory, symlinks (relative, dangling, long), hard links (incl.
one whose original name is unlinked), xattrs (set, replaced, removed, on a
file and a directory), a FIFO, device nodes with large major/minor numbers
(only when run as root), renames, operations the fs must refuse
(`ENOTEMPTY`, `EEXIST`, `ENOENT`, `ENAMETOOLONG`, `ENODATA`, asserted at
write time), and a snapshot followed by divergence of the live tree. It
unmounts and leaves the bucket in `--bucket-dir` (which must be empty), with
`INTEROP.json` (seed, whether devices were written) written last.

`verify` mounts the bucket with a fresh state dir and checks every item:
content, size, mode, mtime (exact, ns), link counts and inode identity,
readlink targets, xattrs, `rdev` major/minor, the exact directory listings,
and both the frozen snapshot view and the live tree. It reports all problems
before failing. Backends: `file` (default) is the local file backend directly
in `--bucket-dir` (verify mounts a copy, leaving the artifact untouched);
`process` runs the fs on versitygw and moves the bucket through the S3 API
(one file per object, imported by PUTs), never by copying versitygw's data
directory, whose object metadata lives in xattrs that a cross-OS tar loses.

Known deviation recorded by the lane: `link(2)` sets the target inode's
mtime to "now" (POSIX: only ctime changes), so the mtime of hard-linked
`t/hl/a` is not compared until that is fixed.

### Platform parity (`tests/parity.py`)

`tests/parity.py` compares the results files of any number of lanes against
a reference lane (default `linux-fuse`) and writes a Markdown summary
(CI appends it to `$GITHUB_STEP_SUMMARY`); exit status 0 = parity holds,
1 = violations, 2 = unusable input.

```sh
python3 tests/parity.py --expect tests/platform-parity.toml \
    [--require-lane linux-fuse --require-lane linux-fuse-process] \
    [--require-lane linux-csi | --absent-lane linux-csi] results/results-*.json
python3 -m unittest discover -s tests -p 'test_parity.py' -v   # the checker's own tests
```

Inputs are `--results-json` files (schema 1). Files with the same `lane` are
shards of one run and are merged by concatenating `scenarios`; the same
scenario twice in one lane is an error. Rules, for every non-reference lane
and scenario:

- the outcome must equal the reference's, unless an `[[expect]]` entry covers
  that (scenario, lane);
- a scenario present in one lane and absent from the other is a violation
  (a lost shard must not look like a pass);
- any `failed`, in any lane including the reference, is a violation, and
  `failed` can never be expected;
- every `--require-lane` must have results, so a lane whose job died before
  writing its results file fails the check instead of dropping out of it
  (nightly requires every lane it runs);
- an `--absent-lane` is one the run deliberately did not produce (nightly
  passes `--absent-lane linux-csi` when it has no FUSE-capable kind
  runner): its entries are not checked, the summary lists it as not run,
  and results for it are a violation. A lane cannot be both.

`tests/platform-parity.toml` holds the expectations. `linux-fuse-process`
has none: it differs from `linux-fuse` only in the S3 backend, so any
difference is a bug to fix or a scenario-specific entry to explain. Every
entry in the file is `linux-csi`'s (below). An entry:

```toml
[[expect]]
scenario = "<name>"        # or "*" (capability skips only)
lanes    = ["macos-nfs"]
outcome  = "skipped"       # the only outcome that may differ
cap      = "<Cap>"         # required with scenario = "*"
reason   = "why this lane legitimately differs"
```

Entries are two-way, like the xfstests baseline: an entry whose lane or
scenario is not in the results, whose stated outcome is not what the lane
reports, or whose lane now equals the reference, fails the check as stale.
A wildcard covers the skipped scenarios of the listed lanes whose recorded
skip reason names the `cap` as a whole word, so it cannot also excuse an
unrelated skip; a missing-tool skip (`<tool> not installed`) is never
covered by a wildcard. It is stale if it covers none. Optional extras:
a top-level `reference = "<lane>"` and `[lane."<name>"] reference = "<lane>"`
give a lane its own reference. `tests/test_parity.py` runs the checker on
synthetic results sets (all equal passes; a deliberate mismatch fails
closed; covered skip; stale entry; wildcard without `cap`; `failed`
expected; shard merging; missing reference lane; the real file against a
CSI-shaped lane; `--absent-lane`; ...).

### The `linux-csi` parity lane (plan 37 §12, K7)

`harness k8s-scenario --parity` runs the parity lane through the CSI
driver on kind (the k8s-scenario mode's cluster, setup and options; see
"Kubernetes lane" below) and writes a results file with lane `linux-csi`
holding **every** `harness run` scenario, so `tests/parity.py` compares the
whole catalog against `linux-fuse`:

- **Ported scenarios run.** `crates/harness/src/k8s/parity.rs` `PORTED`
  re-expresses `harness run` scenarios through pods, under their own names,
  with the original's operations, oracle and assertions, each departure
  stated in its doc comment: `baseline` (one PV, 5 blocks of 60 seeded
  operations), `two-clients-disjoint` (two pools, pods on both workers),
  `two-clients-shared` (one RWX PV, both workers, convergence within
  `CONVERGE`, no conflict on either engine pod), `git-workflow` (the
  stage-and-rename ping-pong across workers), `truncate-never-resurrects`
  (truncate/`O_TRUNC`/`fallocate` then writes past the gap, live on both
  workers, then again through new engine pods after the old ones are
  collected idle: a cold cache bootstrapped from the bucket),
  `xattr-roundtrip` (xattrs across workers through the pod tool;
  `user.constellation.rsize`/`rcount` of a 1 GiB sparse file at the
  directory and at the PV's root, which reports the volume's own totals,
  not the pool's), `fallocate-sparse` (a punched hole, `SEEK_HOLE`/`SEEK_DATA`,
  a rewrite in the hole, the bucket's chunk count, a fresh engine pod
  reading it back) and `append-setattr-size` (an `O_APPEND` writer under
  attribute changes and `fdatasync`s, the kubelet's fsGroup pass, on each
  worker; every acknowledged block on the writer, the other worker and a
  fresh engine pod). The pod tool (`k8s/pod_tool.pl`, `perl` from the
  driver image) supplies the system calls coreutils lack: xattrs, `fcntl`
  locks, `SEEK_HOLE`/`SEEK_DATA`, the appender and its checker.
- **Every other scenario is reported `skipped`**, and is listed by hand in
  `parity.rs` `SKIPPED` with what it needs. A unit test fails on a catalog
  scenario listed nowhere, so whoever adds a scenario decides what this
  lane does with it. Three kinds of entry:
  - `Skip::Local`: the scenario pulls levers on its own local clients
    that a CSI volume does not have, and its reason names the lane's
    capability `LocalClient` and each lever (SIGKILL/SIGSTOP of a client,
    toxiproxy in front of one client, a fault hook or environment knob the
    StorageClass does not expose, a third or fourth node on a two-worker
    cluster, ...);
  - `Skip::Covered`: as `Local`, plus the `k8s-scenario` covering the
    behaviour through the driver;
  - `Skip::Unported`: no such lever; "not yet ported (follow-up F6)", and
    the reason does not name `LocalClient`.
- `tests/platform-parity.toml` excuses those skips. The `Covered` and
  `Unported` scenarios are named one entry each (`upgrade-under-load` →
  `csi-engine-pod-handoff-under-load`, `flock-cross-node` →
  `csi-cross-pod-locks`, ...; an unported entry turns stale once its
  scenario is ported). After them comes the one `LocalClient` capability
  wildcard. Unit tests pin it all: every catalog name is ported or listed
  once, in catalog order; `LocalClient` is in exactly the lever reasons;
  the file names exactly the `Covered` and `Unported` scenarios; its only
  wildcard is `LocalClient`'s; every covering scenario exists.

```bash
target/release/harness k8s-scenario --parity --kubeconfig /tmp/kubeconfig \
    --image constellation-csi:dev --results-json results-linux-csi.json
target/release/harness run --results-json results-linux-fuse.json
python3 tests/parity.py --expect tests/platform-parity.toml \
    --require-lane linux-fuse --require-lane linux-csi results-*.json
```

`--parity` takes no scenario names and no `--repeat` (one entry per
scenario). About 8 minutes on a reused cluster (37-k7b's final run:
`baseline` 25 s, `two-clients-disjoint` 36 s, `two-clients-shared` 36 s,
`git-workflow` 31 s, `truncate-never-resurrects` 112 s, `xattr-roundtrip`
38 s, `fallocate-sparse` 95 s, `append-setattr-size` 118 s). Nightly runs
it in `kind-e2e` (artifact `harness-linux-csi`), even when the
`k8s-scenario --all` step before it failed, and `parity` requires the lane
when the FUSE runner is there.

### Chaos CI (`chaos-ci`)

`harness run chaos-ci` mounts **three** clients on one filesystem and
runs the shared [`constellation-chaos`](../../reference/tools/chaos.md)
**Ci** profile: barrier-synchronized create/mkdir/unlink/rmdir/rename
storms, overlapping and disjoint byte writes, register duels, chmod
atomicity, and close-to-open visibility checks. Unlike
`two-clients-shared` (disjoint subtrees + in-memory model), chaos
targets **same-path concurrent conflicts** and checks a Jepsen-style
history.

```bash
cargo run -p constellation-harness --release -- run chaos-ci --seed 42
```

Plan 30 M4 added three whole-history checkers and two whole-cluster
checks. The history checkers run on the complete history at the end of
the run (the cheap per-step invariants still run after every step):
**exactly-once** (a `create` refused with `EEXIST` whose own unique
content is in the file, a storm whose effect happened with no attempt
succeeding, an `append` applied twice or after reporting failure) and
**Elle-style dependency cycles** over rename and link histories (the
`move_read` and `link_read` families race renames and hard links of a
seeded file against reads of every name; each path is single-assignment,
so every observation maps to one version and any `ww`/`wr`/`rw`/real-time
cycle is a linearizability violation). After the history passes, both
`chaos-ci` and `chaos-soak-4` wait for every node to drain, mount a
**fresh node** from the bucket, and require every replica's tree under
the work root — the fresh one's included — to be identical
(**convergence at quiescence**), then decode every log segment in the
bucket and require every `Completed { rid }` to appear once
(**exactly-once in the log**).

Plan 30 M8 added a **close-to-open** checker (`sessions::check_close_to_open`):
an observation issued after another worker's write to the same path
completed must not show a state strictly older than that write (same
black-box explanation rule as the session checkers). It is enforced when
the history was recorded with `--cto strict` mounts (the coordinator
records an `Info` event `cto:strict`; `CONSTELLATION_CHAOS_ENFORCE_CTO=1|0`
overrides) and reported otherwise. `harness run chaos-ci-strict` runs the
Ci profile with every mount `--cto strict`; in strict mode the
coordinator also records the *first* round of each step's verify reads
(issued after every op of the step completed), not only the converged
one. `chaos check` prints the checker's coverage.

On failure, artifacts land under the scenario tempdir's `chaos-store/`
(`config.json`, `history.jsonl`, `failure.md`). Re-check offline with
`chaos check --history …/history.jsonl`. Multi-node hour-long soaks
use the same library over TCP — see
[Run a chaos soak](run-chaos-soak.md).

### Create storm without P2P (`create-storm-s3-only`)

`harness run create-storm-s3-only` reproduces plan 29 M3's leftover: with
`CONSTELLATION_P2P=off` (each client on its own node key, forwarding
disabled), three clients hammer create/write/read/unlink of their own
uniquely-named files in one shared directory for 30 s (`CHAOS_CREATE_STORM_SECS`
overrides). A contended-but-healthy cluster must never surface EIO on a
mutation just because another node holds the lease — only a genuinely
unreachable S3 may. The FUSE acquire wait is progress-based (plan 29 M3c):
it keeps retrying as long as the lease keeps changing hands (or its
holder/epoch otherwise visibly moves), and only gives up once the same
(holder, epoch) has sat unchanged for a full 2xTTL. The lease TTL is 20 s
(deadline 40 s), leaving real headroom over the sticky-lease dwell/grace
floors (5 s each, fixed regardless of TTL) even when a waiter needs more
than one dwell+grace cycle to win the CAS. After the storm, every client
writes a marker file and the scenario asserts all three mounts converge to
the same directory listing and contents.

Phase-3 scenarios exercise the partition lease (DESIGN.md §4/§5):
`lease-handover` (two nodes with no P2P path — they share one node
key — and a 10 s TTL: in each of three rounds and both directions, a
node writes a 25-op block while the other holds, every op is answered
(through the holder's inbox, then locally — plan 30 M13's hybrid), it
escalates and holds the lease within dwell + half a TTL + the wanted
grace, both converge on the model; the epoch strictly advances across
every handover, B's lease provably came from sustained inbox demand,
and both nodes report zero conflicts) and `lease-fencing`
(A holds the lease with an unshipped, still unanswered `mkdir`, held in
its journal by the sync-hold fault since a node with a mounted peer
answers only what the archive or a backup holds (ADR-40/50), and is frozen
with `SIGSTOP`; after the TTL expires B takes over — legally, only after
tailing everything A had flushed — and writes; A is then resumed with
`SIGCONT` and must discover that it was deposed (a failed renew CAS, or
B's epoch marker), never ship under its old epoch, and — plan 30 M3b —
recover by itself: its stranded `mkdir` is rolled back and replayed by
rid through B exactly once with no conflict copy (`speculation.
depositions`/`local_rolled_back` rise, `lost` clears, the journal and
replay queue drain), after which A writes through B like any node; a
third, fresh node bootstrapping from the shared log alone must see
exactly B's namespace). `Client::pause()`/`resume()` wrap
`SIGSTOP`/`SIGCONT`; querying the control socket is done *before*
pausing, since a stopped daemon cannot answer it.

Plan 43 C7b (commit 9): two scenarios for the lease's observation rule on
real daemons (`crates/harness/src/scenarios/leaseclaim.rs`; the 20 s lease
TTL of the M9 cluster). `lease-claimant-ahead`: three nodes, no backup,
node b's clock 90 s ahead (`load::set_scenario_clock_offset`), a and b writing under the ledger (b forwards to a; b and c run
`CONSTELLATION_PROFILE_LEASES=forward-only`, so a forward that host load
makes late does not end in b asking a for the lease, which a hands over): for 1.5 TTL a
keeps its lease at one epoch and b and c never hold it (before C7b, once b
read the lease it saw an expiry 90 s in its past and claimed); then a is killed, and a claim comes not earlier than half a TTL
after the kill (a renews every half TTL, and a claimant has to watch the key
stand still for a TTL) and within two and a half TTLs of it (the protocol's part is a
TTL from the first read after the kill, which follows the kill by the forward
timeout, and two read cadences, the rest host
slack judged against the host-lag probe); the
time is printed, and the ledger and the errno classes are checked.
`lease-cold-claim` (gate G6): a lone holder is killed and a node that was
not running starts afterwards and writes: it claims one full TTL after its
start, not at the dead holder's expiry, and within two TTLs of its mount (a
TTL and two read cadences without host slack); crash-to-claim and start-to-claim are printed. A
profile with a `clock:` item for a node replaces the offset a scenario sets
for it.

Phase-4b scenarios cover the availability matrix's S3-down rows and
stranded-branch recovery:

- `replaced-node-same-key` (ADR-163) replaces node 2 by a new data folder under the same
  P2P key. What node 1 confirms while S3 is away must outlive it, and node 3 takes over.
- `continuation-epoch` cuts S3 for both write-eligible nodes while P2P
  remains healthy, asserts the all-member epoch through the control API,
  writes real file data from both nodes (B's write is forwarded to A and
  must complete within 10 s: B follows A's log stream through the epoch
  and A streams its epoch journal ahead; before, it waited 40 s for the
  log), heals S3, and verifies ordered drain, convergence, and zero
  conflicts. It prints how many transactions B installed from the stream.
- `epoch-member-dies-with-chunk`: three nodes, all lose S3; C writes two
  files in the epoch (manifests forwarded to A and streamed to B, chunks
  only on C) and B reads the first from C
  (`status.coop.epoch_member_fetches`). C stops: B's read of the second
  fails with `EIO`, never other bytes; S3 returns for A and B, A defers
  the manifests (`status.held.deferred`, `held.remote` naming C's
  chunks) and B keeps them as speculation, and a fresh S3-only node
  never meets a manifest naming a missing chunk. A's own write after
  the close reaches S3 (the log head moves; the fresh node reads it)
  while C is away — the epoch journal is captured, so only C's writes
  wait. Then, by the seed's parity: an even seed brings C back and every
  node reads both files; an odd seed gives C up with `repair drop-held
  <ino> --remote` on A, and every node converges on the two files as
  empty (conflict copies on A, the refusals in the log, B's streamed
  files and C's own rolled back once C returns, and C's content complete
  in conflict copies of its own).
- `dropped-writer-returns`: a holder in write-back mode is cut from S3 and
  killed; its backup takes over and drops the two held writes with `repair
  drop-held`. One of the files is written again. Then the old holder starts again
  on its old state directory. Every node, a fresh one included, sees the file with
  its new content, and the old holder's conflict copies with the complete
  dropped content, beside the backup's, whose names end in `.incomplete`.
- `epoch-member-restarts-with-chunk`: in an epoch of three, C writes into a
  file that A created and is killed before S3 is back. Once it runs again with
  S3, it uploads the chunk, and every node reads the write.
- `epoch-member-lost` stops one promised member with `SIGSTOP`; the
  survivor must freeze and return `EROFS`, then resume cleanly when the
  member returns and converge after S3 heals. Both scenarios run a 20 s
  lease TTL: an epoch carries only a usable lease, and at 5 s a cut just
  before a renewal left about 0.7 s for the formation, so the epoch
  carried nothing.
- `deposed-reintegration` (rewritten for plan 30 M3b; since ADR-40/50 only a
  singleton answers from its own disk, so B mounts after A is frozen, a
  join A never hears of) strands three
  edits on holder A while its S3 path is cut: a new file
  (`clean-from-a`), an overwrite of a baseline file B never touches
  (`a-only`), and an overwrite of `same`, which B then overwrites too
  after taking the expired lease. Recovery is automatic — no
  `reintegrate` call: resumed A learns it was deposed (its renewal finds
  B's lease, or it tails B's epoch marker), rolls its unshipped journal
  back from before-images, and its replay drain re-executes each
  transaction by rid through B. On both mounts `same` keeps B's winner,
  `clean-from-a` and `a-only` carry A's content, and
  `shared/.constellation-conflict` holds exactly one entry,
  `same@<node>-<ts>-<seq>`, with A's losing bytes: a conflict copy only for the
  genuine overlap. Non-vacuity on A: `speculation.local > 0` before the
  pause (holder capture), then `depositions >= 1`,
  `local_rolled_back >= 1`, `replay_conflicts >= 1` (mirrored in
  `reintegration.conflicts_materialized`), `lease.lost == false`, and an
  empty replay queue. `lost` is never polled for `true`: the recovery
  clears it within one sync round.

Phase-4c scenarios prove permanent leave (and that unmount alone is
not leave):

- `node-leave` mounts three write-eligible peers (the admin leave runs
  on whichever of A and B holds the lease after the cut, the root alone
  ending a retired node's delegations). With C merely
  **unmounted**, cutting S3 on A+B must **not** open a continuation
  epoch (C still counts on the roster). Admin `leave --node-id C`
  from A then shrinks the roster; after a refresh, A+B **can** open an
  epoch under S3 cut and converge after heal. A fresh third writer
  then self-leaves via `constellation leave` (tombstone + unmount);
  A+B again form an epoch under cut. Registry records are retired
  tombstones, not deleted, so numeric ids are never recycled.

Plan 29 M0a removed namespace partitions entirely (the `partition`
table, autosplit/merge, and the `RenameXpartSrc`/`Dst`/`Abort` linked-pair
rename protocol): there is exactly one metadata log stream and one
partition lease, both named `p0`, and a cross-directory rename is an
ordinary `Rename`. The `partition-split`, `rename-across-partitions`,
and `multi-partition-retention-is-per-partition` scenarios that used to
exercise that machinery are gone with it.

M3.3 scenarios exercise the P2P fast path (DESIGN.md §8, §12). Each one
sets a distinct `CONSTELLATION_NODE_KEY` per client, because the node key
is per *host* and the harness runs both "hosts" on one machine — sharing
a key would give both nodes the same identity.

`p2p-invalidation` measures cross-node visibility twice: once with the
fast path and a deliberately long 3 s sync interval (so a fast result
cannot be attributed to polling), then again with
`CONSTELLATION_P2P=off`, which must fall back to the poll bound. It
asserts the push median is both under the sync interval and less than
half the poll median. Observed: ~19–25 ms versus 3015 ms.

`p2p-handover` makes A the *active* holder under a 30 s idle-release
window, then has B write. Without the fast path B would wait out that
window or the TTL; with it, B asks A directly, A flushes and releases,
and B's CAS succeeds. It asserts the write completes in well under half
the idle window and that the epoch advanced. Observed: ~27–33 ms.

`p2p-cluster-restart` (fix `p2p-restart-auth`) runs four nodes, each
with its own node key in its state dir; `a` creates the filesystem and holds
the root lease at first (after the first round another node may hold it).
There are three seeded rounds: `kill -9` the whole cluster, then one
node, then two. The victims restart one by one in a seeded order, up to
`CONSTELLATION_CLUSTER_RESTART_GAP_MS` (default 7000) apart. From the kill until the
round is measured, the harness creates and removes a docker bridge of
its own every 300 ms (`<docker prefix>-linkchurn`). iroh rebinds its
sockets on such a link change, as on any container host. Set
`CONSTELLATION_CLUSTER_RESTART_LINK_CHURN=0` to turn the churn off. After the last
remount, every node that does not hold the lease must have a write
forwarded to the root over P2P within 10 s: `forwarded_ok` grows and
`inbox_ops` does not. Writes that are not forwarded are retried every
200 ms. A failure keeps every incarnation's mount log in
`$TMPDIR/harness-p2p-cluster-restart-logs-*`. If churn is on and not one
bridge could be created (docker address pools exhausted, no permission),
the scenario fails with the docker error instead of passing unguarded.

**Shared hosts:** each bridge create or remove is a major link change for
*every* iroh endpoint on the host, not only this scenario's. While it
runs, any other daemon built without the vendored netwatch patch (a
release binary, another worktree's older build) can hit the 60 s stall
this scenario reproduces. The network's name carries this run's private
prefix and is removed afterwards (a SIGKILLed harness leaks one network,
which the next run removes first).

Observed results:

- Before the fix: 50-60 s in round 0 of 4 of 4 seeds. netwatch's UDP
  socket lost the wakeup of an iroh per-peer actor during a rebind, and
  iroh's whole endpoint stalled behind that actor for its 60 s idle
  timer. See `vendor/netwatch/CONSTELLATION-PATCH.md`.
- After the fix: at most about 3 s. Most of that is a restarted root
  re-adopting its lease.

The mechanism has a unit test of its own,
`crates/net/tests/udp_rebind_wakeups.rs`: 16 tasks send on one socket
while it is rebound every millisecond.

Phase 5 scenarios exercise the cooperative cache (DESIGN.md §7). Each
one uses a distinct `CONSTELLATION_NODE_KEY` and
`CONSTELLATION_DIGEST_INTERVAL_S=1` so membership propagates in the
harness without waiting the 30 s production interval. They run in the
default `CONSTELLATION_COOP_DIGEST=exact` mode (plan 30 §M15): pushed
deltas every 250 ms plus a 1 s summary heartbeat, reconciliation on any
gap. See [Cooperative cache membership](../../reference/features/cooperative-cache.md).
S3 is toxiproxied to 200 ms so a peer hit is unambiguously cheaper than
a GET.

- `coop-cache-hit`: A writes a multi-chunk file and ships it; B (cold
  cache) reads it. B's `status.coop.peer_hits` must exceed `s3_fetches`
  and the read must finish under the all-S3 serial bound. It also
  asserts `hedges_fired < chunks`: a hedge is supposed to rescue a late
  transfer, and one that fires on every fetch doubles request load while
  sending the spare copy to the source the selector just rejected.
- `s3-retry`: a single mounted client writes four chunks, unmounts,
  drops its cache, and remounts with object_store retries disabled.
  Toxiproxy cuts S3 for the first cold GET and heals inside the
  application retry window. The hash-verified read must complete with
  exactly four logical S3 successes and no peer hits or hedges. This
  isolates the S3-leg retry from whole-fetch retries that would repeat
  peer selection.
- `coop-fallback`: same setup, then A is SIGSTOPped. B must still
  complete a hash-verified read from S3 (`s3_fetches >= 1`); hedges /
  peer errors record the dead source. Here every fetch *should* hedge —
  the peer is frozen, so each one really is late.
- `web-fleet`: one writer, two cold "web" readers each reading twice.
  Aggregate `s3_fetches` on the readers stays near the unique-chunk
  count; `peer_hits` covers the rest.
- `coop-exact-churn` (plan 30 §M15): three nodes, each with a 24-chunk
  cache, run eight seeded rounds. In each round every node writes a
  fresh 4-chunk file and reads two recent files written by others, with
  S3 100 ms away. Every node adds and evicts chunks while its peers look
  them up. The scenario asserts:
  - zero `peer_false_positives` fleet-wide (a holder answering `Absent`;
    `RecentlyRemoved` propagation races are reported separately as
    `peer_stale_misses` and allowed);
  - `peer_hits > 0`;
  - every cache stayed within budget;
  - after quiescence, each node's `peer_set_entries` equals the sum of
    its peers' `local_set_entries`, i.e. the mirrors are exact.
- `coop-digest-compare`: the same churn workload run twice, first with
  `CONSTELLATION_COOP_DIGEST=bloom`, then `exact`. It prints one line per
  mode: peer hits and misses, false positives, stale misses, S3 fetches,
  fleet digest bytes and bytes/s, messages, digest CPU, and
  reconciliation rounds with µs per round. It asserts only the
  exact-mode invariants; the printed numbers are the measurement behind
  the default digest mode.

Phase 5a/5b scenarios exercise the write path itself, so they assert on
process and cache *ceilings* rather than only on content. `Client` grows
a `rss_bytes()` helper (reading `VmRSS` from `/proc/<pid>/status` for the
pid it already derives for `kill9`/`pause`), because "RSS does not track
bytes written" is the phase-5a exit criterion and cannot be checked from
the mount alone.

- `big-file-write`: a small `--cache-size` (64 MiB) and a file several
  times that, with RSS sampled *during* the write. Asserts a fixed
  ceiling and a flat slope, plus byte-exact model-verified readback.
- `staging-crash`: `kill -9` mid-write, then remount. The mount must
  come up, `staging/` must be empty after GC, and the file must be at
  its last fsynced/closed size — short or absent passes, corrupt does
  not.
- `unmount-drain`: fails the eager upload (S3 cut scoped to the upload),
  then unmounts cleanly; a second node must read the file with no
  missing chunk. This one **fails on the pre-5a tree**, which is the
  point: it is the regression test for the clean-unmount upload gap.
  It mounts with `--fsync-timeout 2s`: a write-through `close` waits out an
  S3 cut like an `fsync` (ADR-66) and the scenario cannot heal before its
  write returns, so the close answers `EIO` after 2 s with the data left
  pending, the state the scenario unmounts from. The two
  `backup-takeover-*-held-chunks` scenarios mount A the same way, for the
  same reason (their write-through `close` under an S3 cut).
- `writeback-latency`: 150 ms injected S3 latency and an rsync-shaped
  workload (many small files, sequential closes) run once per
  `--write-mode`. Write-back must beat write-through by at least 3x —
  deliberately conservative against a much larger expected gap — with
  both runs model-verified identical.
- `writeback-bigfile`: a file ten times the cache budget under
  write-back with eager upload, asserting an RSS ceiling *and* a
  cache-usage ceiling while the write completes. This is the
  "file size bounded by S3, not local disk" criterion.
- `writeback-drain`: write under write-back, unmount cleanly; pending
  uploads must reach zero before unmount returns, and a second node
  must read everything.
- `writeback-fsync`: write, `fsync`, `kill -9` under write-back. The
  fsynced bytes must survive the remount; an unsynced, unclosed tail may
  be missing but never corrupt.
- `writeback-backpressure`: tiny cache, write-back, S3 cut. Writes must
  throttle and then ENOSPC rather than grow without bound or deadlock,
  and the mount must recover after heal.

The scenarios mount with `--write-mode back`; `writeback-drain` also
uses the `write-mode through --state-dir ...` control operation and
asserts that it returns only after `writeback.pending_uploads` reaches
zero. Status also exposes dirty bytes, pool concurrency, and the
adaptive remote-HEAD hit rate/decision. The measured seed-42 latency
baseline is 8.98 s through versus 20.61 ms back for 24 small files;
the big-file ceiling run is 320 MiB on a 32 MiB cache with 242 MiB peak
RSS and 32 MiB peak cache use.

Phase 6a scenarios exercise immutable subtree trees and alternate mount
roots:

- `snapshot-lifecycle` advances a live file after snapshot creation and
  proves explicit `.constellation/snapshot/<name>/` lookup still returns the
  frozen bytes. It separately checks that `.constellation` is absent from
  ordinary `readdir`, then deletes the snapshot and requires new frozen-view
  reads to fail while the live file remains intact. Its second phase (plan
  32 Step 0.1) mounts a second node that creates, holds, releases and
  deletes snapshots while the first holds the write lease and keeps
  writing a counter file: the lease's holder and epoch must not change,
  a held snapshot must refuse deletion, and the surviving snapshots'
  frozen counters must be non-decreasing and within what was written.
  Its third phase (plan 32 Step 5) drives the CLI's selectors from the
  non-holder: `snapshot ls`'s table (Step 5's columns, `⚑` and
  `held: user` on a held row), a multi-target `hold --by`, a
  `delete path@a%b --dry-run` whose range skips another directory's
  snapshot taken in the middle and reports the held one as refused (and,
  plan 32 M5c, ends with a `would reclaim …` line), the
  `delete N snapshots? [y/N]` prompt declining on EOF (showing the same
  reclaim line), `--yes` deleting
  around the held snapshot (exit non-zero, naming its owner), a
  `release` by glob, and a final multi-selector delete that leaves both
  nodes with no snapshots. The lease's holder and epoch are checked
  again after this phase.
- `snapshot-busy-latency` (fix snap-drain-busy) is the regression test for
  snapshots of a busy holder on slow S3. Toxiproxy adds 25 ms to each
  direction of every S3 request, and the lease holder `c0` replaces
  `project/counter` (write, then rename over it) every 5 ms. The scenario
  times an idle snapshot first. It then takes three snapshots on the
  holder, three forwarded from `c1`, and a `clone` on the holder (the
  namespace barrier). Each one must finish within 3× the idle time plus 40
  injected round trips (2 s). Each snapshot's frozen counter must be at
  least the last write acknowledged before it was asked for, and at most
  one past the last write acknowledged when it returned. The clone must
  match its snapshot, and the lease must not move. Before the fix, the
  first holder snapshot took 60 s. A barrier then waited for an empty
  journal, and the publish refused while any row was unshipped. A busy
  holder never has an empty journal at that latency.
- `deadline-check-at-start` (ADR-48 amendment) mounts three daemons on one
  filesystem, one at a time: at the defaults it starts with the deadline
  check logged; with `CONSTELLATION_READ_DELEGATION_TTL_MS=100000` it starts
  with R cut to 40250 ms (D11b); with `1000` (not above the 1 s margin, D1)
  the start is refused and the error names D1.
- `snapacct` (plan 32 §11, M5d) is the end-to-end proof that the reclaim
  estimate is the truth. Two nodes (`a` with `CONSTELLATION_SNAPACCT=on`,
  `b` with `auto`, so each builds its own index — incrementally and from
  scratch) run a seeded twelve-round workload alternating writers:
  creates (one-chunk and multi-chunk files), whole and partial
  overwrites, truncates (shrinking and extending), reverts to an earlier
  content, hardlinks and copies across the subtree boundaries, unlinks,
  renames, and directories moved into, out of and between `/proj` and
  `/proj/sub`. After every round the other node snapshots `/proj`
  (`p01`…`p12`), every second round `/proj/sub` (`s02`…`s12`). Then it
  **quiesces** (journals drained, both mounts byte-identical, one GC round
  run to completion so never-snapshotted garbage is gone — the index only
  holds snapshot-referenced chunks, so without this GC would delete more
  than any estimate covers; the live tree is left unchanged from here
  on), checks `snapshot space --verify` reports 0 mismatches on both
  nodes, takes `snapshot.reclaim` of `/proj@p04%p08` with `list_chunks`
  (the control method's test aid; it needs the operator role and refuses
  past 100,000 chunks) on both nodes (the same set **and** the same bytes:
  a chunk counts at the largest derived size it occurs at, so the two
  indexes agree whatever order they applied the snapshots in; `snapshot
  delete --dry-run` prints the same count), deletes the range, waits for
  both indexes to show exactly that set as `awaiting GC`, runs GC with
  `CONSTELLATION_GC_HORIZON_S=0` (1 s lease TTL) and requires the chunk
  deletions this round journaled under `gc/journal/` (rule
  `orphan-horizon`) to **equal** the dry-run set — same count, same
  hashes (it prints both counts and the first 5 hashes) — and the round's
  own report, then `--verify` clean on both nodes again. About 10 s.
- `clone-workflow` eagerly clones snapshot metadata, independently edits the
  origin and clone, verifies both byte strings, and checks the frozen source
  remained unchanged. Deleting the snapshot must not affect the clone.
- `snapshot-sparse` makes the same dense, holed and truncated files (longer and
  shorter, through the open file, by path and from another node) on a mount and
  in a local directory, snapshots them, changes the live files, and copies each
  out of the snapshot's directory, a mount of the snapshot and a clone with
  `cp`, `tar`, `rsync` and `dd` (sparse options too), `bsdtar` if there is one,
  and a walk of `SEEK_DATA`/`SEEK_HOLE`. Every copy must have the local file's
  size and bytes; a tool that is wrong without an error is named as such.
- `rw-mount-name-taken` makes a directory with a file on one node while another
  one mounts a snapshot `--rw --clone-name` with that name, twelve times at
  different moments of the mount and with a slow S3. Exactly one of the two may
  succeed, and the file stays readable. `NOT REACHED` means that the mount was
  always first.
- `snapshot-mount` mounts `<path>@<name>` as a FUSE root, checks exact content
  and `EROFS` on mutation, then mounts `--rw --ephemeral`, writes the clone,
  cleanly unmounts, and verifies the temporary namespace entry disappears.
  Then (plan 32 §0.5) it lists the snapshotted directory's
  `.constellation/snapshot/` (so the mount holds those nodes), renames the
  directory and reads the snapshot through the new name, snapshots it under
  the new name, re-creates and snapshots the old name, and checks the moved
  directory lists its own two snapshots only; and it replaces
  another snapshotted directory (`rm -r`, `mkdir`) and reads the old
  directory's snapshot under the new one (the path rule, unchanged).

Plan 32 M3 and M4 (automatic snapshot creation and expiry) add three
scenarios (`crates/harness/src/scenarios/snapsched.rs`). Each puts a policy on
`/proj` by `setxattr`, ticks the scheduler every second
(`CONSTELLATION_SNAPSCHED_TICK_MS=1000`), shortens the grace window
(`CONSTELLATION_SNAPSCHED_GRACE_S`) and the expiry period
(`CONSTELLATION_SNAPSCHED_EXPIRE_EVERY_S`), and runs a seeded writer that
renames a fresh counter value into `/proj/counter` every 0.8–1.2 s, so every
10 s bucket has a change (`skip-empty` is on).

**The retention oracle.** Each scenario ends by stopping the writer; once the
newest snapshot holds the last value (skip-empty then creates nothing), the
surviving auto set must equal `retention::evaluate` — the real function from
`constellation-meta` — over the *creation list*, with the snapshots the
scenario held marked held. The creation list is read back from the
scheduler's audit journal (`snapsched/journal/*.json`, parsed with
`constellation-store-s3`'s own types), plus by id its `deleted` entries and
every auto snapshot the scenario saw listed; an auto snapshot the journal
does not record as created fails, except where the scenario allows it (the
killed leader's last tick in `snapsched`, a snapshot in flight when the cut
landed in `snapsched-s3-outage`). The scenario log prints both side by side,
one line per creation: name, `created` (s after the first), `evaluate`'s
verdict with its reasons (`keep (10s·1m·last)`, `keep (held: csi:test-uid)`,
`expire`) and whether it survives. The survivors must reach that keep set
within one expiry period + 20 s and stay there for two more periods (no
journal deletion after it). Independently, every journaled deletion must have
the reason `no tier keeps it`, be a snapshot `evaluate` expires over the
creations journaled up to that tick (by monotonicity the exact bound: a later
creation only expires more), not be held, and come from a tick no earlier
than the grace window `snapsched/state.json` records for the root.

- `snapsched`: two nodes with their own node keys, `10s:1m 1m:4m; last=2`,
  lease TTL 10 s, grace 120 s, expiry every 10 s, ~7 min. `b` creates the
  filesystem, holds the root lease and runs the writer; `a` binds the policy
  and runs `snapshot sched run` at once, so `a` usually leads the scheduler
  and every snapshot is created at `b` through the holder-side batch
  (forwarded over P2P). If `b`'s own tick wins that race, the scenario runs
  anyway with the leader at the holder, and its log says so. Within the
  first ~10 s (asserted: under half the grace window) it creates the manual
  snapshot `/proj@manual`, holds the first auto snapshot (plain) and the
  second (`--by csi:test-uid`). Then 150 s of schedule, sampled every 5 s
  (`snapshot.sched.status` and `snapshot.list` on both nodes, each read
  bounded at 60 s so a node stalled with the host answers late rather than
  failing the read): never two leaders. A node reports `leader` only until
  its own `_snapsched` lease deadline, and the nodes are read one after the
  other, so two `leader` answers fail only with the same `lease_epoch`, or
  when the older epoch's `lease_until_unix_ms` is later than the moment the
  newer one was read. The root lease's holder and epoch are unchanged after it, and
  `expired` is above 0 by then. Then it `kill -9`s the leader right after a
  snapshot lands; the survivor must lead within TTL + 5 ticks + 10 s; the
  killed node is mounted again; 100 s more of schedule. Skip-empty: the
  writer stops; 40 s pass with no new snapshot while `skipped_empty` (summed
  over both nodes: the remounted one may lead by then) rises;
  one write then gives exactly one snapshot, holding that value, named for
  the bucket of the write or the next one. Final assertions:
  - the oracle above, on **both** mounts;
  - over the whole creation list (kept and expired): no bucket twice, no
    name or id journaled twice, every name `auto-<UTC>` stamped no earlier
    than its bucket began, consecutive creations at most 16 s apart while the
    writer ran (lease TTL 10 s + one tick + a 5 s margin for noticing the last
    snapshot through a replica, the kill, the new leader's batch on a loaded
    host, and a root lease takeover when the dead leader held it; measured
    takeover gaps 9.9–11.8 s), and every bucket covered while the writer
    ran: a snapshot is named for it or was created inside it (plan 32 Step
    3.3: a batch that lands after its bucket ended covers the next bucket,
    which then gets no snapshot of its own name). An uncovered bucket fails,
    except one across the kill when the killed leader was `b`, which also
    carried the writer. On such a failure the error carries both nodes'
    scheduler status and a digest of every journal entry;
  - at most one unjournaled creation, created in the two buckets before the
    kill;
  - grace: `state.json`'s first-sighting window is 120 s, opened within an
    expiry period of the first creation; no deletion before it closed; the
    leader's `skipped_grace` rose above 0 (the window held real victims
    back: with the first two snapshots held, the first victim appears
    90–100 s in); the holds landed before it closed;
  - both mounts list the same snapshots of `/proj` (auto, manual, held); the
    manual one survives, both held ones survive still held by their owners;
    `evaluate` *without* the holds expires both (the holds are what keeps
    them);
  - each surviving snapshot's counter, read through
    `.constellation/snapshot/<name>/counter` on both mounts, never goes
    backwards in `created` order, and the newest holds the last write.

  Under heavy host load (`/var` I/O pressure) a node can stall for 10–20 s.
  A stall that holds up a batch fails the 16 s gap bound, and one that
  covers a whole bucket at the takeover drops it (correctly: no backfill).
  The fix round of 32-m4b measured 7 passes in 11 runs at load 36–186. A
  failed run keeps every incarnation's log, the killed node's pre-kill
  `mount.log.<n>` included (`<scenario>-<node>.<n>.log`).
- `snapsched-s3-outage`: one node, `10s:1m 1m:4m; last=2`, default lease TTL
  (60 s, shorter than the cut), grace 20 s, expiry every 10 s, ~3.5 min. Once
  `expired` is above 0 (expiry deleting for real), toxiproxy cuts S3 for 90 s.
  The `expired` count and the listing are read once the cut is in place.
  Polled every 5 s during the cut: no snapshot may appear (one stamped in its
  first 2 s, already past its S3 writes, is tolerated), **nothing expires**
  (`expired` unchanged, every snapshot listed before the cut still listed),
  and `create_failed` must rise. After the heal: one catch-up snapshot, every
  new snapshot created within a bucket + tick + 5 s of the bucket it names,
  and no snapshot naming a bucket that ended during the cut (no backfill).
  Exactly one snapshot naming the catch-up's bucket or an earlier one falls
  in the catch-up's first tick (no burst; the next bucket's own snapshot may
  follow within a tick when the catch-up lands in its bucket's last second),
  and at least four arrive in the 40 s after it, at most a bucket + tick + 5 s
  apart. `expired` rises again (the catch-up moved the anchor past the cut). Then the
  oracle, and no journaled deletion from a tick during the cut.
- `snapsched-grace`: one node, grace 30 s, expiry every 5 s, ~2.5 min.
  `10s:5m` until ten snapshots exist (`expired` still 0), then `setxattr`
  shortens it to `10s:1m`. `state.json` must record the change (current
  `10s:1m`, prior `10s:5m`) with a 30 s window dated within two expiry
  periods of the `setxattr`. Until the window closes, polled every second:
  no snapshot disappears and `expired` does not move, while `skipped_grace`
  rises (the new policy wanted to delete; the window held it back). Right
  after the change, inside the window, it holds the oldest snapshot: one the
  new policy expires (checked with `evaluate` over what exists then; the hold
  must land at least 5 s before the window closes). After the window,
  `expired` must rise within an expiry period + 15 s, and the oracle holds
  with the new policy and that snapshot marked held. The held one survives,
  still held; the journal carries exactly the two policies, and no deletion
  is of a held snapshot or from a tick before the window's end.

Plan 32's close-out adds two more, each in its own module:

- `snapsched-budget` (`scenarios/snapbudget.rs`; plan 32 Step 8, asked for
  by the M7 review): three nodes with their own node keys, lease TTL 10 s,
  grace 180 s, expiry every 5 s, `CONSTELLATION_SNAPACCT_REFRESH_S=5`, ~4
  min. `b` creates the filesystem, holds the root lease, is the only writer
  and mounts with `CONSTELLATION_SNAPSCHED=0`, so the schedule leader is
  never the holder; `a` binds `10s:1h 1m:1h; last=2; budget=3M` on `/proj`
  and runs `snapshot sched run` (if `c` wins the race the roles swap, and
  the log says so). Nine buckets each replace `/proj/data` with 1 MiB of
  fresh seeded random bytes (one per bucket, 3 s in), so each auto snapshot
  owns ~1 MiB; after the second auto snapshot it creates `/proj@keep`
  (manual) and holds the first two (plain, `--by csi:test-uid`). The tiers
  keep everything (asserted with `evaluate`), so every deletion is the
  budget's. **The oracle**, computed while the first-sighting grace window
  is still open (asserted: more than 5 s left) and the tree is frozen:
  `retention::budget_order` over the listed rows gives the victim order,
  `snapshot.reclaim` on the leader gives `reclaim(kept)` and the bytes of
  every prefix, and the expected victims are the shortest prefix leaving at
  most the budget (asserted ≥ 2). The log prints one line per snapshot:
  held/candidate, its place in the order, victim (with what the prefix frees
  and leaves) or survivor. Asserted:
  - inside the window, polled every second: the listing does not change and
    no node counts an expiry; the follower reports no `budget_used_bytes`;
  - the leader is `kill -9`ed the moment its `budget_expired` (or
    `expired`) shows, its status read in the same poll reporting
    `budget_used_bytes` within the budget and no note;
  - the follower leads within 2 × TTL + 10 ticks, measures the budget with
    its own index (`budget_used_bytes` within the budget, no note) and
    deletes nothing over four expiry periods;
  - the survivors on `b` are exactly everything but the expected prefix:
    the manual snapshot, both held ones (still held by their owners), the
    newest `last` two; `snapshot.reclaim` of the kept survivors is within
    the budget;
  - the journal: every deletion has the reason `budget` and is one of the
    expected victims, no name is deleted twice, all deletions sit in one
    journal entry (one run) of the expected size; none at all is allowed
    only when the killed leader's batch landed before its audit write (the
    listing is then the proof, and the new leader must have deleted
    nothing);
  - the killed node, mounted again, lists the same survivors; the root
    lease's (holder, epoch) is unchanged.
- `snapsched-write-overhead` (`scenarios/snapwrite.rs`, `requires: fio`;
  plan 32 §11 "Compliance and performance"): two nodes, every knob at the
  product default except `CONSTELLATION_SNAPSCHED=0` on `b`. `b` creates
  the filesystem, holds the root lease and writes a 100,000-file tree under
  `/proj/tree` (1,000 directories × 100 small files, eight writers, under
  `--write-mode back`, then `through` again with the upload journal
  drained; `a` must see the last file). Then three pairs of fio runs on `b`,
  alternating so host-load drift hits both legs: **off** (no policy) and
  **on** (`10s:1h` on `/proj`, set through `a`, the run starting once `a`
  leads and the policy's first snapshot has landed; `policy rm` afterwards,
  then a settle so no tick planned before the removal creates during the
  next off run). Each run is one fresh file under `/proj/fio`: `--rw=write
  --bs=1M --ioengine=psync --numjobs=1 --fsync=256 --end_fsync=1`, 2 GiB
  or 30 s (whichever first), removed afterwards. The `fsync` every 256 MiB
  is what gives the policy work during a run: a file being written is
  published only at `fsync`/`close`, so without it every bucket inside a
  run would be skipped as empty (the default `skip-empty`). **Asserted** (invariants only):
  the root lease's (holder, epoch) is `b`'s and never changes (read before,
  after each run, and once a second during each run); at least one auto
  snapshot is created during every on run, none during an off run.
  **Printed:** MB/s per run (fio's `write.bw_bytes`), the median per leg
  and the regression of the medians (`RESULT` line). The plan's ≤ 3 %
  bound is judged on those medians and is not asserted: on a shared host
  the spread of one leg alone is often larger than 3 %.
  `CONSTELLATION_HARNESS_WOH_{FILES,FIO_SIZE,FIO_RUNTIME_S,RUNS}` override
  the tree size, fio's size and runtime, and the number of pairs.

Phase 6b scenarios exercise E2E passphrase mode:

- `e2e-basic` creates with `--e2e`, runs a seeded workload beside a known
  repeated-`A` marker, and reads raw `chunks/` and `log/` objects through
  floci's direct endpoint. No marker or legacy chunk/zstd magic may be
  visible. A fresh state directory must cold-bootstrap and return exact bytes;
  a deliberately wrong passphrase must fail before mounting.
- `e2e-two-nodes` mounts one E2E filesystem on distinct P2P identities, writes
  an eight-chunk file, and cold-reads it through the second node under 200 ms
  S3 latency. The keyed hash must verify and cooperative-cache `peer_hits`
  must advance, proving encrypted peer responses interoperate.

Phase 7 adds `web-ui-smoke`: one mounted daemon enables its localhost web
listener, then the harness uses ordinary HTTP (no browser automation) to
exercise `GET /api/status`, `POST /api` with `browse.readdir` (plan 31 C5:
the body is the control protocol's `{method, params}`, the answer
`{"ok": result}`), snapshot create/list/delete, the refusal of `node.handoff`
over HTTP (403), and `GET /metrics`. It also JSON-round-trips the status
response and requires spool, cache, and lease gauge names. This checks the
embedded server and shared control dispatcher while keeping frontend rendering
out of the fault-injection lane. The transport parity of the whole method
table (unix socket vs HTTP, every role) is a unit test instead:
`constellation_engine::control::parity_tests` (`cargo test -p
constellation-engine --lib control::`).

Plan 32 M6 extends `web-ui-smoke` with a table of the calls the snapshots
page's editor, timeline and space views make, each over HTTP and each
answer checked for shape: `snapshot.policy.check` with a valid expression
(canonical form, steady-state bound 31, a simulated count) and an invalid
one (`ok: false` with `error.offset: 6` — a result, not a failed call),
`snapshot.policy.simulate` over `/` (the horizon, the cadence, synthetic
ticks and the real manual snapshot carried through as a non-candidate),
`snapshot.space` (polled until the accounting index has caught up, then
every breakdown amount) and `snapshot.reclaim` for the scenario's snapshot.

The rendering itself has a separate, browser-driven check outside the
harness: `tests/webui-headless.sh` (`make webui-check`). It starts a
local-backend daemon with `--web-ui`, gives `/proj` a paused policy with a
`budget=1G` and two
manual snapshots (one held by `csi:test`), and loads `/snapshots.html` in
headless Chrome (`--dump-dom`, assertions on rendered markup only, plus a
screenshot): the table rows, the "externally held" chip, the space bar,
the policy card (with its `budget` used / limit line), the
written-over-time chart. It then opens the policy
editor through the URL — `#edit=/proj&preset=standard` loads the root's
policy and applies the Standard preset — and asserts the four tier rows,
the daemon's canonical form (`15m:1d 1h:2d 1d:30d 1mo:1y; budget=1G;
paused`: the root's settings kept), and
the retention timeline SVG: one lane per tier plus held/manual, ticks
including simulated future ones and the csi pin labelled `csi`, and the
count chart. Two more loads type expressions with `&expr=`: `5m:1d 7m:1d`
must show the caret block with the caret under byte 6, and a valid one
must come back as rows from the canonical form. Any JS error (the page
marks window errors, unhandled rejections and `console.error` with
`data-js-error`) fails it; a second screenshot shows the editor. It SKIPs
(exit 0) without Chrome; `CHROME_BIN` takes any Chrome-flag-compatible
wrapper (for example Chromium from `zenika/alpine-chrome` in docker with
host networking and `/tmp` shared), `WEBUI_SHOT`/`WEBUI_EDITOR_SHOT` place
the screenshots.

GC deletes nothing in a release build (ADR-95), so the scenarios below assert what is reported as *waiting* and
that it is still stored. The delete paths are exercised by the engine's lib
tests, which alone can build the policy that allows them
(`Deletes::all_for_tests`, `cfg(test)`).
`a_production_round_deletes_no_chunk_or_snapshot_object`,
`a_production_round_deletes_no_pack_or_blob` (commits too),
`a_production_round_deletes_no_log_segment` and
`a_production_round_clears_left_over_condemned_lists` run the
production policy; switching on any one class in `deletes_enabled` fails one
of the first three. `guard::tests` covers the object store's refusal,
`a_name_taken_again_does_not_meet_the_old_object` the snapshot keys, and
the `never-deletes` scenario runs a life cycle and checks that no kept
object disappears or changes. The `log-retention-gap-*` scenarios remove the waiting
segments themselves, as an older binary's round would.

Phase 8a adds three destructive-integrity scenarios:

- `gc-lifecycle` creates live, dead, and snapshot-only chunks under a
  zero-second test horizon. Deletion is switched off (ADR-95): the dead chunk
  must be reported as waiting and still be stored, and neither rooted chunk
  may be a candidate.
- `gc-dedup-race` commits content identical to a dead chunk while a GC round
  runs. Nothing may be condemned and the completed file must remain
  byte-exact.
- `fsck-repair` removes a referenced bucket chunk while retaining its local
  cache copy, uploads an old-enough orphan, and plants a torn log segment far
  past the head. Detection exits 1. `--repair` heals the chunk and exits 3:
  the segment is copied to `quarantine/` and stays in its slot. The scenario
  then removes its planted segment by hand, after which fsck is clean and
  counts the orphan as waiting (deletion being off), remounts, and verifies the healed
  file bytes. The engine's `repair_leaves_a_segment_it_cannot_fetch`,
  `repair_copies_a_corrupt_segment_and_keeps_it` and
  `a_corrupt_segment_does_not_cost_the_report` cover the rest.
- `fsck-while-mounted` (plan 29 M3a) runs `constellation fsck` against a state
  dir a daemon still holds — `fjall`'s single-process lock refuses a second
  process's direct open, so `fsck` must route through the running daemon's
  control socket instead. Asserts a clean (`exit 0`) JSON report rather than a
  lock error, proving the routing worked and not just that fsck ran offline.

Phase 8c adds two upload-existence scenarios (plan 26 step 8 replaced their
mount-time bucket LIST with the replica's `chunk_ref` index):

- `existence-bloom-dedup` writes a unique multi-chunk tree on A, unmounts it,
  then mounts B with a fresh state directory and waits for A's tree to arrive
  over the metadata log. B writes identical bytes without warming its local
  cache first; hint hits must advance (`existence_chunk_ref_hits` plus
  `existence_bloom_hits`), misses stay near zero, the model oracle verifies
  both files, and a direct bucket LIST proves no additional chunk keys
  appeared. The scenario prints the hit counters by source.
- `existence-peer-hint` waits for A's clean-cache digest and writes identical
  bytes through B. B must report at least one peer upload hint — the peer
  digest is consulted ahead of the replica, so it keeps the credit — yet every
  hint still selects a confirming store operation. A fresh
  `CONSTELLATION_COOP=off` node repeats the write with zero peer hints and
  exact model verification.

Phase 8d adds `snapshot-churn`, a seeded out-of-core lifecycle oracle. Its
disk-backed `fjall` database stores live rows per writable root, immutable
rows per snapshot, and clone lineage while four concurrent workers mutate
disjoint `wN` prefixes
across `/tree` and current `/cN` roots. Every worker joins before lifecycle
operations. Three default rounds create and delete origin and clone snapshots,
create and delete clones, force a clone-of-clone, and write different bytes to
the same relative `marker` in origin and clone. Each round exhaustively walks
all live trees and explicit hidden
`.constellation/snapshot/<name>/` views, comparing type, size, hash or symlink
target, mtime, and mode.

The final round deliberately leaves an origin file, snapshot, and clone for one
last verification before cleanup. Cleanup requires an empty replica snapshot
table and root namespace, and no listed snapshot. Deletion being switched off
(ADR-95), bucket `snaps/` must hold exactly one object per snapshot ever
created, naming it, and a zero-horizon GC round must count every chunk as
waiting and delete none.
Every successful mutation and lifecycle boundary is flushed as JSONL. Preserve
the trail outside the scenario temp directory and replay either with original
timing or immediately:

```bash
CONSTELLATION_SNAPCHURN_AUDIT=/tmp/snap-audit \
  target/release/harness run snapshot-churn --seed 42
target/release/harness run snapshot-churn \
  --replay /tmp/snap-audit/snapshot-churn-42-<timestamp>.jsonl
target/release/harness run snapshot-churn \
  --replay /tmp/snap-audit/snapshot-churn-42-<timestamp>.jsonl \
  --replay-no-sleep
```

Scale is controlled by `CONSTELLATION_SNAPCHURN_WORKERS` (default 4),
`CONSTELLATION_SNAPCHURN_ROUNDS` (default 3, minimum 3), and
`CONSTELLATION_SNAPCHURN_OPS` (operations per worker per round, default 30).
`CONSTELLATION_SNAPCHURN_AUDIT` selects the trail directory; without it the
scenario temp directory is used and printed.

Phase 8e adds `fallocate-sparse`. It creates a 256 MiB file with a 32 MiB
cache, writes only the endpoints and three middle chunks, punches a complete
middle chunk, verifies `SEEK_HOLE`/`SEEK_DATA`, rewrites inside the hole, and
cold-reads the layout through a fresh node. The direct bucket LIST must remain
a small constant rather than gaining 64 zero objects, while daemon RSS stays
under the fixed cache-plus-overhead ceiling. The scenario prints file size,
chunk-object count, RSS, and cache budget; seed 42 measured 256 MiB, 18
objects, 67 MiB RSS, and a 32 MiB cache.

Phase 8f adds `xattr-roundtrip`. One node sets `user.foo` on a file and its
directory, then a second node waits for log sync and verifies both values.
Removal must propagate as `ENODATA`. The same directory contains a seven-byte
file and a sparse file with a 1 GiB logical length; the virtual
`user.constellation.rsize` must return `1073741831` and
`user.constellation.rcount` must return `2`, proving holes count by logical
`file_len` without materializing data.

Because every one of these changes lands in the write path, pjdfstest
(truncate, extend, and hole semantics) and the `fio-*` scenarios are the
real regression tripwires for both phases, not just the new scenarios.

Plan 28 adds `mtree-gc-plateau` and reshapes two older scenarios around the
metadata commit chain:

- `mtree-gc-plateau` rewrites a third of a fixed 300-file set in each of twelve
  rounds, forces a metadata commit per round (taking and immediately deleting
  a snapshot publishes one), and runs `constellation gc` with a two-commit
  retention window (`CONSTELLATION_COMMIT_RETENTION=2`,
  `..._RETENTION_S=0`). With pack deletion switched off (ADR-95) no round may
  remove a `packs/` object or rewrite a pack, the dead packs must be reported
  as waiting, and a fresh node must then bootstrap from the surviving commit
  to the oracle. Until the switch is back the footprint plateau it is named
  for is not checked.
- `commit-strips-pending-upload` accepts a plan 28 commit as the mid-flight
  bootstrap base (plan 29 M0b retired the legacy `VACUUM INTO` checkpoint
  entirely, so a commit is now the only mid-flight base there is).
- `fresh-node-bootstrap` now rebuilds from the newest commit plus the log
  tail after its applied vector.
- `snapshot-churn` honours `CHAOS_KEEP_TMP` like the other scenarios.

Plan 26 adds five metadata-plane scenarios. They assert on **S3 request
classes and counts**, which no other lane can see: toxiproxy is a TCP fault
injector with no notion of HTTP, and floci logs bucket lifecycle only.
`crates/harness/src/reqlog.rs` is a counting HTTP relay chained in front of
toxiproxy (client -> counter -> toxiproxy -> floci), so a scenario can say
"zero LISTs of `log/p0` during the burst" about the actual wire while every
toxic still applies. It parses client-to-upstream HTTP/1.1 request lines only,
and exposes a `desyncs` counter that every scenario using it asserts is zero,
so a miscounted stream fails the scenario instead of silently under-reporting.

- Plan 29 M0b removed `ckpt-bulk-ingest-bounded`: it existed only to bound the
  legacy `VACUUM INTO` checkpoint's inline prune (newest-2 snapshots), which
  no longer exists — a metadata commit is a delta of changed keys, not a
  whole-DB copy, so there is nothing analogous left to bound this way.
  `mtree-gc-plateau` is the scenario that now covers the metadata-plane
  footprint over repeated rewrites.
- `idle-cluster-is-quiet` converges three nodes, leaves them idle for 60 s, and
  counts every request each one makes on its own relay. Nothing may list `log/`
  at all, no LIST may fall outside the membership and designation polls, and
  the total must stay inside a budget derived from the configured periods
  (lease renewal, the 5 s registry poll, the 10 s designation poll, and the
  backed-off metadata probe itself). Seed 42 measured 563 requests
  (LIST=90 GET=472 PUT=1) against a budget of 675.
- `wan-writer-ships-put-only` puts 200 ms on the S3 path and counts the
  holder's requests across a 500-file burst: none may list `log/p0`. The
  follower runs with `CONSTELLATION_P2P=off`, so no gossip `Nudge` can reset
  its backoff and convergence has to come from the poll alone, within
  `CONSTELLATION_SYNC_IDLE_MAX_MS` plus 5 s.
- `sticky-lease-handoff-over-s3` disables P2P, so the whole lease negotiation
  happens over conditional writes. An idle holder with nobody waiting must keep
  the lease well past `CONSTELLATION_LEASE_IDLE_RELEASE_MS`; B's first write
  must then complete — not EIO — inside `TTL/2 + dwell + 10 s`, the fencing
  epoch must advance, and A must have released cooperatively rather than been
  deposed.
`p2p-partition-tolerance` cuts P2P with the kill switch on one node
(toxiproxy only fronts S3, so this is how plan 02 specifies simulating an
unreachable peer) and re-runs the shared-filesystem workload: everything
must still converge over S3.

**Phase 4a (pin/offline, DESIGN.md §5.2, §7, §9) has no harness
scenarios yet.** `pin-follow`, `offline-designee-writes`, and
`offline-delegation` (plan 03's asks) are not automated; pin admission,
overlap rejection, and delegation grant/expiry are covered by unit
tests instead (`fs-core::cache`, `meta::store`, `store-s3::designation`,
`net::delegation`), and the operator-facing paths (`pin`/`unpin`/
`offline`/`online`/`--ro`, admission refusal, overlap refusal,
designee-writes-through, release-by-designee-only) were verified
manually end-to-end on a live single-node mount. The existing 20-scenario
matrix plus pjdfstest stayed green with the new per-mutation designation
check added to the FUSE write gate, but that only proves the gate is a
no-op when no designation exists — it does not exercise the multi-node
fault scenarios (cut S3+P2P to the designee, verify EROFS elsewhere,
heal, model-verify) plan 03 describes.

Requires docker + fusermount3 + a release binary on the host
(`CONSTELLATION_BIN` overrides discovery). Containers are labeled
`constellation-harness=1` and removed on drop, even when a scenario
panics.

### `forward-timeout-reexec` (plan 30 M2, exactly-once forwarding)

Two nodes, `REPLICIX_LEASE_TTL_MS=10000` and
`CONSTELLATION_FAULT_FORWARD_REPLY_DELAY_MS=1500` (over the 500 ms
default forward timeout) on both. Five rounds alternate which node
holds the lease and exercise `O_EXCL` create, `mkdir`, `unlink`,
`rename`, and `link`: the requester's forward times out after the
holder already executed the op. Before plan 30 M2,
`mutate_op_rebasable` (`crates/cli/src/fusefs.rs`) fell back to
acquiring the lease and re-executing the op locally — wrong errno
(`EEXIST`/`ENOENT`) on a call POSIX says must succeed (bug A). With M2's
rid-based exactly-once identity, the same fallback instead retries the
same rid (to the same holder, then a redirected one) and, failing that,
resolves the in-doubt op against the `completed` keyspace before ever
executing it again.

Two non-vacuity checks, both required, checking different things:

- **Per round**, `forwarded_err` must rise — proves the fault actually
  engaged (a slow host that raced the fault deterministically anyway
  would make this scenario pass for the wrong reason).
- **Across the whole run**, `forward_dedup_hits + forward_indoubt_resolved`
  (summed over both nodes) must rise at least once — proves the
  exactly-once *mechanism* engaged somewhere, not just that every round
  happened to resolve safely by coincidence (e.g. mkdir/link's
  idempotent-merge convergence, below). This is checked in aggregate,
  not per round: a race can correctly resolve *either* by the holder or
  lease path recognizing a genuine retry (dedup rises) *or* by the
  lease path legitimately finding the op was never completed anywhere
  and executing it fresh exactly once (no dedup signal at all, since
  there was nothing to dedup) — both are correct, and which one a given
  round takes depends on exactly when the holder ships relative to the
  requester's retry timing. What must never happen — a second execution
  — is what the existing `ino_agrees` check (below) catches directly.

The failure message lists every anomalous round: op, errno (or missing
dedup evidence for the whole run), and a diagnosis.

**`ino_agrees`**: existence converging on both nodes is necessary but
not sufficient — a create-family op whose local re-execution raced
ahead of the holder's shipped record (rather than seeing it and failing
`EEXIST`) creates a *second*, independent inode under the same name,
which ordinary same-name-conflict replay resolves silently. `ino_agrees`
compares the kernel inode number of the resulting name across both
nodes, catching that even when no errno reaches the caller.

### `holder-ships-under-forward-load` (plan 30 M2b, ship-round starvation)

Three nodes (own P2P node keys), one established as the lease holder for
a shared directory before the burst starts. The other two then hammer
that directory with `O_CREAT` from 4 threads each (6,400 creates total)
— every single one a forward (ADR-14) to the holder. A background thread
polls the holder's `control_status()["spool"]["journal_backlog"]` every
5ms throughout the burst.

Before plan 30 M2b, `node_runtime`'s sync task dropped its in-flight
`run_managed_sync_round` for every `SyncRequest` other than `Nudge`,
including the holder's own `SyncRequest::Mutate` for each forwarded
mutation. Under this load shape a request arrives roughly every 0.7ms
while a round takes ~2ms (one S3 PUT), so the holder almost never
finished a round — measured (on this host, against the pre-M2b, post-M2
binary) at a peak `journal_backlog` of 12,799 during the burst, matching
the "thousands, for the whole burst" shape the coordinator's own
instrumentation found while measuring M2. With M2b's fix (`Mutate`/
`Forward` dispatched from inside the round's own `select!` loop instead
of cancelling it — see `crates/cli/src/node_runtime.rs`'s module doc and
`crates/cli/src/lease.rs`'s "Locking rules" section), the same load
measures 186-266 on this host across repeated runs.

Two checks:

- `journal_backlog` never exceeds 500 *at any sampled point* during the
  burst — chosen with over 2x headroom above the measured post-fix range
  and more than 25x tighter than the pre-fix failure mode, so a
  regression back to round-cancelling starvation fails immediately
  rather than needing to reach four digits first. Sampled continuously
  (not just checked once at the end) because a holder that starves for
  the whole burst and only catches up right at the end would otherwise
  pass an end-of-burst-only check while still exhibiting the bug.
- Every one of the 6,400 created files is visible from both non-holder
  mounts within 2 seconds of the burst ending.

### Known-bug reproductions (plan 30 M0)

`harness list` prints a second catalog after the ordinary scenario list,
headed `known-bug reproductions (expected to FAIL until fixed)`, backed
by `scenarios::KNOWN_BUG_REPROS` (`crates/harness/src/scenarios.rs`) —
kept out of `SCENARIOS` so a bare `harness run` (no names) never treats
a documented bug as a regression. `harness run <name>` resolves a name
in either list. When a later milestone fixes the bug, its scenario
moves into `SCENARIOS` as the regression test. Plan 30 M2 moved
`forward-timeout-reexec` (bug A) and M3a moved both bug B scenarios
below. The list holds one scenario of
[the stress-ng-fs lane](#stress-every-stress-ng-filesystem-stressor-stress-ng-fs)
today:

- `stress-ng-fs-nodes`: under three nodes' worth of stress-ng, the lease
  holder's core stalls for seconds at a time. The non-holders' lock grants
  then lapse (`EIO` under their locks), backups seal the live holder's
  epoch, and forwarded mutations wait out their 120 s timeout. One
  non-holder ends with every FUSE worker waiting, and its stress-ng
  processes cannot be killed.

`stress-ng-fs-faults` left the list when its two causes were fixed (it is
in `SCENARIOS`). It failed about one run in thirty with a FUSE request
unanswered for tens of seconds (once past 240 s under load): every 1.5 s S3
cut failed the in-flight PUTs within microseconds and each failed chunk
halved the adaptive upload concurrency target, which then stayed at 2-8
between cuts. A file rewritten during the cuts piled up one pending row per
superseded chunk version, and an `fsync` drained all of them (thousands of
rows, minutes). A PUT that fails with a connection-level error now leaves the
target alone; timeouts, 5xx and 429 still back off. It also failed one loaded
run in five with `EROFS` on the canary create after the run: a continuation
epoch's flush re-claimed the lease and released it when no lock grant was
live, the next S3 cut formed an epoch carrying no lease, and every write in
it was refused until S3 returned. The flush now keeps a re-claimed lease
nobody wants, and a sole writer's lease (ADR-67). The earlier suspicion that
the sync task answers no `DrainInode` was wrong, and so was the "lock-drop"
one: the lock-grant drops were fixed earlier by keeping the grants through
the close.

Reproducing these needed two things no scenario had before:

- `CONSTELLATION_FAULT_FORWARD_REPLY_DELAY_MS` (default 0, see
  [Configuration](../../reference/configuration.md)) sleeps this long,
  holder-side, right before a forwarded mutation's reply is sent — after
  the op already executed. A `SIGSTOP` cannot substitute: the holder's
  handoff path and a forwarded execution race for the same lock, so
  freezing the process risks freezing the handoff instead of the reply.
- `reqlog::CountingProxy` (otherwise just a request counter) gained
  `cut()`/`heal()`: a scenario hands one client `counting_proxy().endpoint()`
  instead of the shared `env.endpoint`, so that one node's S3 path can
  drop while its peers' stay up.

`CONSTELLATION_FAULT_RELEASE_RECORD=<stage>[:<delay_ms>]` strikes in the
off-core write of the lease-release record (`Action::PersistReleaseRecord`,
whose event lets the release CAS go out): `before` aborts the process
before the key is written, `written` after the write and before the sync,
`synced` after the sync and before the event is sent, and `delay:<ms>`
sleeps before the sync to widen the gap between the decision to release and
the CAS. Unset, it is one cached lookup. The core's crash-point test is
`release_record_crash_at_every_point`.

A release in doubt whose own re-read fails too stays fenced until it is
resolved (ADR-22, `core/release_doubt.rs`): by a read that shows the release
landed or another holder, or by its own re-read and a renewal CAS of its own
that lands; never by a peer's read that shows the lease standing. Its counters,
per node in `Stats`: `release_unresolved` (entered),
`release_unresolved_kept_by_peer` (a peer's fresh read showed the lease
standing: the node stayed fenced), `release_unresolved_gave_up` (the honour
end, or a shutdown, ended the wait), `release_unresolved_inconclusive` (a peer
read that decided nothing), `release_unresolved_held` (forwards answered `Held`
meanwhile), `release_unresolved_settles_held` (of those, peers' settles whose
deadline the `Held` holds: ADR-85), `release_unresolved_renewals` (renewal CASes before a fence was
lifted) and, on the probed side, `lease_probes_answered`; `SWEEP-RELEASE-WAIT`
prints them summed over a sweep. Per seed, `SWEEP-RELUNR` prints
`release_unresolved`, `release_unresolved_held`,
`release_unresolved_settles_held`, `settles_past_cap_span` (client settles that
ended past their start plus `settle_cap_span`: a re-based cap, a grace, a final
ask, or timer lag), `lock_settles_past_cap_span` (those with a lock tag) and
ADR-77's `unsettled_held_for_holder_commit`. Per seed, `SWEEP-LOCKSPAN`
prints ADR-86's lock counters: tagged ops finished past the timed hold
(`finish_past_hold`, with withdrawal give-ups `wfail` and late settle starts
`late_start`), rotations (`rot_wanted`, `rot_sent`, `rot_served`, `rot_put_off`,
`rot_done`, `rot_pending_ms_max`, `rot_deferred_ops`), new owners gated
(`gate_waits`), `orphaned_max` (must be 0), `fenced_ops`, `lapse_refused`,
`doubts_evicted`, `lapsed_refusals`, `rot_abandoned`, `rot_open_ms_max`,
`coholder_gate_waits`, `coholder_gate_wait_ms_max`, `rot_recalled`,
`rot_restart`, `rot_stale` and the oracle's `late_unacked`. `AUTHORITY_SIM_LOCK_WRITE_WAIT_MS` overrides
the lock lane's writer wait (an early engine give-up). The authority unit test
`lockspan_model_random_rotations_keep_the_invariants` is ADR-86's seeded model:
a holder core and its owner (the root, or a successor after a takeover from a
non-final mirror) over one lossy queue (lost, duplicated and reordered
messages, renewals failing at the transport, time past the late-renewal
aging), with writes given up in doubt, local locks and unlocks, grant
requests and upgrades, another node's request (a recall), releases, the lock
lane and in-process restarts of the holder's core. After every step no new
write leaves under an id of a held grant dead at the owner, no registered
op's inodes shrink, and, for an op that ended in doubt, while a copy of it
would still pass the owner's token check no new write leaves under that
lineage, no new local range is granted on its inodes and the owner grants
no other node a lock on them (I4; except ids a renewal kept live after a
transit longer than the attempts, ADR-49's residual); once messages stop
being dropped every held write, rotation, confirmation and release ends
within a bound. `LOCKSPAN_MODEL_SEEDS`
(default 20), `LOCKSPAN_MODEL_START` and `LOCKSPAN_MODEL_STEPS` (default 600)
size it; `LOCKSPAN_MODEL_I4_ONLY=1` checks I4 alone,
`LOCKSPAN_MODEL_DOUBT_HOLD_MS` shortens the timed doubt hold (a settle that
outruns it: without ADR-86, I4 then fails) and `LOCKSPAN_MODEL_TRACE` sets
how many steps a failure prints. With `--nocapture` it prints
`LOCKSPAN-MODEL seeds a..b steps N doubts D faults {...}`. The sim has the store fault
`Fault::TimeoutThenApplied { after_ms }` (the caller sees a timeout now, the
request is applied later if its precondition holds) and
`TimeoutThenAppliedCut` (the node's path is cut meanwhile), with
`Rule::releases_only`. They are in `s3_rules()` (`regression_scripted_s3_error_codes`)
and in the labels `flex-tight-late-applied`, `locks-late-applied`,
`locks-blips-tight-late-applied` and `locks-unlinked-delegated-blips-late-applied`
(half the release PUTs: timeout, applied 3 s later, the node cut for 5 s). The
sim pins are `regression_a_late_applied_release_makes_no_second_authority`
(`flex-tight-late-applied` seeds 3, 4, 5, 7 and 16 fail "two authorities at
once" on the peer-read path, 248abc82) and
`regression_a_release_in_doubt_waits_and_asks_the_peers`
(`locks-unlinked-delegated-blips+unsettled` seeds 64, 391, 1477: no unsettled
`EIO`, the wait reached, a renewal lifted the fence). The core tests are in
`core/tests.rs` (`a_release_in_doubt_whose_reread_fails_stays_named_and_fenced`
and its neighbours, `a_peer_read_showing_the_lease_standing_does_not_lift_the_fence`,
`a_shutdown_queued_before_the_wait_gives_up_at_once`, and the lock lane's
`no_lock_grant_is_made_while_an_unresolved_release_waits_for_a_read`).

The variants `+lost-chunk` and `+lost-chunk-late` are not for the bases whose
windows alone write (`sticky-handover-*`, `ops_per_client` 0), and refuse them.
Node 1, whose chunk they lose, writes nothing there before the loss (0 of 500
seeds of each base lose a chunk). With operations of its own node 1 is no longer
the one-off writer that the base declares, and `one_off_no_handover` fails for a
handover that is right. `+lost-chunk-held` is for three of these bases,
`sticky-handover-ping-pong`, `-ping-pong-root-writes` and `-crash`: the first
window's writer loses the chunks it has not uploaded yet, with their rows held in
its stream when the next writer asks for the directory. The one find of the old
labels, a restarted holder that left the free lease alone, is
the test `a_restarted_holder_takes_the_free_lease_for_its_row`.

In every run with `LoseDirtyChunks` the nodes check at a ship that S3 has the chunks, as
the daemon always does, and a row whose chunk is not there stays back. So these runs may
no longer show a program that forgets that some content is not uploaded and is stopped only
by this check. Two seeds of `drop_held_chain_backed_regression_seeds` run without it too. The
simulator's check knows exactly what S3 has; the daemon goes by proofs that run
out, which the engine's tests cover. `a_lost_chunk_is_named_by_no_segment`
switches the check off and must find a segment that names a lost chunk.

A sweep of 500 seeds or more of a `+lost-chunk*` label in which no seed loses a
chunk prints `SWEEP-FLOOR-MISSED … chunk_lost_seeds`: the label tested nothing.
For `+lost-chunk-held` the floor is on the seeds in which a request for a handover
met a held row (`handover_over_held_seeds`): 428 of 500 for each of the three. For
`sticky-handover-root`, `-busy` and `-busy-patient` it is 0, so do not use it there.
The rarest labels lose one in about 1 of 80 seeds (`far-placement-release`, 6 and
7 of 500); fewer seeds are not judged.

The variant `+old-proofs` is an outage in which S3 takes chunks and no segments,
three times: what says that S3 has the chunks of the unshipped rows wears out, and
it takes 2 s to find them again (`SimConfig::proof_ms`, `look_ms`). The run then
reads the log (`grants_ahead_of_rows`): no grant to another node may come before an
earlier row of the same journal under its directory. For bases that delegate; it
switches moves between directories off. `SWEEP-OLD-PROOFS` says per seed how many
proofs wore out and how often a grant waited. Over 1000 seeds each of
`far-placement`, `far-placement-release`, `sticky-idle-release`, `far-root-writes`
and `placement-hot`, 658 failed this check before the ship plan kept such a grant
back.

ADR-89's urged renewal changes latency only: a refused commit under a
recalled grant with nothing pinning it asks for the renewal at once, where
the lane and the tick would send it when the window nears its end (the
grant is never lost either way). Its mutation rows are therefore
latency-only rows, `r8_tick_ignores_urged`, `r8_lane_ignores_urged`,
`r8_lane_ignores_urged_engine` and `r8_renewed_keeps_urged`, and their
killers assert the time bound, not only the eventual outcome:
`lockspan_an_urged_recalled_grant_with_no_local_lock_is_renewed` (meta)
asserts that the renewal is not due late in the window without the urge and
is due 10 ms after it, and
`a_refused_op_under_a_recalled_unlocked_grant_has_its_renewal_sent` (engine)
that the answer comes well inside the lapse wait's bound. The wait's own
bound (`owner_wait_max` and its slack, counted once from the start of the
refusal wait, a lapse wait inside it included) is pinned by
`a_refused_ops_wait_for_an_unanswered_renewal_ends_at_the_bound` and
`xfile_x20_the_refusal_wait_and_the_lapse_wait_inside_it_end_at_one_bound`
(row `a2_bound_restart`).

Bug B scenarios (plan 30 M3a and M3b regression tests, in `SCENARIOS`;
**rewritten for plan 43 C2f in plan 46 M0.3**: "the state cannot arise").
Their rig (`phantom_setup`, shared with the M6 scenario) runs every node
with `CONSTELLATION_BACKUPS=0`: A is a lone root. Plan 30 had A, with its S3
cut, acknowledge a forwarded create from memory, so the requester held a
speculation-log shadow that a takeover then had to strand, roll back and
replay by rid. Since C2f a lone root answers another node only once the
archive holds the row, and with its S3 cut it never does: the requester's
create blocks (`unacked_create`: the create runs in a thread; after 2 s,
with A's lease valid, it has not returned and the requester's
`speculation.outstanding` is 0; A is then killed), and no shadow exists to
strand. The scenarios no longer wait for a rollback; they check that none
happens (`no_shadow_ever`: `rolled_back`, `stranded_replayed`, `outstanding`
and `pending_replay` stay zero on the requester) and that the nodes agree on
`phantom` (`phantom_agreement`: one inode on every node, or absent on every
node) and check I4 in both directions (`check_create_outcome`): when the
create returned success `phantom` exists (an acknowledged create is never
lost); when it returned an error `phantom` is absent everywhere, unless the
requester's core told an unsettled `EIO` during the run (`ack.client_unsettled_eio`
rose: the create is in doubt and may land later, I4's ordering clause); a settled
error followed by the create's landing fails. The create ends by its deadline,
or a takeover executes it by rid.
They were `holder-crash-phantom-shadow`, `holder-crash-phantom-new-holder`
and `takeover-marker-strands-promptly`, failing on `main` since C2f.

- **`holder-crash-no-phantom-shadow`** (third node takes over). B is the
  requester; C takes over once A's lease expires. B, C and a fresh node D
  (mounted after B's clean unmount) agree on `phantom`.
- **`holder-crash-no-phantom-new-holder`** (the requester takes over). B's
  own create claims the expired lease; B, C and a fresh D agree, and when
  the create returned success, C's `create_new("phantom")` is `EEXIST`.
- **`takeover-marker-no-stranded-shadow`** (the epoch marker, plan 30 M3b).
  C is the requester. B then takes the expired lease through an op that is
  *refused* (`rmdir` of a non-empty directory, `ENOTEMPTY`; `mkdir` of an
  existing name is not used: the kernel can answer `EEXIST` from its dentry
  cache without calling the daemon), so its own op ships nothing. C's create,
  still in its lease path, would claim first and its takeover would ship an op,
  so C's S3 goes through its own proxy and is cut from the kill until B's
  `rmdir` has returned: the takeover is B's, and the scenario asserts the
  marker is B's. The first log segment at an epoch newer than A's, read straight from
  the bucket (`segment_header` decodes the envelope), must be the takeover's
  marker: no op, only plan 43 C1-4's `TailFollowsThrough { prev_epoch,
  through: 0 }` (A had no backup and committed nothing unshipped). Nothing is
  stranded or replayed on C, and B, C and a fresh D agree on `phantom`. All
  nodes run with `CONSTELLATION_SYNC_IDLE_MAX_MS=1000` and
  `CONSTELLATION_BACKUPS=0`. With backups on, A takes B as its backup once its
  backup tick has run; B then seals A's epoch about 1.5 s after the kill, its
  marker carries a `TailFollows` record (plan 30 §M9) and it re-ships A's
  tail: another set of scenarios (`holder-publishes-log-prefix-backup`).
Plan 30 M3b scenarios (in `SCENARIOS`; `deposed-reintegration` above was
rewritten for the same milestone; the marker scenario is listed with bug B
above):

- **`holder-publishes-log-prefix`** (holder publish). Holder A runs a
  paced `mkdir` burst (~200/s, metadata only: no close nudges, no chunk
  uploads) with `CONSTELLATION_SYNC_INTERVAL_MS=50` under 25 ms of
  toxiproxy latency each way, so every ship round leaves fresh
  transactions journaled behind it and the 32-segment publish cadence
  fires every few seconds mid-burst. `CONSTELLATION_PUBLISH_IDLE_S` is
  not set: the idle publish only runs on a round whose journal is
  empty. Non-vacuity: a status sample (every 100 ms) must see a new
  A-authored head commit (read from `commits/` directly, bypassing the
  proxy) while A's `speculation.local > 0`. A is then SIGKILLed the
  moment its next commit is visible in the bucket, before its round can
  ship what was journaled meanwhile. B has tailed the log since the
  start; a fresh D bootstraps from the head commit plus the log after it.
  Without a backup the premise is a lone root's (ADR-50: only a
  singleton answers from its own disk), so B is a read-only member
  (`--read-only-member`, which does not end the singleton) with P2P off: it
  tails S3 from the start, as the oracle needs. Once
  both have applied through the log head, B and D must list exactly
  the same `burst/` entries, those must be a contiguous prefix of A's
  mkdir sequence, and A must have acknowledged more mkdirs than that
  (the kill caught an unshipped tail, which neither node shows). The
  head commit's `applied` must not exceed the log head. The harness
  cannot decode log records, so "commit == log prefix at `applied`" is
  not checked in isolation; D == B is the observable form of it (a
  commit that carried the dead holder's unshipped work would show up on
  D only). Plan 30 M9 round 2: the scenario pins
  `CONSTELLATION_BACKUP_RTT_BUDGET_MS=0` — with a backup in budget (any
  LAN peer, by default) the acknowledged tail is no longer "unshipped
  work the kill catches": the sealed backup re-ships it, and every
  acknowledged mkdir reaches the log. That is the companion
  **`holder-publishes-log-prefix-backup`** (budget 5 ms): the same
  burst and kill with B listed as A's backup; B must seal and take
  over (`backup_takeovers >= 1`, `seals >= 1`), the log must hold at
  least every acknowledged mkdir (the one in flight at the kill may be
  on B only), and D == B as before. It prints the tail rows B
  re-applied.

- **`poison-record-isolation`** (plan 30 M4, L7). Deterministic through
  two test-only fault points on holder A (write-back):
  `CONSTELLATION_FAULT_LOSE_CHUNKS` (the upload pass drops `broken`'s one
  chunk from the cache right before reading it) and
  `CONSTELLATION_FAULT_HOLD_SYNC_FILE` (A's sync rounds are held while the
  file exists; A writes `<file>.held` once a round has seen the hold, so
  no round is in flight). With rounds held, A writes `broken`, `chmod`s it
  (a record that depends on the held manifest) and writes `after`; the
  hold is lifted and the first round finds the chunk gone. B must see
  `after` and `broken`'s create (empty, mode unchanged) — everything but
  the held manifest and chmod; A's `status.held` must list the inode, its
  one lost chunk and both held transactions; A must publish a new commit
  while they are held, and a fresh node D bootstrapped from the bucket
  must see exactly what B sees. `repair drop-held` over the control
  socket must then replay the chmod (B sees mode 0600), materialize
  `/.constellation-conflict/broken@…` (full length, the lost chunk a
  hole of zeros), and leave A's held set, pending conflict copies and
  journal empty. B is A's backup before the hold starts (the scenario
  waits for it): A answers a write only once a backup or the archive
  holds it, and the hold stops the archive.
- **`drop-held-remote-dependents`** (plan 46 M0.2, C2g′). The same two
  fault points on a holder A backed by a third node C (a holder with
  mounted peers answers its own writes only from a backup or the archive,
  and the hold stops the archive), and a second node B, not a backup, that
  writes into the directory the dropped file's rename touched. With A's
  rounds held, A writes `d/broken` (the seed) and renames it to
  `d/renamed`; B makes `d/sub` and writes `d/sub/f`, ops A forwards-
  executes and cannot answer (their rows depend on the held ones by key).
  The hold is lifted, the round finds the chunk gone, `status.held` lists
  at least three held transactions, and `repair drop-held` over the
  control socket must report B's rows as placeholders for B's retry.
  Checked: B's writes return `Ok` (a dropped row's retry executes in its
  place); A, B and a fresh node D converge on the same tree byte for
  byte, `d/sub/f` is B's payload and A's rename was replayed; exactly one
  conflict copy exists (the seed's, full length, the lost chunk a hole);
  nothing changes in the seconds after the writes returned (no late
  landing); A's `held.awaiting` is empty and
  `ack.await_retry_settled` is 0 (B retried them all). The sim twins are
  `drop-held-chain`, `drop-held-chain-requester-dies` and
  `drop-held-chain-backed` (the same on a backed root: another node's rows
  are group rows, a placeholder only while their answer is parked; not a
  clean-sweep configuration: 51 of 2,000 seeds fail, 43 by quiescence, none
  because of the placeholder rule, see PROGRESS, "Plan 43 C2g′ review fixes").
- **`publish-only-holder`** (plan 30 M4, L8; a measurement). Three nodes,
  each behind its own counting relay, `CONSTELLATION_PUBLISH_IDLE_S=2`,
  lease placement off. A 20 s idle window and a 20 s busy window (all
  three nodes writing 512 B files every 20 ms, the followers' through
  forwarding), each followed by a drain. Prints each node's requests by
  class and bucket area per window (the milestone's request-count record)
  and requires that a node which did not hold the lease during a window
  PUT no commit and read no condemned list, and that the holder published
  during the busy window.
Plan 30 M13 scenarios (the S3 inbox; all three run with
`CONSTELLATION_P2P=off`, the holder and each requester on a counting
relay of its own so requests can be attributed per role):

- **`stale-base-rename-divergence`** (plan 30 M5 phase 2, the
  `MutateReply::base` rule on the wire). Three nodes with own P2P keys,
  A backed by C, and B holding A's streamed rows
  (`CONSTELLATION_FAULT_STREAM_ROWS_HOLD_FILE`: a committed row streams to
  every P2P subscriber before S3 and past the sync hold, so without the
  fault B sees the unlink first; with no backup at all A's unlink would
  wait for the archive and end in `EIO`; the fault drops row-carrying
  batches only, so the link stays up and B's rename still goes over P2P,
  not through the S3 inbox). Disabling the requester's `base_ok` check
  makes the scenario fail;
  A's and B's sync rounds are held with
  `CONSTELLATION_FAULT_HOLD_SYNC_FILE=<root>/hold-{a,b}` (each daemon
  writes `<hold>.held` from the first round that sees the file, so the
  scenario knows no round is still shipping). `f1` and `f2` exist
  everywhere. A (holder) unlinks `f2`, which stays in its journal; B,
  still seeing both, renames `f1` over `f2` — a shape B's own
  validation accepts (an `O_EXCL` create of a name B still sees would be
  refused locally and never forwarded). A executes it and replies with
  `base` = its unshipped position (the unlink overlaps the rename's
  keys). Post-fix B waits in `AwaitingLog` — the scenario checks the
  rename has *not* returned 3 s later — then the holds lift, A ships
  both records, the rename returns OK, and A, B and C must agree `f2`
  is `f1`'s inode with `f1`'s content and `f1` is gone. Against a
  pre-fix build (main before M5 phase 2: `CONSTELLATION_BIN=<main
  build>`), B installs the rename as a shadow onto the stale replica and
  returns at once; the arriving `Unlink(f2)` then removes the renamed
  entry and the rename record finds no `f1`, so B has no `f2` at all
  (the convergence check fails first, the early-return check second).
- **Plan 30 M6 session scenarios** (`session-*`; each prints the node's
  `status.session` block: reads checked, fast / covered / waited /
  timed out, replay-blocked, `observed` raises and the log2-ms wait
  histogram — the read-latency measurement):
  - `session-exists-observed`: A holds with its sync held and journals
    `g` then `f`; B's create of `f` is refused; B's `stat g` (and
    `stat f`) wait for A's position and succeed once the hold lifts
    0.5 s later (before M6 `stat g` answered `ENOENT` at once);
  - `session-forwarded-ryw`: `touch a; ls; stat .; stat a; cat a` on a
    non-holder right after each forwarded create, with A's shipping held
    and then running: `waited` must stay 0 (installed shadows raise
    nothing);
  - `session-stale-base-rename`: runs `stale-base-rename-divergence`;
  - `session-ryw-after-holder-kill`: C's forwarded create is acked by A
    (S3 cut), A is killed, B takes over; C stats its own file every 20 ms
    through the stranding and the replay and must never miss it;
  - `session-wait-degrades`: with `CONSTELLATION_SESSION_WAIT_MS=1500`
    and A's shipping held after a refusal, B's lookups answer after the
    budget (no `EIO`), one warning, `timeouts` counted, fast again once A
    ships. With `CONSTELLATION_BACKUPS=0`: the hold stops A's sync rounds
    only, and a backup is fed A's journal before S3 — under load A took B
    as its backup during the reads, and they were rightly fast;
  - `session-idle-latency`: after a 3-node write burst an idle read
    phase never waits; a single node never waits.
- **`visibility-after-burst`** (plan 30 M7; the local form of the EC2
  bench's row 6). Three nodes, every S3 path behind a 10 ms toxiproxy
  latency and a `CountingProxy`. A writes a 192 MiB write-back burst
  (24 × 8 MiB, incompressible), then 60 fsync'd marker files at 10/s
  while B and C poll `vis/` every 10 ms (`readdir`, then the marker's
  content); a marker's latency runs from A's `open` to the first poll
  that reads it back. Runs twice on fresh filesystems — log streams off
  (`CONSTELLATION_LOG_STREAMS=0`: gossip hints plus the S3 GET-next
  tailer) and on (after both pollers report `status.log_stream.live`) —
  and asserts, for every poller, cross-node visibility p99 < 2 s, no
  marker missed, and with streams on at most 4 S3 tail GETs (`GET` of a
  `log/` key) during the markers; prints both runs' GET counts. What is
  left with streams on is the one-GET backstop probe per
  `CONSTELLATION_LOG_STREAM_BACKSTOP_MS` (10 s): a probe that lands
  between a segment's PUT and its stream frame reads the segment first
  (the stream's frame is then a counted duplicate) and costs one more
  GET, not a full-width run. Setting the backstop to 300 ms makes the
  probes frequent enough to see that on every run (a diagnosis knob; the
  assertion then fails on the probe count alone).
  Diagnosis knobs (harness environment): `VIS_BURST_FILES`,
  `VIS_LATENCY_MS`, `VIS_DEBUG=1` (per-marker write times and
  latencies), `VIS_RUST_LOG=info,constellation_authority::stream=debug,constellation::log_stream=debug`
  (every segment's ship → stream send → receive → apply, with
  `CHAOS_KEEP_TMP=1`).
- **Plan 30 M8 `cto-*` scenarios** (each prints the nodes'
  `status.cto` block: strict reads by how they were answered — as the
  sequencer, under a read delegation, after a ReadIndex round trip, by
  an S3 tail, degraded — the ReadIndex latency histogram, and the
  sequencer's grants, recalls sent / acked / outwaited, acknowledgements
  that waited and for how long, `Held` replies):
  - `cto-strict`: three nodes (A sequencer, W writer, R reader), every
    mount `--cto strict` (`CONSTELLATION_CTO=strict`). 40 iterations:
    W (forwarding) or A (every fourth, the sequencer's own write)
    overwrites `f` and creates `n<i>`, and the harness — the
    out-of-band channel — at once opens both on R: every read must see
    the close; R never degraded. Prints R's open latency and the
    writers' close latency.
  - `cto-bounded`: the same loop under `--cto bounded`, documenting the
    staleness strict removes (reads that missed the close, and how long
    until they saw it; fails only if a close never becomes visible).
  - `cto-delegation-recall`: R's 30 opens of `f` cost at most a few
    ReadIndex round trips (then local under the delegation); W's 10
    overwrites each recall R's delegation (acked) before W's close
    returns, and R reads each new content at once. Prints R's first
    open against its delegated opens and W's close latency with and
    without an outstanding delegation.
  - `cto-recall-unreachable`: `CONSTELLATION_READ_DELEGATION_TTL_MS=3000`.
    R takes a fresh delegation on `f` and is frozen (SIGSTOP); W's close
    of `f` (forwarded), then A's own, return only after A outwaited the
    grant — at least TTL + margin after R's open, at most a few seconds
    more — with `recalls_expired` counted; R, thawed, reads the new
    content.
  - `cto-latency`: single-node strict against bounded open latency on the
    same workload (strict must ask no sequencer), and a LAN
    non-sequencer's first strict open of each of 50 files (one ReadIndex
    each) against its repeat opens (none).
  - `cto-scan-ahead`: read-ahead. R, a strict non-sequencer, lists 1000
    files A wrote with a cold `ls -l`: at most ceil(N/K)+2 ReadIndex round
    trips (K = `CONSTELLATION_READ_AHEAD_GRANTS`, 128), not one per file;
    A then rewrites files from the start, middle, batch edges and end of
    the scan, and R's very next stat and read of each must show it (the
    batch's delegations are ordinary: recalled before the close returns).
  - Diagnosis: `RUST_LOG=info,constellation_authority::core::readindex=debug,constellation::cto=debug`
    (with `CHAOS_KEEP_TMP=1`) traces every strict read (how it was
    answered, the position, the wait) and every ReadIndex answer
    (touched, head, pending, granted) and recall.
  - `cto-second-node-joins`: a lone strict node keeps a kernel cache
    (TTL half the lease margin); a second node mounts and writes, and the
    first node's very next open must see it (the latch).
  - `cto-strict-root` (EC2 finding R2-4, campaign 4's A-0): nodes mount
    a fresh filesystem at the same moment — two (strict, then bounded),
    four and three (strict) — and two in order (strict); every node's
    root must be owned by the mounting user and writable. Before the fix the concurrent strict round left the root
    `root:root 0755` for good (`adopt_root` was one `Policy::System`
    attempt, and the strict kernel-cache drain kept the new holder's
    gate shut for that attempt).
- **Plan 39, `fsync` under S3 outages** (`crates/harness/src/scenarios/fsync.rs`;
  the outage scenarios mount `--fsync-mode s3`, because a single node's cut
  starts a continuation epoch within a second and a `local` `fsync` in an
  epoch does not wait for the bucket). Each creates its file and waits for
  `lease.held` before the cut: no lease can be had during the cut, and
  only unprivileged did the mount's root-owner adoption take one first
  (as root the file's create waited 120 s and failed `EIO`;
  `unmount-drain` and `writeback-backpressure` do the same for the same
  reason):
  - `fsync-hard-outage`: S3 cut for 20 s under an `fsync` of unuploaded
    data; it must still be waiting when the cut ends (`status.fsync.waiting`
    1, `longest_wait_ms` past 5 s), then return 0, log "S3 unreachable,
    still trying", and a fresh node must read the bytes from the bucket.
  - `fsync-soft-timeout`: `--fsync-timeout 2s` under a cut answers `EIO`
    in ~2 s with `pending_uploads` > 0; after the heal the chunks upload by
    themselves (no further `fsync`), a fresh node reads them, and the same
    descriptor's next `fsync` returns 0.
  - `fsync-interrupt` (needs `python3`): killable, not interruptible. A
    handled `SIGINT` (Python's `KeyboardInterrupt`) to a process blocked in
    `fsync` during a cut leaves it blocked 3 s later (`fsync.interrupted`
    stays 0); `SIGKILL` then gets the process reaped within 5 s (the daemon
    sees the pending `SIGKILL` in `/proc/<tid>/status` — the kernel sends no
    second `FUSE_INTERRUPT`); the data still uploads after the heal.
  - `fsync-truncate-fails`: the lease holder is killed and S3 cut, and
    another node truncates a file it had `fsync`ed: that fails, and the
    descriptor, and a fresh node after the close, still read every byte
    (ADR-108).
  - `store-write-fails`: the lease holder's metadata store takes no more
    writes (a file size limit on the running daemon). It stops: every call on
    its mount fails and the dead mount stays, the other node writes again, and
    a restart on the same state directory has everything (ADR-65).
  - `fsyncdir-barrier`: under `--fsync-mode s3` with rare sync rounds, an
    `fsync` of a directory after a rename into it returns with
    `spool.journal_backlog` 0; after `kill -9` a fresh node sees every
    rename. Fails 3/3 with the old `ENOSYS` `fsyncdir`.
- **EC2 real-S3 findings** (`crates/harness/src/scenarios/ec2.rs`):
  - `s3-cut-one-node`: three nodes; a non-holder's S3 is black-holed
    (`CountingProxy::blackhole`: accepted, never answered — a firewall
    `DROP`, not a refusal) with the product's S3 retry budget
    (`Client::without_env`). Under `--write-mode back` and `through`, a
    create + write + close with and without `fsync` must complete during
    the cut (the drain hands its chunks to a peer, which uploads them:
    `status.writeback.handoffs_*`), be visible on the other nodes, and an
    `ls -la` of a 300-file directory (every write shard), an `ls -la` of
    the closing file's own directory and a root `stat` on the cut node
    must answer while a close is in flight. A `back` close's chunks
    (forwarded as pending, awaited at the sequencer) are handed off too.
    Then the cut node's S3 is *refused* for 25 s (its rounds fail fast):
    it must propose no continuation epoch (`status.epoch.proposals`; a
    live member answers its `PingS3` probe with `Pong.s3_ok`) and every
    close completes.
  - `p2p-partition-one-node`: four nodes, placement off, all writing to
    one directory; one loses P2P to the rest (`CONSTELLATION_FAULT_P2P_
    DENY_FILE` both ways, S3 everywhere) for 40 s. The lease must not
    change hands (the isolated node's inbox escalation used to take it,
    or bounce it around the majority), majority writes stay under 12 s,
    the isolated node's writes complete through the inbox; then the
    holder itself is isolated and the others' writes must also stay
    under 12 s. Prints `inbox.leases_kept_for_p2p_side`.
  - `idle-cost`: four converged nodes idle for 120 s on the product's
    default intervals; S3 requests per node per minute by kind and key
    area, on each node's relay and in `status.s3` (they agree), and
    each node's log stream in the window (upstream, live, subscribes
    and how they ended): a follower's `GET log` beyond its ~11 backstop
    probes is S3 tailing in the stream's place. Budget 60/min per node
    (measured: holder 27, followers 29–29.5).
  - `idle-cost-link-flap`: `idle-cost` with the lease holder's peer
    directory flagging every link down (the P2P deny file) for 5 s every
    15 s, as one late registry-tick ping round does under host load. The
    same budget, and the holder's inbox GETs stay at most one per idle
    requester plus one per cold ceiling (39): a flap never makes it poll
    hot or from scratch (the gate on 7dfc05b saw 96 inbox GETs; the old
    schedule costs ~2,500 here).
- **Plan 30 M9 scenarios** (each prints the nodes' `status.ack` block:
  the lease's acknowledgement policy, backups and candidate, the durable
  journal seq, parked acknowledgements, whether the fast path is gated;
  this node as a backup — whom it backs, through what, what it sealed —
  and the counters: backups added / removed, reconfiguration CAS,
  appends and acks, ack timeouts, acknowledgements that waited and for
  how long, aborted, streamed ahead / installed / dropped, seals,
  takeovers, tail rows applied, `ack=s3` fast takeovers, floor waits,
  stale-liveness refusals, reads blocked on durability). Every mount has
  a 20 s lease TTL and idle release off, so a takeover within seconds
  can only be seal-based (or `ack=s3`'s fast path), never expiry:
  - `backup-failover`: four nodes; three rounds of "30 files written on
    the holder (backup-policy write latency), the holder killed, its
    backup seals and holds within a few seconds, every acknowledged
    file is on it at once, the dead node remounts and converges (its
    stranded journal replays by rid: already completed)". Four nodes so
    that each round's backup is a never-restarted node (a node remounted
    with the same identity is unreachable over P2P by its peers for a
    long while — a P2P-layer matter; the remounted nodes converge over
    S3). Prints the failover-time distribution.
  - `backup-departs`: the backup unmounts; the holder (behind a counting
    proxy) reconfigures it out and the third node in, at most 4 lease
    CAS, while writes keep completing. Prints the S3 requests of the
    reconfiguration (lease PUTs beyond the renewals) and the write
    latency before and during it.
  - `no-peer-in-budget`: `CONSTELLATION_BACKUP_RTT_BUDGET_MS=0`: the
    local policy, no backup or candidate; the roster lists peers, so the
    fast path is gated and answers come from the archive (ADR-50), and
    the only lease CASes are the singleton flag's; the holder killed, the
    second node's write waits for the lease to expire (seconds; no seal,
    no fast takeover).
  - `ack-s3-failover`: a filesystem created with `ack_policy = s3`
    (`CONSTELLATION_ACK=s3` in `fs create`'s environment): the fast
    path is gated and every acknowledgement waited for the log (a
    follower through S3 alone sees each acknowledged file); the holder
    frozen (SIGSTOP), B's write returns well inside the TTL and a live
    peer holds a newer epoch through `s3_fast_takeovers` — B or C,
    whichever wins the log-slot race (both watch the silent holder);
    every acknowledged file is on the winner and on B; the thawed
    holder is deposed with no conflict.
  - `single-node-unchanged`: one node with default knobs (behind a
    counting proxy): local policy, no backup, the fast path open, every
    M9 counter zero over 200 writes; prints their latency and S3
    requests (M9 is a no-op on one node).
  - `backup-failover-with-delegation` (strict; `CONSTELLATION_CTO=strict`,
    `CONSTELLATION_READ_DELEGATION_TTL_MS=3000`,
    `CONSTELLATION_READ_INDEX_BUDGET_MS=20000`): the reader holds a
    delegation on `f` from the holder, which is killed; the backup takes
    over inside the lease and writes `f`: its acknowledgement returns
    only past the delegation horizon (`ack_floor_waits`, at least the
    delegation TTL after the reader's last grant), and of the reader's
    continuous samples of `f`, none started after the acknowledgement
    is stale; the reader never degraded a strict read.
  - `backup-partition`: the holder and its backup lose each other's P2P
    (`CONSTELLATION_FAULT_P2P_DENY_FILE`: each node's file lists the
    peer it cannot reach) while both keep S3 and the third node, which
    writes throughout; within 12 s the holder has reconfigured the
    backup out or the sealed backup has taken over — never two holders
    — and after the heal every file is everywhere with no conflict and
    exactly one holder.
- **Campaign 6 B-1 scenarios** (`crates/harness/src/scenarios/rejoin.rs`):
  a node `kill -9`ed while it held the lease hung on its remount. The
  hang was in the state-dir handshake, not P2P: the killed daemon's last
  thread was stuck in the kernel, so its `daemon.lock` flock and its
  `control.sock` listener outlived it, and the remount attached to a
  listener nobody served, forever.
  - `holder-kill-rejoin`: four nodes (the M9 cluster, backups on);
    `HOLDER_KILL_ROUNDS` (10) rounds of "5 files written on the holder,
    then kill -9 the holder / the holder with a `flock` held on it / one
    of its backups, wait 0, 1.5 or 4 s, remount it with P2P on within
    60 s, every node converges on every file"; prints the remount-time
    distribution and each node's seal/takeover counters.
  - `stale-daemon-lock`: one node; after a clean unmount, `harness
    mute-daemon` (a hidden subcommand) holds `daemon.lock` and a
    control-socket listener (bound where the daemon's would be and
    recorded in the state dir's `control.path`, plan 31 C5) that accepts
    and never answers. A mount
    (`CONSTELLATION_CONTROL_TIMEOUT_MS=2000`,
    `CONSTELLATION_ATTACH_TIMEOUT_MS=6000`) must exit within the bound
    naming the live holder's pid and refusing to take over; `status`
    must fail within the control timeout; with the holder classified as
    killed by the kernel (`CONSTELLATION_FAULT_ASSUME_WEDGED_PID`, the
    stand-in for a zombie with SIGKILL pending, which no test can
    fabricate) the next mount rotates the lock (`daemon.lock.wedged-<pid>`),
    serves the old data, and logs the takeover and its startup phases;
    a clean remount after the holder is gone serves everything.
- **Plan 30 M11 scenarios** (`crates/harness/src/scenarios/m11.rs`):
  delegated sub-sequencers, one log. Every mount has a 20 s lease TTL,
  idle release off, no backup peer (`CONSTELLATION_BACKUP_RTT_BUDGET_MS=0`; the
  scenarios that delegate add a real budget and `CONSTELLATION_BACKUPS=0`, since a
  budget of 0 admits no peer and refuses a stealable delegation),
  a 3 s grant TTL (`CONSTELLATION_DELEGATION_TTL_MS=3000`) and a handoff
  grace of 10 minutes (`CONSTELLATION_LEASE_WANTED_GRACE_MS=600000`: the
  root keeps its lease through the bursts of forwarded writes the
  measurement compares against); each
  scenario prints the nodes' `status.delegation` block (the table, the
  grants held, the root's generations and every M11 counter):
  - `delegated-subtrees`: three nodes behind counting proxies; `d1` is
    delegated to `b` and `d2` to `c` (`delegate` on the root's control
    socket). Each node's writes into its subtree are executed by the
    delegate and appended by the root; everything converges on every
    node; the root, never deposed here, refuses no stream batch for
    lacking its deps (`deps_refused` is 0); same-subtree writes recall
    nothing; the delegates make no S3 request for their writes; the
    root's segment PUTs do not grow. Prints each node's write latency on
    its delegated subtree against the same node's forwarded writes
    (before the delegation) and the root's local ones, the aggregate
    throughput of both nodes writing concurrently with and without
    delegation, the cross-subtree rename's latency (it recalls both
    generations) and the S3 requests per node in each phase.
  - `cross-subtree-rename`: both delegates write in the background while
    `c` renames `d1/x-7` into `d2`: the root recalls and drains both
    generations, executes the rename after their streams and ends them;
    the file is exactly where the rename put it on every node, nothing
    is lost or duplicated, `d1` is delegated again (a new generation)
    and `undelegate` recalls it.
  - `delegate-crash`: the delegate of `d1` is killed right after an
    acknowledged write, without a backup; the root reclaims the
    unrenewable grant within the grant TTL (`reclaimed` or
    `recalls_expired`), a third node's write into `d1` completes through
    the root, the dead node remounts with its journal (its acknowledged
    writes replay by rid), everything converges and `d1` is delegated
    again at a higher generation.
  - `delegate-crash-default-ttl`: the same at the default grant TTL (the
    lock grant TTL, 20 s; every other M11 scenario pins 3 s): the third
    node's write waits for the reclaim, about `ttl + margin` after the
    dead delegate's last renewal — more than the short TTL's whole life,
    less than `ttl + 10 s`.
  - `marker-order`: three writers (the root and both delegates) each
    write data into `d1` (delegated to `b`) then a marker into `d2`
    (delegated to `c`), for 12 s; three watchers list `d2` continuously
    and read the data of every marker they see: no node ever shows a
    marker without its data (the marker's `deps` carry the data's stream
    position; `c` waits for the root's segment carrying it).
  - `delegate-partition`: the delegate of `d1` loses its P2P link to the
    root (`CONSTELLATION_FAULT_P2P_DENY_FILE`, both ways; S3 and the
    third node stay): its writes inside the grant stay local, it stops on
    its own clock when it cannot renew (within two grant TTLs), the root
    outwaits its recall or reclaims the grant, the third node's and the
    delegate's later writes go through the root (the delegate's over the
    S3 inbox); after the heal every file is everywhere with no conflict,
    the root still holds, and `d1` is delegated again.
  - `p2p-off-no-delegation`: `CONSTELLATION_P2P=off` on two nodes:
    `status.delegation.enabled` is false, `delegate` is refused, nothing
    is ever delegated, appended or executed by a delegate, and both
    nodes' writes complete as before.
  - `single-node-unchanged` (M9's) still passes: delegation is on by
    default but a single node never delegates.
  - Phase 2b (the same cluster; the placement is opt-in per node with
    `CONSTELLATION_DELEGATION_PLACEMENT=1`, its knobs
    `CONSTELLATION_DELEGATION_WINDOW_MS` (30 s), `_MIN_OPS` (200),
    `_DOMINANCE` (70 %), `_LEAVE` (50 %), `_DWELL_MS` (60 s) and
    `_COOLDOWN_MS` (30 s)):
    - `root-failover-with-delegates`: four nodes with M9 backups
      (`CONSTELLATION_BACKUP_RTT_BUDGET_MS=50`); `d1` and `d2` delegated
      to `b` and `c`, both writing in the background; the root is killed
      mid-burst once it lists a backup; the backup seals and takes the
      lease over, learns the two generations from the log (`inherited`),
      the delegates re-stream what the old root never shipped
      (`restreams`); every acknowledged file is on every node, the dead
      root remounts and converges, no conflict copies.
    - `delegate-crash-backup`: `b` (delegate of `d1`) has a backup, `c`
      (a LAN peer in budget); its acknowledgements wait for the backup
      (`acks_parked`, `backup_appends`, `backup_acks`); `b` is killed
      mid-burst; the root seals the backup (`seals_sent`), drains its
      tail (`sealed_drained`), ends the generation and delegates `d1` to
      `c`, which writes locally; `b` remounts and converges.
    - The K5a fix round's delegation findings (`delegroot.rs`): two
      nodes, `a` the root and `b` the delegate of `/d1` writing,
      `fsync`ing and closing files there; production timings (60 s
      lease, 5 s grant), `dev-fuse`.
      - `delegate-root-loss`: `b` is also `a`'s backup; `a` is
        `kill -9`ed. `b` seals and takes the root over; no write waits
        past 8 s (the seal-based failover plus slack); every write is on
        `a` after its remount.
      - `delegate-root-blackhole`: the same with `a` frozen (`SIGSTOP`)
        instead, as a force-deleted pod's vanished address answers
        nothing. When `a` dropped `b` from its backups before the freeze
        (a false alarm under load), only the TTL takeover is left and
        the bound is the lease TTL + 3 s + slack. Before the fix `b`'s
        writes parked for good.
      - `delegate-root-loss-ttl`: no backup at all (20 s lease), `a`
        frozen: `b`'s unrenewed grant lapses (`lapsed`), its writes
        take the lease path and `b` takes the root over by TTL, all
        writes within 35 s. In all three, a `b` that `a` no longer
        lists at the kill gets the TTL window, and the writes after the
        takeover are bounded by the TTL bound too.
      - `delegate-handoff-renewal`: `b` runs `daemon --upgrade` three
        times under the writer. The resumed image keeps the generation
        (the same one on both sides, nothing reclaimed or recalled, no
        `NotHolder` bounce at `a`) and its create + close, and a whole
        write across the upgrade less the upgrade's own time, stay
        within 1.5 s (or twice the control's on a loaded host). The old
        image closes its P2P connections before the `exec`; before that
        the root answered the first renewal into the dead incarnation's
        connection and the first write waited 2.0-2.7 s for its restart
        probe, and before the re-adoption, for the grant (7 s). The run
        also fails if `b`'s delegation lapsed or `a` reclaimed it at any
        point, or was gone before a round. Excused only a loss the daemon
        classified as under a freeze of its whole process (status
        `delegation.lapses_during_freeze`: the heartbeat thread and the
        runtime's lag probe both missed the time from the renewal's due time
        to the loss), for that generation, within that round, covering every
        grant lost (`grants_lost`), or a core stuck for the hung bound
        (`CONSTELLATION_HOLDER_STALL_MS`): a labelled `NOTE`, and the run is
        INCONCLUSIVE (not passed) unless the freeze is the scenario's own
        injection. A loss classified as a silent root (`lapses_root_silent`:
        a renewal sent in time that the root's stuck core never answered) is
        not excused: it fails with the label `KNOWN-GAP root core stuck`, to
        count over a batch (plan 44's shared log sink is its measured case).
        `/d1` is delegated again from `a` if it still holds the lease, else the
        rest of the run is skipped and the run is INCONCLUSIVE. The note is
        carried only to a round that finds that generation gone. Write errors
        and the latency bounds fail regardless. `CONSTELLATION_HARNESS_DELEG_FREEZE_MS=6000`
        freezes `b` (`SIGSTOP`) that long at the start of round 0, outside the
        measured windows, to exercise the classified-freeze path. The end of a
        run with INCONCLUSIVE scenarios says "NO SCENARIO FAILED, n INCONCLUSIVE
        (not passed)", and `tools/load-campaign/run.py` fails a campaign with
        more than `--max-inconclusive-pct` (10) of its judged runs inconclusive.
      - `delegate-store-stall`: one metadata write on `b` holds the
        store's writer lock for 5, 9 and 12 s (the store-stall fault
        hook), and `b`'s core, persisting the tail `a` appends as its
        backup, waits behind it: no renewal of its 5 s grant for longer
        than the renewal slack. The off-core renewal lane renews meanwhile:
        the same generation before and after, nothing reclaimed, recalled
        or lapsed, no write fails, the lane sent (`renewals_off_core`), and
        the writes after the stall still run on the delegate. That is read
        from the delegation counters over the window after the stall
        (`delegation.executed` + `fast_path_executed` at `b` against
        `forwarded_ok` + `forwarded_err`: a lost delegation executes nothing
        at `b` and forwards every write), never from how long they took.
        How long they took (the create + close median against twice the
        control's p90 plus 5 ms) goes through
        `hostlag::latency_bound_over`, so a slow disk after the stall is
        INCONCLUSIVE (the disk probe, below) and a regression with an
        attentive host is a failure. A
        25 s stall, past the 15 s hung bound, is reclaimed by the root and
        nothing fails. `CONSTELLATION_DELEG_LANE=off` is the fail-before:
        the 9 and 12 s stalls then lose the delegation, which no
        classification excuses.
        `CONSTELLATION_HARNESS_DELEG_AFTER_STALL_MS=150` keeps the store slow
        after each stall (every ordinary write holds the writer lock that
        long, until the iteration ends): the delegation is intact, so
        nothing may fail, and the latency is not judged.
        `CONSTELLATION_HARNESS_DELEG_STALLS_MS=9000,12000` runs only those.
      - `delegate-backup-handoff-failover`: `b` (the backup) runs
        `daemon --upgrade` first. `a` drops it across the restart gap;
        `b` must not seal `a`'s live epoch, and `a` must list it again
        (waits up to 90 s and reports the time: 5-23 s here, in some
        runs not within 30 s, because `a`'s P2P link to the new
        incarnation comes back slowly: an open bug, no tight bound).
        Then `a` is `kill -9`ed and `b` must
        take over by seal, as in `delegate-root-loss`. Before the fix
        `b` sealed `a` about 1.5 s after the removal and was never
        invited back, so the kill was a TTL failover.
      - `takeover-loss-two-node` (plan 43 C2h, plan 46 M0.3; the
        2026-10-16 acknowledged-write loss): `b`, `a`'s listed backup and the
        delegate of `/d1`, overwrites ten files (`O_TRUNC`, write, `fsync`)
        round after round. After three rounds `b`'s answers must all be
        group ones (`status.ack.classes`: no `singleton`, some `group`),
        then `a` is frozen (`SIGSTOP`) across `b`'s takeover of the root and
        thawed deposed; two rounds on the new root and two more with `a`
        back. After quiescence each file is byte-exact and equal on both
        nodes, as its last acknowledged overwrite left it or an attempt
        after it (a truncate whose write never returned may have emptied
        it), and neither node holds a conflict copy
        (`.constellation-conflict`, the `spool` counters). Before C2c `b`
        acknowledged each truncate and commit on its own disk: the class
        assertion fails on every such build (`ae24ef52`), and on the build
        of the loss (`05ef4c9`) the thawed `a` emptied the files on both
        nodes.
      - `two-subtrees-one-stream-rename` (plan 46 M1.2 step 15; the
        successor of `two-gens-ack-cost` and `cross-range-rename`): `b`, `a`'s
        listed backup, is the delegate of both `/d1` and `/d2`, which must be
        one generation of one stream (`status.delegation.mine`: one live
        entry covering two directories). `b` renames 24 fsynced files
        between the two subtrees, round after round; after 60 acknowledged
        renames `a` is `kill -9`ed and `b` takes the root over by seal; then 60 more renames run on the new root,
        on the first 12 files only, so the other 12 stay where their last
        pre-kill acknowledged rename put them. No rename may fail. After `a`
        remounts, both nodes list each file once, in the subtree its last
        acknowledged rename left it in, byte-exact, with no other name and
        no conflict copy. (Not in the k8s lane: it kills a client.)
      - In the sim: `delegated_root_loss_hands_the_writes_to_a_ttl_successor`
        (`delegated-root-gone`: the root dies with no backup and comes
        back after 40 s; every submit within 15 s, none in doubt, with
        the client deadline raised to 60 s) and
        `delegated_delegate_restart_readopts_its_generation`
        (`delegated-delegate-restart`).
    - `auto-placement`: no operator. `CONSTELLATION_DELEGATION_PLACEMENT=1`
      with a 4 s window, 20 ops, a 4 s dwell and a 2 s cool-down; `b`
      writes into `d1` steadily and the root delegates `d1` to `b` by
      itself (`place_delegated`, `kinds` says `Placed`); then `c` takes
      the writes over and `b` stops: after the dwell the placement
      recalls `b`'s generation (`place_recalled`) and after the cool-down
      delegates `d1` to `c`; the counters bound the moves (no flapping);
      everything converges. The root lease placement stays on: once `d1`
      is delegated, the live generation keeps the root lease where it is.
      The root re-reads its roster for a connected writer it does not
      list, so `b` writing within 5 s of the root's mount is placed at
      once (`place_skipped_unreachable` counts the ticks it waited).
      Before that fix the root lease moved to `b` first in about 1 run in 5.
    - `git-under-flock-faults` fault #14 in the sim:
      `delegated_two_generations_re_stream_after_a_root_failover`
      (`AUTHORITY_SIM_CONFIG=delegated-two-gens-root-crash`). Node 2
      holds all of `d1` and half of `d2`'s names, and its marker writer
      makes each generation depend on the other. The root crashes once
      rows of both are in the log. Before the fix, seeds 18, 85 and 92
      never quiesced: the re-stream restarted both generations from 0,
      their first unretired rows waited on each other, and no batch was
      sent.
    - `designation-as-delegation` (plans 03–05): `offline /site` on `b`
      becomes a designated generation in the root's table (the 10 s
      designation poll syncs it, `designated: true`); `c`'s and the
      root's writes under `/site` are forwarded to `b`; `b` cut from
      everyone (the deny files) keeps writing locally — its grant never
      lapses — while `c`'s write under `/site` is refused `EROFS` once
      `b`'s grant lapsed on the root's clock (`refused_designated`; the
      generation is never reclaimed); after the heal everything
      converges; `online` recalls it and `c`'s writes go through the root
      again.
    - `cross-subtree-rename` now also checks the root's automatic
      re-delegation after the cross-subtree op (`redelegated`).
    - `delegate-partition` now exercises a real cut: the deny file is
      honoured by every P2P request (forwards, lease requests, read
      indexes, recalls, the delegation and backup messages) and a denied
      peer is reported as a link that is down, so the stopped delegate's
      write after the cut goes through the holder's inbox.
  - Plan 30 M12 (hot directories). The placement is now **on by
    default** (`CONSTELLATION_DELEGATION_PLACEMENT=off` pins the single
    sequencer; the M11 scenarios above pin it off, `auto-placement` and
    the M12 scenarios name the knob empty to test the default). Plan 46
    D5 deleted the hash-range splits (`CONSTELLATION_DELEGATION_SPLIT`,
    `delegate --range`, the `range` of a table entry, `place_splits` and
    `place_range_recalls`, the scenarios `hash-range-split-merge`,
    `cross-range-rename` and `two-gens-ack-cost`, the model `hotdir`, the
    `shared-dir-split*` sims); the notes of those below are history.
    - `shared-dir-multi-writer`: four nodes behind counting proxies
      creating unique names in one directory, after a warm-up round,
      under the single sequencer: three nodes forward every create to
      the root. Prints the throughput and the S3 requests per node;
      asserts the chunk PUTs (one per file), every name on every node,
      the directory listing identical everywhere with every name once,
      no conflict copies. (Its second phase, the directory split four
      ways by hand, went with the splits.)
    - Sim: `shared-dir` (a hot shared directory with the single
      sequencer; its history is checked for linearizability per directory).
    - pjdfstest must stay a full pass: every inode timestamp is now an
      HLC stamp (`crates/meta/src/hlc.rs`) and a parent's times merge by
      `max`.
    - M12 round 2. The root's three fast paths outside the core (the
      FUSE mutation path, the write-back manifest commit, the prune's
      unlink) admit an op only when `Meta::root_fast_path` says no live
      delegation owns its keys, holding the delegation gate shared across the
      execution (a grant's transaction holds it exclusively);
      `status.delegation.fast_path_routed` counts what they sent through
      the core instead. The sim models the fast path
      (`SimConfig::fast_path`: `Checked` runs the admission, `Unchecked`
      is the daemon before round 2; the two sims that ran it on a split
      directory, `shared-dir-fast-path[-unchecked]`, went with the splits).
      Pinned: `long_sessions_seed_10146_recovered_segment_is_in_the_base_window`
      and `flex_crash_seed_30299_restarted_member_adopts_the_carried_hold`.
      A forward answered `NotHolder`
      by a delegate this node's table still names the owner is retried
      after a stream tick (`deleg_grant_lag_retries`) instead of
      executed here, which recalled the grant just given; a node whose
      inbox demand escalated drops the escalation once the holder is
      reachable over P2P again, and the demand window counts overlapping
      waits once. `shared-dir-multi-writer`'s log-PUT check passes on the
      count or on the rate (the root ships per shipper round, so the
      count tracks the phase's wall time). The M11/M12 cluster helper
      waits until every node *reaches* every peer before the first phase
      (a link still being set up sent a node's first ops through the
      root's inbox, whose escalation moved the lease).
      A sim failover ends at the next *answered* op (accepted or
      refused), not the next `Ok`; `AUTHORITY_SIM_TRACE_OPS=1` prints
      every client return with its simulated time. New:
      `a_delegating_root_cut_from_s3_forms_no_epoch_and_fails_over`
      (`AUTHORITY_SIM_CONFIG=delegated-holder-cut`): a `Recall` applied
      from the log voids the generation on every replica.
      A convergence failure now prints the client history like a
      linearizability one; `chaos-soak-4` keeps every mount's full log
      next to its `history.jsonl` on failure; `meta-bench` prints each
      node's delegation counters (recalls, fast path, routed,
      forwarded) when delegation is on.
- **`sticky-lease-handoff-over-s3`** runs with `CONSTELLATION_INBOX=off`
  since M5 phase 2: it tests the S3-only cooperative handoff, and with
  M13's inbox on a lone blocked write is answered through the holder's
  inbox instead (no handoff, which is the point of the inbox).
- **`inbox-create-storm-p2p-off`** (the hybrid on a storm, measured).
  Three nodes, the holder established first with a 20 s TTL and idle
  release off. Two requesters run `create-storm-s3-only`'s
  create/read/unlink loop into one shared directory for 30 s
  (`CHAOS_CREATE_STORM_SECS`), 16 threads each. Linux serializes creates
  in a directory, so every op is one sequential inbox round trip and
  the requesters' demand is sustained: they escalate (`wanted_by`), the
  lease moves at the holder's dwell, and the non-holder of the moment is
  still served by the inbox. Every op must get its errno right; the
  requesters' `status.inbox.submitted_ops` and somebody's `executed_ops`
  must be non-zero; and the aggregate rate must be at least the 41 ops/s
  floor of the ping-pong band (an absolute floor: a same-run
  `CONSTELLATION_INBOX=off` baseline would need a second cluster and
  another storm-length run, and the meta-bench sweep reports that
  number on every gate). Prints the round-2 breakdown, escalations and
  lease requests per node, the handoff count (epoch delta) and each
  requester's inbox PUT count (batching is not asserted: it cannot form
  on a VFS-serialized directory).
- **`inbox-sporadic-write-p2p-off`** (the hybrid on sporadic writes).
  Same rig; `r1` writes one file every 2.5–3.5 s, 16 times. The lease
  epoch must not move, `r1`'s `escalations` and `lease_requests` must be
  zero, every file must appear on the holder, at least 16 ops must have
  gone through the inbox, and — excluding the first write, which pays
  the 5 s registry first-contact tax and is printed separately — p50
  must be within the warm poll ceiling (`CONSTELLATION_INBOX_IDLE_MAX_MS`,
  2 s) and p99 within it plus a second. Today's path for the same write
  registers `wanted_by`, waits up to TTL/4 for the holder's lease round,
  and moves the lease twice.
- **The meta-bench's roster barrier** (plan 30 M5 phase 2). Multi-node
  `harness meta-bench` configs wait, before starting the clock, until
  every node's `status.inbox.roster` names every node: with P2P off a
  holder polls the inboxes of the requesters its last registry read
  named, and the bench's mount-then-write-immediately shape had the
  holder acquiring before the other two nodes registered, so it polled
  nobody until the driver's 5 s registry refresh — a mount-order
  artifact, not what the bench measures (`inbox-sporadic-write-p2p-off`
  measures that "first-contact tax" on purpose and prints it
  separately).
- **`inbox-requester-crash-mid-batch`**. The holder's S3 is cut (it can
  neither poll nor renew), `r1` submits a create (its FUSE thread blocks
  on the outcome), the batch is seen in the bucket, `r1` is SIGKILLed,
  the holder heals. The orphaned batch executes exactly once (the name
  appears on the holder and on `r2` as one inode). `r1` remounts under a
  new incarnation, resumes its numbering by LIST-last past the batch the
  holder kept as its high-water mark (`status.inbox.next_n >= 2` after
  its next write), and that next write is polled and executed.
- **`inbox-holder-takeover-pending-batch`**. Same rig; the holder is
  killed with `r1`'s batch unread. `r2` writes and wants the lease once
  the 6 s TTL runs out; whichever node takes over (`r2`, or `r1` itself
  once its inbox wait finds the register claimable) drains the old
  epoch's inbox inside its takeover gate. `r1`'s blocked create returns
  success — not `EIO` — exactly once, `r1` and `r2` agree on one inode,
  some node's `drained_batches` rose, and the epoch-1 batch objects are
  gone from the bucket.
- **`inbox-withdraw-hole`**. Three nodes, P2P on; the requester `b` is
  cut from the holder `a` over P2P (the deny files), and `a`'s inbox
  polls are paused (`CONSTELLATION_FAULT_INBOX_POLL_PAUSE_FILE`), so
  `b`'s write sits unread in its inbox. The link comes back: `b`
  withdraws the batch (`status.inbox.withdrawn_ops`) and forwards the
  write over P2P. Then `b` is cut again and the polls resume. `b`'s next
  three writes go through the inbox, numbered after the withdrawn
  batch. Each must finish within 20 s (the in-doubt deadline is 60 s),
  none may take the lease path, and the holder must have read the
  tombstone (`tombstones_read`). Everything converges after the heal.
  Before the fix the withdrawal DELETEd the batch. The holder then
  probed the hole forever and executed none of the later writes: the
  first took the lease path after 18 s and pulled the lease to `b`.

All of them poll the control API and the mounted namespace with
`eventually` rather than sleeping and hoping. (Since plan 30 M4 only the
lease holder publishes commits, so a follower's clean unmount no longer
does; a fresh node bootstraps from whatever head commit the holder last
published plus the log after it, which is the same state.)

The harness also runs **fully containerized** (`make harness-docker`,
compose service `harness`): the image bundles the binaries plus fio and
stress-ng, mounts the host docker socket (floci/toxiproxy become
sibling containers), uses host networking so their published
`127.0.0.1` ports stay reachable, and gets `/dev/fuse` +
`CAP_SYS_ADMIN` for the mounts. Only docker is needed on the host.

The harness also hosts the census-scale import benchmark:

```bash
cargo run -p constellation-harness -- bench \
  --files 20000 --file-size 4096 --fanout 100 [--budget-s N] [--json]
```

It stages a many-small-files tree, imports it (`cp -r`) into a mount
against floci S3, and reports import (copy + durable-in-S3), warm
metadata-walk, and cold read-back rates; `--budget-s` turns the durable
import time into a hard gate. Add `--e2e` to create both benchmark
filesystems in passphrase mode (`CONSTELLATION_PASSPHRASE` is supplied by the
harness) for an otherwise identical encryption-overhead comparison.

JSON output contains import, durable import, metadata-walk, cold small-file
read, cold sequential large-file MiB/s, and warm 4 KiB random-read IOPS.
`tests/perf-gate.sh` first runs `vfs-bench` (below) and fails on a miss of
plan 31 §6.9's dispatch targets or on a backend's per-op allocations above
the ceilings in `tests/perf-baseline.json`'s `vfs_bench` section
(`PERF_GATE_SKIP_VFS_BENCH=1` skips this stage; `PERF_GATE_VFS_BENCH_ONLY=1`
runs only it, as the `perf-regression` PR workflow does). It then runs the
committed workload from `tests/perf-baseline.json` and fails when any rate
falls more than the baseline's 20% tolerance (the harness bench needs
`rsync` on the host). It compares the median of three runs so scheduler
noise in the sub-second metadata and warm-cache probes does not create a
spurious regression.

## Read-path lanes at a glance (plan 38)

Four lanes cover the Linux read-path transports; what a host needs decides
which of them can say anything there. Each is explained in the section named.

| Lane | Command | Proves | Needs |
|---|---|---|---|
| Cost gate | `make read-cpu-gate` | daemon CPU-s/GiB and peak RSS per lane and transport (a leg is the `CONSTELLATION_FUSE_TRANSPORT` the gate runs under; zero-copy and passthrough through their own variables) | fio, Linux; root for `uring_zc` and passthrough. See "Read-path cost gate" |
| Transport matrix | `make transport-matrix` (`harness-transport-matrix` for the full matrix) | the read-path scenarios (or all of them) once per leg: `dev-fuse`, `auto`, with a census of what each mount negotiated | any host; the ring legs are fallback legs unless the kernel grants the ring. See "FUSE transport matrix" |
| Ring host or **KVM guest** | the guest procedure in "Running the ring legs" | the ring itself: a 6.14+ kernel booted with `fuse.enable_uring=1`, the matrix over `dev-fuse auto`, `make compliance-ring` (pjdfstest on the ring) | a host or guest with that kernel; CI: a self-hosted `fuse-uring` runner |
| **7.3 lane** | the four `zero-copy-*` scenarios as root | `uring_zc`: the chunk-spanning fallback, eviction while a read is in flight, `--cache-verify always` turning it off | Linux 7.3+ with buffer pools, root; SKIPs loudly elsewhere. CI: a self-hosted `fuse-uring-zc` runner. See "FUSE zero-copy reads: the 7.3 lane" |

Passthrough has its own scenarios (`passthrough-*`, `CAP_SYS_ADMIN` and Linux
6.9+, SKIP loudly otherwise; "FUSE passthrough (plan 38 Z3)"). pjdfstest has
been run on `dev_fuse`, `uring` and `uring_zc` with no exception added;
`docs/plans/v1/PROGRESS.md` "Plan 38 — close-out" has the tallies and the
measured numbers per transport.

## Read-path cost gate: `make read-cpu-gate` (plan 38 §6)

`tests/read-cpu-gate.sh` measures what the **daemon spends** to serve
reads, not how fast it serves them: **CPU seconds per GiB** and **peak
RSS**, sampled from `/proc/<pid>/stat` (utime + stime) and
`/proc/<pid>/status` (`VmHWM`, reset per lane via `clear_refs` where the
kernel allows it) around each fio window. `make perf-gate` covers rates;
this covers cost, because plan 38's changes (verify-once, io_uring,
zero-copy, passthrough) are about serving the same bytes for less CPU and
less RAM.

It needs **fio**, **Linux** and **no root**: a missing fio SKIPs loudly and
exits 0, as CONVENTIONS.md allows for the fio lanes, and so does another
OS (the sampling is `/proc/<pid>/stat`, `/proc/<pid>/status` and
`clear_refs`). There is no `drop_caches` here — "cold" is a fresh mount
whose disk cache directory was emptied (the startup scan rebuilds the empty
accounting), which is also the only shape that exercises the fetch path.

| Lane | What it isolates |
|---|---|
| `cold-seq-1m` | buffered 1 MiB sequential read of a 512 MiB file over an **empty disk cache**: the fetch path (S3 GET, decode, spill, commit, admission) |
| `warm-disk-seq-1m` | the same read on a fresh mount over a **full disk cache**: `get_disk`, with an empty memory tier and no cached FUSE pages — the lane the verify-once change (plan 38 §2.3) shows up in |
| `warm-mem-seq-1m` | the same file again with **O_DIRECT**, so every read reaches the daemon and is served from the chunk memory cache |
| `rand-4k-dio` | 4 KiB random reads, O_DIRECT, 8 jobs, 15 s — the per-request cost, closest to plan 38's `rand4k-8j-dio` cell |
| `smallfiles` | 4096 × 64 KiB files read sequentially over an empty disk cache: the per-open cost |

One JSON line per lane per repeat goes to `$READ_CPU_OUT` (bandwidth,
IOPS, clat p50/p99, daemon CPU, CPU-s/GiB, RSS, peak RSS, wall time, the
`CONSTELLATION_FUSE_TRANSPORT` the lane was *asked* for, and the
`negotiated` transport `node.status` reports for the mount — `auto` is a
request, and a leg that fell back to `dev_fuse` says so in its own
numbers instead of being taken on trust). The median of
`READ_CPU_REPEATS` (3) is compared with `tests/read-cpu-baseline.json`
and fails only on a **large** regression — 4× the baseline's CPU per GiB,
1.5× its peak RSS, plus a small absolute slack. The spread is the reason:
the committed baseline was taken on an otherwise idle 32-CPU host, and
the same tree on the same host under another build's load measured 2.9×
the baseline's CPU per GiB on `smallfiles` and 1.5× on
`warm-disk-seq-1m`, while peak RSS over the same runs moved by under 5%.
**Peak RSS is the reliable half of this gate and CPU per GiB the noisy
one.** The regressions it is for — every read hashing again, every fetch
reloaded from disk, a buffer pool leaked per mount — are multiples, not
margins. The numbers are
host-specific: `READ_CPU_BLESS=1 tests/read-cpu-gate.sh` rewrites the
baseline (the first run on a machine with no baseline file does it
automatically). `bench/fuse-read-path/RESULTS.md` is the **reference** the
floors were chosen against, never a target to hold — it measured a
minimal libfuse filesystem, not Constellation.

`READ_CPU_LANES` picks a subset, and a subset measures what the full run
measures: a warm lane selected without the lane that fills the tier it
reads from gets an unmeasured warm-up pass first, so
`READ_CPU_LANES="warm-disk-seq-1m"` is still a warm number (and still a
blessable one).

**In CI the lane records, it does not gate.** The nightly `performance`
job runs it with a baseline path of its own that does not exist, so the
script creates it from that run and passes; the numbers and the baseline go
to the `performance-logs` artifact. The reason is that the committed
`tests/read-cpu-baseline.json` belongs to one developer host and a shared
runner's CPU per GiB is neither comparable to it nor stable enough to gate
on — what the nightly run buys is that the lane cannot rot unnoticed.
Gating against the committed baseline is operator-run on a stable host. The
ring legs of the nightly `transport-matrix` job are the exception: each leg
compares with its own baseline, created by the leg's first run on the runner
(see "The ring legs in CI").

## FUSE transport matrix (plan 38 §6)

Constellation serves a Linux mount over one of two transports, chosen at
mount time and fixed for the connection's life. Linux builds of the
`constellation` binary carry the FUSE-over-io_uring transport (the
`io-uring` cargo feature, on by default for Linux since plan 38 Z2c), so
which one a mount gets is decided at runtime by the policy and the host:

| `CONSTELLATION_FUSE_TRANSPORT` / `--fuse-transport` | what a mount gets |
|---|---|
| `auto` (**the default**; `dev-fuse` under `CONSTELLATION_PROFILE=mobile`) | plan 38 §2.4's ladder — FUSE-over-io_uring when the kernel is 6.14+ with `fuse.enable_uring=Y` and the sandbox permits `io_uring_setup(2)`; `/dev/fuse` otherwise, logged once and reported in `node.status`. **A mount with cluster locks** (`--locks cluster`, the default with P2P — so almost every harness mount) **takes the ladder too** (decided 2026-10-05), on a deeper queue (32): a contended blocking lock wait past a queue's budget (`depth - 1` waiters per CPU) is answered `ENOLCK` and counted in `lock_wait_downgrades` |
| `dev-fuse` | `read(2)`/`writev(2)` on `/dev/fuse`: every kernel, every platform |

What a mount *negotiated* is in `node.status`'s per-mount `transport`
field (`dev_fuse` / `uring` / `uring_zc`) and in the daemon's log
(`FUSE transport`, one line per mount, `(fell back)` with the reason when it
asked for the ring and did not get it), so an `auto` mount that fell back is
visible rather than assumed. Mounts that can be handed to another process
image — a `view.mount` on a descriptor somebody else opened (plan 37's CSI
pods), and anything `daemon --upgrade` resumes — are `dev_fuse` whatever
the knob says (§3(e): a ring session cannot be detached at all; the
constructor that builds their `MountOptions` takes a `HandoverCapable`
marker and pins it; `node_runtime::mount_options_for` and
`handover::handover_options` are the two call sites, each with a test).

`tests/transport-matrix.sh` (`make transport-matrix`) runs the read-path
harness scenarios once per policy, so a transport-specific regression
fails one leg instead of everything:

```bash
tests/transport-matrix.sh                              # dev-fuse, auto
TRANSPORTS="dev-fuse" tests/transport-matrix.sh        # one leg
SCENARIOS="cold-cache readahead" tests/transport-matrix.sh
SCENARIOS=all tests/transport-matrix.sh                # the full matrix per leg
SCENARIOS=all HARNESS_ARGS="--shard 1/2" tests/transport-matrix.sh
READ_CPU_GATE=1 tests/transport-matrix.sh              # + the cost gate per leg
make harness-transport-matrix                          # = SCENARIOS=all
```

Each leg exports `CONSTELLATION_FUSE_TRANSPORT`, writes
`target/transport-matrix/<leg>.json`, and ends with a **census**: every
daemon the harness started records its mounts' `FUSE transport` lines in
`target/transport-matrix/<leg>.census.tsv` (`scenario client transport
reason`, via `CONSTELLATION_HARNESS_TRANSPORT_CENSUS`), and the script
prints how many mounts got each transport and why the rest fell back. That
is how a leg says what it actually covered: on a ring host the `auto`
leg puts the matrix on the ring (handover-capable mounts excepted),
on any other host it is a fallback leg. **No leg ever skips.**

`CONSTELLATION_HARNESS_DAEMON_CENSUS=<file>` (any `harness run`, off by
default) is the census's counterpart for what the census cannot see from a
log: just before a client's daemon is unmounted or killed, the harness reads
its `node.status` and `/proc/<pid>/stat` and appends `scenario client when
transports depths lock_wait_downgrades_total cpu_s` (`when` is `unmount`,
`kill9` or `drop`). Summed per scenario it says whether the ring's lock-wait
budget ever answered a workload's blocking lock non-blocking, and what the
daemons cost in CPU (how the 2026-10-05 cluster-lock decision was measured,
PROGRESS "cluster-lock-ring-auto"). A frozen daemon (`SIGSTOP`) records
nothing; the status call costs up to 2 s before such a kill.

On a kernel below 6.14, with `fuse.enable_uring=N`, or under a seccomp
profile that denies `io_uring_setup`, the `auto` leg runs as a
*fallback* leg, and still has to pass — that is the ladder's own promise,
and the one property the lane can check on every host. On a host that
**does** grant the ring (`fuse.enable_uring=Y`, `kernel.io_uring_disabled=0`)
a fallback is a failure: the script exports
`CONSTELLATION_FUSE_EXPECT_URING=1`, always runs `transport-detach-refused`,
and that scenario fails if its mount negotiated `dev_fuse`.
`EXPECT_URING=0|1` overrides the detection.

The `transport-detach-refused` scenario is in the default list. It asks for
`auto` itself (so it asks the same question on every leg; its daemon has
cluster locks, which `auto` puts on the ring since 2026-10-05) and is **one
scenario with two expected outcomes**, keyed on
what it negotiated: on a ring session `daemon --upgrade` must be refused
with an error naming the transport, losing no request and leaving the
mount serving under the same pid and generation; on a session that fell
back to `dev_fuse` the handover must succeed, the fallback must be in
`node.status` (`last_fallback.reason` one of the fixed names,
`transport_fallbacks` summing to exactly 1), and the resumed mount must
report the **same** reason as before (a resumed session is classified by
the build and kernel rungs first; `handover_capable` only where the ring
would otherwise have been granted). Either way a writer, a creator and a
reader run throughout and every byte they wrote must be there afterwards,
before and after a remount.

### Running the ring legs: `fuse.enable_uring=Y`

The `auto` leg only exercises the ring on a 6.14+ kernel with
the fuse module's `enable_uring` parameter on; anywhere else they are
fallback legs (still required to pass). To get a host that grants it:

```bash
cat /sys/module/fuse/parameters/enable_uring        # want Y
echo Y | sudo tee /sys/module/fuse/parameters/enable_uring   # runtime, until reboot
# or persistently: fuse.enable_uring=1 on the kernel command line,
# or `options fuse enable_uring=1` in /etc/modprobe.d/fuse.conf
cat /proc/sys/kernel/io_uring_disabled               # want 0
```

A dev host whose own kernel is older (or that may not flip the parameter)
runs the legs in a **KVM guest** with a 6.14+ kernel — e.g. a Fedora 43 or
Ubuntu 26.04 cloud image booted with `fuse.enable_uring=1` on its command
line, with docker, fuse3 and fio installed and the worktree synced in:

```bash
# in the guest, from the synced worktree (CARGO_TARGET_DIR unset)
cargo build --release -p constellation -p constellation-harness -p constellation-chaos
TRANSPORTS="dev-fuse auto" SCENARIOS=all tests/transport-matrix.sh
make compliance-ring                                  # pjdfstest on the ring
READ_CPU_GATE=1 TRANSPORTS="dev-fuse auto" SCENARIOS=fio-latency tests/transport-matrix.sh
```

(The project's own lane uses a `vm-run $RING_BOX <command>` wrapper that
rsyncs the worktree into such a guest and runs the command there.)

### The ring legs in CI

`ci.yml`'s `transport-dev-fuse` job runs on every push: the smoke test on
the default (`auto`, a fallback on a hosted runner, whose `last_fallback`
the smoke test checks) and on `dev-fuse`, then the matrix's `dev-fuse` leg.
`nightly.yml`'s `transport-matrix` job runs **every leg over the full
matrix**, pjdfstest per transport (`compliance` with `dev-fuse`,
`compliance-ring`) and the cost gate per leg, on a **self-managed runner**
labelled `fuse-uring` (`runs-on: [self-hosted, linux, fuse-uring]`): kernel
6.14+, `fuse.enable_uring=Y`, docker, fuse3, fio, python3 (the cost gate),
util-linux's `taskset` (`transport-lock-wait-budget`) and passwordless sudo.
Its first step fails if the runner does not actually grant the ring, so a
mislabelled runner cannot turn the ring legs into a second fallback run. The
job only runs when the repository variable `FUSE_URING_RUNNER` is `true`
(set it once such a runner is registered); otherwise it is skipped at once
and the nightly `summary` reports it `skipped`. The cost gate compares each
leg with its own baseline (`read-cpu-uring-runner-baseline-<leg>.json`,
created — blessed — by the leg's first run on a fresh checkout and uploaded
with the artifacts), never one transport's numbers with another's.

### Cluster locks on the ring (plan 38 Z2c, decided 2026-10-05)

| scenario | what it checks | runs on |
|---|---|---|
| `transport-cluster-locks-auto` | `auto` puts a cluster-lock mount on the ring at depth 32 (no fallback, no lock-wait downgrade, one `FUSE transport` line) and it serves; an explicit `CONSTELLATION_FUSE_URING_QUEUE_DEPTH=16` wins; `--locks local` gets depth 8; `uring` is the same as `auto`; `daemon --upgrade` of the `auto` mount is refused on the ring (naming the transport, the mount keeps serving) and served on a fallback (the resumed mount keeps its first rung). Off a ring host, every leg is `dev_fuse` and names a rung other than the locks | every host |
| `transport-lock-wait-budget` | **real kernel**: a cluster-lock mount on the ring under `auto`, `depth + 3` processes pinned to one CPU (`taskset`) blocking in `F_SETLKW` while a process on the same CPU holds the lock. `depth - 1` wait, the rest get `ENOLCK` at once, a `stat` from that CPU is served, the holder's `write` and unlock go through, every waiter that waited is granted, and `lock_wait_downgrades` (per mount and process-wide) equals the refusals. At depth 4 and at the shipped 32 | ring hosts (`fuse-uring`, `taskset`) |
| `transport-lock-grace` | **real kernel**, plan 43 F-b: three nodes on the ring at queue depth 4 (budget: three lock waits per CPU's queue); the holder is killed with a lock held, and inside the successor's lock grace two `F_SETLKW` and one non-blocking `F_SETLK` on free files, pinned to one CPU of another node, take the three waits. All three are granted at the grace's end (none `ENOLCK` or `EAGAIN`, none refused: `lock_wait_downgrades`, `grace_wait_refused_ring` 0), and a read from that CPU and from another is answered meanwhile (the queue's last entry stays free) | ring hosts (`fuse-uring`, `taskset`) |
| `transport-lock-grace-queue` | **real kernel**, plan 43 F-b: `DEPTH` non-blocking `F_SETLK`s on free files pinned to one CPU inside a failover's grace at queue depth `DEPTH` (2; `CONSTELLATION_HARNESS_QUEUE_DEPTH`): `DEPTH - 1` wait and are granted at its end, the last is refused at once (`EAGAIN`, as before F-b, counted in `grace_wait_refused_ring`), and a `cat` from that CPU, once the first attempts are over, is answered within seconds, not at the grace's end (the review measured 9.95 s with every entry held, at depths 2 and 4) | ring hosts (`fuse-uring`, `taskset`) |

### Every downgrade, injected (plan 38 Z2a)

Each rung of §2.4's ladder has a scenario that refuses it for real and
requires the same three things: the mount comes up and serves a seeded
workload on `dev_fuse`, and the downgrade is logged **exactly once** over the
daemon's whole life (a busy mount must not log a fallback per request).

| scenario | the refusal | runs on |
|---|---|---|
| `transport-refused-registration` | the kernel refuses the queues' `REGISTER` *after* the `FUSE_INIT` reply committed the connection to rings (`CONSTELLATION_FUSE_URING_FAULT=malformed-register`: one iovec instead of two, the kernel's own `EINVAL`). Such a connection can neither be served nor moved back to `/dev/fuse` (Z0a), so fuser's constructor fails with `RegistrationRefused` and the frontend **mounts again** over `/dev/fuse` | ring hosts (`fuse-uring`) |
| `transport-seccomp-denied` | `io_uring_setup(2)` refused with `EPERM` by a seccomp filter on the daemon (plan 37's container case) | **every host**: elsewhere the ladder stops at an earlier rung (the kernel, the build), which must be logged once just the same |
| `transport-enomem-ring` | the ring's buffer reservation refused: `RLIMIT_AS` set to what the daemon measurably needs on `/dev/fuse` plus a margin far below the ring's reservation (deepened to 64 per queue), zero-copy off → `dev_fuse`, logged once. Second round where the daemon gets `uring_zc` (root on 7.3+; skipped with the reason elsewhere): zero-copy `auto`, the limit placed between the ring's entries and its buffer pools → the mount comes up on plain `uring`, no fallback recorded, the pools' `ENOMEM` logged once | ring hosts |
| `transport-abort-while-armed` | a fusectl `abort` of a ring session with every entry armed and a reader running: the reader fails at once (`ENOTCONN`), the daemon unwinds and exits 0, nothing leaks, the mountpoint takes a fresh ring mount (`FuseAbort` holds on the ring) | ring hosts |

The ring-only ones first mount *without* the fault and require `uring`, so
the fallback they then see is the fault's. Their `requires` entry
`fuse-uring` is not a binary: the harness checks `fuse.enable_uring=Y`,
`kernel.io_uring_disabled=0`, a real `io_uring_setup(2)` probe, and that the
`constellation` under test was built with the feature (`constellation daemon
--fuse-transports`), and skips naming whichever is missing.

The seccomp filter needs `no_new_privs`, which makes `execve` ignore the
set-uid bit of `fusermount3` — an unprivileged daemon could no longer
mount. The harness therefore gives the sandboxed daemon a `fusermount3`
(`FUSERMOUNT_PATH`) that is the harness binary under another name: it hands
its arguments and fuser's `_FUSE_COMMFD` socket to a broker thread in the
unsandboxed harness, which runs the real `fusermount3`; the mount is the
ordinary host-visible one (`crates/harness/src/sandbox.rs`).

Every one of them also requires `node.status` to say why: the mount's
`last_fallback.reason` is one of the fixed names (`no_io_uring_feature`,
`kernel_not_offered`, `handover_capable`, `ring_setup_failed`; plan 38 Z2c's
`cluster_locks` was removed on 2026-10-05) and `fuse.transport_fallbacks`
counts exactly that one fallback. They ask for `auto`, which puts the
harness's cluster-lock mounts on the ring.
The kernel-below-6.14 rung cannot be provoked on a ring host; it is covered
by `frontend-fuse`'s `stats::an_init_without_the_ring_bit_is_kernel_not_offered`,
which feeds the classification a negotiated `FUSE_INIT` without the ring
bit.

`s3-cut-one-node` is in the lane's default list as the regression guard for
Z1b's ring-leg finding (a blocked flush stalling unrelated requests on its
ring): Z2a's gate is seeds 1-8 on the ring.

### pjdfstest on both transports

POSIX compliance is gated per transport (plan 38 §6), still 8798/8798
with no exceptions:

```bash
docker compose --profile test run --rm compliance          # auto (dev_fuse: the default seccomp denies the ring)
docker compose --profile test run --rm -e CONSTELLATION_FUSE_TRANSPORT=dev-fuse compliance
make compliance-ring                                     # the ladder, seccomp unconfined
```

`compliance-ring` is a separate compose service (same image: the binary
carries the ring) because the ring needs one thing the default suite
container does not have: `seccomp:unconfined`. Docker's default seccomp
profile blocks `io_uring_setup(2)` outright, and a blocked setup leaves
nothing in sysfs to see — the mount would quietly fall back and the lane
would pass while testing nothing (plan 38 §8). The relaxation is on that
service only; `smoke`/`compliance`/`stress` keep running under an ordinary
container profile on purpose. It asks for the default `auto` ladder
since 2026-10-05 (before, `auto` kept the suite's cluster-lock mount on
`/dev/fuse`).

Each run prints the transport it actually negotiated before it starts
(`FUSE transport: uring (asked for auto)`), read back from `node.status`:
the policy is a request, and a run that fell back would otherwise be
mistaken for ring coverage. On a 6.14+ `enable_uring=Y` host the
`compliance-ring` lane is 8798/8798 over the ring; on an older kernel it is
8798/8798 over `/dev/fuse`, and says so.

### Where the ring is tested without a kernel

[replicix/fuser](https://github.com/replicix/fuser)'s own suite carries the transport's unit coverage
(`cargo test --lib --features io-uring` in its checkout):
the entry state machine (including a fetch *held* by an offload thread:
replies stashed until its dispatch ends, a write's bytes borrowed from the
entry's payload buffer), the staging layout against the ABI, the reply
paths, and — without any io_uring at all, over an entry in an ordinary
private mapping — that the *same* request bytes dispatched over
`/dev/fuse` and over a ring entry produce **byte-identical** replies
(`transport_parity_is_byte_for_byte`). The real-kernel ring tests mount a
real kernel mount and skip loudly on a `fuse.enable_uring=N` host; the
fork's `fuse_over_io_uring_tests_ran` guard fails if the kernel advertises
the flag while they skipped, so a silently-never-exercised ring cannot pass
as green.

`crates/frontend-fuse/tests/wire_uring.rs` (feature `io-uring`) is the
adapter-level counterpart over `MockVfs` (plan 38 §6): fuser's
`InMemoryRingKernel` stands in for the kernel's half of the ring at the
ring's own io_uring (`RingIo`), decoding the very SQEs a ring thread pushes
(`REGISTER`, `COMMIT_AND_FETCH`, the wake poll) and scattering each request
into a registered entry as the kernel does, so the whole session — ring
threads, offload threads, `FuseFs`, the responders — runs unmodified with
no io_uring, mount or root. It proves the same requests give byte-identical
replies and identical `Vfs` calls on both transports (reads of one segment
and of several, short and empty reads, writes, opens, getattrs, lookups,
the close path), that a cold read answered from a foreign thread
completes, which thread each op runs on, that a blocked flush does not
stall a `stat` queued on the same ring queue, that blocking lock waits
never take a queue's last entry (the second of two `F_SETLKW` waiters on a
depth-2 queue is answered `ENOLCK`, and the lock holder's `write` and
unlock still go through — without the budget that queue deadlocks — and
the downgrade reaches `Config::io_uring_lock_wait_downgrades` exactly once),
and that a refused registration fails the session by name. `tests/wire.rs` stays the
`/dev/fuse` socket-pair suite.

## FUSE passthrough (plan 38 Z3)

A Linux mount whose daemon holds `CAP_SYS_ADMIN`, on a kernel that offers
`FUSE_PASSTHROUGH` (6.9+, `CONFIG_FUSE_PASSTHROUGH`), answers a read-only
open of a single-chunk, cached, verified file with the chunk file itself
(`FOPEN_PASSTHROUGH`); the kernel serves its reads. By default only a
read-only mount (a snapshot view) asks for it; a writable mount needs
`CONSTELLATION_FUSE_PASSTHROUGH=1`, which every scenario below but
`passthrough-default-by-mount-mode` sets on its clients, together with
`CONSTELLATION_CHUNK_MEMCACHE_BYTES=0`: a chunk held in the daemon's memory
tier is never handed to the kernel (plan 38 Z3c), and the scenarios' own
reads would put their chunks there. Unprivileged runs never
get it (`node.status` `fuse.mounts[].passthrough.unavailable_reason =
no_cap_sys_admin`), so most lanes test the ordinary path and the
passthrough scenarios need root:

| Scenario | Asserts |
|---|---|
| `passthrough-eviction-while-open` | `fuse.mounts[].passthrough.opens` and `cache.open_pins` equal the open-descriptor count (1, 2, 1); the cache filled 3× past its budget and pruned to zero keeps the held chunk; after the close it is evicted |
| `passthrough-remote-write-cto` | two nodes: A's passthrough handle keeps the bytes it was opened on after B rewrites the file; a fresh open on A sees B's bytes even with the old handle open; after the close a new open is passthrough on the new chunk; no passthrough read reaches A's daemon |
| `passthrough-local-writer` | one mount: a read-write open of a passthrough-open file is `ETXTBSY` (`refused_opens`); a write-only open is served and every later open sees its write; the earlier passthrough handle keeps its bytes until closed |
| `passthrough-odirect` | an `O_DIRECT` read of a passthrough-open file fetches every byte from the cache's block device although the page cache is warm (`/proc/thread-self/io` `read_bytes`), and neither it nor a buffered read reaches the daemon. Its work dir is under `CONSTELLATION_HARNESS_DISK_DIR` (default `/var/tmp`), which must not be tmpfs |
| `passthrough-handover` | a passthrough handle held across `daemon --upgrade`: the new image counts it and holds its pin (a prune keeps the chunk), a new open of the file shares the handed-over backing id, the close releases both |
| `passthrough-disabled-by-verify-always` | `--cache-verify always`: `enabled = false`, reason `cache_verify_always`, no pin, every read reaches the daemon — privileged or not (it requires nothing) |
| `passthrough-default-by-mount-mode` | without the opt-in: a writable mount reports reason `writable_mount`, holds no passthrough handle and serves a read-write open beside a reader; a read-only mount of a snapshot of the same file negotiates passthrough (no reason); with the daemon's memory tier on (the default) the verifying first read admits the chunk to memory and the next open is **not** passthrough (a chunk held in memory never is, plan 38 Z3c), and on a second snapshot mount with `CONSTELLATION_CHUNK_MEMCACHE_BYTES=0` it serves the frozen file by passthrough: the first open after the new daemon's start is ordinary (its read verifies the chunk the daemon found on disk), the next is counted and pinned (`(opens, open_pins) = (1, 1)`, `opens_total` ≥ 1), reads byte-exact with neither the `read` series nor `cache.memory_misses` moving, a read-write open beside it is `EROFS` and leaves the counts alone, and the close releases the pin |
| `passthrough-on-every-transport` | plan 38 Z2c with Z3b/Z3c: one read-only snapshot mount per policy (`dev-fuse`, `auto`). Before any open, the mount reports the transport and fallback the ladder gives it (`dev-fuse`: `dev_fuse`, no fallback; `auto`: the ring on a ring host, and elsewhere a fallback naming an earlier rung, counted once). Then passthrough serves a verified chunk's open on that transport: counted and pinned `(1, 1)`, byte-exact, no read reaching the daemon, released at the close |

All but `passthrough-disabled-by-verify-always` `require` `CAP_SYS_ADMIN` and `linux>=6.9` — `requires`
entries that name a host capability rather than a binary
(`suites::missing`) — and SKIP loudly without them (`requires CAP_SYS_ADMIN
(run the harness as root)`). With both present a mount that does not get
passthrough is a failure carrying its reason, not a skip. The kernel
refuses a backing file on a stacked filesystem (`ELOOP`), so the harness's
`TMPDIR` must not be overlayfs (the scenarios check and say so).

```bash
sudo env HOME=/var/tmp/harness-home PATH=$PATH CONSTELLATION_HARNESS_DOCKER_PREFIX=me-root \
    target/release/harness run passthrough-eviction-while-open passthrough-remote-write-cto \
    passthrough-local-writer passthrough-odirect passthrough-handover \
    passthrough-disabled-by-verify-always passthrough-default-by-mount-mode
```

(Root and an unprivileged user cannot share a docker prefix: the prefix's
lock file in `/tmp` is created by whoever runs first.)

`crates/frontend-fuse/tests/wire.rs` covers the reply encoding without a
kernel: an `Opened` with a backing on a session whose fake kernel offered
`FUSE_PASSTHROUGH` is answered `FOPEN_PASSTHROUGH` with the backing id (the
ioctls faked through `FuseFs::with_passthrough_ops`), later opens of the
inode reuse it or are answered `FOPEN_PASSTHROUGH | FOPEN_DIRECT_IO`, a
read-write one is the view's own errno when the view refuses it and
`ETXTBSY` (the view's handle released again) when it does not, the id is
closed exactly once at the last
release, and an ordinary handle or a failed registration falls back to the
plain reply. `crates/frontend-fuse/src/passthrough.rs`'s unit tests cover
the per-inode table (the kernel's one-I/O-mode-per-inode rule) and its
handover round trip; the engine's `view::passthrough_tests` cover
eligibility, the write-intent refusal, the pins and their re-pinning
across a handover, plus the session's one-time probe registration
(`backing_open` when the kernel refuses it). `CONSTELLATION_FUSE_PASSTHROUGH=0`
turns it off for a whole run, read-only mounts included (the passthrough
scenarios set `1` on their own clients, except the default-mode one).

## FUSE zero-copy reads: the 7.3 lane (plan 38 Z4)

A mount that asks for zero-copy queues (`CONSTELLATION_FUSE_URING_ZERO_COPY=auto`;
opt-in since Z4b's measurements, `docs/reference/configuration.md`) and gets
the ring with them (`uring_zc`: kernel 7.3+, whose `FUSE_INIT` offers
io_uring buffer pools, and a daemon with `CAP_SYS_ADMIN` in the initial user
namespace) marks read-only opens of files of at least
`CONSTELLATION_FUSE_ZERO_COPY_MIN_READ` (512 KiB) for zero-copy, and answers
each of their reads of at least that size that lies inside **one** verified
chunk resident on disk with that chunk file: the
ring's thread issues one `READ_FIXED` from it into the reader's pages, and
`fuse.mounts[].zero_copy_reads` / `constellation_fuse_zero_copy_reads_total`
count it. A read crossing a chunk boundary (or a smaller one, of a chunk
not cached, or of a file with local writes pending) is
answered from the memory cache as on `uring`, on the same mount. **Run this
lane in the Rawhide guest** (or any host booted into 7.3+ with
`fuse.enable_uring=Y`), as root:

| Scenario | Asserts |
|---|---|
| `zero-copy-single-chunk` | on a `uring_zc` mount (anything else on this host is a failure with the reason logged), a 3-chunk + tail file read buffered: every data-carrying daemon read is zero-copy (all but at most two); `O_DIRECT` `pread`s in the first chunk, the middle of the third and the 12 345-byte tail are each exactly one daemon read and one zero-copy read; a one-page `O_DIRECT` read (below the scenario's threshold) is one daemon read and no zero-copy read; bytes exact |
| `zero-copy-chunk-spanning-fallback` | one 8 KiB `O_DIRECT` read straddling the 1 MiB chunk boundary (`CHUNK - 4096`): one daemon read, zero-copy count unchanged, bytes exact; the same handle's next read inside chunk 1 is zero-copy again |
| `zero-copy-eviction-while-inflight` | a reader issuing `O_DIRECT` zero-copy reads of one chunk (1 ms apart) while the 8 MiB cache is overfilled and pruned to nothing, twice: the chunk stays, `cache.open_pins` stays 1, every read byte-exact and counted; after the close the pin goes, a prune evicts the chunk and the file reads again |
| `zero-copy-disabled-by-verify-always` | `--cache-verify always` on the same host: plain `uring` (no fallback recorded), passthrough off with reason `cache_verify_always`, buffered and `O_DIRECT` reads count no zero-copy read while `cache.memory_hits` moves |

All four `require` `fuse-uring-zc` (`suites::FUSE_URING_ZERO_COPY`: the ring
requirement, `CAP_SYS_ADMIN`, Linux >= 7.3) and SKIP loudly elsewhere
(`requires CAP_SYS_ADMIN for io_uring zero-copy (run the harness as root)`,
`requires Linux >= 7.3 for io_uring zero-copy (this is …)`). They mount with
`CONSTELLATION_FUSE_TRANSPORT=auto`, `CONSTELLATION_FUSE_URING_ZERO_COPY=auto`,
`CONSTELLATION_FUSE_ZERO_COPY_MIN_READ=8192` and `--locks local`, whatever the
harness's environment says; the memory tier does not matter (a chunk it
holds is read zero-copy as well). A 7.3+ kernel that does not offer buffer
pools makes them fail with the logged reason rather than SKIP: the
requirement is checked before any mount, and the offer is only seen in
`FUSE_INIT`, so a silent non-engagement is a visible failure.

```bash
sudo env HOME=/root PATH=$PATH TMPDIR=/var/tmp CONSTELLATION_HARNESS_DOCKER_PREFIX=me-root \
    target/release/harness run zero-copy-single-chunk zero-copy-chunk-spanning-fallback \
    zero-copy-eviction-while-inflight zero-copy-disabled-by-verify-always
```

In CI this is `nightly.yml`'s `zero-copy-7-3` job, on a self-hosted runner
labelled `fuse-uring-zc` (enabled by the repository variable
`FUSE_URING_ZC_RUNNER`): the four scenarios, the whole matrix as root with
zero-copy queues asked for (the default transport policy), the read-cost gate
on `dev-fuse`, `auto` (zero-copy off: `uring`) and `uring_zc`, its read-size lanes
(`tests/read-cpu-gate.sh --size-lanes`: `uring` against `uring_zc` with every
read zero-copy, the threshold's measurement), and `make compliance-ring`,
which asks for zero-copy queues and negotiates `uring_zc` in the privileged
suite container (its first line says so; the job checks). The job runs it with
`CONSTELLATION_FUSE_ZERO_COPY_MIN_READ=0`: pjdfstest's files and reads are far
below the default 512 KiB threshold, so without it almost no open would be
marked and the 8798 would say little about zero-copy reads. The job hands
the workspace back to the runner user at the end (root wrote into it).

Without a kernel: `crates/frontend-fuse/tests/wire_uring.rs`'s
`a_zero_copy_read_is_one_read_fixed_and_the_same_bytes_on_every_leg` (an
`Opened { zero_copy: true }` is answered with `FOPEN_IO_URING_ZERO_COPY`; a
`ReadData::zero_copy` read is one `READ_FIXED` from the file on the in-memory
7.3 kernel and counted, the same bytes by `pread` uncounted on `/dev/fuse`
and plain `uring`), and the engine's `view::zero_copy_tests` (which opens are
marked, the one-slice/verified/no-overlay rule, the threshold (a chunk
held in memory is read zero-copy too), small files left unmarked, the chunk-spanning fallback,
`--cache-verify always`, the pin held by an in-flight read past its handle's
release, the four open chunk files per handle, a chunk dropped as corrupt
and fetched again never served from the unlinked file); a frozen snapshot
file's zero-copy reads are in `view::passthrough_tests`
(`a_frozen_multi_chunk_file_reads_zero_copy`).

## Directory listing and `READDIRPLUS` (plan 40)

What listing a directory costs, and that a listing in progress stays exact
whatever happens to the directory meanwhile, is tested at four levels. None
needs a kernel mount.

| Level | Where | What it proves |
|---|---|---|
| Listing engine | `crates/engine/src/view/{listing,cookie,plus}_tests.rs`, `vfs_tests.rs` | cookies are keyed hashes of names and stable across views and nodes; a page reads O(page) dentries (`a_full_listing_reads_each_dentry_o1_times`, with the n²/page cost of the old code as its fail-before); a resume from any cookie of a recent page hits the cache; a cold resume never skips a name; an open directory's pages are pinned and released with the handle; plus entries are what `lookup` answers |
| Wire | `crates/frontend-fuse/tests/wire.rs` (`cargo test -p constellation-frontend-fuse --test wire plus`) | `FUSE_INIT` negotiation per knob, the `READDIRPLUS` record encoding, name-only entries, references taken once per entry the buffer took and only on success, balanced by `FORGET`, marks for the attribute races (W3b), A3 arming, a pid-0 lister past the mark table, a resumed session with the knob off; and the counters below |
| Conformance kit | `crates/vfs/src/conformance/{readdir,confinement}.rs`, run on `MockVfs` and the engine view | `plus_entries_are_what_lookup_answers`, `a_plus_entry_is_a_reference`, `plus_of_a_subtree_view_stays_confined` |
| Status | `crates/engine/src/control/ops.rs`, `crates/control/src/web.rs`, `crates/control/src/schema.rs` | a listing moves each `node.status` `readdir` counter (`the_listing_counters_and_unlinked_refs_reach_node_status`), a mount's `unlinked_refs` follows unlinks and `FORGET`s, every counter has its `/metrics` series, the control schema is current (`CONSTELLATION_BLESS=1 cargo test -p constellation-control schema` regenerates it) |

The counters are the way a system test asserts that plus was really used:
`fuse.mounts[].readdirplus_entries` rose, `readdirplus_name_only_why` says
why entries did not carry attributes, `readdir.cold_scans` and
`readdir.lost_cookies` stay 0 for a sequential or deleting lister, and
`readdir.pinned_dirs` is above 0 while a directory is open and 0 after
(reference: [configuration](../../reference/configuration.md), "Listing and
`READDIRPLUS` in the status"). `fuse.mounts[].unlinked_refs` returns to 0
once the kernel has let go of what a listing found and something unlinked.

The system scenarios of plan 40 §7 are harness scenarios that read these
counters (`crates/harness/src/scenarios/{readdirplus,readdir_pins}.rs`). Each
runs on `CONSTELLATION_FUSE_TRANSPORT=dev-fuse` and `=auto`
(`readdirplus-handover` pins `/dev/fuse`, as every handover scenario does):

| Scenario | What it shows |
|---|---|
| `readdirplus-attrs-match` | two nodes; one changes a 2,000-entry directory in seeded batches (chmod, utimes, truncate, append, rename, replace, unlink, link), the other loops `ls -l` and `find -ls`; after each batch its `ls -l` equals the oracle. Sizes: `READDIRPLUS_ATTRS_ENTRIES`, `_STEPS`, `_OPS` |
| `readdirplus-held-remote` | two nodes: A's kernel holds four names from lookups; B `chmod`s one, replaces one (a new inode) and renames one away and back; A's listing within the entry TTL hands the untouched and the `chmod`ed name name-only (`held`), the replaced and the renamed one with attributes, and every name then answers what B made of it. `READDIRPLUS_HELD_ATTEMPTS` (8; an attempt too slow for the TTL is made again) |
| `readdirplus-local-appender` | `O_APPEND` writers, `ls -l` listers and a `chmod`er in `--write-mode back` and `through`: no listing shows a size below what a writer completed, every record lands in order. `READDIRPLUS_APPENDER_SECS` |
| `readdirplus-orphan-forget` | the revalidation's partial `FORGET` (`forgets_partial` +1, `fstat` of an `O_PATH` descriptor answers `nlink 0`, never `ESTALE`), then descriptors of names found through `ls -l` survive `unlink`/`rmdir`, `unlinked_refs` drains once they are closed, no `holds/` key is left in the bucket |
| `readdirplus-strict` | a lone `--cto strict` sequencer hands attributes; with a second node every plus entry is name-only (`view`), and the strict visibility checks hold under `ls -l` loops (`READDIRPLUS_STRICT_ROUNDS`, default 40 alternating writes); the second node leaves and the restarted sequencer (lone, with its lease taken by a first write) hands attributes again |
| `readdirplus-handover` | `daemon --upgrade` with plus references and `ls -lR` loops (`kernel_refs` crosses, no `ESTALE`, orphans reaped), and a listing paused mid-directory whose resume name is deleted completes exactly across the upgrade with no cold scan |
| `readdir-huge-delete` | `rm -rf` of a huge directory (fts rounds) under hint-cache pressure (`CONSTELLATION_READDIR_HINT_BYTES=1MiB`, a lister of 20 filler directories) with `find -ls` beside it: nothing left, `lost_cookies` and `cold_scans` unchanged. `READDIR_HUGE_ENTRIES` (1,000,000), `READDIR_HUGE_FILLERS` (20), `READDIR_HUGE_FILLER_ENTRIES` (20,000; the plan has 200,000) |
| `readdir-seekdir-after-delete` | `telldir`/`seekdir` after deleting 90 % of a 200,000-entry directory with the stream open; then across a `kill -9` and remount (cold scan for surviving names, `ENOENT` for deleted ones). `READDIR_SEEKDIR_ENTRIES` |
| `readdir-many-open-dirs` | 5,000 streams over 100 directories, pin caps lowered: pinned bytes under the cap, RSS within caps plus hint cache, `pin_overflows` counted, every continuation exact. `READDIR_MANY_STREAMS`, `_DIRS`, `_MIN`, `_MAX` |
| `fuse-inval-storm-plus` | `fuse-inval-storm` with `ls -l` listers, after a check that a name a plus page installed is invalidated when another node removes it |
| `kernel-race-dir-version-plus`, `-rename-ctime-plus`, `-dir-version-remote-plus` (each with `-dev-fuse`) | plan 42's race 2b with the held reply a `READDIRPLUS` page (`CONSTELLATION_FAULT_DIR_GETATTR_DELAY_MS` holds a plus page after it read its entries' attributes) |

Ad hoc, an engine-level measurement of listing time is the ignored test
`view::listing_perf` (release mode; its header documents `LP_DIR`,
`LP_MODE`, `LP_SIZES`).

## Hard links (plan 45)

`hardlink-burst-single` and `hardlink-burst-two-node`
(`crates/harness/src/scenarios/hardlink.rs`; one burst, two scenarios since
2026-11-22) are the system check of plan 45's rule (a dentry carries the
attribute copy only while its inode has one name; ADR-36). Node A links one
file 8,192 times over two directories, with a `chmod` and an append at four
points on the way up, then unlinks every extra name, with a `chmod` and a
truncate at three points on the way down. In the two-node scenario B replays,
and meanwhile loops `ls -lai` and `du`; the single-node scenario has no B (its
comparisons run on A, and nothing else loads the mount while the links are
timed). At the top and at the bottom, once B has caught up: B's tree equals
A's name for name (kind, mode, owner, link count, size, inode, mtime, ctime,
content), and A's tree is what the burst should have produced (so an
equal-but-wrong pair fails); `ls -lai` prints the same text on both and `du`
is equal and counts the file once; each `meta.db` is under 64 MiB (before the
plan: 150 to 215 MB at the top, 773 MB for `stress-ng link`); `fsck` is clean;
no conflicts; and the last 1,024 links average at most 20 times the first
1,024 (the quadratic code is 40 times and more). Sizes:
`HARDLINK_BURST_LINKS` (8,192), `HARDLINK_BURST_META_MIB` (64),
`HARDLINK_BURST_RATIO` (20). The comparison and the shape check have unit
tests (`cargo test -p constellation-harness hardlink`). The xcheckfs stress
lane keeps `--link 1` in its mix.

Each scenario also bounds the time of its 8,192-link phase (the links and the
four `chmod`/append points, not the unlinks):

| scenario | quiet-box median (12 runs) | range | ceiling | variable |
|---|---|---|---|---|
| `hardlink-burst-single` | 0.60 s | 0.54 to 0.76 s | 2.5 s | `HARDLINK_BURST_SINGLE_UP_MS` |
| `hardlink-burst-two-node` | 2.70 s | 2.68 to 2.75 s | 10 s | `HARDLINK_BURST_TWO_NODE_UP_MS` |

The single-node time keeps the 0.7 s class plan 45 closed at (`ac897d7b`). The
two-node time is the ADR-50 backup round-trip cost: since peer counting
(`97f323e2`) each link waits one backup append and ack (about 140 us p50 on a
quiet box), which the single node does not pay; it is a ceiling relaxation the
user decided on 2026-11-17 (split the scenario, set the two-node target from
the measurement, ratchet it down with round-trip speedups). The ceiling is
about four times the quiet-box median, not the 2x of the range used for other
bounds here, because the scenarios also run on shared boxes: a loaded box
(load 30 of 16 cores) measured 0.7 to 1.5 s and 6.8 to 7.8 s, which pass. A
regression like the 7x of 2026-11-16 (about 4.2 s and 19 s here) fails both. The quiet-box median is the
target; when a speedup lands, re-measure (12 runs on an idle box, one release
build, `harness run <name> --seed 42`, the line printed as `8192 links in`)
and lower the constants `SINGLE_UP_MS` and `TWO_NODE_UP_MS`. The check is off
when `HARDLINK_BURST_LINKS` is not 8,192.

## Linux FUSE client races (plan 42)

Three races in the Linux kernel's FUSE client, reproduced through a real
mount by `crates/harness/src/kernel_races.rs` (workloads written after the
kernel patch package's reproducers — the patterns, not their GPL-2.0 code)
and checked by the `kernel-race-*` scenarios
(`crates/harness/src/scenarios/kernel_races.rs`). Each asserts what the
workarounds leave (plan 42 §7.2's "after" column) and prints its counts as
one `RESULT` line; a race scenario fails on a build without the workaround
that closes it, which is its fail-before. Every race row runs on the
transport ladder and again as `…-dev-fuse` (`io_uring_setup(2)` denied);
the handover rows are `/dev/fuse` only (a ring cannot be handed over).

| Scenario | Race | Workload, configuration | Passes when |
|---|---|---|---|
| `kernel-race-open` | 1 | writers `pwrite` half a page and read it back, readers fetch the other halves, a thread `open`/`close`s the file | 0 stale read-backs, some open kept the pages |
| `kernel-race-open-repair` | 1 | the same, `CONSTELLATION_FUSE_KEEP_CACHE=off` | 0 stale, repairs > 0, none late |
| `kernel-race-open-repair-delay` | 1 | the same, a worker delay before each `WRITE` (`CONSTELLATION_FAULT_FUSE_WRITE_DELAY_US=200`) | 0 stale, none late |
| `kernel-race-repair-queue` | 1 | both repair threads held up for 4 s (`CONSTELLATION_FAULT_FUSE_REPAIR_DELAY_MS`), raced writes of two other files, then a second write of each that keeps a page locked | the queued writes read back right, every write ends |
| `kernel-race-notify` | 1 | two nodes taking an `flock` in turns (every grant writes a data notification), the writer node with the worker delay | 0 stale |
| `kernel-race-notify-foreign` | guard | another node overwrites a second file the writer node reads | 0 stale, no repair after the workload's start-up (its own seven opens of the file at once may cost one) |
| `kernel-race-unseen-drop` | 1 | drops the daemon cannot see: a `posix_fadvise(DONTNEED)` loop (which on Linux 7.3 never drops a page a writer holds, so it does not reproduce race 1 by itself) and the session's own unannounced data notifications (`CONSTELLATION_FAULT_UNSEEN_DROP_MS=2`); every stale read-back is re-read through a new descriptor | no stale page survives a reopen (stale reads themselves are allowed: plan 42 R1). With `CONSTELLATION_HARNESS_NAIVE_KEEP_CACHE=1` the mount ignores the S5 mark (the naive keep-cache) and the scenario must fail: its fail-before |
| `kernel-race-cfr` | guard | `copy_file_range` of each written half beside the opener | 0 corrupt copies |
| `kernel-race-strict` | 1 | `--cto strict` with the opener | 0 stale, no open kept pages |
| `kernel-race-handover`, `-handover-keep` | 1 | the opener across two `daemon --upgrade`s, keep-cache off / on | 0 stale; with keep-cache the resumed session's first open drops |
| `kernel-race-uncommitted`, `-uncommitted-local`, `-uncommitted-lapse`, `kernel-race-discard-local` | W1 | phases of writes, every second publication failed (`CONSTELLATION_FAULT_COMMIT_FAIL`, or `lapse:` as a lapsed-grant refusal), each phase followed by two one-descriptor writes (one publication each, so one of them fails with the kernel holding its page), `--locks cluster`/`local` | every reopened page agrees with what the view answers (`O_DIRECT`) |
| `kernel-race-other-view` | W1 | a whole and a subtree mount of one node: one writes, the other reopens | 0 stale |
| `kernel-race-dir-nlink` | 2a | `mkdir`/`rmdir` against `statx` of their directories, serialized by an application rwlock (8 threads; control: `AT_STATX_FORCE_SYNC`), `CONSTELLATION_FUSE_DIR_ATTR_TTL=zero` (bounded mode's default is `entry`, plan 42 Q1) | 0 `st_nlink` mismatches |
| `kernel-race-dir-version` | 2b | a forced `statx` whose `GETATTR` the daemon holds 200 ms (`CONSTELLATION_FAULT_DIR_GETATTR_DELAY_MS`), a `mkdir` meanwhile, a plain `statx` after; with the directory TTL as configured and with it `entry` | 0 of 20 rounds stale |
| `kernel-race-rename-ctime` | 2b | the same for a renamed file's `ctime` (`CONSTELLATION_FAULT_GETATTR_DELAY_INO`) | 0 of 20 |
| `kernel-race-dir-version-remote` | guard | the `mkdir` made on another node | 0 of 20 |
| `kernel-race-dir-ttl-strict-lone` | 2a | the `dir-nlink` workload on a lone `--cto strict` node (its kernel TTL is not 0) | 0 mismatches |
| `kernel-race-probe-exit` | K6 | the daemon's unmount 0, 0.3, 1.2 and 2.5 s after its mount, while the kernel-fix probe may hold a reply of its own mount | the daemon exits within 30 s each time (on a kernel with fix 0001 an exit during the probe used to leave a zombie with two threads in `D`; a guard on kernels without it) |
| `kernel-race-repair-stall` | 1 (F10) | `CONSTELLATION_FUSE_WRITE_REPAIR=on`, `KEEP_CACHE=off`, repair bound 200 ms; 30 rounds of reading two pages then writing half a page (the tail page, left out of the repair), 30 of reading two pages then writing both whole | 0 stale; no late repair in the half-page rounds; whole pages: on a kernel with fix 0001 (probe `fixed`) a late repair per round and a median write at the bound or above half of it, without it (`not_fixed`) none late and writes under half the bound |

`CONSTELLATION_HARNESS_KERNEL_RACE_SECS` shortens the 60 s runs while
developing. The counters the scenarios read are `node.status`'s
`fuse.mounts[].kernel_cache`; one a build does not report reads as 0.

## Cross-node `flock`/`fcntl` (plan 30 M14)

`--locks cluster` (the default when P2P is on; `CONSTELLATION_LOCKS`)
makes POSIX and `flock` locks cluster-wide: per-node, per-file *grants*
leased from the file's owning sequencer, cached across local unlocks,
recalled on conflict, and fenced with `EIO` once a grant lapses. `--locks
local` is the node-local behaviour of before (and the only mode without
P2P). Knobs: `CONSTELLATION_LOCK_TTL_MS` (20000), `CONSTELLATION_LOCK_CACHE_IDLE_MS`
(30000). `constellation status` has a `locks` section (both tables'
counters).

Model: `cargo test -p constellation-model --release --test locks -- --nocapture`
(`crates/model/src/locks.rs`; counterexamples for no fencing, a grant
before expiry plus margin under drift, failover without grace, moves
that lose state, an outwaited delegate without grace; the design clean).
Plan 43 C7-F F-a0 L4: the register carries the lease's mark (`Reg::marked`),
a backup per holder (`backup_of`) and the knobs `inherit_mark`,
`release_mark_duty`, `mark_at_sealable`, each with a violating run and an
exhaustive clean one: the double seal inside a grace, the released chain
and a node's re-claim of its own released lease.
The cto model (`crates/model/src/cto.rs`) also checks the takeover floor
capped by the old holder's beats (plan 43 C7-F F-a): one representative run
is in the default suite (`fast_takeover_with_beat_cap_is_clean`, 4 M states,
~1 GB), the far-ahead/far-behind, drift and delegating-holder runs (1 GB
and 20-40 s each; the whole `cto` binary already peaks near 23 GB) are
`#[ignore]`d: `cargo test -p constellation-model --test cto -- --ignored
beat_cap --test-threads=1`. The naive cap's violating traces are cheap and
always run. All four are **capped** searches, not exhaustive.

**Exhaustive or capped.** A model test that claims a clean configuration
calls `constellation_model::exhaustive::assert_exhausted`: `is_done` alone is
also true at the state cap. The builder's `timeout` stops nothing in a
one-thread search (the default), so only the state and depth caps bound a run.
These `cto` configurations do not fit the 40 M-state cap and are searched
capped (no violation among the states visited, nothing more): the marked
double seal, `fast_takeover_floor_rate_within_the_budget`, the fast takeover
with horizon and probe, under drift and with a successor far ahead, both
`the_observed_claim_is_clean_*` and the beat cap's four. So are `backup`'s
three-node reconfiguration and three-writer commit-rule runs (30 M), which
the nightly workflow runs by name.

The workspace `Cargo.toml` builds `constellation-model` with `opt-level = 3` in
the `dev` profile, which `test` inherits: unoptimized, its searches take about
an hour. Debug assertions and overflow checks stay on.

Plan 43 C7b's models carry the claim rule as a knob (`claim_rule: ClaimRule
{ Wall, Observed }`, `crates/model/src/clk.rs`; `lease_claim` in `flex`, whose
`claim_rule` is the formation's): `Wall` is the design before C7b (a claimant's
wall against the holder's wall expiry, a fast takeover judged by that compare as
well as the permit), `Observed` the observation rule (`Observe(i)` reads the
register; a claimant waits one TTL of its own wait reading from its first read
of the register's current renewal key, and a takeover is fast by the permit
alone). Pairs, each a violating variant and its clean one: `cto` and `locks`:
`a_claimant_ahead_beyond_the_margin_violates` (`Wall`, a node ahead by a whole
lease; `a_holder_behind_beyond_the_margin_violates` its twin) against
`the_observed_claim_is_clean_with_offsets_up_to_a_ttl` and
`the_observed_claim_is_clean_with_offsets_and_rates_within_the_budget` (offsets
of a lease either way, oscillators at the budget's edge); `flex` (also
`promise_rule: PromiseRule { Expiry, Anchored }`, a promise naming the register
version it was made for, made only after the promiser's own observation of it
lasted a TTL, counted iff it names the version claimed; the S3 path only):
`expiry_promises_split_brain_beyond_the_margin` (`Expiry` + `Wall`, drift twice
the margin) and `expiry_promises_split_brain_beyond_the_margin_even_with_observed_claims`
(`Observed` claims, `Expiry` promises, offsets of a lease) against
`anchored_promises_are_clean_beyond_the_margin`. The strict reader that tails S3
past a live holder's unshipped writes (row 28) is the simulator's
(`strict-reader-ahead`): the `cto` model's log is the shipped log. Every
existing test keeps its verdict with the defaults (`Wall`, `Expiry`).

Both models also carry plan 43 C7a's clocks (`crates/model/src/clk.rs`): a
node's oscillator gains or loses `rate` ticks every `rate_period` real ticks
(`max_rate`, `explore_rates`, `init_rates`), and its honour, wait and wall
readings are taken of it (`clock_split`; `rate_budget`, the code's rho, makes
the wait reading run slow and the honour reading fast by it;
`wall_follows_rate`, an undisciplined host; `step_node`/`step_dir`, which
node steps and which way; `beat_span`, the beat cap's span filter). Each pair
below is a violating variant and its clean one, cheap (1 to 4 M states, 5 to
15 s in release, within the default suite's budgets):
`cto`: `strict_rate_{beyond,within}_the_budget`,
`fast_takeover_floor_rate_{beyond,within}_the_budget`,
`beat_cap_rate_{before_the_renewal_violates_without,with}_the_span`,
`a_delegate_stepped_back_on_{the_wall,its_honour}_clock`; `locks`:
`locks_rate_{beyond,within}_the_budget`,
`locks_holder_rate_on_an_undisciplined_host_{beyond,within}_the_budget`,
`beat_cap_rate_*`, `a_locker_stepped_back_on_the_{wall_clock,split_clocks}`
and `a_root_stepped_forward_on_the_{wall_clock,split_clocks}` (the model
counterparts of the simulator's `locks-locker-step-back` and
`locks-root-step-forward`). A staircase oscillator gains its ticks at once,
so the budget covers the rate up to a tick of rounding: the violating
variants run with margins of 0 or 1, the margins the rounding needs are
the clean ones'. The beat cap's pair is a trace over every renewal tick (the
end-to-end search is too deep): with rates, no span ends the floor (grace)
before the old holder's renewed window ends, the span does not. Margins of
the default `design` are unchanged and every existing test keeps its
verdict (the readings are all the one clock with `clock_split` off and no
rate).

Simulation: `cargo test -p constellation-authority --release` runs the
lock configurations (`locks`, `locks-partition`, `locks-skew`,
`locks-failover`, `locks-failover-backup`, `locks-faults`,
`locks-delegated`, `locks-blips`, `locks-blips-tight`) with a
mutual-exclusion ghost;
`locks-blips` (`locks_survive_s3_blips`) cuts the whole cluster from S3
for 1.5 s four times, so continuation epochs carrying the holder's lease
open and close around critical sections, with one lease PUT in ten
landing but answering a timeout (a re-claim in doubt), and requires no
lost grant, no fenced I/O and no `ENOLCK` (before the `epoch-lock-grants`
fix the first seed already broke mutual exclusion: every close dropped
the grant table). `locks-blips-tight` cuts in back-to-back pairs (300 to
900 ms apart), so some cuts start before the last epoch has closed
everywhere: as the daemon does, the sim's coordinator then forms no
epoch, and the open one goes on (`epochs_continued`; a member of an open
epoch neither proposes nor joins another). Seeds 200 and 8398 are pinned
(`locks_blips_tight_an_open_epoch_is_not_formed_over`: a second epoch
formed over the open one carried no lease, and a member took the lease
over beside the owner's hold). The one exception is a proposal from the
open epoch's carrier once it has closed (chunk epoch-liveness-gap): a
cut that begins inside the hold owner's re-claim window finds the others
still in the last epoch, and they take the carrier's fresh epoch in its
place (`epochs_superseded`), which carries the lease the close let go
again. `late-proposal`, `late-proposal-promised` and `two-proposers`
(two nodes; three with `-3`) put another proposal beside the holder's epoch
at one member, answered by the daemon's own `EpochMachine`: one the holder
had given up, after or before the activation, and the member's own. That
member then gets S3 back 30 s before the holder. Before ADR-98 every one but
`late-proposal-3` had two authorities at once
(`another_proposal_beside_an_epoch_leaves_one_authority`).
`lost-activation` (two nodes; three and four with `-3` and `-4`, the last with
two such members) loses the epoch's activation at a member, and for most of
the outage every answer to its questions (ADR-99,
`a_lost_activation_leaves_one_authority`). `let-go` (two nodes) and `let-go-3`
(three) have the holder renew its lease after its ack and release it before it
hears the activation; it then loses S3 for 3 s. In `let-go-s3-up` it keeps S3.
Before the fix 66, 66 and 21 of the first 100 seeds failed, with two
authorities, answered ops missing from the log, or ops run again
(`a_lease_released_after_the_ack_leaves_one_authority`). `renewal-out` (two
nodes; three and four with `-3` and `-4`) has the holder ack with a renewal out
that lands under the hold
(`a_renewal_that_lands_under_the_hold_leaves_one_authority`). In `taken-again`
and `kept-in-doubt` (same suffixes) the holder restarts before it hears the
activation. By then it has released the lease and gone to claim it again before
its core heard of the epoch, or it has gone to end a release in doubt with a
renewal. In `reclaim-in-doubt` and `closed-uncarried` (same suffixes) a second
epoch forms right after the first has closed, and a lease write from before the
close is in S3 without the holder knowing: a renewal the first epoch did not
carry, or the claim after the close
(`what_was_sent_before_a_close_is_in_the_next_claim`). In `unanswered` (same
suffixes) the holder acks with two renewals unanswered, of which the first
landed, and the other members have S3 back first; in `unanswered-given` it has
also given the epoch's hold to one of them
(`an_unanswered_renewal_before_the_ack_leaves_one_authority`). In all of these
the holder (or the member with the hold) loses S3 for 30 s. A sweep of these
labels also fails if fewer than half of its seeds met the sequence, or a sixth
for `unanswered-given`. Seeds 545 and 652 of the two-node
labels `lost-activation`, `late-proposal`, `late-proposal-promised` and
`two-proposers` are expected to fail ("returned before ... but follows it in
the log") until a lone node's lease carries a mark (ADR-50 covers the lone
node). The holder's peer reboots, so the holder answers ops with no backup and
then loses S3; the peer takes the lease over without them, and they are run
again when the holder is back. No epoch forms in these two seeds, and the same
outage without another proposal fails them too. Any other failing seed of
these labels is a new one. `locks-blips-tight` (`locks_survive_s3_blips`, 6 s lease) requires
no fenced I/O, at least one replaced epoch and one re-held closed lease
(`epoch_closed_leases_reheld`); seeds 8, 66 and 568 are pinned
(`locks_blips_tight_seeds_8_66_and_568_no_grant_lapses`). Sweep-only
configs for this: `locks-blips-tight-faults` (random faults on top),
`locks-blips-tight-delegated` (the cuts over `locks-delegated`, so
replaced epochs have delegates among their members) and `flex-tight`
(`flex`'s two-member outages in back-to-back pairs); their seeds are
pinned in `epoch_liveness_gap_fault_seeds`. `sweep_config` prints the
fenced I/Os per seed (`SWEEP-FENCED`). `locks-blips-tight-delegated`
fences no I/O in 0..4000 (482 before chunk delegate-fenced-io: holders
renewing at a delegate that a continuation epoch's recall had stopped,
before the `Recall` record reached their tables); its seeds and the
`locks-delegated-writes` seeds whose pushed grant arrived all but lapsed
are pinned in `delegate_fenced_io_seeds_keep_their_grants`. The ask-again rule (a grant is
pushed only from a request recent enough to reach its holder before its first
renewal; an older one is asked to send it again; a request carries how long its
application has waited and is queued from there; a grant answers the ops of its
node that it covers) has four sweep configs at the production lock ttl (20 s,
margin 1 s) and a short delegation (the core's own 5 s, which the sim's
`Config::defaults` keeps whatever its lock ttl; the daemon's default is the lock
ttl): `locks-delegated-production-ttl`, `-heavy` (nine ops on one file) and the
same two at the root (`locks-production-ttl`, `-heavy`; the sim's 6 s lease caps
the root's grants too). A `+` after any config's label applies variants:
`+nomove` (no rename across subtrees: a delegation's move restamps its grants to
a full lock ttl), `+solo` (one lock client per node) and
`+pause<node>@<at_ms>:<for_ms>` (one more scheduled `Pause` of that node, for
replaying a seed with a freeze on top, e.g.
`backup-lag-at-expiry-beats-lost+pause1@7363:2416`) and
`+crash<node>@<at_ms>:<restart_ms>` (one more `CrashNode`, back with its journal,
e.g. `delegated-holder-cut+crash2@2300:1200`). `sweep_config` prints
per config the distribution of each seed's longest wait and longest handoff gap
(the idle time after the last conflicting section, `max_handoff_gap_ms`, none
for a lock's first acquisition) with the overtakes, the asks and the seeds in
which the owner node's clients or the others' waited over 45 s and 50 s
(`SWEEP-LOCKS`); `capped_grants_hand_a_lock_over_within_a_round_trip` asserts
no hang, no overtake and a longest wait under the 9.5 s re-send interval (the
non-heavy configs), a gap of at most 6 s, no unanswered ask, and that six seeds
of `locks-long-grants` that kept the owner node's own client waiting 51 to 56 s
no longer do. Seed 2723 is pinned
(`locks_blips_tight_seed_2723_release_keeps_exclusion`: a handoff that
dropped two live exclusive grants, and a successor whose release grace
went with its own tenure). `locks-blips-tight-in-doubt` (sweep only, plus
the pinned `locks_blips_tight_in_doubt_seeds_acquire`) adds `locks-blips`'
in-doubt lease PUTs to that schedule: acquisition CASes that land but
answer a timeout, and non-holders whose cached holders point at each
other; its seed 1383 is pinned
(`locks_blips_tight_in_doubt_seed_1383_an_overtaken_release_keeps_exclusion`:
a node's next request overtook its release, and the release ended the
grant re-affirmed for that request). The configurations with lock
writes also check that a holder reads the turn the previous exclusive
holder wrote under the lock (a stale read fails the seed unless that
write's acknowledgement was rolled back). `locks-delegated-partition`
(sweep only) cuts lockers off with the lock files in a delegated
directory and no unlinks, so every lock's owner is a delegate and an
outwaited locker's turn sits in its own delegated stream; its seeds and
those of the `locks-unlinked-delegated` variants that read a stale turn
after an outwait are pinned in `regression_stale_read_after_an_outwait`
(stale-read-outwaited). `locks-root-own-unlinked-partition` and its
`-nocrash` variant (sweep and replay) put the lock files in the root's own
sticky `d1` (ADR-55), unlink them under their locks and cut lockers off;
the placement hands `d1` over to a dominant locker. Green at 2000 seeds
since the handoff wait of non-stealable streams, not yet must-pass; seeds
260, 177, 15, 513 and 1404 are pinned
(`regression_locks_root_own_unlinked_partition_*`). `sweep_config` also
prints the seeds in which a recall answer came after its generation had
ended at the root and its grants were dropped (`SWEEP-LATE-HANDBACK`);
`locks-unlinked-delegated-partition` seed 7455 (two exclusive holders
after such an answer revived a lapsed grant) and seeds that take that
path are pinned in
`regression_locks_unlinked_delegated_partition_late_recall_answer`
(unlinked-exclusion-7455). `locks-unlinked-delegated-dcrash-pause` (sweep
and replay) is `-dcrash` with the root holder paused at 0.559 s for 1.3 s,
so that it wakes deposed after a delegate's batch reached its journal,
rebuilds, and takes the root over again; seeds 558 (unclocked) and 2383
(with the 1 000 ppm rate budget) are pinned
(`regression_locks_unlinked_delegated_dcrash_pause_seed_558`: the rows the
rebuild dropped stayed counted in the generation's index, and the new root
inherited the generation past them; in 2383 the skipped row is a delegate's
refusal, whose speculation then never settles). Seeds 3808 and 4016 had two
exclusive holders after the delegate released `d1` and the root granted it
to the same generation again with the lock grants the release handed back
(`regression_locks_unlinked_delegated_dcrash_pause_seeds_3808_and_4016`): a
second release's hand-back was dropped as a copy of the first, the
re-handed grant was skipped as a re-send of the first move, or a handoff
that came before the re-delegation row was carried back out as leaving the
subtree. The configuration runs
without the clock-fault mix; `-dcrash` itself runs it. Load review F1, the token at the write, has
two faults of its own. `StallStep` makes a node's next step take its
`now`, then wait, then decide with it. `WriterLockHold` makes the lease
holder's next tagged fast-path write pass its check, then wait for the
writer lock behind a slow writer on a thread of its own, while the core
waits behind the same writer and then goes first.
`locks-writer-hold` holds the root's own turn writes past its grant: the
core outwaits the grant, grants the next node and executes its turn,
and the held write must then be refused at the write
(`locks_writer_hold_refuses_the_held_write`, which counts held, refused
and landed writes). Its non-vacuity twin `locks-writer-hold-unchecked`
switches that check off (`SimConfig::tag_check_at_write`) and fails 1971
of 2000 seeds with a stale turn read
(`locks_writer_hold_without_the_check_at_write_is_caught`). Both run with
`strict_lock_turns`: a turn whose write was answered `Accepted` is never
excused as an unacknowledged late landing. Every held write that landed
is also checked against the critical sections and acknowledged turns of
the other nodes (`LockGhost::check_landings`): it must not land inside the
next holder's section, nor over its acknowledged turn. `DelegateWriteHold`
holds a write of a delegate's own client, under a lock the root minted,
*inside* its transaction: checked at the write, pinned, the writer lock
held. The node's next other writer lets it commit first, since a core step
cannot block in the simulation, and the driver finishes the write (`note_stream`,
then the answer or the wait for the group) as that commit returns, as the
engine's thread does, not at the hold's end (`Report::held_forced`; the run
fails if `held_processed_late` is not 0). The node is cut off past the grant's
window, so the root outwaits the grant and may grant on only after the
delegate's stream head covers the write; the delegate's renewal settles
the pinned write before it reads its head.
`locks-writer-hold-delegated` stays clean
(`locks_writer_hold_delegated_settles_before_the_head`). Its twin
`locks-writer-hold-delegated-unsettled` switches the settle off
(`SimConfig::settle_tagged_writes`) and failed 7 of 2000 seeds while the
root's lock cut was as of the delegate's own send time. Since plan 46 M1.2
step 11 the cut is as of a moment of the root's clock that precedes the
renewal, and no seed of 0 to 140 000 shows the held write inside the next
holder's section through a renewal any more, unclocked. A rowless release (the
stream stopped, capped, rebooted or lost its dependency) reports a cut of its
own, which did not wait for the pinned write either; since
`Core::release_subtrees` and `release_after_cut` (the rowless end of a due
ADR-64 cut) settle first, and that settle is not switched off by
`settle_tagged_writes: false` (only `SimConfig::settle_tagged_writes_at_release`
does, for a must-fail control), `-unsettled` is clean, in the sweeps' clock-fault
mix, at seeds 1961, 2777 and 2994, and with
`AUTHORITY_SIM_LEASE_READS=0:0:800:1000` at 627 and 2000, which fail without it
(`locks_writer_hold_delegated_unsettled_stays_clean_with_the_release_settle`;
core pins `a_rowless_release_cuts_after_a_pinned_write_once_its_window_is_over`,
`a_due_cut_ending_the_stream_rowless_cuts_after_a_pinned_write` and
`a_release_of_a_stream_not_taken_up_cuts_after_a_pinned_write`,
`a_rowless_release_cuts_after_a_pinned_write_inside_its_window` and
`a_rowless_release_cuts_after_a_pinned_write_under_its_own_tables_grant`).
The label was
not clean over every mix: seed 2578 under the lease-reads knob failed (on
main too), and was clean in the settled label `locks-writer-hold-delegated`
and with `settle_tagged_writes: true`. A release settle that waits for every
pinned write, window open or not (since plan 46 W7(3) the rowless release
reads its end under the writer lock), did not clear it either (tried on a
branch; the logs of that run were not kept). The failure was later found to be
an artefact of the checker (below, ADR-71).
The three seeds that stayed pinned, clean, after step 11 are in
`locks_writer_hold_delegated_without_the_settle_stays_clean_under_the_roots_cut`
(they fail again with the cut taken from the delegate's clock). `locks-writer-hold-delegated-doubt` has the
client give up on the held write (in doubt), so the recalled grant takes
the doubt lapse (`locks_writer_hold_delegated_doubt_lapses_the_grant`).
Its released twin cannot fail here through a row release, because a pinned
commit ends at the node's next store write; a rowless release has no row to
order it, and is covered by the settle above. The release decision is pinned in core tests.

The held-write landing check skips, and counts, a landing past an end the root
set by itself that was never answered `Accepted` and whose rid is not in the
log (`LockCounters::held_landings_voided`, and of them
`held_violations_voided`, which the pins assert; ADR-71). Seed 2578 and its
successor 4992 were that artefact, so no seed of the label fails without the
renewal settle under the production head clock any more: the settle's failing
control is the own-clock label alone (`deleg_head_at_own_clock`, seeds 2332 and
1908 and the unclocked 3332, 3777 and 4522), and the sim does not prove the
settle under the production clock. The release-settle control (seed 81379
without `settle_tagged_writes_at_release`) is a proxy: its held write is also
never acknowledged (no delegate answers from its own disk alone), so it
witnesses the reported-cut miss of ADR-25 F1, not an observed loss.
`locks-core-stall-backup-long-beats` and its neighbours (plan 41 D3,
`a_backed_lock_root_stuck_in_a_step_keeps_its_own_grants`,
`a_probe_that_ignores_what_it_reads_is_caught`): the lease holder of a backed
cluster on a 30 s lease, its core stuck 8 s with its beat running, renews its
own clients' grants on the root's read of its lease object (`root_probe`);
`-beats-unprobed` (`SimConfig::deleg_root_probe: false`, the code before D3)
renews them only at the start of each stall (the test compares the lane's renewals: 133 against 39 over 16 seeds; the grants its peers hold of it lapse either way, plan 41 L5); with the beat
off (`-long-blind`) the backup seals the root and a probe that counts any read
as a proof (`ProbeMutant::IgnoresVerdict`) renews through the successor's
grace and must be caught by the ghost. `-long-slow-reads`
(`a_proof_dated_at_the_return_of_the_read_is_caught`, plan 41 D3 review) holds
the stuck root's lease reads up before they are served and their responses back
after (`SimConfig::probe_reads`, `Bucket::probe_handle`; every other request
keeps `s3_latency`, all of which lies before the request is served): a read
served before the successor's CAS returns after it. The probe-dating oracle
(`check_probe_dating`) fails a run in which a lane answers on the root's own
proof a freshness window or more after the takeover, which a proof dated at its
send cannot justify; `-long-dated-at-return` (`ProbeMutant::DatedAtReturn`, the
proof dated when the response arrived) fails it, the design does not. The
counter `Report::probe_races` (`SWEEP-PROBE-RACES`) is the number of lane
answers resting on the root's own proof after the lease already named a
successor: the race the send-time dating exists for. Mutual exclusion does not
see the mutant, whose extra life is hidden by the `3 x expiry margin` the
successor's floor and the grant caps carry. `AUTHORITY_SIM_PROBE_READS=0:200:300:900`
sets the slow reads of any configuration.
`-long-slow-lease` and `backup-slow-lease` hold back the lease GETs of every
node, 800 to 1,000 ms after they are served (`SimConfig::lease_reads`): a node
handles a read of the object as it was, after its own CASes and others' have
landed (`slow_lease_reads_are_dated_as_served`); `AUTHORITY_SIM_LEASE_READS=0:0:800:1000`
sets them in any configuration, `AUTHORITY_SIM_ROOT_PROBE=0` turns the root
probe (D3) off. The knob's sweeps of `long-backup`, `delegated-holder-cut` and
`long-delegated-late-answers` are pinned seed by seed with their slow lease
reads (`a_removal_that_empties_the_backup_set_gates_acknowledgements`,
`a_delegate_turned_root_strands_its_own_rows_after_a_restart`,
`a_stranded_end_of_a_generation_does_not_void_it`,
`a_rerouted_own_op_is_not_answered_from_its_uncommitted_row`; `long-backup`
seed 1063 without the knob, `a_lone_rollback_is_judged_at_the_answer_its_client_heard`).
A failing seed is the same run threaded or alone, and names the same pair of
rids every time. `delegated-core-stall-root-backup` under the knob is pinned by
`a_stuck_roots_delegations_survive_slow_lease_reads` (the root probe's
overlapping reads, ADR-25 amended 2026-10-31, and the renewal that waits for
the holder's own lease CAS); a holder's own stuck step or pause is handed to its
core as a lapse and keeps its backup (`a_holder_stuck_in_a_step_keeps_its_backup`,
`a_paused_holder_keeps_its_backup`; `SimConfig::own_lapses_unreported` is the
driver before, for a pin whose scenario is such a removal). The sweep prints
`SWEEP-FAIL <config> seed`, and also `SWEEP-FAILOVER` on every run: count the
former with the label (`grep -c "^SWEEP-FAIL <config> seed"`).
`SWEEP-UNAPPLIED <config>` prints `[shadows, hints, stale-base]`: the forward replies and `Exists`
hints whose records skipped on the requester's replica (`Stats::shadows_unapplied`,
`hints_unapplied`), and the shadows and hints installed on a base the requester had not applied
(`Stats::stale_base_uncovered`). A shadow or hint whose records skip is not installed
(`ShadowInstall::Unapplied`, `HintInstall::Unapplied`; the op waits for the log, the refusal raises
`observed`). A shadow or hint covers its keys only on a base this replica has applied (`base_held`),
the one case where the holder's premise is here and its records stand for the effect; a records-less
accept or a rename of a source this replica lacks applies "cleanly" with no skip yet shows nothing.
On a stale base (`+stalebase` knob only: `speculate_on_stale_base`) it stays installed and answers
at once, but raises `observed` instead of covering, so the next read waits for the log. Only the
knob may have any of the three counters; the run fails a seed that has one without it, as a base
bug. With the knob off `base_ok == base_held`, so the rule changes nothing there.
`locks-core-stall*` (plan 41 L2/L4, `locks_survive_core_stalls`,
`locks_survive_core_stalls_in_every_topology`): the core of a lock holder
that is not the lease holder is stuck in one step for 2 s (over a grant's
`ttl − margin`), the node's renewal lane (`RenewLane`, the simulation's
`lock_lane_loop`, which a `StallStep` does not hold up) renews its held
grants at the owner meanwhile: `locks-core-stall` has no I/O fenced
(`fenced_ios == 0`), and `locks-core-stall-unlaned`
(`SimConfig::lock_lane: false`, the code before) has some (the test pins
both). `-root` stalls the lease holder (its own grants renewed by the lane;
the grants its peers hold of it are plan 41 L5's and lapse, as before),
`-single` one node with an 8 s stall past the 6 s lease (the cap ends the
grants), `-backup` and `-backup-beats` (M9 backups, the holder's off-core
beat off and on), `-s3` (`ack=s3`), `-writes` (turns written under the
lock), `-blips` (continuation epochs) and `-delegated` are safety runs.
`delegated-core-stall-root*` (plan 41 R2, `a_root_stuck_in_a_step_keeps_its_delegations`,
`a_root_hung_past_the_bound_loses_its_delegations`): the lease holder's core
(`StallStep { node: 0 }`) is stuck 6.5, 9 and 12.5 s while the delegates
renew; the root's P2P service answers off the core (the bus tap of
`sim/node.rs`, `deleg_lane::answer_root`), so nothing is reclaimed, lapsed or
ended; `-unlaned` (`SimConfig::deleg_root_lane: false`) loses every
generation (2000 of 2000 seeds), `-lease6` runs the sim's 6 s lease (the cap),
`-backup` a backed root (a fast tenure: plan 41 D3, its own read of the
lease object, `root_probe`; nothing reclaimed, lapsed or ended),
`-backup-unprobed` (`SimConfig::deleg_root_probe: false`, the code before D3)
loses every generation (300 of 300 seeds), `-sealed` the same root with its
holder's beat off, sealed by its backup 1.5 s into the stall, with a delegate
that hears only its root (the oracles judge; the probe reads the successor and
the root answers nothing more), `-hang` a stall past the 15 s bound
(lost, as for a dead root), `-both` the root and a delegate at once and
`-recall` cross-subtree recalls during the stall.
`locks-stall-step` and `locks-stall-step-delegated` (the turns' executor
judges tokens by the window) stall the steps of owners, executors and
holders across grant windows (`locks_survive_stalled_steps`). Their
cleanliness does not depend on the check at the write: the core handles
one step at a time and reports positions only from later steps. They pin
the stale-`now` audit of load review F8. Their first 2000-seed sweeps
found two older bugs, both fixed and pinned in core tests. A late reply
was honoured from its arrival rather than its request's send (seed 1934,
`a_late_reply_counts_its_window_from_its_request`). The owner's own
grant, dropped unreleased after a stall, left no floor (seeds 826, 1843,
and `locks-writer-hold` 195, 1139:
`an_own_grant_dropped_unreleased_leaves_its_release_floor`). The model's `delayed_io` and
`token_check_at_write` knobs check the same argument exhaustively
(`delayed_io_without_the_write_check_violates`,
`delayed_io_with_the_write_check_is_clean` in `crates/model/tests/locks.rs`).
Replay one with
`AUTHORITY_SIM_SEED=<seed> AUTHORITY_SIM_CONFIG=<config> RUST_LOG=sim=debug,constellation_authority::core::locks=debug cargo test -p constellation-authority --release --test sim replay_seed -- --nocapture --exact`.

Harness scenarios (the harness process is the application: it calls
`flock(2)`/`fcntl(2)` on the mounts):

| Scenario | What it checks |
|---|---|
| `flock-cross-node` | an exclusive `flock` on one node refuses (`EWOULDBLOCK`) and blocks the other until the unlock; shared locks coexist; `fcntl` ranges conflict across nodes and `F_GETLK` sees the remote holder; a write under the lock is read by the next holder; then `--locks local` for the record (both nodes hold `LOCK_EX`) |
| `flock-counters` | two nodes increment four counters under `flock` for 20 s, undisturbed, once in files that both know before and once in files that both create: no call fails, each holder reads what the one before it wrote, the counters equal the increments on both nodes, and there are never 2.5 s without a new lock |
| `lock-two-processes` | two nodes; each lock holder checks through a descriptor it kept open that the whole file has the last holder's version: two owners on one node ask at the same moment right after a change on the other, with unlocked reads beside them, 100 rounds, shared and exclusive; then, with a 30 s write in flight on that node, its non-blocking lock is refused, its blocking one waits, the other node gets the lock back meanwhile and the waiter then reads that node's change (ADR-116) |
| `sqlite-two-nodes` (needs `sqlite3`) | concurrent `sqlite3` writers on one database from two nodes; `PRAGMA integrity_check` ok on both, every committed row present |
| `lock-holder-partitioned` | the lock holder cut from the owner: its write under the lock waits once its grant lapses (plan 43 C7-F F-c), and the waiter is granted only after ttl + margin, while that write still waits and with none of the holder's writes acknowledged after the grant; after the heal the holder's late renewal is refused (the owner granted the file to the waiter) and the write answers `EIO`; the healed node locks again |
| `lock-failover` | the holder is killed with a lock held under an M9 backup; the successor reclaims/mirrors the grant (no `EIO` for the locker), refuses the contender throughout, grants it after the unlock |
| `lock-grace-wait` | plan 43 F-b: the holder is killed with a lock held under an M9 backup; in the successor's lock grace a non-blocking `F_SETLK` on a free file waits and is granted at the grace's end (never `EAGAIN`), one with a `SIGALRM` after 8 s ends `EINTR`, a blocking `F_SETLKW` parked at the successor is served by the grace-end timer, and the held lock is refused `EAGAIN` at once afterwards; `grace_waits` is counted, `grace_wait_gave_up` is 0 |
| `s3-cut-holder-failover-with-locks` | four nodes, `--cto strict`: the holder is cut from S3 only (P2P up, so it beats until its lease ends); its backup seals at the expiry it reads and takes over. A reader keeps a read delegation, a child process holds an exclusive lock, a writer creates files, a contender tries a non-blocking lock on a free file every 200 ms. Prints, from the cut: the takeover, the first write acknowledged and the first lock granted after it, the errnos and the successor's floor counters. Plan 43 C7-F F-a's tripwire: both come within 3 s (a margin and 2 s of slack) of the takeover, and the successor counts the floor as shortened by the cap or already past (`ack_floor_capped`, `ack_floor_capped_out`); without the cap they come 8.6 s and 23.6 s after it. No write or read fails, a lock attempt fails only with `EAGAIN`. `CONSTELLATION_HARNESS_LOCKER_IN_PROCESS=1` holds the lock in the harness process, which is also the reader: its grant lapses across the failover and its reads wait for the owner's verdict on a late renewal (plan 43 C7-F F-c; 25 of 50 reads and 175 of 200 at the 60 s lease failed `EIO` before): the scenario fails on a read error in that mode too, and prints the longest read and every node's parks (`lapse_parks`, `_resumed`, `_refused`, `_gave_up`, `lapse_park_ms_max`, the late renewals the owners admitted and refused, the final mirrors sent and installed) |
| `lock-contention-delegated` | plan 43 ask-again: three nodes at the default lock TTL and a 5 s delegation TTL (the core's default; the daemon's is the lock TTL, `CONSTELLATION_HARNESS_DELEGATION_TTL_MS=default` runs it there) contend for one `flock`ed counter in a directory delegated to b, whose grants a 2 to 3 s delegation caps (a held waiter is told to re-send inside the capped push window where the cap binds, the configured interval otherwise); each round one node holds the lock 4 s while the other two wait, then every node increments: the count is exact, the median handoff gap is within 30 ms and the longest within 2.5 s (judged against the host-lag probe: seconds, and outwaited grants, before), no grant is outwaited without a host stall to explain it; then one round with a waiter that does not re-send (c's daemon is stopped across b's unlock and thawed 0.5 s after it): b asked it again (`asked_again` rose), the count is exact, and c is granted within 2.5 s of its thaw (that round's freeze excuses its own gap only; skipped at the default delegation TTL); prints each handoff gap, the waits and the owner's `asked_again`, `ask_again_passed_over`, `reserved_waits`, `recalls_expired` |
| `lock-contention-delegated-moves` | a delegation move carries what is left of an unused lock grant: `lock-contention-delegated` with a recall and a new delegation of the subtree (two moves of its lock table) 0.5 s after every unlock, and a ghost contender (a `flock(1)` killed as the holder lets go) queued first; the count is exact, the median handoff is within 1 s (the ghost's grant is let go as it lands: tmpfs took 4.3 s) and every one within 9 s (a restamp is 21 s per move), judged against the host-lag probe; prints the gaps, `recalls_expired` and `moved_carried` per node |
| `lock-latency` | measurements: first lock from a non-sequencer, cached re-locks, the sequencer's own locks, a contended handoff, and a lone node under `cluster` against `local` |
| `lock-holder-killed-contention` | four nodes increment one `flock`ed counter (read, add, write, `fsync`); the holder is `kill -9`'d with the lock held. The survivors stall only until its grant is outwaited (ttl + margin, never less than its remaining life), hand the lock on with no further outwait (the owner's `recalls_expired` is 1), and the count is exact. Then a node killed while parked first in line costs the next waiter nothing (granted within milliseconds of the unlock, not ttl + margin later) |
| `lock-fence-at-close` | B writes under a lock and is cut from the owner past its grant; C takes the lock and writes. B's close returns `EIO` (`fcntl` closed while still locked; `flock` unlocked first, then closed), and the file holds C's data on every node |
| `lock-mmap-late-writeback` | ADR-92: a store through a shared writable `mmap`, made under a lock and left dirty past the unlock, is written back under the grant that covered it or never. Release (two nodes): P on A stores "A" at 0 and unlocks without `msync`; B locks (A's grant is recalled, its pages are written back under it and dropped), reads "A" under its lock, writes "B" at 100 of the same page; P's `msync` answers 0 and the file holds both on every node (before: P's stale page erased B's write) |
| `lock-mmap-closed-fd` | ADR-92 (K4, K5): the same release with P closing its descriptor and keeping the mapping: the close's flush writes the page back before the unlock is forgotten (K4), and the mapping keeps the open file description, so the file still has a write handle at the release (K5). It passes on the base too (the close's writeback publishes the page): it guards the premises, it cannot make a holder dirty a page after the last close (the unlock needs a descriptor) |
| `lock-mmap-lapse-clear` | ADR-92 (three nodes, ttl 3 s): B's grant lapses while its page is dirty; C writes "B" at 100; P's `msync` answers `EIO`, "A" never reaches the file; then the application closes everything and a new process stores one byte of the same page: its writeback is refused until the quarantine clears, then accepted, and "A" still never reaches the file |
| `lock-mmap-big` | ADR-92: a 256 MiB mapping with every page dirtied under a lock, left dirty past the unlock; the next node's lock completes in bounded time and reads the stored bytes. (One cluster per scenario: the verifier reads every daemon log of a scenario as one history, and fresh clusters reuse inode and grant numbers) |
| `lock-mmap-live` | ADR-92 (S-live, three nodes, ttl 3 s): B's grant lapses while P still holds its lock and keeps storing through its shared mapping: every `msync` answers `EIO` (before and after the heal) and nothing P stored reaches the file; C's write at 100 stays. The seed picks the number of stores, their offsets and the pauses. |
| `lock-mmap-flusher` | ADR-92 (S-flusher, three nodes, ttl 3 s): no `msync`; the scenario shortens `vm.dirty_expire_centisecs` and `vm.dirty_writeback_centisecs` (restored when it ends; needs passwordless `sudo`) and waits for the kernel's flusher. Control: a store under a live grant reaches every node. Lapse: P's store under a lock, unlocked, B's grant lapses, C writes at 100: the flusher's writeback is refused and the store never reaches the file. |
| `lock-mmap-relock` | ADR-92 (S-relock, two nodes): P on A locks, stores one byte and unlocks again and again while B's lock request recalls the grant: B reads under its lock every byte P unlocked before it was granted, writes at 100, and P's later `msync` answers 0 with every store and B's write on every node. The seed picks the number of rounds and the pauses. |
| `lock-stall-lone-node` | plan 41 L3: `lock-lapse-lone-node`'s workload with one of the core's own metadata commits holding the store's writer lock 5/12/20 s (`CONSTELLATION_FAULT_STORE_STALL_FILE`, `once core-only`) instead of a freeze: the node's lock lane renews its own grant off the stuck core, so no op answers `EIO`, no owner is fenced, the lock is never lost, `locks.lane.own_renewals > 0` and no op parked for a lapsed grant (`lapse_parks` 0, `late_admitted` 0); the tree holds what answered `OK`, fsck is clean also after a remount. `CONSTELLATION_HARNESS_LONE_LANE=off` runs the daemon with `CONSTELLATION_LOCK_LANE=off` and expects the lapse, read from the parking (plan 43's lapse parking keeps the owner from being fenced: the ops park for most of the stall, `lapse_parks > 0`): the in-scenario fail-before, proving the fault point reaches the core |
| `lock-store-stall-past-lease` | plan 41 L3's cap: a lone node, lease 12 s, one core commit holding the store 20 s (more than is left of the lease): the lane renews the node's own grant up to the lease's usable end and the grant lapses there, never later (read from the lapse parking: `lapse_parks > 0`, the I/O parked for the rest of the stall, then admitted late) |
| `staging-writeback-lost` (needs root or `sudo -n`, `dmsetup`, `mkfs.{ext4,xfs,btrfs}`) | ADR-106, on each of the three file systems: the state dir on a loop device of the scenario's own under device-mapper; its writes fail while the kernel writes staged bytes back, and the disk then gives back older bytes with no error. Read, `msync` of a mapped page, `fsync` (twice) and close answer `EIO`, `node.status` says so, and this node and a fresh one read the last committed content. The devices are removed also when the harness is killed |
| `lock-device-stall-lone-node` | plan 41 section 9's real-device run: `lock-stall-lone-node`'s workload with `TMPDIR` on a dm device (`CONSTELLATION_HARNESS_STALL_DM`) frozen by `dmsetup suspend`/`resume` for `CONSTELLATION_HARNESS_STALL_MS` (15 s) under 8 fsyncing threads; `CONSTELLATION_HARNESS_DEVICE_HOOK slow\|fast` swaps the dm-delay table around the workload; lane on: no lapse, no `EIO`, nothing fenced (`bench/lock-lane`); `CONSTELLATION_HARNESS_LONE_LANE=off` only records |
| `lock-store-stall-holder` | plan 41 L4: two nodes, B holds an exclusive `flock` granted by A while A's client blocks on it and creates files; one metadata write of B's holds B's store 10 s (`CONSTELLATION_HARNESS_HOLDER_STALL_MS`): B's lane renews the grant at A, so B keeps the lock (its write under it answers `OK`, nothing lost or fenced, `locks.lane.remote_ok > 0`) and A gets it only after B's unlock; `CONSTELLATION_HARNESS_HOLDER_LANE=off` expects B's `EIO` |
| `delegate-store-stall` with `CONSTELLATION_HARNESS_DELEG_STALL_NODE=a\|b\|both` | plan 41 R2: whose store stalls (default `b`, the delegate: its off-core lane keeps the delegation). With `a` the root's core is stuck (the backed pair, a 60 s lease, a writer in a root directory): its P2P service answers the delegate's renewals off the core, reading its own lease object when its proof of liveness is stale (plan 41 D3), so the same generation survives, nothing is reclaimed or lapsed, `delegation.root_answers_off_core > 0`, `delegation.root_probes > 0` and `b`'s writes still run on the delegate; `CONSTELLATION_DELEG_ROOT_LANE=off` fails with `KNOWN-GAP root core stuck` (the in-scenario fail-before), and so does a loss with `CONSTELLATION_ROOT_PROBE=off` on the backed pair, which accepts it only if it is the known gap (a kept delegation is a note). `both` stalls the first commit of each core (the root's is asserted stuck, the delegate's only if it committed in the window). `CONSTELLATION_HARNESS_DELEG_BACKED=0` runs the unbacked pair (a root with no backup answers off the core under the lease's cap alone) |
| `lock-lapse-lone-node` | a lone node (`--write-mode back`, ttl 3 s) is frozen (`SIGSTOP`) past a lock grant's window while the lock's owner process has `fsync`ed one write under the lock and left a second one dirty, and creates, links, symlinks and renames from other threads: every op answers OK or `EIO` and the tree holds exactly what answered OK (an op in flight across the stall is applied and answered OK, or not applied), the write and the close after the lapse answer `OK` (plan 43 C7-F F-c: the node asks itself for its grant back and the I/O the freeze held up runs; before, they answered `EIO` and the file held exactly the `fsync`ed write): no op answers `EIO`, the file holds the writes in order, the status counts the parks resumed and no op fenced. After a remount the tree, the file and every write a later `fsync` acknowledged are there, and fsck is clean. The node that sequences its own grants lapses them too: the core that renews them is the one stalled (the xcheckfs run of 2026-10-13) |

On failure `lock-failover`, `lock-holder-killed-contention`,
`lock-fence-at-close` and `lock-lapse-lone-node` keep the node logs
under `/tmp/harness-m14-logs`.

`chaos-ci` and `chaos-soak-4` diagnose a convergence failure before they
tear down. For the path the coordinator could not get agreement on, they
print what each node serves (length, BLAKE3), its metadata view
(`inspect`: inode, size, mtime, the manifest's digest, length and chunk
ids) and its position (`head_seq`, the lease). They sample again at 30,
60 and 120 s: a late agreement is slowness, and a node still serving
other content after two minutes is a divergence.

### `ack-latency` and `bench/commit-rule/run.sh` (plan 43 C0)

`harness run ack-latency` (a campaign-only scenario, `harness list`;
measure-only) measures what an acknowledgement costs: per topology and actor,
`ACK_LATENCY_SAMPLES` (default 300) samples of `create` (`O_CREAT|O_EXCL`),
`write` (4 KiB + `fsync`), `rename`, `unlink`, `chmod` and the first
`flock(LOCK_EX)` on a fresh file from a node that is not its sequencer.
Topologies: one node; two nodes with a backup (the holder's own ops, a
forwarded node's); two nodes with a directory delegated to the non-root node
(no delegate backup); three nodes with a delegate that has a backup; two nodes
under `CONSTELLATION_HARNESS_LOAD=net-wan` (a lone root; this topology runs
only then, the others only without it); `CONSTELLATION_ACK=s3`; three
nodes with `/d1` and `/d2` delegated to one node (topology 9: one stream over
two subtrees; four creating threads two per subtree, then four in one
subtree, and a rename from one subtree into the other). A topology
that is not the acknowledgement mode it claims (`status.ack.policy`) fails the
scenario; nothing is asserted about the numbers. It prints one JSON document on
stdout (`{"scenario":"ack-latency","load":…,"results":[{"topology","actor",
"op","n","p50_us","p90_us","p99_us"}]}`) and progress on stderr.
`bench/commit-rule/run.sh [--fs name=dir,…] [--runs N] [--samples N]` builds the
release binaries, runs it `N` (5) times per file system (`TMPDIR=dir`: the
state dirs and mounts live there; the net-wan part needs `sudo -n tc` and is
skipped with a note without it) and writes `bench/commit-rule/RESULTS.md`:
the median over the runs of p50 and p90, and the largest p99 (p50 and p90
gate a milestone, p99 is reported).

### Q-LOCK-CROSSFILE-INFLIGHT (ADR-91): mutation rows

`cargo test -p constellation-authority --lib xfile` and
`cargo test -p constellation-engine --lib xfile` hold the tests of
[ADR-91](../../explanation/DECISIONS.md#adr-91-an-own-write-holds-its-files-releases-and-a-holders-write-names-its-files-grant)
(the `xfile_*` tests of `lockspan_tests.rs`, `owner_fence_tests.rs`,
`flush_stamp_tests.rs` and `durable_ack_tests.rs`, and the core's
`xfile_endheld_*`).
Each row below is one mutation of the fix, killed (its named test fails) in
debug and in release, or reasoned equivalent:

| row | mutation | killer |
|---|---|---|
| `x_ino_count_off` | a scope counts no inode (`ino_begin`) | X5, X7 |
| `x_ino_pin_off` | a give-up before the core had the op pins nothing (`ino_end`) | X3 |
| `x_core_mut_off` | the release hold ignores the core's registered ops (`mut_count`) | X1n, X4, X11 |
| `x_core_mut_gate_set` | the gate set (the owners' inodes) registered as the mutated inodes | X4 |
| `x_core_mut_gate_set_1163` | the same at the deferred submit | reasoned equivalent, valid only because `submit_as` has one registration site (the deferred path registers there and is submitted again through it); the deferred-submit path is pinned by `xfile_f1_a_held_write_refused_when_it_goes_out_ends_its_registration` |
| `x_restart_not_cleared` | a restart keeps the old core's registered inodes | `xfile_a_restart_forgets_the_old_cores_registered_inodes` |
| `x_end_hold_no_wake` | the core's finish wakes no release | X4 |
| `x_tag_end_no_wake` | a scope's end wakes no release | X5 |
| `x_replay_ino_off` | no hold for an own replay by inode | X6 |
| `x_replay_unres_not_doubted` | an unresolved own replay by inode does not drop the grant unreleased | X6 |
| `x_r1_off` | the release hold by inode off | X1n |
| `x_r1_no_lapse_end` | a grant R1 holds is not dropped when its window ends (the hold outlives the lapse: a hang) | X11d |
| `x_r1_bound_not_restarted` | the renewal bound not restarted for a new grant | reasoned: the bound is per inode and grant (`r1_since`); a missed restart only shortens renewal |
| `x_r1_renew_unbounded` | no bound on renewal while held | X11b |
| `x_file_token_off` | no file token (`file_tokens`) | X7, X9, X1f, X2df |
| `x_file_token_all_owners` | a file token for owners with no lock on the file | X7 |
| `x_file_token_not_pinned` | a file token left out of the doubt's pin | X2dp (the pin); X2df (the rotation) |
| `x_guard_off` | no file-token guard at the core's submit | X9, M1, X10 |
| `x_reissue_fresh_lineage` | the scope derives file tokens again at every mutation | X10e |
| `x_tag_truncated_per_minter` | one token per minter kept at a replay's reload | `xfile_x_replay_two_tokens_reload` |
| `x_count_before_token` | the count taken before the wait for a lapsing grant | `xfile_x7l_no_count_is_taken_while_a_lapsing_grant_is_waited_for`, `xfile_x7l_an_interrupted_wait_for_a_lapsing_grant_counts_nothing` (S4 was first reasoned latency-only, then reclassified: the count is a hold on the release, which the wait must not take) |
| `x_m6_hold_off` | no hold for replays from before file tokens | X13 |
| `x_s10_admit` | new counts admitted while the release is under way | `xfile_s10_no_new_count_once_the_release_is_under_way` |
| `x_stamp_off` | the flush ignores the session's stamp (`WriteState.under`) | X19, N1, N2 (both), retry/requeue, replay |
| `x_syncview_ungated` | `syncfs` publishes without the fence | X16 (discarded at the fence, not refused at a commit) |
| `x_stamp_first_write_only` | only a session's first write takes the stamp | N1 |
| `x_stamp_not_in_flush_inode` | the stamp joins only a caller's scope (none with no local lock) | N1, N2 (both), retry/requeue, replay |
| `x_stamp_mismatch_fallback` | a stamp whose grant ended falls back to the caller's tag | `xfile_stamp_a_mismatched_stamp_discards_and_never_falls_back` |
| `x_stamp_cleared_on_requeue` | a failed flush puts its session back without the stamp | `xfile_stamp_a_retry_and_a_requeue_carry_the_stamp` |
| `x_endheld_untainted` | a release after failed flushes ends the grant untainted | `xfile_endheld_a_release_after_failed_flushes_taints_the_file` |
| `x_endheld_no_taint` | `end_unflushed` taints nothing | `xfile_endheld_a_release_after_failed_flushes_taints_the_file` |
| `x_guard_no_held_open` | the core's guard skips a file with a local lock and no held grant | M1c, X2g, and `lockspan_h1` (the held write is refused as lapsed when its grant is lost) |
| `x_untagged_end_skipped` | the core's finish of an untagged own op leaves its registration | M2 |
| `x_end_hold_no_remove_mut` | `end_hold` (the orphan path) leaves the registered inodes | M2 |
| `x_s1_late_op_counted` | an op that comes during the release counts toward the hold | S1 |
| `x_s1_pin_not_handed_over` | the core does not count an inode its scope pinned once the release is under way | X3 |
| `x_s2_untagged_replay_counted` | an untagged own replay counts in the by-inode replay checks | S2 |
| `x_s3_owners_unknown` | the token carries no owner set | S3 |
| `x_s5_sync_view_stops` | `syncfs` returns at the first file whose flush discards | stamp S5 |
| `x_s6_close_not_counted` | a close that ends the turn counts nothing for R1 | S6 |
| `x_s7_clock_id_source` | the core's clock id is not the protocol clock's | S7 |
| `x_i1_taker_exact_off` | a taker's takeover floor does not arm the exact judgement of unrecorded ids | `xfile_i1_a_takeover_refuses_an_unrecorded_id_of_the_former_minter`, `xfile_i1_a_taker_judges_the_former_minters_ids_exactly`, `xfile_i1_a_node_that_takes_its_tenure_back_refuses_its_own_old_ids` |
| `x_i1_moved_not_spared` | the floor refuses an id whose record moved to a delegate | `xfile_i1_the_floor_spares_an_id_moved_to_a_delegate`, `xfile_i1_a_moved_id_that_ended_at_the_delegate_is_dead_when_the_inode_is_back` |
| `x_i1_install_no_note` | an install over a record notes no end for the replaced id | `xfile_i1_an_install_over_a_record_ends_the_replaced_id`, `xfile_i1_a_late_older_copy_does_not_revive_its_id` |
| `x_i1_unconfirmed_admits` | an unconfirmed mirrored record admits a token by its window while the takeover floor is armed | `xfile_i1_an_unconfirmed_mirrored_record_admits_no_token_while_armed`, `xfile_i1_a_takeover_refuses_a_token_of_an_unconfirmed_mirrored_record` |
| `x_i1_reclaim_confirms_armed` | a reclaim installed while the takeover floor is armed is confirmed at the renewal | `xfile_i1_a_reclaim_while_armed_admits_no_token` |
| `x_i1_late_admit_confirms_armed` | a late admission while armed confirms the record | `xfile_i1_a_late_admission_does_not_confirm_while_armed` |
| `x_i1_renewal_old_stamp` | a renewal leaves with an old `sent` | `xfile_i1_a_timed_out_renewal_is_replaced_by_one_stamped_anew` |
| `x_i1_moved_in_keeps_confirmed` | a copy moved in while the takeover floor is armed keeps its sender's confirmation | `xfile_i1_a_moved_in_copy_is_unconfirmed_while_armed` |
| `x_i1_floor_off` | the minter's ended-floor (an older id of an ended lineage, with no note, is dead) removed | `xfile_i1_a_mirrored_lineage_ends_with_its_newest_record`, `xfile_i1_an_evicted_note_does_not_revive_a_replaced_id` |
| `x_s3_pruned_set_known` | a pruned owner set stands for no one (fail open) | S3 pruned |
| `x_n1_cache_kept` | the replay snapshot of a release decision is kept after it | N1 |
| `x_n3_resend_old_id` | a resend keeps the id the op was tagged with | N3 |
| `x_i1_refresh_ignores_lineage` | `refresh_tag` does not map an id to its current one | I1 (core and engine) |

### Q-LOCK-KERNEL-BUFFERED (ADR-92): mutation rows

The authority sim and the engine's standalone driver confirm every release's
launder as a view's would; with `AUTHORITY_SIM_LAUNDER_FAULTS` set (a sweep
arm: `cst-sweep --arm launder=AUTHORITY_SIM_LAUNDER_FAULTS=1`) one flush in
eight answers clean without the confirmation (a relaunder, up to the cap) and
one in eight answers not delivered (retried, then the release ends
quarantined). Off by default: the pinned seeds keep their schedules.

`cargo test -p constellation-engine --lib kbuf_tests` (K1-K18 over a fake
kernel), `cargo test -p constellation-meta --lib kq_tests`,
`cargo test -p constellation-authority --lib adr92`,
`cargo test -p constellation-frontend-fuse --lib -- notify pagecache`, and the
harness scenario `lock-mmap-late-writeback` hold the tests of
[ADR-92](../../explanation/DECISIONS.md#adr-92-a-page-dirtied-under-a-grant-is-published-under-it-or-never).
Each row below is one mutation of the fix, killed (its named test fails) in
debug and in release; each is a table entry of (file, old text, new text,
tests) applied to a fresh archive of the fix.

| row | mutation | killer |
|---|---|---|
| `m1` | a release does not launder (`let kernel = if launder {` becomes `if false {` in `view/lock_gate.rs`) | K3, K13 (and the scenario's release phase) |
| `m2` | `taint()` sets no quarantine | K1, K2 and the `kq_tests` that set it per taint path |
| `m3` | `take_discard` clears the quarantine with the taint | K1 |
| `m4` | no quarantine check before a page writeback stages | K2 (the other staged `write(2)` data of the file is discarded with the refusal) |
| `m5` | no quarantine check after the writeback was staged (the guard `!locks.kq_has(ino) && locks.kq_ino_seq(ino) <= seq0` becomes `true`) | K9 |
| `m6` | `end_held` ignores the launder mark | K5, K17 |
| `m7` | `kq_clear` ignores the sequence a clear began at | `kq_tests::a_clear_that_began_before_a_set_does_not_clear` |
| `m8` | the clear job ignores a captured owner | K8 |
| `m9` | the sink answers `Clean` to a release whatever the write handles | `notify::tests` (a release with a write handle writes the invalidation, ENOENT with a handle is not delivered) |
| `m10` | a release treats `NotDelivered` as delivered | K4, K16 |
| `m11` | the quarantine check applies without cluster locks | K6 (a quarantine in the table is not consulted) |
| `m12` | a resumed view's write handles seed no quarantine | K10 |
| `m13` | `Clear` accepts `Clean` | `notify::tests` (a clear always writes the invalidation) |
| `m14` | the mark confirms itself (one phase) | K16, K4 |
| `m15` | relaunders uncapped | K17 |
| `m16` | a lock grant with a quarantine uses the plain invalidation | K12 |
| `m17` | an undelivered clear clears | K14 |
| `m18` | launder after the M14 fence (swapped) | K13 |
| `m19` | the launder phase does not exempt the writeback from the view's staging admission | K11 (the release stays behind its own launder) |
| `m20` | ENOENT with write handles is delivered | `notify::tests` |
| `m21` | a clear does not bump the quarantine sequence | `kq_tests::the_sequence_is_monotonic_and_bumped_by_every_set_and_clear` |
| `r1` | the launder's wait counts every op of the file in flight, not only page writebacks | K19, `kernel_inval::tests::a_launder_does_not_wait_for_an_ordinary_op_of_its_file` |
| `r2` | the launder phase is a view's own, not the node's | `kernel_inval::tests::a_launder_phase_is_seen_by_every_view_for_its_file_only` |
| `r3` | a release launders in every view | `kq_pool_tests::a_release_launders_in_the_first_view_only` |
| `r4` | check (b) judges by the table-wide sequence (another file's change refuses) | K21 |
| `r5` | check (b) misses a set-then-clear of the file | K22 |
| `r6` | `end_release_kq` taints nothing | `kq_tests::a_release_whose_launder_was_never_delivered_ends_quarantined_and_tainted` |
| `r7` | the clear job launders with a pre-handover writer left | K23 |
| `r8` | the pool's threads do not end with the pool | `kq_pool_tests::the_pool_clears_what_is_clearable_unkicked_and_ends_with_its_owner` |
| `r9` | the pool's threads do not look at the table on their own | the same test (nothing kicks the clearable quarantine) |
| `r10` | the release wait's timer asks for another flush for an undelivered launder | `adr92_the_release_wait_timer_does_not_ask_for_another_flush` |
| `r11` | a mark or confirmation by an older id of the held grant's lineage is refused | `kq_tests::a_confirmation_by_an_older_id_of_the_lineage_still_counts` |
| `r12` | the deferred events answer a clear `Delivered` before a frontend exists | `node::tests::deferred_events_forward_a_launder_to_their_frontend` |
| `n1` | the launder's wait has no hard bound (another writer's answers keep it going) | K19+R |
| `n2` | the per-file change record is never evicted | `kq_tests::the_per_file_change_record_is_bounded_and_never_reads_an_evicted_file_as_unchanged` |
| `n3` | an evicted file reads as unchanged (no floor) | the same test |

Mutation row of `lock-mmap-live` (real kernel, killed in the scenario and
green on the unmutated tree; `lock-mmap-relock` and `lock-mmap-flusher` are
killed by single client-side rows of the table above):

| row | mutation | killer |
|---|---|---|
| `s_live_fences` | three client-side layers off at once: the owner fence (`ClusterLocks::owner_fenced` answers `Ok`), the fence in `LockTables::take_discard` (`fenced_at` false at both uses) and the quarantine (`m2`: `taint()` sets none) | `lock-mmap-live`: P's `msync` under its lapsed lock answers 0, expected `EIO` |

`lock-mmap-live` is deliberately redundant, and no authority mutant is needed
to kill it. Each of these passes it: any one client-side mutant of the
table above, the owner and inode fences together, and a late renewal
answered `Ok` (`lock_renew_one`) with the token checks (`check_tag`,
`check_tag_at_write`) off and the quarantine off, also with the owner and
inode fences off and `n4`+`n5`. The row above kills it (seeds 1 to 3), with
the inode fence (`ClusterLocks::fenced`) left on or off. Leaving the owner
fence out of it makes the scenario pass again; the other two each have an
equivalent spelling (`take_discard` answering `Publish`; `n4`+`n5`) that kills
it too. With these client layers off the scenario fails with the authority's
refusal of a lapsed holder's writes (`check_tag*`, late renewals) intact, so
those checks are not what decides it.

## A directory behind its mount record (ADR-93): mutation rows

The rule of [ADR-93](../../explanation/DECISIONS.md#adr-93-a-mounts-incarnation-and-ino-range-come-from-the-registry-q-incarnation-reuse)
that only the directory that ran last mounts. The tests are in
`crates/authority/src/mount.rs`, `crates/engine/src/mount_start_tests.rs` (whole
engine starts), `crates/authority/src/core/coldcopy_tests.rs`
(the real cores of a holder and its root around the real admission),
`crates/store-s3/src/mount.rs` and `crates/meta/src/store/mount.rs`. Each row is
one mutation, killed (its named test fails).

| mutation | killer |
|---|---|
| a directory behind its record mounts when it holds no unshipped work | `a_cold_copy_is_refused_and_the_originals_rows_live`, `a_restored_directory_without_work_is_refused_and_a_current_one_never` |
| a directory that never mounted passes beside a record | `a_copy_from_before_the_first_mount_is_refused`, `judge_tells_the_four_standings_apart` |
| ... or is told that it is an older copy | the same, and `a_refused_start_changes_nothing_in_the_bucket` |
| a record that went back is taken for a newer copy | `a_record_that_went_back_is_repaired_by_its_own_command_only`, `a_directory_whose_record_went_back_is_refused_until_it_is_repaired` |
| a record that is gone is no refusal | the same |
| the pending nonces are bounded at 1024, the oldest go | `a_write_that_lands_after_a_thousand_failed_ones_is_still_ours`, `the_pending_set_keeps_every_write_in_doubt` |
| the note is not synced before the PUT | `a_directory_that_died_at_any_step_of_a_write_is_never_refused` (power loss), `a_note_is_synced` |
| a pending nonce is not the directory's own | `judge_tells_the_four_standings_apart`, `an_unsynced_record_of_a_local_directory_is_never_confirmed` |
| the nonces are read once per mount | `a_write_noted_since_the_mount_began_is_not_a_strangers` |
| a write refused for good stays pending | `the_loser_of_two_copies_racing_is_refused` |
| `note_mount_lost` does nothing | `a_refused_write_is_forgotten` |
| the store is probed, or the limits are judged, before the directory | `a_directory_behind_the_record_is_refused_before_any_write`, `a_copy_behind_a_record_at_its_limit_is_refused_not_re_enrolled` |
| a failed extension is repeated at once | `failing_extensions_are_asked_for_once_per_wait` |
| an extension that waited for another does not look again | `extensions_wanted_together_are_asked_for_once` |
| a local bucket syncs nothing, or not the directories above an object, or not after a create that found it, a `HEAD`, a delete, a copy or a multipart upload | `local_dir::tests::*_survives_a_power_cut` |
| a failed `fsync` of a local bucket is forgotten | `a_failed_sync_is_never_taken_back`, `object_stores_own_sync_failure_is_remembered` |
| on a local bucket a read confirms the record, an errored write is adopted, or an extension takes a recorded range as it is | `an_unsynced_record_of_a_local_directory_is_never_confirmed`, `a_local_bucket_that_loses_an_unsynced_record_never_refuses_the_true_directory` |
| the repair works on an older copy, over a write in between, on a retired node, or forgets the directory's ino range | `a_record_that_went_back_is_repaired_by_its_own_command_only`, `a_repair_loses_to_a_write_in_between`, `a_refused_start_changes_nothing_in_the_bucket` |

The harm the refusal prevents is shown by a negative control with the real
cores, `an_admitted_cold_copy_answers_at_a_used_position_and_a_row_is_lost`.

The sim labels `restore-old-state-dir` and `restore-old-state-dir-b` restart
node 2 over an older copy of its directory. A copy that is behind is refused
(`SWEEP-RESTORE node 2: refused`) and node 2 stays down; one taken after the
node's last mount and extension is not behind and mounts, which is what still
exercises a restored counter, ino range and epoch.
`a_restored_state_dir_is_refused_or_mounted_as_its_label_says` asserts the
outcomes per label, and every restore that a directory is refused exactly when
the node wrote its record after the copy. An empty directory gets a new id, as
in the daemon; under an id that has mounted the run would fail.

## Facts of a commit (ADR-97): labels and mutation rows

The sim labels `fresh-taker` (a forward sent again over P2P) and
`fresh-taker-inbox` (inbox batches) crash the holder and let a node take over
that started from the newest commit. After every simulated run each commit's
facts are compared with those of the log replayed to its position.
`AUTHORITY_SIM_JOIN_NAMESPACE_ONLY=1` loads the namespace alone, as before the
fix: `a_fresh_taker_without_the_facts_runs_a_logged_request_again` holds both
labels to failing then.

`cargo test -p constellation-meta --lib facts::`,
`cargo test -p constellation-engine --lib -- shipper:: mtree_read:: mtree_publish::`
and `cargo test -p constellation-authority --test sim fresh_taker` hold the tests of
[ADR-97](../../explanation/DECISIONS.md#adr-97-a-commit-carries-what-the-log-says-beside-the-namespace).
`publish_cost_by_requesters` (ignored) measures a publish.

| row | mutation | killer |
|---|---|---|
| `inbox_ack_of_unshipped_row` | a commit names the inbox position of a row that has not shipped | `an_unshipped_first_position_of_a_batch_leaves_the_batch_before`, `what_has_not_shipped_is_left_out_and_follows_when_it_has` |
| `stream_idx_of_unshipped_row` | a stream's index counts an append that has not shipped | `an_unshipped_append_or_end_of_a_stream_is_left_out` |
| `void_cut_of_unshipped_end` | a generation is over before the log ends it | `an_unshipped_append_or_end_of_a_stream_is_left_out` |
| `no_wait_for_marker` | a publish does not wait for the claim marker | `a_publish_waits_for_the_marker_and_for_a_drop` |
| `no_wait_for_drop` | a publish does not wait for a `DropHeld` | `a_publish_waits_for_the_marker_and_for_a_drop` |
| `unshipped_outcome_carried` | a commit has the outcome of a row that has not shipped | `a_row_the_first_commit_after_a_restart_left_out_follows`, `what_has_not_shipped_is_left_out_and_follows_when_it_has` |
| `waiting_block_forgotten` | an outcome left out of a commit is not looked at again | `a_row_the_first_commit_after_a_restart_left_out_follows` |
| `changed_since_read_forgotten` | a change made while a publish ran is taken for that publish's | `a_publish_that_did_not_land_is_made_up_for` |
| `drop_not_noted` | a pruned outcome stays in the next commit | `an_edited_tree_is_the_tree_of_every_row` |
| `position_not_checked` | facts of another position are loaded | `a_commit_with_unreadable_facts_is_passed_over` |
| `unknown_not_marked` | a load without facts counts as knowing them | `a_commit_with_unreadable_facts_is_passed_over`, `a_node_that_does_not_know_the_facts_never_publishes_them_as_known` |
| `mark_not_carried` | a commit does not say that its author does not know the facts | `a_commit_with_unreadable_facts_is_passed_over`, `a_fresh_node_knows_what_a_tailing_one_knows` |
| `floors_not_carried` | the requesters' floors are left out | `a_loaded_store_answers_as_the_publisher_does` |
| `member_not_carried` | the `member_shipped` facts are left out | `every_kind_of_tail_and_stream_row_is_carried` |
| `applied_pos_not_carried` | the applied journal position and its epoch are left out | `a_fresh_node_fences_the_epoch_before_its_commits` |
| `rebuild_drops_inbox` | a rebuild after a gap drops the inbox positions | `a_rebuilt_store_takes_over_the_facts` |
| `rebuild_drops_fills` | a rebuild drops the stream fills | `a_rebuilt_store_takes_over_the_facts` |
| `rebuild_drops_retired` | a rebuild drops the retired rows | `a_rebuilt_store_takes_over_the_facts` |
| `rebuild_always_whole` | a rebuild from a commit without facts counts as knowing them | `a_rebuilt_store_takes_over_the_facts` |
| `bootstrap_keeps_mark` | a bootstrap keeps the store's old mark | `a_load_that_never_names_the_facts_leaves_them_unknown` |
| `facts_not_loaded` | a bootstrap ignores the commit's facts | `a_commit_with_unreadable_facts_is_passed_over`, `a_fresh_node_fences_the_epoch_before_its_commits` and 7 more |
| `missing_not_confirmed` | a facts tree that S3 fails to deliver is taken for a missing one | `a_commit_whose_facts_cannot_be_fetched_is_not_loaded` |
| `replay_unfenced` | the replay after a commit applies a superseded epoch | `a_fresh_node_fences_the_epoch_before_its_commits`, `replay_fences_a_superseded_epoch_and_records_the_position` |
| `replay_namespace_only` | the replay after a commit applies the namespace only | `a_fresh_node_knows_what_a_tailing_one_knows`, `replay_fences_a_superseded_epoch_and_records_the_position` |
| `facts_base_of_another_commit` | the facts are edited from another commit's tree | `the_facts_are_not_edited_from_a_tree_a_round_has_swept` |
| `position_apart_from_ack` | the applied position is not written with the ack | `a_fresh_node_fences_the_epoch_before_its_commits`, `a_fresh_node_knows_what_a_tailing_one_knows` |
| `failed_publish_forgotten` | the changes a publish read that did not land are dropped | `every_try_of_a_publish_reads_what_no_commit_has` |
| `later_reading_dropped` | a commit that lands drops what a later publish read | `every_try_of_a_publish_reads_what_no_commit_has` |
| `overflow_forgotten` | past the cap the changed blocks are dropped | `more_changes_than_are_remembered_lose_none` |
| `bad_row_whole` | a commit that leaves out a row it cannot decode says it is whole | `a_row_that_does_not_decode_makes_the_facts_not_whole` |
| `bad_row_read_once` | such a row is not looked at again | `a_row_that_does_not_decode_makes_the_facts_not_whole` |
| `cut_past_end_dropped` | a cut the log has is left out while another end waits | `what_the_log_has_is_kept_over_a_later_row` |
| `position_goes_back` | an ack of an older epoch takes the position back | `what_the_log_has_is_kept_over_a_later_row` |
| `drop_wait_after_ship` | `status` shows the wait for a drop that has shipped | `a_publish_waits_for_the_marker_and_for_a_drop` |
| `load_state_not_read` | the replay after a load goes by what the open read | `a_loaded_store_goes_by_its_facts_at_once` |
| `whole_before_outcomes` | a load says it knows the facts before they are in | `a_load_that_stops_leaves_the_facts_unknown` |
| `load_into_store_in_use` | facts are put into a store that is not being loaded | `a_load_that_stops_leaves_the_facts_unknown` |
| `load_of_another_position` | facts of another position are put in | `facts_that_cannot_be_read_are_an_error` |
| `splice_keeps_edited_facts` | facts edited from a replaced parent are committed | `facts_edited_from_a_parent_that_was_replaced_are_built_anew` |
| `splice_forgets_packs` | a spliced commit does not name the pack of its facts | `a_spliced_commit_names_the_pack_of_its_facts` |
| `unreadable_is_unknown` | a commit without facts stands in for one whose facts are unreadable | `a_commit_with_unreadable_facts_is_passed_over` |
| `no_fallback` | unreadable facts fail the load at once | `a_commit_with_unreadable_facts_is_passed_over` |
| `trims_not_carried`, `marks_not_carried`, `unvouched_not_carried` | a commit does not say what its author trimmed or could not vouch for | `a_loaded_store_knows_what_was_trimmed` |
| `unshipped_unvouched_carried` | an `Unvouched` that has not shipped is carried | `a_loaded_store_knows_what_was_trimmed` |
| `trims_not_read_after_load` | a loaded store goes on not knowing what was trimmed | `a_loaded_store_knows_what_was_trimmed` |
| `bad_row_not_doubted` | an outcome that does not decode is as if it never was | `a_row_that_does_not_decode_makes_the_facts_not_whole` |
| `stream_idx_zero_named` | a stream index put back to 0 is named | `a_stream_of_which_the_log_has_nothing_is_not_named` |
| `streamed_floor_skipped`, `streamed_unvouched_skipped` | a backup that installed the row ahead of the log skips it in the segment | `a_segment_installed_ahead_still_says_what_it_says_beside_the_namespace` |
| `shipped_tail_unnoted`, `unshipped_tail_noted`, `tail_noted_without_its_records`, `tail_mark_kept` | a holder that ships a tail again does not note what the log names now, notes it early, reads less than the segment, or keeps the mark | `a_shipped_tail_is_known_to_its_shipper_as_to_the_others` |

## Trimmed outcomes (ADR-88): mutation rows

`cargo test -p constellation-meta --lib trims_tests`,
`cargo test -p constellation-authority --lib -- deadrid d11g` and
`cargo test -p constellation-engine --lib mount_record` hold the tests of the
trim marks, the pins and the rows nobody vouches for. No simulated run may
refuse an op for a trimmed outcome (O7); `AUTHORITY_SIM_TRIM_MS` shortens the
retention to have outcomes trimmed in one.

| row | mutation | killer |
|---|---|---|
| `pin_not_published` | a requester does not name the ops it may still replay | `a_held_row_below_the_floor_is_pinned_and_runs_at_the_next_holder`, `a_requester_that_slept_does_not_run_an_answered_op_again` and 7 more |
| `floor_not_held_to_read` | a floor rises though those ops cannot be read | `a_floor_waits_for_rows_that_cannot_be_read` |
| `floor_moves_without_read` | a floor rises over ops that could not be read | `a_floor_waits_for_rows_that_cannot_be_read` |
| `new_rows_not_read` | the kept list of those ops misses a new row | `the_rows_a_requester_may_replay_are_named` |
| `queue_change_unnoticed` | the kept list misses a change of the replay queue | `the_rows_a_requester_may_replay_are_named` |
| `pins_without_shadows` | an op with a live shadow is not pinned | `the_rows_a_requester_may_replay_are_named` |
| `pins_without_queue` | a queued op is not pinned | `the_rows_a_requester_may_replay_are_named` |
| `pins_without_journal` | an op in a held journal row is not pinned | `the_rows_a_requester_may_replay_are_named` |
| `adopted_lost_on_error` | a read error loses the adopted rids | `the_rows_a_requester_may_replay_are_named` |
| `adopted_not_named` | an adopted rid is not pinned | `the_rows_a_requester_may_replay_are_named` |
| `trimmed_rid_runs` | an op at or below the mark runs | `a_holder_loaded_from_a_commit_does_not_run_a_queued_op_again`, `a_holder_that_knows_the_floor_from_the_log_does_not_run_a_queued_op_again` and 5 more |
| `mark_not_moved` | a trim does not move the mark | `a_pinned_rid_below_the_mark_runs`, `a_rebuilt_store_takes_over_what_the_side_does_not_know` and 2 more |
| `mark_ignored` | a rid at or below the mark counts as never seen | `a_pinned_rid_below_the_mark_runs`, `a_rebuilt_store_takes_over_what_the_side_does_not_know` and 2 more |
| `mark_alone` | the mark kills a pinned rid too | `a_pinned_rid_below_the_mark_runs`, `a_store_from_a_commit_or_an_older_version_does_not_know` |
| `outcome_not_looked_at` | a rid with an outcome counts as trimmed | `an_unvouched_rid_keeps_its_outcome_and_runs_nowhere` |
| `unknown_of_all_after_scope` | a store that does not know what was trimmed doubts every later incarnation | `only_incarnations_from_before_the_load_are_in_doubt` |
| `scope_doubts_nobody` | such a store doubts nobody | `only_incarnations_from_before_the_load_are_in_doubt` |
| `scope_widened_again` | a later mount widens the doubt again | `only_incarnations_from_before_the_load_are_in_doubt` |
| `load_keeps_known` | a load without facts goes on as if it knew | `a_rebuilt_store_takes_over_what_the_side_does_not_know`, `a_store_from_a_commit_or_an_older_version_does_not_know` and 1 more |
| `old_store_known` | a store of an older version counts as knowing | `a_store_from_a_commit_or_an_older_version_does_not_know` |
| `rebuild_drops_all` | a rebuild drops what was trimmed | `a_rebuilt_store_takes_over_what_the_side_does_not_know`, `an_unvouched_rid_keeps_its_outcome_and_runs_nowhere` and 1 more |
| `rebuild_drops_unknown` | a rebuild drops the doubt | `a_rebuilt_store_takes_over_what_the_side_does_not_know` |
| `rebuild_drops_scope` | a rebuild drops the scope of the doubt | `only_incarnations_from_before_the_load_are_in_doubt` |
| `rebuild_drops_unvouched` | a rebuild drops the `unvouched` rows | `an_unvouched_rid_keeps_its_outcome_and_runs_nowhere` |
| `unvouched_not_obeyed` | an op nobody vouches for runs | `an_unvouched_rid_keeps_its_outcome_and_runs_nowhere`, `an_unvouched_row_counts_once_the_log_has_it` |
| `unvouched_not_applied` | an `Unvouched` of the log is not kept | `an_unvouched_rid_keeps_its_outcome_and_runs_nowhere` |
| `unshipped_unvouched_counts` | an `Unvouched` that has not shipped settles the op | `an_unvouched_row_counts_once_the_log_has_it` |
| `taken_over_is_logged`, `strand_leaves_it`, `strand_takes_the_logs` | an `Unvouched` that came with another node's rows counts before it ships, or stays when it is stranded; one the log had goes with a second row's strand | `an_unvouched_row_taken_over_counts_once_it_shipped` |
| `shipped_unvouched_unnoted`, `strand_forgets_the_second` | of two `Unvouched` of one rid in the journal, the one that ships counts for nothing once the other is stranded | `one_of_two_unvouched_rows_that_ships_counts` |
| `refusal_hides_the_logs` | a second refusal of a rid takes the log's out of the commit | `a_second_refusal_does_not_hide_the_logs` |
| `rebuild_skips_index`, `fact_reads_as_zero`, `text_reads_lossy` | a rebuild goes on past a fact that does not decode | `a_rebuild_fails_on_a_fact_that_does_not_decode` |
| `stranded_unvouched_stays` | one that never reached the log stays | `an_unvouched_row_counts_once_the_log_has_it` |
| `outcome_after_unvouched` | the op is set aside though the log has its outcome | `a_holder_loaded_from_a_commit_does_not_run_a_queued_op_again`, `a_replay_nobody_can_vouch_for_is_kept_aside` and 3 more |
| `unacked_set_aside` | an op nobody was answered for is kept aside | `an_unvouched_replay_nobody_was_answered_for_is_forgotten` |
| `content_not_copied` | content is kept aside, not copied | `an_own_trimmed_replay_becomes_a_copy_or_is_kept_aside` |
| `unjournaled_refusal_final` | a refusal that could not be journaled is given | `a_refusal_that_cannot_be_journaled_is_not_given` |
| `inbox_position_not_answered` | a refused inbox op does not answer its position | `an_inbox_replay_of_a_trimmed_rid_is_logged_as_unvouched` |
| `own_replay_forgotten` | a holder forgets its own refused op | `a_takeover_leaves_a_trimmed_replay_and_what_follows_it_to_the_drain` |
| `aside_stays_queued` | an op kept aside stays in the queue | `a_takeover_leaves_a_trimmed_replay_and_what_follows_it_to_the_drain` |
| `own_mount_doubted` | a node doubts its own current incarnation | `a_loaded_replica_doubts_only_the_incarnations_before_it` |
| `no_record_not_doubted` | a node without a mount record doubts nobody | `a_loaded_replica_doubts_only_the_incarnations_before_it` |

Late changes ([ADR-152](../../explanation/DECISIONS.md#adr-152-a-late-delete-or-rename-is-kept-aside-not-run)):

| Planted fault | What it does | Test that fails |
|---|---|---|
| `late_change_sent` | a late delete goes to another node as something to run | `a_change_does_not_follow_the_lease_to_another_node` |
| `late_change_run` | a replay begun without the lease runs under a later claim | `what_another_nodes_lease_came_between_is_kept_aside` |
| `own_change_refused` | an own change is refused on a wrong word about the lease | `a_wrong_word_about_the_lease_does_not_refuse_an_own_change` |
| `program_waiting_kept` | a change a program asks about stays on this node | `a_change_its_program_still_waits_for_runs_at_the_next_holder` |
| `drain_runs_late` | the drain runs a late change | `a_late_change_leaves_what_another_node_made_and_is_kept_aside` and 9 more |
| `gate_runs_late` | a claim runs a late change | `a_node_that_takes_the_lease_back_does_not_run_its_late_change` |
| `late_change_forgotten` | a refused late change is not kept aside | `a_late_change_leaves_what_another_node_made_and_is_kept_aside` and 9 more |
| `content_replaces`, `publish_replaces` | late content replaces what is there | `late_content_becomes_a_conflict_copy` |
| `all_is_late` | a node that was alone all the time keeps its changes aside | `a_node_that_was_alone_all_the_time_runs_its_changes` |
| `nothing_is_late` | another holder in between does not count | `a_node_that_takes_the_lease_back_does_not_run_its_late_change` and 2 more |
| `stream_not_seen`, `any_stream` | a change of a live own stream does not run in it, or one of an older stream does | `a_change_of_a_live_own_stream_may_run_in_it` |
| `copy_row_current` | a row of a given-up group counts as made in this node's tenure | `a_change_of_a_given_up_group_is_kept_aside` |
| `record_replaces` | the bare record of a late create replaces a newer file | `a_late_new_name_of_a_given_up_group_leaves_the_newer_one` |
| `taken_hold_keeps_since` | a row from before a taken hold counts as current | `a_row_from_before_a_taken_hold_is_late` |
| `unread_is_late` | a failed read counts as late | `a_change_waits_while_its_origin_cannot_be_read` |
| `late_blocks_others` | a late change holds up replays of other files | `a_late_change_does_not_hold_up_other_files` |
| `asks_never` | the root isn't asked about a change of a live own stream that must not be sent | `a_change_that_a_drop_took_back_runs_again_in_its_stream` |
| `ask_disowns` | the root takes back a placed grant whose node only asks | the same |
| `ask_may_run` | the question carries the change to run | the same |
| `ask_refuses` | the root refuses the change for good when the node asks while its grant is being taken back | `a_question_while_the_grant_is_taken_back_refuses_nothing` |
| `ask_drops` | the node's question drops the copy of the change that waits at the root for the grant's end | `a_first_send_that_comes_late_does_not_run_beside_the_stream` |
| `ask_keeps_fresh` | the node's question makes a copy that waits at the root count as new | `a_question_does_not_keep_a_waiting_copy_fresh` |
| `late_copy_runs` | the root, or its inbox, runs a late copy although the log has a row with its number (that the root runs nothing in a live delegation is not shown by it) | `a_first_send_that_comes_late_does_not_run_beside_the_stream` |

`kept-aside --settled` ([ADR-152](../../explanation/DECISIONS.md#adr-152-a-late-delete-or-rename-is-kept-aside-not-run)):

| Planted fault | What it does | Test that fails |
|---|---|---|
| `removed_first` | the change goes before the file has its name | `a_stop_between_the_file_and_the_removal_loses_nothing` |
| `not_compared` | the removal does not compare the change with what was saved | `a_change_that_is_not_what_was_saved_stays` |
| `one_by_one` | the changes before one that is refused are removed | `a_change_that_another_ones_name_rests_on_goes_with_it`, `a_change_that_cannot_be_read_stays_and_holds_up_no_other` |
| `no_question` | content that no file has needs no word | `content_that_no_file_has_needs_a_word_and_is_saved` |
| `content_skipped` | content that can't be read is left out | `content_that_cannot_be_read_keeps_its_change` |
| `queued_write_ignored` | a change that a queued write needs goes | `a_change_that_a_queued_write_needs_stays` |
| `cut_off_is_whole` | an archive without its end counts as whole | `an_archive_that_is_cut_off_removes_nothing` |
| `pod_is_a_place` | a file may be made in a pod | `a_file_is_made_only_where_it_lasts` |
| `any_checksum` | the checksum of the archive is not compared | `changes_go_for_the_checksum_of_their_archive` |
| `goes_alone` | the change that makes a file goes without those about it | `a_change_that_another_ones_name_rests_on_goes_with_it` |
| `not_read_back` | the file is not read back | `a_file_that_does_not_read_back_gets_no_name` |
| `held_is_named` | a deleted file that something still holds counts as named | `a_deleted_file_that_is_still_held_names_nothing` |
| `order_counts` | the archive follows the order of the ids in the call | `changes_go_for_the_checksum_of_their_archive` |

## Host-load campaign: load profiles, invariant checkers, `tools/load-campaign`

The requirement: under CPU starvation, scheduling delays, process pauses,
slow disk and `fsync`, slow or jittery S3 and peer links, and clocks
at any offset from each other (a rate error within 0.1 % per node; plan 43 C7b), constellation never corrupts data, loses an
acknowledged write, returns an error the documented semantics do not
allow, lets two holders act at once, or hangs; only latency degrades.
Phase 0 is the tooling that checks exactly that.

**Host lag and `inconclusive`** (`crates/harness/src/hostlag.rs`). Every
`harness run` scenario runs with a probe thread that sleeps 50 ms in a
loop and records each wake-up's lateness, plus `/proc/pressure` averages;
the summary is the scenario's `host_lag` in the results file. A scenario's
wall-clock upper bound on a latency goes through
`hostlag::latency_bound(what, started, measured, protocol, bound)`, where
`protocol` is the protocol's own part of the bound (a TTL plus margin, the
takeover window) and the rest is host slack. Exceeded, the bound is
*inconclusive* — noted with the rule that fired, the scenario goes on —
when:

1. *lost time*: the time the probes lost in the measured window (plus
   injected pauses) covers the excess — in any lane;
2. under a load profile only, *single stall*: one stall was longer than
   the slack and the excess is within one more protocol cycle (plus the
   lost time);
3. under a load profile only, *probe-blind injector*: a runtime hog, store
   stall, S3 or link fault actually applied to a daemon of the scenario
   (CPU throttling and pauses are measured by the probes, a clock offset
   adds no latency: they never excuse by themselves).

The probes are the harness's own sleeping thread, one in each throttled
daemon's cgroup under a load profile, and a **disk-write probe**: every
50 ms a thread overwrites 4 KiB of a hidden file in each client's work
directory with a buffered `write(2)` (no sync) and records how long the call
took, one thread per device (`hostlag::add_disk_probe`, started by
`Client::new`; `CONSTELLATION_HARNESS_NO_DISK_PROBE=1` turns it off). A
buffered write returns at once unless the filesystem throttles writers or is
held up (dirty-page throttling behind a stalled device, a journal commit, a
btrfs transaction), which is what makes a daemon's metadata writes slow
without taking a CPU; its summary is the `disk` source of `host_lag`. It excuses a latency
bound **only in a run with a load profile** (`CONSTELLATION_HARNESS_LOAD`
set: a load campaign): in an ordinary run it is recorded in the summary and
named in a failure's message, and excuses nothing, since a buffered write
also stalls on the daemon's own sync traffic and a daemon-caused I/O
regression must still fail. A
bound over a median or another quantile of many operations uses
`hostlag::latency_bound_over(what, (from, to), measured, protocol, bound)`,
the window being the whole span the operations were taken over.

Nothing excuses a measurement past 3 × the bound (or the bound plus all
the lost time): that is a failure ("latency may degrade" is not "may
hang"). Otherwise an exceeded bound fails as a latency regression. A
scenario with an inconclusive bound and every other check green is
reported `inconclusive`; `harness run --fail-inconclusive` (or
`CONSTELLATION_HARNESS_INCONCLUSIVE=fail`) reports it failed instead, and
`tests/parity.py --max-inconclusive N` (default 2, the nightly sets it)
fails a lane with more. Correctness assertions (data, exclusion, fencing,
counters, errno, hangs) stay hard failures, and protocol *lower* bounds
("not granted before TTL + margin") stay exact. `harness host-lag
--seconds N` runs the probe alone (JSON), to qualify a host or run beside
a soak. `eventually` deadlines (liveness) stretch by
`CONSTELLATION_HARNESS_DEADLINE_SCALE` (default 1; the runner uses 3 under
load).

Which bounds are latency and which are contracts (load campaign §4):

| Scenario | Bound | Verdict |
|---|---|---|
| `log-sink-stall` (`logsink.rs`) | no takeover, no epoch change, no append ≥ 2 s, no delegation reclaimed or lapsed while a daemon's log sink stalls 12 s; part B's ops < 1 s | contract (the stall must be shown: `log.longest_write_ms`); the 2 s and 1 s bounds: latency |
| `delegate-*` (`delegroot.rs`) | failover write ≤ takeover + the successor's logged quarantine (`wait_ms`) + 6.5 s; on the new root ≤ TTL + 3 s + 12 s; after a handoff ≤ 3 s or 2 × the control | latency. No write error, the takeover, by seal when listed, a counted quarantine logged and never longer than configured (`Timings::ack_floor_wait`, the drift tripwire): exact |
| `backup-failover` (`m9.rs`) | `backup_takeovers` and `seals` counted | contract; the takeover < TTL/2: latency |
| `ack-s3-failover` (`m9.rs`) | `s3_fast_takeovers` counted, one newer holder, a counted quarantine logged and within the configured cap | contract; B's write across it ≤ max(TTL/2, takeover + the logged quarantine + 6.5 s): latency |
| `delegate-crash`, `delegate-crash-default-ttl` (`m11.rs`) | reclaimed, not before the default TTL | contract; c's write ≤ TTL-based bound: latency |
| `flock-cross-node` | granted ≥ 1.4 s after the request | contract (exact) |
| `flock-counters` | < 2.5 s without a new lock | contract: no handover waits for an expiry |
| `lock-two-processes` | the version read under each lock; A's turn ends before B's 30 s write, B's waiter after it | contract |
| `lock-holder-partitioned` | granted ≥ TTL/2 after the cut, B's write waiting (none acknowledged) at C's grant, `EIO` after the heal | contract; ≤ TTL + 1 s + 4 s: latency |
| `lock-holder-killed-contention` | stall ≥ TTL/4 + margin, `expired == 1`, phase 2 no outwait, counter exact, largest gap < 5 × TTL | contract; stall ≤ TTL + margin + 3 s, largest gap < TTL, next waiter < (TTL + margin)/2: latency |
| `lock-failover` | no EIO across the failover, contender always refused | contract (an EIO is an error to the application, never latency) |
| `cto-recall-unreachable` (`m8.rs`) | close ≥ TTL + margin − 0.3 s, a recall outwaited, R reads the new content | contract; ≤ TTL + margin + 3 s: latency |
| `takeover-resolves-awaiting-close` (`m6.rs`) | B's close succeeds under a newer epoch, reads back | contract; < 15 s after A stalled: latency |
| `session-wait-degrades` (`m6.rs`) | degraded read ≥ budget, no new timeout once shipped | contract; degraded < 3 × budget, recovered < 500 ms: latency |
| `fsync-soft-timeout`, `fsync-interrupt` | answered ≥ 1.9 s; killed process gone within 30 s (or the hang bound if shorter) | contract; < 15 s, gone < 5 s: latency |
| `writeback-close-metered-nonowner` (`lifecycle.rs`) | back close and the op after it < 10 s (the bug was a 120 s stall) | latency |
| `stale-daemon-lock` (`rejoin.rs`) | gives up by itself, names the holder | contract; < 30 s: latency |
| `snapshot-busy-latency` | snapshot holds every acknowledged write and nothing later | contract; ≤ 3 × idle + 2 s: latency |
| `inbox-withdraw-hole` (`ec2.rs`) | tombstone read, inbox executed, no lease path | contract; each write ≤ 20 s: latency |

`snapsched-write-overhead`'s "the policy never moves the lease" is left
to the F2 work, which can use `hostlag::lag_between` and
`hostlag::inconclusive` for its seal-under-lag case.

**Load profiles** (`crates/harness/src/load.rs`):
`CONSTELLATION_HARNESS_LOAD=<item>[,<item>...]` applies to every daemon a
scenario spawns; an item is a preset or `kind[:arg...][@node]`:

| Item | Injector |
|---|---|
| `cpu:<pct>`, `cpu:bursty[:hi:lo:period_ms]` (`cpu25`, `cpu10`, `cpu-bursty`) | the daemon in a cgroup v2 of its own (`/sys/fs/cgroup/cst-load-<pid>/<node>-<pid>`) at `cpu.max` (percent of one CPU), with a probe process inside it so the lag the daemon sees is measured; bursty toggles 100 % / 2 % every 3 s |
| `hogs[:cpu=N][:load=P][:vm=N][:vmbytes=S][:io=N][:hdd=N][:hddbytes=S]` (`hogs`) | `stress-ng` beside the scenario, killed with its process group at the end |
| `pause:<dur>[:every_ms]` (`pause-takeover`, `pause-lock-lapse`) | `SIGSTOP`/`SIGCONT` of the daemon; `<dur>` is ms or a boundary of `crates/harness/src/timings.rs` with an offset: `takeover`, `lock-half`, `lock-lapse`, `lock-outwait`, `deleg-half`, `deleg-lapse`, `deleg-outwait`, `holder-stall`, `lease-half`, `lease-ttl` (e.g. `lock-lapse+500`), from the daemon's own environment. Injected pauses count as host lag |
| `step-pause:<dur>[:every_ms]` (`step-pause`) | the daemon stops itself between `Core::handle` and the dispatch of the step's actions (`CONSTELLATION_FAULT_STEP_PAUSE_FILE`), then is resumed after `<dur>` |
| `store-stall:<ms>[:every_ms]` (`store-stall5`, `store-stall20`) | one ordinary metadata write holds the writer lock `<ms>` (`CONSTELLATION_FAULT_STORE_STALL_FILE`: `<ms>` stalls every non-priority write while the file exists, `<ms> once` one), so the core's step waits behind it |
| `log-stall:<ms>[:every_ms]` (`log-stall12` = `log-stall:12000:20000`) | one write to the daemon's log sink sleeps `<ms>` holding std's stderr lock (`CONSTELLATION_FAULT_LOG_STALL_FILE`, written whole by a rename as `<ms> once pid=<pid>` every `every_ms`: a stalled `write(2)` to a busy disk, plan 44). **Not probe-blind**: the daemon's log writer never blocks a thread, so a log stall costs the workload no latency and the latency bounds apply |
| `runtime-hog:<n>:<ms>[:gap_ms]` (`runtime-hog`) | `CONSTELLATION_FAULT_RUNTIME_HOG`: `n` tasks block tokio workers `ms` at a time |
| `s3:latency:<ms>:<jitter>`, `s3:bandwidth:<kBps>`, `s3:slicer:<bytes>:<delay_us>`, `s3:blackhole:<ms>[:at_ms]` (`s3-jitter`, `s3-jitter-high`, `s3-blackhole`, `s3-slow`) | toxiproxy toxics named `load-*` (a scenario's `heal` keeps them) on its `s3` proxy, and on a `load-s3` proxy that clients given the direct endpoint are routed through, so every client gets them without the scenario's own cuts reaching more clients |
| `net:<netem args...>`, `net:flap` (`net-lan`, `net-wan`, `net-lossy`, `net-flap`) | `tc netem` on `lo` for the daemon's own UDP (P2P) ports, found from `/proc/<pid>/fd`: a `prio` root with one netem band per node; flap drops everything 2 s in 10 |
| `clock:<±ms>`, `clock:spread:<ms>` (`clock-skew`) | `CONSTELLATION_FAULT_CLOCK_OFFSET_MS` on the protocol clock (`store_s3::lease::now_unix_ms`, which leases, grants, tokens and the core's `now` read), any offset up to a day (`load::MAX_CLOCK_OFFSET_MS`; plan 43 C7b removed the ±500 ms cap: safety assumes a rate bound per node and no offset bound). `clock-skew` is `clock:spread:400`; `clock-offset-large` is `clock:spread:90000` (one node 90 s ahead, the next 90 s behind, and so on: beyond the 20 s lease TTL the scenarios run with). The log checkers and the stale-generation watch of `campaign_load` take the offset (and the steps) the harness itself injected off a daemon's stamps, so they hold for any offset; a scenario can set a node's offset itself (`load::set_scenario_clock_offset`, `lease-claimant-ahead`) |
| `clock:step:<±ms>:<at_ms>[@node]` | at `<at_ms>` after the daemon spawned, its protocol wall clock steps by `<ms>` (`CONSTELLATION_FAULT_CLOCK_STEP_FILE`, plan 43 C7-H1; the item's `@node` is its last `@`, so the plan's `clock:step:<ms>@<s>` form is not used). Only the wall reading moves (stepping the host clock would move every container's): the honour clock follows a forward step once, a backward one and the wait clock move nothing. The file holds the node's **cumulative** step, written whole by a rename; a daemon polls it every 100 ms on a thread of its own and writes `<file>.applied` once the step is in force, which the harness waits for. Steps are not capped at ±500 ms (constant offsets are), they are kept across a restart of the daemon (armed once per node: the restarted daemon starts stepped and the step is not applied again), and `status.clock` counts them (`steps_forward`, `steps_backward`, `stepped_ms_total`, `last_step_ms`, `honour_ahead_ms`, `wait_behind_ms`). The harness keeps each node's step history; the log checkers read a daemon's `at_ms` with the offset **and the steps in force at the log line's time** removed, and `campaign_load`'s stale-generation watch adds the node's step to its skew term |
| `clock:rate:<±ppm>[:unbudgeted][@node]` | the daemon's boot, raw and monotonic clocks run at `1 + ppm/1e6` of the host's rate from its start, its wall does not (`CONSTELLATION_FAULT_CLOCK_RATE_PPM`, read once by `platform::clock::protocol()`; plan 43 C7a): an oscillator off by `ppm` under a disciplined wall. Unless `:unbudgeted` the node's rate budget is raised to cover it (`CONSTELLATION_CLOCK_RATE_BUDGET_PPM = max(1000, |ppm|)`: each node budgets its own oscillator); both values are refused from 500 000 ppm, the engine logs them once at start-up. The budget is carried into `Config::clock_rate_budget_ppm` and the clock (C7a): WAIT counts `1/(1+ρ)` of the skewed raw clock and HONOUR `1/(1−ρ)` of it, the timers sleep `ρ` longer, and the beat cap's span is `M/(4ρ)`; `:unbudgeted` is the stress run (the oscillator beyond what the clocks budget). `status.clock.rate_budget_ppm` shows it, and the harness prints it with the step counters |
| `reboot[@node]` | the daemon's restarts are reboots (plan 43 C7a): every spawn after its first starts on a new boot id (`CONSTELLATION_FAULT_BOOT_ID`, 16 hex digits, distinct per boot and per harness process), so the restart horizons it left (lock grants, read grants, the takeover floor, the promise) are read as the span they were written with, not as time left on the old boot's raw clock; the node's wall step (`clock:step`, cumulative, kept across a restart) is kept across the reboot, so a node under both comes back with its clock stepped. A scenario reboots one restart by hand with `load::reboot_next(node)` before it mounts the daemon again; `lock-owner-reboot` does |

`cpu` and `net` need root (`sudo -n`; the run fails at its start without
it, and without `tc`/stress-ng for the items that need them). Per-daemon
network namespaces were the review's first idea; they do not work here:
`ip netns exec` gives the daemon a private mount namespace (its FUSE mount
is invisible to the harness), it would run as root behind `sudo`, and the
S3 endpoint is a loopback port other namespaces cannot reach. The
fault hooks are compiled in like the other `CONSTELLATION_FAULT_*` and
cost one cached lookup when unset.

**Invariant checkers** (`crates/harness/src/verify.rs`).
`CONSTELLATION_HARNESS_VERIFY=1` keeps every daemon log under
`CONSTELLATION_HARNESS_LOG_DIR/<scenario>/<node>/`, adds
`constellation::token_exec=debug,constellation_authority::core::locks=debug`
to the daemons' `RUST_LOG`, sets the FUSE stall watch to half the hang
bound with backtraces, and runs after every scenario: the **fencing-token
order** (no op tagged with a grant passes its check — `tagged op
executed`, the protocol clock, offsets of `clock:` items removed — or
*lands* — `tagged op landed … host_us=`, the host clock read to the µs
after the op's write committed, logged by both tagged write funnels —
after a conflicting grant of the inode went to another node, from
`granted a lock … minter= seq=` lines, stamped to the µs; the landed line is what shows finding F1's write admitted
before its grant ended and committed after a successor's grant), **lease
epochs** (one node per `acquired the lease` epoch), and, when its S3
environment goes, the **bucket log** (epochs monotone, one node per epoch,
every rid completed once; segments listed and decoded are reported). A
checker that read nothing it should have is a failure, not a pass: marker
lines that do not parse, tagged ops without any landed line, a kept log
that is gone, segments that do not decode (E2E aside), a log dir that
cannot be made. The **hang watch** polls every daemon's in-flight FUSE
requests: one older than `CONSTELLATION_HARNESS_HANG_S` (120 s) that is
not a blocking lock wait (nor an `fsync` across an injected S3 outage)
fails the scenario, keeps gdb (or eu-stack) backtraces and each thread's
state and `wchan` next to the logs, and aborts the FUSE connection so the
run goes on. A control socket silent that long fails it too, with
backtraces, but its connection is aborted only at twice the bound (a
starved control service may sit beside FUSE threads still moving). `CONSTELLATION_HARNESS_SCENARIO_TIMEOUT_S` bounds a whole scenario the
same way (and a scenario still blocked a minute after its daemons'
connections were aborted ends the run, with the rest reported skipped).
For workloads: self-describing payloads (`verify::payload`,
`check_payload`: path, writer, sequence, body derived from them), the
acknowledged-write ledger (`verify::Ledger`: every acknowledged write —
`fsync` returned; the `close` is checked and its error is the
application's — rename and unlink; a failed op leaves its paths in
doubt until acknowledged again, and a rename moves its source's doubt to
the new name; at the end each is intact, or in a
`.constellation-conflict` copy while the path holds another version
someone wrote (searched wherever the engine puts one: beside the file,
or at the root of the mount or of any mounted view above it), or
lost/corrupt/wrong/phantom; corrupt bytes at a path are
corruption whatever copy exists; an undone unlink only when a refused
replay was counted, or as the late landing of an op answered in doubt
(`EIO` at the client deadline: a stranded execution may still be
replayed by rid on a node's drain, once, after the application's later
ops on the name): a create's name back empty, a rename's target back
with what its source held, nothing else; checked after quiescence, no
speculation outstanding nor replay pending on any node), the protocol
counters it depends on
(`verify::counters`: rolled back, replayed, refused replays, conflict
copies, depositions, outwaited grants, seals), and the errno
classification (`verify::ErrnoLog`, counted per class: EIO under a lock
only as many as the node fenced, EAGAIN on a non-blocking lock — counted
apart, for F6's rate — ENOLCK for a new lock during an S3 outage, ESTALE
on a removed file, EINTR on a killed fsync, EIO under a soft fsync
timeout; an EIO in doubt past the client deadline is a bug unless
`CONSTELLATION_HARNESS_ALLOW_IN_DOUBT=1`; a node's `locks.grace_wait_gave_up`
above 0 — a non-blocking lock that waited out `lock_owner_wait_max_ms` for
an owner's grace and failed `EAGAIN` — is a bug of the class
`grace-wait-gave-up`, whether or not the workload recorded the error;
so is a node's `locks.grace_wait_refused_ring` or `grace_wait_refused_pool`
above 0 (a wait that could not begin, for want of a ring queue entry or a
thread, and failed `EAGAIN` as before F-b: class `grace-wait-refused`),
and so is a node's `locks.lapse_park_refused_ring` or
`lapse_park_refused_pool` above 0 (an op parked behind a lapsing lock grant
that could not be held and failed `EIO` at once, plan 43 C7-F F-c: class
`lapse-park-refused`; a park that the owner refused is a fenced `EIO` and
counts as one);
anything else is a bug). The
workload's rename and unlink drop `ENOENT` only for a name its ledger does
not hold (the unlink picks a name by arithmetic, so it mostly names a file
never renamed into place or already unlinked). For a name the ledger holds
as acknowledged made and not removed since, in a directory no other node,
process or load item touches, `ENOENT` is the filesystem refusing the
application's own effect: an error of class `enoent-owned`, counted in
`errors by class`, failing the scenario with the path, the op and the
ledger's last certain op on the name. A name whose last write, rename or
unlink failed, or that a failed rename or unlink ever touched (an op
answered in doubt may still land, once, later), stays ignored: its state is
open. `load-probe` (a campaign-only scenario, `harness list`) runs them
all on two nodes (and fails if the log checkers parsed no grant, tagged
op, landed write or lease acquisition: its counter guarantees them);
`CONSTELLATION_HARNESS_LOAD_PROBE_BREAK=<data|ledger|exclusion|token|
split-brain|log-drop|errno|enoent|stall|log-missing|latency|latency-mild>` breaks one on
purpose and must fail naming it (`log-drop` forges a `log lines dropped`
summary line in `a`'s log and must fail naming `log line(s) dropped`)
(`latency-mild`, 2.5 s against a 1 s
bound, is inconclusive under an applied probe-blind injector only).
`load-probe` mounts `a` first, so `a` holds the root and a pause aimed at
`b` (`pause:...@b`) never touches it. `load-probe-takeover` is the same
workload with `b` mounted first, started once `b` lists `a` as its backup
(so the first pause meets a seal, not a lease expiry): a pause aimed at `b`
deposes the root, and `a`, its backup and the delegate of its own
directory (`w-a`), seals and takes over through its backup with its own
delegate rows stranded (about 110 to 170 rows in a run), the gate
replaying them while the node's own writes go on. It fails a cell whose
profile pauses `b` by name (`pause:...@b`; not a `step-pause`, whose 2 s
steps may stay under the seal window) when the other node's
`backup_takeovers` is still 0 afterwards: such a cell proved nothing. It is
the cell that found the truncate loss across a takeover and the one where
a write of the delegate's own, admitted before the gate's strand, executed
between the strand and the replay (the takeover fence,
`Meta::begin_local`). The runner's `takeover` phase runs it under the
targeted pause profiles, and phase 3 under its own list.

**A log that lost lines, and the `kill -9` tail** (plan 44). A daemon's
log writer never blocks a thread: lines go into a queue and are dropped,
counted and marked when the log's sink stalls longer than the queue holds
(`CONSTELLATION_LOG_QUEUE_BYTES`, 16 MiB by default). The verification
checkers read the daemons' logs, so a dropped line is a check that could not
see it, and the harness is built so that never happens silently:

- every daemon the harness starts gets a 128 MiB queue
  (`CONSTELLATION_LOG_QUEUE_BYTES=134217728`, `Client::cmd`, before the
  client's own `env`; a scenario may override it), which holds a 12 s sink
  stall at 10 MB/s of logging. Not `0`, the synchronous writer: the loaded
  runs are where the blocking was found. The hang watch keeps the largest
  `log.queued_bytes_max` it polled, and the scenario's verify summary prints
  it (`verify: log queue peak N bytes of 134217728`); the campaign records it
  per cell and requires 4x headroom;
- `check_blind` counts a fifth marker, `log lines dropped`, per log (raw
  and parsed, so a format drift is caught like the other markers) and fails
  the scenario naming the log and the count (`checker blind: <label>: <n>
  log line(s) dropped ...`); the hang watch fails it too when a daemon's
  `node.status` has `log.dropped_lines` above 0 (this also covers a daemon
  killed before its summary line reached the file), and a status without
  that field is schema drift, and `log.sink_errors` above 0 (a full or
  failing disk under `mount.log`: the failed chunks are lost lines) is a
  violation of its own that no declaration excuses. A scenario that drops on
  purpose declares it: `verify::expect_log_drops(&client)` (reported, not a
  violation). Lines a handover's `exec` took are dropped lines too (the new
  image counts them and writes a summary line), so they fail the run unless
  declared;
- a `kill -9` loses what the daemon's writer had queued. With verification
  on, `Client::kill9` and `kill9_within` first call `node.logs.flush`
  (500 ms for the writer, 1.5 s for the call) unless the daemon is stopped.
  A complete flush leaves the same microsecond window between an op's commit
  and its log line as before the queue. What a flush could not write, a
  failed call and a stopped daemon are printed (`verify: b's mount.log may
  lack up to N line(s) logged before its kill -9 (<why>)`) and counted in
  the scenario's verify summary as **partial tails**: a note, never a
  violation, since a killed process's last lines are not a property of the
  daemon. The barrier costs a control round trip, and up to 1.5 s behind a
  stalled sink, before every kill: a scenario that kills inside a timing window
  under a `log-stall` item can miss it;
- `CONSTELLATION_HARNESS_LOAD_PROBE_BREAK=log-drop` (above) proves the
  check; the `log-stall` load item (above) stalls a daemon's sink, and
  `upgrade-under-load` checks that across its three upgrades the log has, in
  order, each `exec'ing the new binary` line followed by the new image's
  `resuming a handed-over daemon` line and no loss, also under a `log-stall`
  item: a stall that overlaps an `exec` leaves the old image's unwritten
  queue to the new image through a memfd (plan 44 W6), which writes it first
  and in order, so nothing is lost and no `log lines dropped` line appears
  (the check fails on one, and on a `could not hand its log over` warning,
  which only a failed memfd would write);
- `log-sink-stall` (`scenarios/logsink.rs`, in the default catalog;
  `kind` skips it: the stall is a fault file on the node's host). Part A: `b`
  the root's holder with `a` its backup, an `flock` holder on `b` appending
  and `fsync`ing every 100 ms, `b`'s sink stalled 12 s three times, 15 s
  apart, `b` at `info` plus the lock targets at `debug`: `a` takes nothing
  over, `b`'s epoch holds, no append waits 2 s, `b`'s `log.longest_write_ms`
  shows the stall (else the scenario proved nothing and fails),
  `log.dropped_lines` is 0 and `b`'s log has lines stamped inside each
  window (queued, not lost). Part B: a lone node, 64 KiB queue, `RUST_LOG=debug`,
  `expect_log_drops`, one 5 s stall under a workload: lines were dropped,
  the log's `log lines dropped` lines sum to the status counter and are as
  many as `drop_episodes`, no op waited 1 s (the stall is armed for the
  node's pid). Part C: `/d1` delegated to
  `b` (5 s grants), a writer on `b`, `b`'s sink stalled 12 s twice: `b`'s
  generation unchanged, `a` reclaimed and recalled nothing, `b`'s grant never
  lapsed, no write error, no write waits 2 s (a stalled core no longer loses the
  delegation, since the off-core renewal lane, so the latency is what shows the
  synchronous writer). **The control arm**
  (`CONSTELLATION_HARNESS_LOG_SINK_STALL_CONTROL=1`, run once per gate)
  runs A, B and C with `CONSTELLATION_LOG_QUEUE_BYTES=0`: the synchronous
  writer, where the fault sleeps in the logging thread as a stalled disk did
  before plan 44. They must **fail** their assertions (a takeover or seal of
  `b`, a lost delegation, an error, a slow append, an op that waited the
  stall out); a control arm that passes fails the scenario.

**The runner** (`tools/load-campaign/run.py`) runs a
phase/profile/scenario/seed matrix, one `harness run` per cell with
verification on, a private docker prefix, the scenario timeout and a wall
timeout, and writes `<out>/<phase>/<profile>/<scenario>/seed-<n>/`
(`results.json`, `harness.log`, `logs/`, `run.json`) and
`<out>/summary.{md,json}`; exit 1 when a cell failed (or a deliberate
break was missed). Under a pause profile not aimed at one node, the
scenarios whose exact asserts assume no lock holder or delegate is ever
paused (`lock-*`, `flock-cross-node`, `sqlite-two-nodes`,
`git-under-flock*`, `delegate-*`, `root-failover-with-delegates`: a
holder paused past its grant is fenced with `EIO` by contract) are
reported `excluded`; aim the pause at a non-holder (`@node`) instead. Under
a profile whose network delay makes a round trip longer than the backup RTT
budget (`net-wan`, `net-lossy`, `net:delay:<N>ms` with 2 N over 5 ms), the
scenarios that need a backup (`NEEDS_BACKUP` in `run.py`: `backup-*`,
`lock-failover`, `delegate-root-loss`, `load-probe-takeover`, ...) are
`excluded` too: no peer is a backup candidate past the budget, by design
(`CONSTELLATION_BACKUP_RTT_BUDGET_MS`, DESIGN layer B). A pause aimed at a
lock's holder (`pause:...@b`) is outwaited by the owner like a dead one, so
`lock-holder-killed-contention` allows one more outwaited grant per pause
of that holder and stays exact otherwise:

```sh
# every injector under load-probe, then every checker's deliberate break
tools/load-campaign/run.py --out /tmp/load-smoke --phase smoke \
    --bin target/release/constellation --notice "$LOAD_NOTICE_FILE"
# phase 2 or 3 of the campaign (§5.3/§5.4 scenario and profile lists)
tools/load-campaign/run.py --out /tmp/load-p3 --phase 3 --seeds 42,43,44
# a cell by hand; `dm-delay` puts the run's TMPDIR on a dm-delay disk
tools/load-campaign/run.py --out /tmp/load-x --scenario 'lock-*' \
    --profile 'cpu:25@a' --profile dm-delay,hogs --seeds 7
tools/load-campaign/run.py --summarize /tmp/load-p3
# plan 43 C7a: the lock scenarios of phase 3 under rate errors (1 000 ppm off
# in opposite directions on a and b, then a 5 % off and budgeted)
tools/load-campaign/run.py --out /tmp/load-rate --phase clock-rate
# plan 43 C7b: offsets far beyond the old margin: every node 5 s ahead, a 5 s
# spread, node b a minute behind (the harness's offset cap is gone)
tools/load-campaign/run.py --out /tmp/load-offset --phase clock-offset
```

The runner's own `dm-delay` profile item puts the run's `TMPDIR` (state
dirs, caches, stress-ng's files) on an ext4 over `dm-delay` over a loop
file, 20 ms reads and 100 ms writes by default (`--dm-delay-ms`): at the
review's 500/2000 ms a fresh mount's metadata bootstrap alone takes tens
of minutes (it is fsync-bound: 18 s at 5/20 ms, over 6 min at 100/400 ms).

`tools/load-campaign/inject.sh` is the shell twin for processes the
harness did not spawn (the chaos soak, §5.5): `cpu`, `cpu-bursty`,
`pause`, `hogs-start`, `netem`, `store-stall`, `toxic`, `dmdelay-up`,
`rotate <secs> <pid>...` (the soak's rotating schedule) and `cleanup`.
What `inject.sh` creates belongs to an owner pid (`CST_LOAD_OWNER`, which
the runner sets to its own; else the calling shell): the `lo` qdisc's
marker (`/tmp/cst-load-netem.marker`, shared with the harness) and dm
devices named `cst-load-dm-<owner>-*`. `cleanup` removes only what belongs
to this owner or to a dead one — daemons a dead run's injectors left
stopped, dead runs' cgroups, the qdisc, those dm devices — never a live
run's (`cleanup --force` removes everything with the prefix, for a host
nobody else uses). The runner's final cleanup is skipped while the
`--notice` file has another run's line. The harness sweeps a crashed
run's cgroups and `lo` qdisc itself (a live one's is left alone), and a
guard process thaws any daemon its injectors hold stopped if the harness
dies.

The campaign's own scenarios (`harness list`: run by name only, but for
`fence-token-at-write`; phase 2's and phase 3's presets run them):

| Scenario | What must hold |
|---|---|
| `lock-stall-lone-node` | `lock-lapse-lone-node`'s workload with one metadata write holding the writer lock 5/12/20 s (`CONSTELLATION_HARNESS_LONE_STALLS_MS`): with the lock lane (plan 41 L3) no op answers EIO, no owner is fenced and the lock is never lost (`locks.lane.own_renewals > 0`); the tree exactly what answered OK, fsck clean, also after a remount; `CONSTELLATION_HARNESS_LONE_LANE=off` expects the lapse (the fail-before) |
| `fence-token-at-write` (F1; in the default catalog) | a lone node: a rename under a `flock`ed grant passes its token check, its write is held 10 s (the store-stall hook for that caller only: `caller=<task id>`) while the daemon is frozen past the grant's window; it must not land under the ended grant: `EIO`, or (plan 43 C7-F F-c) `OK` from a fresh token once the node's own late renewal was admitted. The next holder's ref is what the file holds. Failed before F1's fix (the token checked again under the writer lock; there, `OK` with no late renewal behind it) |
| `lock-contention-paused-holder` | the flock'ed counter on three nodes, the holder frozen across lock-half, lock-lapse ∓ 500 ms and lock-outwait + 500 ms: exact count, an op after the thaw EIO only when fenced, and always EIO when the freeze outlasted the window the holder honours (lock-lapse and past) or the owner outwaited the grant; a failed `fsync` is the application's error (EIO there is the fence) |
| `lock-contention-stalled-owner` | the counter while the owner's store stalls 5/12/20 s (`CONSTELLATION_HARNESS_STALLS_MS`): exact count, token order (checks and landed writes), errno classes |
| `lock-owner-reboot` | the counter on three nodes with no backup; the lock owner (the lease holder) killed and mounted again (an op on its own mount makes it take its lease), as a process restart in one fresh cluster and as a reboot (a new boot id) in another: the count exact, the errno classes in the documented set, the lease holder afterwards and the longest time the counter stood still within 45 s of the kill printed for each (a rebooted owner cannot subtract the time since its last horizon write: it waits the span the horizon was written with) |
| `delegate-paused-across-ttl` | the delegate frozen around its grant's lapse and outwait under its writes and a root-side cross-subtree rename: every acknowledged write there, every rid once, the moved file in one place, no generation the root ended live at the delegate afterwards (a late answer installs no stale grant; live means unexpired past the clock-skew margin, in two samples in a row), errors only in doubt past the client deadline (twice the lease TTL) |
| `acks3-under-load` | an `ack=s3` holder stalling 1-3 s at a time (run under `cpu:25@a`): no fast takeover, nothing acknowledged rolls back (expected to fail until F2b) |
| `snapsched-leader-paused` | the scheduler's leader frozen for its lease TTL + 2 s: never two leaders, no bucket twice, no orphan snapshot, failed creations only on the frozen node, no writer error |
| `endpoint-wedge-probe` | one node of three frozen 8 s per round: every link back, no FUSE request stalled past freeze + 10 s (the stall watch set to that), no write lost or failed |

`CONSTELLATION_HARNESS_ROUNDS` sets the rounds per duration (default 3;
the campaign proper asks 20 per lock boundary and 10 wedge rounds).

## Findings of the real-S3 runs (OVH, EC2)

| Scenario | What it checks |
|---|---|
| `concurrent-create-no-excl` | four nodes `open(O_CREAT)` one new name at once, **without** `O_EXCL`: every open succeeds on the one inode and every racer's byte lands in it (also with `O_TRUNC`); with `O_EXCL` exactly one wins and the rest get `EEXIST`. On the sequencer and three forwarding nodes, in a subtree delegated to `b`, and through the S3 inbox (`d` cut from every peer). Two nodes first-touching a new SQLite database never fail (needs `sqlite3`, else that part is skipped). The content check polls every name on every mount at once, and fails as soon as every mount, the sequencer's included, has read the same content lacking a mark for 10 s (a write whose `close` returned 0 is lost), instead of at the convergence deadline (180 s, 270 s through the S3 inbox: generous for a cold first run); either failure prints what each mount reads. `CREATE_RACE_ROUNDS` (20); `CREATE_RACE_S3_LATENCY_MS` (0) puts every mount behind toxiproxy with that S3 latency each way, so most refusals are answered while a ship is in flight (the window of the create-race fix, PROGRESS.md); `CREATE_RACE_WRITE_MODE` (unset: the mount default) sets every node's write mode; `CREATE_RACE_SPEC_COUNTS=1` prints each racer's outstanding speculation after every round (max, last) and once converged |
| `nonowner-op-latency` | with S3 100 ms away each way and the sequencer's backup up, each of four nodes in turn runs what an untar does per entry into one shared directory (create+write+close, a whole `tar` file: create/close/`utimensat`/`chmod`, mkdir, symlink, link, chmod, chown, `utimensat`); every node's median stays under half an S3 round trip, the non-owners' included (their forwards are answered from the pre-S3 stream, not the log). The write-through close of a new chunk (`UniqueWrite`) pays its one PUT on every node and is reported, not asserted. Placement is off so the root stays the sequencer. `NONOWNER_LAT_MS` (100), `NONOWNER_OPS` (12), `NONOWNER_ONLY`/`NONOWNER_NODES` narrow a run |
| `delegated-op-latency` | `nonowner-op-latency` with the shared directory delegated to `b` (manual, placement off; the root and `b` each with a backup): `c`, `d` and the root forward to the delegate, and a reply the delegate evaluated behind its own unappended rows is answered from the root's pre-S3 stream of its append (`ack.awaited_log_streamed_deleg`), not from S3; the same medians are asserted, and that `/shared` stayed `b`'s generation throughout. Same knobs |
| `slow-s3-no-seal` | every S3 request ≥ 1.5 s (`SLOWSEAL_LAT_MS` 750 each way), product lease/sync/retry defaults, root lease and delegation placement off (so any lease change is a finding): all three nodes write small files (write-through), rename and mkdir for `SLOWSEAL_SECS` (180) s; no backup ever seals the live holder, the holder keeps its lease and epoch, and it has a backup at least 90% of the time. Prints each node's `ack` counters. `SLOWSEAL_RUST_LOG`, `SLOWSEAL_KEEP_LOGS=1` for diagnosis |
| `visibility-s3-latency` | EC2 campaign 6 D2-OVH: every S3 request ≥ 300 ms (`VISLAT_MS` 150 each way), product defaults (500 ms sync round, 60 s lease, default S3 retries, root lease placement on). A non-holder, then another node, writes `VISLAT_EVENTS` (60) small files (write+`fsync`+close, write-through) every 50 ms while two other nodes poll for each in order; each poller's p99 from the writer's `open` to the read of the right content stays under `VISLAT_P99_MS` (2 s), its median from the writer's close under half an S3 round trip (the content comes from the writer over P2P), and it GETs at most `events/10` chunks from S3. Prints per-phase close costs, S3 requests by area, the fresh-hint and stream-ahead counters. `VIS_DEBUG=1` prints every event, `VISLAT_RUST_LOG`/`VISLAT_KEEP_LOGS=1`/`VISLAT_PIN_LEASE=1` for diagnosis |
| `sqlite-first-touch-latency` (needs `sqlite3`) | EC2 campaign 6 A-1: every S3 request ≥ 300 ms (`SQLITE_LAT_MS` 150 each way), product defaults; `SQLITE_ROUNDS` (50) rounds of two nodes running `CREATE TABLE IF NOT EXISTS` + `INSERT` on one new database at once, cycling through every pair of three nodes, alternately in a directory the root sequences and one delegated to `b` (the locks granted by a delegate, capped by its delegation). No round may fail (`disk I/O error` was the lock fence: a delegate's short grant lapsed before its renewal, fixed in `a1bed13`; this fails every delegated round on `216ce6c`), and every database holds both rows on every node. `SQLITE_STRACE_DIR=<dir>` records each racer's failed syscalls |
| `small-file-write-path` | S3 100 ms away each way; the sequencer and a non-owner each close 12 small unique files, under `--write-mode through`, then `back`. Asserted per writer from its counting relay: one chunk PUT per file and no chunk HEAD or `gc/condemned.json` GET in front of it; the sequencer takes the non-owner's durable report instead of checking S3 itself. `through`: close p50 under 1.5 S3 round trips on both; `back`: under half a round trip on both. Every file then reads back right on a third node. `WRITEPATH_LAT_MS` (100), `WRITEPATH_FILES` (12) |
| `nonowner-back-crash` | S3 1 s away each way; the non-owner that is not the sequencer's backup closes files under `back` (fast), and a reader on the sequencer waits for a chunk still uploading instead of failing. Then more files, and the writer is killed with its uploads in flight: the sequencer awaits them (`status.writeback.remote_chunks_awaited`), no other node sees content S3 cannot serve, and after the remount (the pending uploads go up, reported to every peer) a third node reads every file right and `fsck` finds no dangling reference. `WRITEPATH_CRASH_LAT_MS` (1000), `WRITEPATH_FILES` |

## Findings of the CSI kind lane

| Scenario | What it checks |
|---|---|
| `append-setattr-size` | the K5 lane's busy-writer loss without Kubernetes. Two nodes (`a` holds the lease, `b` its backup; cluster locks, 1 MiB chunks, `CONSTELLATION_LEASE_PLACEMENT=off` so `b`'s publications are forwarded, as on kind). On `b`, then on `a`, one `O_APPEND` descriptor appends 64 KiB blocks, each carrying its index, for `APPEND_SETATTR_SECS` (8) s while a second descriptor `fdatasync`s the file every second and a third thread `chown`s it to its own group, `chmod`s it, `utimes` it and hard-links and unlinks a second name every 100 ms: what kubelet's fsGroup pass does on every republish (`requiresRepublish: true`, `fsGroupPolicy: File`). The appending descriptor's `close()` must return 0, and every acknowledged block must be in the file in order, with nothing after it, on the writer, on the other node and on a fresh third node. Before the fix a `setattr` or `link` reply carried the committed row's size; the kernel stored it in `i_size` and appended from there, so the file came up short (failure: `block 0 of N holds block K`). Root with `CONSTELLATION_FUSE_TRANSPORT=uring` runs the same on the ring |

## Cross-target type-check (`make check-cross`)

`make check-cross` (`tools/check-cross.sh`, CI job `cross-check`) runs
`cargo check` from Linux for two other targets, to keep the code portable
ahead of the Windows and macOS frontends (plan 31):

- `aarch64-apple-darwin`: the whole default workspace, one check
  (census name `workspace`).
- `x86_64-pc-windows-gnu`: each library crate separately (`-p <crate>`;
  every workspace member except `crates/cli`, `crates/harness` and
  `bench/*`), so one failing crate does not hide the others.

Build scripts get their C compiler and archiver from `tools/zcc` and
`tools/zar` (thin wrappers over `zig cc` / `zig ar`; `zig` on `PATH`, or
`python3 -m ziglang` from the `ziglang` pip package), so no cross
toolchain or SDK is needed; nothing is linked. Prerequisites: `rustup
target add aarch64-apple-darwin x86_64-pc-windows-gnu`, and zig.

The script prints a census table (target, crate, ok/FAIL, first error
line) and keeps the full logs in a temp directory. Failures that exist
today are listed in `tools/check-cross-known-failures.txt` (`<target>
<crate>` per line, `#` comments). The list is two-way, like the xfstests
baseline: the check fails on a failure that is not listed (a regression),
and on a listed entry that now passes (`STALE: remove from known
failures`), so fixing a crate means deleting its line in the same change.
`CHECK_CROSS_TARGETS=x86_64-pc-windows-gnu make check-cross` runs one
target only.

## xfstests

The nightly container builds pinned xfstests-dev revision
`56c410ad0f69da5b13c5807bc47b4876dcfa02b2` and runs its generic group with
`FSTYP=fuse`. Test and scratch mounts are independent Constellation filesystems
on separate S3 prefixes. `tests/xfstests-exclude.txt` records tests that need
local block-device controls or exceed the bounded network-filesystem runtime,
with a reason on every entry.
`tests/xfstests-baseline.txt` records reproducible semantic failures. The
runner compares failures both ways: new failures fail the job and newly
passing tests request baseline removal.

## Forwarded mutations and scratch directories

Run the metadata mutation unit tests directly while changing the forwarded
operation schema or holder execution:

```bash
cargo test -p constellation-meta mutate
```

These tests cover postcard round trips and authoritative
validate-and-journal behavior for `MutateOp`. The full workspace tests cover
the surrounding shipper, lease fencing, replay, and FUSE helpers:

```bash
cargo test --workspace
```

For forwarding changes, also exercise two mounted nodes against one S3 prefix.
Keep a partition leased by node A, mutate it from node B, and assert:

- B's `forwarded_ok` rises without repeated `handed the lease to a peer`;
- B reads the accepted shadow immediately;
- both replicas converge after the holder ships;
- `CONSTELLATION_P2P=off` or an unreachable holder falls back through S3; and
- `--fsync-mode s3` does not return before the barrier is durable.

For scratch changes, mark a shared directory with
`user.constellation.scratch=1`, then verify local create/write/rename/unlink,
cross-node invisibility, regular-file Publish, `EXDEV` boundary failures,
identical-manifest dedupe, and purge after remount.

`scratch-publish` checks privacy and a publishing rename on two mounts, and
`scratch-programs` runs ordinary programs (`touch`, `cp -p`, `tar`, `rsync`,
`sed -i`, `rm`) in a scratch directory and compares each with the same command
in a local one. `forwarded-mutations` covers forwarding to a sticky holder.
Neither scratch scenario injects faults: add one before relying on coverage of
Publish crash windows.

## Named filesystems and the shared mount daemon (plan 21)

`named-shared-daemon` drives the real `constellation` binary directly
(not the `Client` harness abstraction, which always mounts ad hoc via
explicit `--state-dir`/`--s3` and stays in the foreground for direct
process-lifetime control) against an isolated `CONSTELLATION_REGISTRY`/
`XDG_DATA_HOME`. It proves the daemon-sharing model end to end: `mount
myfs MOUNTPOINT` daemonizes for real (fork + `setsid`, not
`--foreground`); a second, independent CLI invocation, `mount
myfs:/sub MOUNTPOINT2`, attaches to that already-running daemon over its
control socket instead of starting a second process — asserted by both
mountpoints sharing one `daemon.pid` and the daemon reporting exactly
one `node_id`. It then exercises `umount myfs:/sub` (root view keeps
serving, daemon stays up) followed by `umount myfs` (last view: the
daemon runs its clean-shutdown sequence, exits, and removes its own PID
file).

## The conformance kit, `MockVfs` and property tests (plan 31 C6)

Everything below the frontend is one engine behind one contract, the
`constellation_vfs::Vfs` trait; these three tools test the contract from both
sides without a kernel, without S3 and in seconds.

### `vfs::conformance`: the kit

`crates/vfs/src/conformance/` is a suite that drives *any* `Vfs`. Run it
against the reference filesystem (what the `conformance` CI job runs):

```sh
cargo test -p constellation-vfs --features conformance
cargo test -p constellation-vfs --features conformance the_reference_target -- --nocapture   # the per-test report
CONSTELLATION_CONFORMANCE_RESULTS=/tmp cargo test -p constellation-vfs --features conformance   # + conformance-<lane>.json in the harness results shape
```

Each run prints a table (`PASS`/`FAIL`/`SKIP` per `group::name` with the
failure message or the skip reason) and returns a `Report`; the JSON form
(`Report::to_json`) has the harness's results-file shape (scenario names
`conformance/<group>::<name>`) so the parity checker extends to it.

- **Tests** are named functions listed in `conformance::TESTS` (name, group,
  required `Cap`s), each seeded (`RunOptions::seed` mixed with the name) and
  deterministic in what it does; concurrent tests check invariants or a
  model, never an interleaving. Groups: `namespace` (create/lookup/mkdir/
  rmdir/unlink/rename incl. `NOREPLACE`/`EXCHANGE`, hard links, symlinks,
  special files, name limits, the `EEXIST`/`ENOENT`/`ENOTEMPTY`/`ENOTDIR`/
  `EISDIR` refusals, an unlinked-open file, a seeded model replay), `io`,
  `xattr`, `readdir` (cookies, removal between pages, concurrent create),
  `concurrency`, `deferral` (exactly-once completion, off-thread completion of
  a blocked lock, a panicking responder, the drop fail-safe), `cancellation`,
  `invalidation`, `confinement` (plan 31 §6.12: `..` at the view root, inodes
  outside the subtree `ESTALE`, `.constellation/snapshot` mirrors at the
  view's own path, `link` with and without `confine_links`, `EXDEV` only when
  set).
- **Skips are explicit.** A test whose caps the frontend lacks skips with
  `requires capability <Cap>`; one that needs something only the fixture can
  offer (a snapshot hook, a subtree view, a second view with recorded
  events) skips naming that; the cancellation group skips where a target does
  not honour `CancelToken` on waits, naming the Linux FUSE gap (the adapter
  wires `FUSE_INTERRUPT` to the `fsync` family only, plan 39 §3.3, so a lock
  wait's token is never set: plan 31 §6.3). `Declared::rename_flags` is the engine's declared gap
  (`View::rename` ignores `RENAME_NOREPLACE`/`EXCHANGE` today).
- **Plugging a target in.** Implement `ConformanceTarget` (a factory of fresh
  `Fixture<V>`s: the `Vfs`, the root inode, the `FrontendCaps`, optional
  hooks) and call `run_all(&target, None)` or `run(&target, &RunOptions {
  caps, .. })` for each frontend's `FrontendCaps` (the target builds its
  `PolicyStack` with `PolicyStack::for_caps`). The reference target
  (`conformance::reference::RefTarget`) is the worked example;
  `crates/vfs/src/conformance/ENGINE_TARGET.md` is the engine's instance,
  ready to drop into `crates/engine/tests/conformance.rs`.
- **The oracle** is the kit's own small path-based model (`oracle.rs`), not
  `crates/model`, which is a Stateright model of the authority protocol.

### `MockVfs`

`constellation_vfs::mock::MockVfs` (feature `mock`, implied by
`conformance`; always built for the crate's own tests) is a `Vfs` that
**records** every call (op, typed arguments, caller, thread, deadline,
cancelled-at-call) and every completion (which call, outcome, thread),
**scripts** replies per op (`on_<op>` queues one, `always_<op>` sticks: a
fixed result, a closure of the call, "return now, complete from another
thread after N ms", "drop the responder", "hold it forever"), and has an
optional **reference mode** (`MockVfs::reference(caps)`): a small correct
in-memory filesystem (namespace, sparse content, xattrs, byte-range locks
with blocking waits on a thread of their own, subtree views with
confinement and `confine_links`, snapshots behind `.constellation`, events to
other views) that behaves as the given `FrontendCaps` allow. Scripts take
precedence over it, so one op can be made to fail in a working filesystem.

`crates/frontend-fuse/tests/wire.rs` uses it to test the FUSE adapter
without a kernel: fuser's `Request`/`Reply*` types cannot be built by hand,
but `fuser::Session::from_fd` accepts any descriptor, so a `SOCK_DGRAM`
socket pair carries real FUSE messages between a fake kernel (the test) and
the whole adapter. That covers the decoding of every op's flags/modes/
whence/lock types/rename and xattr flags as the `Vfs` sees them, the
attribute/entry/statfs/dirent/lock encodings and the xattr size-probe
protocol, the errno of every `Code`, `FUSE_INIT`'s negotiation, and the
completion paths: inline on the fuser worker, deferred from another thread
with the event loop free meanwhile, a dropped responder answered `EIO`, and
a contended `F_SETLKW` answered from the view's wait thread once released.
What it cannot cover is what the kernel does above the daemon (permission
checks, the page cache, path walks, `FUSE_INTERRUPT`); the harness scenarios
and pjdfstest cover the real mount.

### Property tests

`proptest` in `crates/types/tests/properties.rs` (`Code`'s wire, Linux and
Darwin round trips over arbitrary values, unknown numbers mapping to `Io`,
the serde form; `Rdev`'s glibc and FUSE packings) and
`crates/vfs/tests/policy_properties.rs` (`NamePolicy`, `XattrPolicy`'s
classification and listing filter never leaking a hidden name, `IdentityMap`,
`PolicyStack::for_caps`, the flag algebra, `ReadData`).

## Op metrics, tracing and `vfs-bench` (plan 31 C7a)

Every frontend op is counted when its responder completes
(`constellation_vfs::metrics`): `constellation_vfs_ops_total{frontend,view,op,outcome,transport}`
(counter; `outcome` is `ok` or the `Code` name) and
`constellation_vfs_op_seconds{frontend,view,op,transport}` (histogram, 10 us to 60 s),
served by `GET /metrics` on the web adapter. `view` is present only for a
view labelled with an allowlisted key (`METRIC_LABELS`, today `pv`); the rest of
a view's labels never become series. `transport` (plan 38 §5) is the FUSE
session's negotiated `dev_fuse`/`uring`/`uring_zc`, and `n/a` on any other
frontend. `stats.subscribe` samples carry the totals
`constellation_vfs_ops_total` and `constellation_vfs_ops_refused_total`. Each op
also gets an `OpId` and a `vfs.op` tracing span at debug level, with
`op`, `frontend`, `transport` and the view among its fields:
`RUST_LOG=constellation_vfs::observe=debug`.

The FUSE transport itself (plan 38 Z2b) is `node.status`'s `fuse` section — per
mount the negotiated `transport`, `uring_queue_depth`, `passthrough {enabled,
opens, unavailable_reason}`, `zero_copy_reads` and the `last_fallback {from, to,
reason, detail, at_unix_ms}` its handshake took, plus the process-wide
`transport_fallbacks` and `zero_copy_reads_total` — and on `/metrics`
`constellation_fuse_transport_fallbacks_total{from,to,reason}`,
`constellation_fuse_zero_copy_reads_total`, and per `mountpoint`
`constellation_fuse_passthrough_opens` and `constellation_fuse_uring_queue_depth`.
Tests: `cargo test -p constellation-frontend-fuse --lib stats` (every rung of the
fallback ladder names its reason; a fallback is on its session and counted once),
`control::ops::tests::the_fuse_section_reports_each_mount_and_the_fallbacks`
(`node.status`, `/metrics` and `stats.subscribe` together), and on a real mount
`harness smoke`'s `status` step and the `web-ui-smoke` scenario's `/metrics`
check (the FUSE op rows carry the mount's negotiated transport).

`node.ops` (control) lists the request watchdog's in-flight and stalled ops per
view, with the view's labels; `view` and `min_age_s` filter it.

Tests: `cargo test -p constellation-engine --lib control::ops` (the `/metrics`
scrape after real `View` ops, `node.ops` over the control protocol) and
`cargo test -p constellation-vfs --lib` (`metrics`, `observe`, `watch`).

`make vfs-bench` (`cargo bench -p constellation-engine --bench vfs_bench`,
release build) times the frontend-side path around an op (op id, span,
`OpCtx`, metrics-recording responder) against a bare `OpCtx` + responder, for
`getattr`/`lookup`/`read`, on no backend, `MockVfs` and a real `View`, counting
heap allocations per op with a thread-local counting allocator. It exits 1 if
the dispatch overhead reaches 1 us/op or the path allocates more than the bare
one (plan 31 section 6.9). `VFS_BENCH_JSON=<path>` also writes the table as
JSON and `VFS_BENCH_REPORT_ONLY=1` skips the criterion groups (both used by
`tests/perf-gate.sh`, which is `make perf-gate` and the nightly
`performance` job). Last recorded numbers are in `PROGRESS.md`.

**Cold-read deferral (plan 31 C7b).** A read whose chunk is in no local cache
is answered from the engine's completion pool (`crates/engine/src/completion.rs`),
not on the FUSE worker. Tests: the conformance kit's
`deferral::a_cold_read_completes_from_another_thread` and
`deferral::a_non_deferrable_cold_read_parks_the_calling_thread` (through the
fixture's `evict` hook: the engine drops the file's clean chunks,
`View::evict_cached`; the reference fs models a cold read), the engine unit
test `view::qos_tests::a_deferred_cold_read_answers_off_the_caller_and_holds_its_slot`,
`completion::tests`, and the FUSE session's
`a_detach_drains_deferred_reads_and_gives_up_past_its_wait`.

## GC mark at scale: `full` vs `diff` snapshot walk (plan 32 M5d)

Plan 32 §11 asks for the GC round time over 300 snapshots of a
100k-file tree with `CONSTELLATION_GC_SNAP_WALK=full` and `diff`; this
measures the GC **mark**, the one phase the two modes do differently. It is an
`#[ignore]`d release test, in process over an in-memory bucket (so it
measures the walk's CPU and node-cache cost, not S3 latency):

```sh
cargo test --release -p constellation-engine --lib \
    gc::tests::bench_gc_mark_full_versus_diff -- --ignored --nocapture
```

It builds `/vol` once (1,000 directories × 100 one-chunk files), then
takes 300 snapshots of `/vol` with 20 random files rewritten before each,
and times one verify-only GC mark (`mark_chunks`: tail, snapshot
reconciliation, live roots, the `chunks/` LIST, the snapshot roots) per
mode — `diff`, then `full`, then `diff` again — and asserts both modes
condemn the same chunks. Lines starting `BENCH` carry the numbers. Knobs:
`CONSTELLATION_BENCH_FILES` (100000), `CONSTELLATION_BENCH_SNAPSHOTS`
(300), `CONSTELLATION_BENCH_TOUCH` (20), and
`CONSTELLATION_BENCH_FULL_LIMIT_S` (1800): a `full` mark still running
then is stopped (it runs as its own task against a timer, so the stop
fires even mid-walk), and the per-snapshot full-walk time is measured
over 5 snapshots and extrapolated instead; `=0` on a small tree
(`CONSTELLATION_BENCH_FILES=2000 CONSTELLATION_BENCH_SNAPSHOTS=20`)
exercises that path in a second. Results are in PROGRESS.md, "Plan 32
M5 — space accounting".

## Subtree confinement (plan 31 §6.12)

`subtree-confinement` has one daemon serve three views of one
filesystem: the whole tree, a volume view (`/volumes/pv-1
--confine-links`) and a maintenance view (`/ --confine-links`), the two
volumes marked as link domains (`trusted.constellation.link_domain`),
snapshots taken of pv-1, pv-2 and `/`. Through the kernel mounts it
checks that `..` at the volume view's root is the host directory (nothing
above the volume listed) and `sub/..` is the view's root; that the
volume's `.constellation/snapshot` lists its own snapshot and the root's
(mirrored at pv-1's path), never pv-2's; that `link()` within a volume
works, across mounts is the kernel's `EXDEV`, and through a handle to a
file moved out of the volume (`linkat(AT_EMPTY_PATH)`) is the view's
`EXDEV`; that the maintenance view refuses links (and renames of a
multiply-linked file) between volumes while the plain whole-tree view
does not; plus ordinary write/read/rename/xattr/`flock`/unlink through
the volume view. The in-process cases (forged and stale inode numbers
answered `ESTALE`, snapshot views, `ViewQos` admission) are
`constellation-engine`'s `view::confine_tests` and `view::qos_tests`.

The link-domain marks are `trusted.*` xattrs, which the kernel lets only
a `CAP_SYS_ADMIN` process set, before the request reaches the daemon.
Run unprivileged (as CI's harness job does), the scenario cannot mark
the volumes: it says so on stderr, skips the maintenance view's
between-volume checks (the three cross-volume `EXDEV` links and the
multiply-linked rename), and runs everything else. To cover those checks
too, run it as root:
`sudo env PATH=$PATH CONSTELLATION_HARNESS_DOCKER_PREFIX=<p> target/release/harness run subtree-confinement`.

## FUSE session handover (plan 31 §6.11, C4b)

`constellation daemon --upgrade` replaces a running daemon's image while
its views stay mounted (the sequence is `crates/cli/src/handover.rs`'s
module doc; the fuser changes are in [replicix/fuser](https://github.com/replicix/fuser) (`REPLICIX.md`)).

- `session-handover-idle`: one upgrade with nothing in flight. A watcher
  `stat`s and lists the mountpoint every 5 ms across it (any error or a
  changed `st_dev` fails the run); descriptors opened before it (a file to
  read, a file to write, the directory) keep working after it; the model
  verifies; `status` reports `handover.generation` one higher and the
  daemon's pid runs the resumed image (`--resume-from` in its cmdline);
  new work lands, and everything survives a remount.
- `upgrade-under-load`: three upgrades in a row, 1.5 s apart, under a
  writer appending 4 KiB records through one descriptor held open
  (`fsync` every 16), a creator writing and closing new files, and a
  reader re-reading a 256 KiB file through a held descriptor. Any error
  from any syscall (`ENOTCONN`/`EIO` included), a mount gap, or a load that
  made no progress after an upgrade fails it; every record and file is
  compared with what was written, before and after a remount. It prints
  each upgrade's duration and the longest single syscall (the stall).

Both need root (the daemon mounts with `mount(2)` itself) and run on the
debug binary too (`CONSTELLATION_BIN=target/debug/constellation`). The
in-process pieces are unit tests: `constellation-frontend-fuse`'s
`session::tests` (a real kernel mount, root only: detach with nothing in
flight, a detach that waits for an op in flight, a resume that serves the
requests the kernel queued while nobody read, the lock-wait refusal,
`NegotiatedInit` round trips) and `constellation-engine`'s
`view::handoff::tests` (open handles, an unlinked-open orphan and synthetic
numbers crossing to a second view; the handle table's wire forms) and the
CLI's `upgrade_tests` (a stand-in daemon on the real control server whose
`node.handoff` answer is lost to the "exec": the upgrade goes by the next
image's `status`; a daemon that is gone fails the command at once; an
answered refusal still fails it).

## Engine profiles and host lifecycle (plan 31 C8)

The harness drives the engine's lifecycle through `node.lifecycle` (the
Linux/macOS manual source; `constellation lifecycle <target> <event>` from
a shell), in `crates/harness/src/scenarios/lifecycle.rs`:

- `lifecycle-suspend-mid-write`: three nodes; a writer on the lease holder
  writes, `fsync`s and closes files, recording each acknowledged one (name,
  length, blake3); the holder is suspended (15 s deadline) mid-stream. The
  suspend report must say every view synced, flushed, lease released,
  journal and pending uploads 0, within the deadline; the status must show
  suspended, forward-only, background paused, no inbound, no gossip.
  Another node writes (taking the lease) while the writer's ops keep
  arriving on the suspended node and forward (none may fail); every
  acknowledged file reads byte-exact on every node, the suspended node
  still serves local reads; it resumes, the writer goes on, and all files
  from all phases are intact everywhere with zero conflicts.
- `lifecycle-resume-rejoin`: a suspended holder's lease moves to another
  node, which writes, renames and deletes; the suspended node still reads
  locally; resumed, it catches up (the renamed/deleted names gone), rejoins
  P2P and writes again, visible everywhere.
- `lifecycle-metered-uploads`: two nodes, the holder with
  `CONSTELLATION_PROFILE_UPLOADS=unmetered-only` and b already its backup
  (before that its closes wait for the archive and upload); after
  `NetworkChanged{metered: true}`, eight plain closes upload no chunk (the
  status `s3.by_area` `PUT chunks` counter stands still, `writeback.
  pending_uploads` ≥ 8, the peer sees none of the content), an `fsync`'d
  file still uploads at once and reaches the peer; `metered: false` drains
  the queue and every file is intact on both nodes.
- `writeback-close-metered-nonowner`: B sequences, A writes under
  `--write-mode back` with `unmetered-only` on a metered network and a
  60 ms S3 latency toxic; four times B creates `d/f<i>` and A overwrites
  and closes it at once (before applying B's create). Three runs on fresh
  filesystems: B with no backup (`CONSTELLATION_BACKUPS=0`, `Local`), B
  backed by A, and `ack=s3`, all with the default
  `CONSTELLATION_OWN_RECORD_WAIT_MS`. First, in each run (chunk
  metered-own-rows), A creates `d/held`, waits 3 s, writes it without
  `O_TRUNC` (the close returns at once on a base A has, its chunk held)
  and then `rmdir`s the non-empty `d/`: B refuses it (`ENOTEMPTY`) at a
  position behind the held close's deferred rows, which are A's own.
  Unbacked and backed, A must upload nothing for it (`ack.own_record_uploads`
  and chunk PUTs unchanged, `writeback.pending_uploads` above 0) and read
  the file and `d/` at once; unbacked, `ack.own_rows_excused` must rise
  (A excused its own rows; before, it uploaded the chunk). Every close must return within 10 s
  (it used to stall 120 s and fail in doubt). Unbacked and `ack=s3`: B
  answers `OwnChunks::Upload`, and A's `ack.own_record_uploads` and chunk
  PUTs rise (the close uploaded what it waited on); under `ack=s3` B's
  `ack.held_for_upload` rises too (it asked at once). Backed: none do and
  every chunk stays pending (B answered `Streamed`; its stream carried the
  record). Then, still metered, the review's dependent ops: A creates
  `d/chmod`, waits 3 s, writes it without `O_TRUNC` (the close returns at
  once, its chunk held) and `chmod`s it; the same with a `rename` of
  `d/rename`. Each close and each op must return within 10 s (the op
  used to stall 120 s, `EIO` in doubt: B answered that it waited for
  nothing of A's). Unbacked and `ack=s3`: `ack.own_record_uploads` rises
  for them; backed: it does not and chunks stay pending. A's
  `session.timeouts` must not rise through all of it: on AWS a close
  answered at once with its chunk held stayed deferred on B, and A's next
  refusal or log-completed op observed B's position past it, so A's reads
  waited out the session budget until the watermark's TTL (4–10 s creates
  and probes; chunk close-stall-followup). A reads its writes at once;
  unmetered, both nodes read everything, with no conflicts.

The profile knobs (`CONSTELLATION_PROFILE`, `CONSTELLATION_PROFILE_{P2P,
LEASES,UPLOADS,BACKGROUND}`) are read by the daemon at start; the
in-process unit tests are `constellation-engine`'s `lifecycle::tests`
(one engine: suspend/resume state machine, background modes, upload
hold) and `lifecycle::authority_tests` (standalone cores on one bucket:
forward-only never registers for a live lease, a suspended node takes
nothing, a suspension flush hands every acknowledged op to the next
holder), `constellation-authority`'s `core::mode` and `core::lease`
tests, and `constellation-net`'s `quiesce_and_dial_only_gate_connections`.

## The authority simulation (plan 30 M5)

`crates/authority` holds the sans-IO authority core and, under
`tests/sim.rs`, a deterministic simulation that runs several real cores
over real `Meta`, `LogStore`, `LeaseStore` and `CommitChain` instances on
a simulated bucket (seeded latency, per-node cuts, scripted 412/409/404/
500/timeout and applied-then-lost answers) and a simulated P2P bus
(seeded delay, drops, partitions, pauses, crashes and restarts, fresh
joins), with seeded workloads. Histories are checked with Stateright's
`LinearizabilityTester`; every run also checks convergence at quiescence
against the log replayed onto a fresh replica, that every commit is the
log prefix at its claimed position, and exactly-once over the log's
`Completed { rid }` records.

Since plan 30 M5 phase 2 the core under the simulation *is* the
daemon's decision code: `crates/cli/src/authority_driver.rs` drives the
same `Core` from the sync loop (S3, P2P, timers and the upload pass are
its actions), so a seed that fails here is a daemon bug, not a model
bug.

```bash
cargo test -p constellation-authority                 # 1,000 CI seeds + regressions, ~15 s release / ~50 s debug
AUTHORITY_SIM_SEED=152 cargo test -p constellation-authority --test sim replay_seed -- --nocapture --exact
AUTHORITY_SIM_SEED=200 AUTHORITY_SIM_CONFIG=bugb ...  # buga | bugb | s3:<rule index> | single | long | inbox | sessions | sessions-inbox | plain
RUST_LOG=constellation_authority=debug,sim=debug ...  # narrate a replay
cargo test -p constellation-authority --test sim -- --ignored long_random   # AUTHORITY_SIM_SEEDS, AUTHORITY_SIM_START
AUTHORITY_SIM_CONFIG=long-backup AUTHORITY_SIM_START=50000 AUTHORITY_SIM_SEEDS=10000 AUTHORITY_SIM_THREADS=8 \
  cargo test -p constellation-authority --release --test sim -- --ignored --exact sweep_config --nocapture
```

### The determinism gate

A seed's run is a pure function of the seed: `seed -> fingerprint`, whatever
the machine's load or the sweep's thread count (the contract is the doc of
`run_seed`). `AUTHORITY_SIM_FINGERPRINT=1` makes `sweep_config` print a
`SWEEP-FP` line per seed; `AUTHORITY_SIM_FP_FILE=<path>` also appends
`<label> <seed> <fingerprint>` to a file, each line whole under one lock (the
stderr line can be lost or spliced with another thread's tracing line, which
reads as a false difference: compare the file, sorted). The landing gate
runs, from the repository root,

```bash
tools/sim-determinism-gate.sh 300 /tmp/det   # 8 labels x 300 seeds at 2 and at 16 threads, ~4 min on 16 cores
```

which passes when the sorted fingerprint files and the failing seed sets of
the two arms are identical. A difference is a nondeterminism source: find
the seed, run it repeatedly on one thread (`seed_runs_are_repeatable` is the
shape), and diff the traces (`RUST_LOG=constellation_authority=debug`). The
sources found so far: a crash dropped its waiters in hash order, a duration
read from the host clock reached `Stats`, a placement tie went to the hash
order, a lost `SWEEP-FP` line. Record payloads still carry host-clock HLC
stamps (segment bytes and `SWEEP-SIG stored` differ per run; schedule and
fingerprint do not).

### Does a pinned seed prove its guard?

A seed that no longer reaches its guard, or stays green without it, pins
nothing, and a change of the schedule can turn any pin into one. The check
builds the sim with the guard in and with it taken out by a patch, and asks of
every listed seed that it passes in the first and that the run fails in the
second (a test's own assertion on a counter does not count):

```bash
tools/sim-pin-check.sh guard-out.patch pins.txt   # pins.txt: LABEL SEED [AUTHORITY_SIM_...=VALUE ...] a line
```

### The sweeps

`sweep_config` runs any `long_*` configuration in parallel, prints every
failing seed (`SWEEP-FAIL`), and fails at the end: `long-sessions`
(`long_random`), `long-strict`, `long-backup` and `long-acks3`
(`long_backup`'s even and odd seeds), `backup-hot` and `placement-hot`
(`long_backup_hot`), `flex`, `flex-crash`, `metered-shared` and
`metered-shared-unbacked` (chunk metered-own-rows: chunk writes held on
their writers by a 3 s metered hold, `SimConfig::upload_hold_ms`, across
other nodes' ops and reads on the same names; the summary counts
replies excusing own rows and chunks held back), `long-delegated`,
`far-placement` (every pair out of the backup budget, the placement on:
it delegates nothing, `place_skipped_far`, and `AUTHORITY_SIM_LONE_DELEGATE=1`
is its negative control, with `long-delegated`'s: the deleted lone delegate,
which must fail I1 and, `+lone`, I5),
and every
lock configuration of `long_locks` (`locks`, `locks-partition`, …,
`locks-failover-backup-writes`). Use each long test's own start (its
source) to sweep the same seeds.

Plan 46 M1.3 step 15b (ADR-64, S4): `AUTHORITY_SIM_NO_RELEASE_CUT=1` is the
control knob (`SimConfig::no_release_cut`, `Config::release_cut` off): a release
that must wait for read delegations is the held release again, and the strict S4
tag (the first unsettled `EIO` resting on a stream whose release waited on read
recalls) fails the run in every configuration; with the cut it fires nowhere.
The hazard configurations that reach it are `sticky-s4-idle`, `sticky-s4-leave`,
`sticky-s4-suspend` (the holder suspended once its release has cut or is held) and
`sticky-s4-merge` (four sticky subtrees of one stream released in turn while the
reader is cut off), each also with `+unsettled`. The strict tag is one predicate on both arms (round 6): a held-release span (the control)
or a cut span per subtree (the fix) overlapped the `EIO`'s window and the requester,
judged against the root alone from the span's start (`Question::new`), was not `allowed`;
the one named excuse, a cut row the holder could not ship, is counted apart on the
`SWEEP-S4` line. With the control, `sticky-s4-suspend` fails 51 of 2,000 seeds (2.55 %,
50 of the 51 clean on the fix) and `sticky-s4-merge` 25 (33 by the older count of any
`EIO` under a held span; about 0.55 % by like class, under the 1 % bar; 14 of the 25 have
no unsettled `EIO` at all on the fix). On the fix the suspend label is 0 and the merge
label fires on 2 seeds (841 and 1725, the latter the same `EIO` as the control's): the
`EIO`s left are of the classes listed in ADR-64's evidence (a requester with no usable
root, a lease claim, a generation outwait, a root reboot), not all "the requester's
isolation". Two negative controls on the fix arm must make the tag fire:
`AUTHORITY_SIM_CUT_ROW_WITHHELD=1` (the cut row kept off the stream until the reads
clear) and `AUTHORITY_SIM_ROOT_IGNORES_CUT=1` (the root ignores the cut mark); they fail
`sticky-s4-suspend` 51 and `sticky-s4-merge` 16 and 15 of 2,000 seeds, and are pinned on
seeds 3 and 8 (`the_s4_tag_fires_on_the_fix_arm_with_either_negative_control_*`).
Round 7 added `sticky-s4-root-restart` (`sticky-s4-merge` with the root, node 1, rebooted
for 2.3 s from 17.2 s, just before the release of `d5`): the delegate's cut row is sent
while the root is away and its stream backs off, and the root returns as the same node.
Its control (`AUTHORITY_SIM_NO_RELEASE_CUT=1`) shows the hazard, and the fix arm (the stream
starts a new round when the root's link comes back, and a settle waiting out a retry is routed
again when its cut row is applied) clears it; the pin is seed 8
(`s4_root_restart_the_cut_row_reaches_the_returned_root_in_time`). Its core tests are
`the_roots_link_coming_back_sends_the_unacknowledged_rows_at_once` and
`a_settle_waiting_out_a_retry_is_routed_again_when_its_cut_row_is_applied`.
Round 8 closed its residual seeds (60, 375, 403, 646, 772, 980, 1321): four separate
delays, each cleared by an event, none by a timer. The root tells its delegate to stream
when it takes a generation on (`PeerMsg::DelegateStreamResume`; core tests
`a_gate_taking_a_generation_on_tells_its_delegate_to_stream` and
`a_resume_from_the_root_streams_the_rows_at_once_through_a_refusal_backoff`), and a
requester's settle waiting for the cut is woken from the acquire waits, by a snapshot taken
before the segment applies (the cut and the release in one segment), and sent to the root
whose segment carried the cut (core tests
`a_settle_in_the_acquire_backoff_is_routed_again_when_its_cut_row_is_applied`,
`a_settle_is_routed_again_when_its_cut_and_release_rows_arrive_together`,
`a_settle_woken_at_the_cut_asks_the_root_whose_segment_carried_it`). The pin
`s4_root_restart_the_returned_root_wakes_the_delegate_and_the_settle` runs seeds 375, 403
and 980 (fix arm clean, control arm tagged) and asserts the counters that show the paths
(`deleg_stream_resumes`, `settles_woken_at_cut_phase`, `settles_cut_forwarded_alive`):
375 is the fail-before of the resume (it fails with that half off), 403 and 980 of the
requester's half. A sweep prints a `SWEEP-R8` line with `deleg_stream_resumes_sent` (at most
`deleg_inherited`), `deleg_stream_resumes`, the ignored ones, and the `settles_woken_at_cut*`
and `settles_cut_forwarded_alive` counters (at most the settles woken).
`long_delegated_settle_is_not_bounced_to_a_silent_inherited_delegate` is a path-reached
regression pin (seeds 181, 757, 925), no longer a fail-before: no seed of 0 to 9,999 fails
with the rule reverted; the fail-before is the core test
`a_root_keeps_a_settle_from_an_inherited_delegate_it_has_not_heard`, and the ignored
`find_settle_not_redirected_unheard_seeds` lists the seeds that reach the path.
Round 9 answered the review of rounds 6 to 8. The wake of a settle at a cut is selected by
the `(generation, subtree)` pairs of the segment's `ReleaseCut` rows, not by the generation
(core test `a_cut_of_one_subtree_does_not_wake_a_settle_of_another`; pin
`s4_root_restart_seed_36_a_settle_of_another_subtree_is_not_woken`, which asserts that the
rid of seed 36 has no unsettled `EIO` in `Report::unsettled_rids`), and a settle backing off is
resolved when this node's own acquisition opens its view (core tests
`a_settle_backing_off_is_resolved_when_this_nodes_acquisition_opens_the_view` and its guard
`a_non_settle_backing_off_is_not_resolved_by_the_acquisition`; pin
`s4_merge_seed_73_a_woken_settle_is_answered_by_the_nodes_own_acquisition`, which also needs
`settles_backoff_resolved > 0`). The excuse of the S4 tag is a fact, one predicate on both
arms: an `EIO` under a span (held-release or cut) is excused as "row unshippable" only if no
root appended the span's row by the `EIO` (`Oracles::span_row_appended`, read from the lease
holder's table history: the generation gone after that same holder's table had it live; the
history keeps a table when its signature changes, and the signature includes the subtrees cut in
each generation, so a cut that arrives alone, before the release row, is recorded; pin
`a_cut_that_arrives_alone_is_in_the_table_history`) and the holder had no root to ship it to for one round trip
(`Reach::root_run_for_a_row`: itself, or the root in force for `min_p2p_ms`). Each excuse
prints both facts (`appended by a root`, `the holder's root run`) in the `SWEEP-S4-EIO` line;
unit tests `a_span_row_is_appended_when_a_roots_table_shows_the_cut_or_the_release`,
`a_span_row_is_not_appended_by_a_holder_that_never_had_the_generation` and
`a_holder_has_a_root_for_a_row_when_it_is_the_root_or_reaches_it_for_a_round_trip`. Both
negative controls now also run on `sticky-s4-root-restart`
(`the_s4_tag_fires_on_the_fix_arm_with_either_negative_control_root_restart`). Every S4 lane is
compared with its control and with the previous rounds by one table (total unsettled `EIO`s,
those under a span, root-blocked, excused, and on the root-restart label the count before and
after the root's return), built from the `SWEEP-S4-EIO` lines of `AUTHORITY_SIM_S4_EIO=1`
sweeps; a fix arm above round 7's or its control's total is a regression to fix. The resume
counters (`deleg_stream_resumes_sent`, `deleg_stream_resumes`, `deleg_stream_resumes_stale`,
`deleg_stream_resumes_received`, `deleg_inherited`) are carried over a node's reboots
(`Report::resume_counts`), and the round-8 pin asserts `taken + stale = received <= sent <=
inherited` by count. `m03_the_configurations_at_zero_violations_stay_there` has ceilings for
`sticky-s4-merge+unsettled` and `sticky-s4-root-restart+unsettled`.
`AUTHORITY_SIM_S4_EIO=1` prints every unsettled `EIO` of a sweep with its rid, verdict and
span (to be kept with the failing-seed logs). The two pins
`s4_suspend_settle_answered_at_the_cut` and
`s4_merge_first_release_settle_answered_at_the_cut` fail with the control and pass
without it, and a run also fails if the store fence refused an execution under a cut
(`deleg_exec_in_cut`). The sweep line counts the cut spans, the settles answered at a
cut and the rowless held releases (RC-1).

A failing seed prints its replay command. The regression tests
(`regression_bug_a_slow_holder_replies`,
`regression_bug_b_holder_dies_with_unshipped_forwards`,
`regression_scripted_s3_error_codes`, `stale_base_speculation_converges`
(it used to find a divergence with stale-base speculation on; EC2
campaign 4 B-2 closed that window in the meta layer),
`regression_inbox_p2p_off` — M13's inbox with P2P off: ops answered
through the log, sustained demand escalating to a lease request —
`regression_inbox_batch_withdrawn_before_p2p_forward`,
`regression_gated_resubmission_checks_completed` and
`regression_resubmitted_rid_withdraws_its_batch`, all found by the
long configuration against the production core in phase 2) are the
simulation's counterparts of the model crate's `today_finds_bug_*`
tests; see PROGRESS.md's "Plan 30 M5" sections for what each covers.

Plan 30 M6: clients also read (the CI shards with probability 0.3 after
each op, `session_guarantees_hold` with 0.7, P2P and inbox), through the
session wait (`Meta::session_ready`, polled — the runtime is
single-threaded), and every run checks per-node read-your-writes and
monotonic reads against the log's version order (`tests/sim/session.rs`;
violations on names a tentative op touched are counted, not failed).
`session_wait_off_is_found` is the non-vacuity seed: with the wait off
the checker must find a violation.

Plan 30 M7: with P2P on (every configuration but the inbox ones), the
holder serves log streams and followers apply streamed segments through
the tail path; gossip hints carry no payload. The bus carries stream
frames in FIFO lanes per (holder, subscriber), like a QUIC stream, and
`SimConfig::stream_faults` breaks them: `drop_p` (a lost frame),
`reorder_p` (a frame delivered past its successors), `cut_p` (the holder
drops the subscriber — `Event::SubscriberGone` — while the subscriber's
end breaks), and `drop_segment_frames` (scripted loss by index). A frame
to a dead node is the holder's write error (`SubscriberGone`). Tests:
`streams_carry_the_log_and_save_tail_gets` (60 seeds with streams on and
off: streamed applies and tail skips happen, S3 GETs drop),
`stream_faults_are_survived` (150 seeds of the CI configuration plus
stream loss, reorder and cuts: every check holds, and each fault kind
was met), `regression_stream_gap_detected` (scripted loss of two
segment frames: the gap is noticed at the next frame, the sequence comes
from S3, the subscriber resubscribes, every replica converges).
`AUTHORITY_SIM_CONFIG=streams-off | stream-faults | stream-gap` replays
them; the shard summary prints the stream counters.

Plan 30 M8: `SimConfig::strict` makes client reads `cto=strict` (local
under a read delegation on the directory, else `Control::ReadIndex`
through the core, then the session wait at the answer's position), and
`SimConfig::clock_skew_ms` gives every node a clock off by a seeded
constant within ± that (leases and delegations are judged on it);
`SimConfig::clock_offsets` adds an exact offset to named nodes (plan 43
C7-H2: `fast-takeover-skewed-successor`, `locks-failover-backup-renew`
with nodes 2 and 3 four seconds ahead of the 6 s lease, whose
`a_skewed_successor_grants_no_lock_inside_the_old_roots_window` fails on
the min-with-expiry floor: a lock granted over a holder still in its
section). Plan 43 C7-F F-a0: `double-seal-inside-the-grace`
(`locks-failover-backup-renew` twice in a row, 5 s lock grants, the inbox
off, no strict mounts: the second seal comes while the first successor is
still inside the floor it inherited and has granted nothing itself), whose
`a_second_seal_inside_the_grace_waits_out_the_first_holders_grants` fails
without the inherited mark (seed 548). `AUTHORITY_SIM_CONFIG=double-seal-inside-the-grace`
replays it. Plan 43 C7-F F-a0 L3: `locks-restart-reclaim-seal`
(`SimConfig::lock_nodes`: only those nodes' clients take locks): node 3 holds
a lock when the holder shuts down gracefully and restarts; nodes 2 and 3 cannot reach
S3 meanwhile, so node 1 re-claims its own released lease (unmarked: no
takeover), node 3's renewal is a reclaim in its table before its backup is
listed, and node 1, which takes no lock request, is cut and sealed by that
backup while node 3 still honours the grant; node 2's late request must be
refused. `a_sealer_of_a_reclaimed_lease_waits_out_the_grants_that_lease_waited_out`
fails without the mark the reconfiguration writes (56 of seeds 0..2000, 5 of
the first 100). Plan 43 C7-F F-a0 (b): `double-seal-after-the-grace`
(`double-seal-inside-the-grace` with the first cut at 2 s and the second at
12.5 s, past the first successor's 7 s floor, no lock request at the
successor in between, and node 3's cached grant released 0.3 s after its
unlock: a grant record, live or not, keeps the mark): the successor clears
the mark it inherited, so its own seal arms no floor
(`SWEEP-FLOORS`: two floors per seed before, one after;
`a_second_seal_after_the_grace_arms_no_second_floor`). Plan 43 C7-F F-a, the floor's cap by the old holder's
heartbeat: `SimConfig::holder_beats` (the daemon's off-core beat; most
older configurations model none, so their floors are the bound and the cap
is inert: `AUTHORITY_SIM_BEATS=thread` on `sweep_config` runs any of them
with beats on), `fast-takeover-skewed-successor` now with beats on a
thread (`-nobeats` is the C7-H2 configuration as it was),
`fast-takeover-skewed-holder` (the holder's clock 4 s ahead; one failover only: with a second, node 1 ahead of the new holder claims its live lease by TTL, plan 43 C7b),
`locks-s3-cut-holder-alive` (the holder cut from S3 only and beating to the
end of its lease: the successor's floor ends about a margin after it;
`an_s3_cut_holder_that_beats_on_costs_its_successor_about_a_margin`), and
`SimConfig::beats_credited`, the negative control behind
`fast-takeover-skewed-successor-credited` (the cap counted from the beat's
credit, an instant of the holder's clock: `a_credited_arrival_cap_splits`
pins the seeds 194557 and 194714 that violate mutual exclusion with it and
pass without; it fails only 2 of 2 000 seeds, so the strict-side control
below is the one that carries weight). The strict side of the floor has its
own configurations: `strict-isolated-reader` (node 3, whose clients only
read, `SimConfig::reader_nodes`, is cut from the others and from S3 with a
read delegation from the holder, `FaultKind::IsolateReader` and `CutS3`;
node 1 writes only at the start and node 2, the backup, only after the
crash: `SimConfig::client_plan`), `-beats` (the holder's beat on: the cap in
play) and `-skewed` (node 2's clock 4 s ahead), with
`strict-isolated-reader-skewed-credited` the credited control
(`a_credited_arrival_cap_splits_on_the_strict_side`). Without any floor
these fail on a sixth of the seeds (a build that returns early from
`note_marker_landed` shows it: PROGRESS has the counts). `sweep_config`
prints `SWEEP-FLOORS`: takeovers, floors armed, shortened and already past,
the floor length distribution and the beat guards that rose after being
published (those whose *base* rose are failures: `run_seed` fails the seed).
`AUTHORITY_SIM_CONFIG=fast-takeover-skewed-holder`, `locks-s3-cut-holder-alive`
and `-successor-nobeats` also run in `long_locks`.

**Clock steps** (plan 43 C7-H1). The simulator gives each node a
`ProtocolClock` over its own sources (`tests/sim/clock.rs`), as the daemon
has one over the host's (`constellation_types::clock`,
`constellation_platform::clock`): WALL (the paused clock plus the node's
constant offset and its step), HONOUR (never under-counts; follows a
forward wall step once, ignores a backward one) and WAIT (never
over-counts; ignores every step). A fresh clock per incarnation (HONOUR and
WAIT start at the node's wall, the id is `node << 32 | incarnation`) over a
step that belongs to the node and survives its restarts.
`FaultKind::ClockStep { who, ms }` (`StepOf`: `Node(n)`, `Holder`, `Backup`,
`Locker`, `NonHolder`, resolved when the fault runs: `Backup` is the first
backup the lease lists *then*, so after a seal it is not the successor, and
`Holder` is) steps one node's WALL reading, and
`FaultKind::PartitionLockerStepped { step_ms, dur_ms }` steps one locker and
cuts that same locker off. Neither is in `gen_faults`. The core's `Now`
carries the three readings. The honour side landed in 2/4 (a holder's lease,
lock grants, delegation, read delegations, liveness proof and heartbeat
stamps read `now.honour`); the waiter's sites landed in 3/4 (an owner's
records, a root's outwaits, quarantines, graces, the takeover floor, beat
arrival, the seal watch and the persisted horizons read `now.wait`; the
holder's beat names its lease's end on its wait clock); the liveness timers,
client deadlines and housekeeping stamps landed in 4/4 (`now.wait`, and the
engine's S3-path stall stamps). Without a step the sweeps do not move from commit to commit:
`sweep_config`'s summary line, floors and fenced seeds, for every
configuration in its table (the list is in PROGRESS; the beat's arrival
credit is the one deliberate exception of 2/4). Tests for the configurations
the honour side fixes: `a_locker_stepped_back_stops_honouring_its_grant_on_time`,
`a_holder_stepped_back_while_cut_off_stops_answering_on_time` and
`a_reader_stepped_back_stops_serving_its_read_delegation_on_time` (12 seeds
each, around the first seeds that failed before). The configurations
(`AUTHORITY_SIM_CONFIG=<name>`, `sweep_config`; not in `long_locks` until the
commit that fixes each): `locks-root-step-forward` (the lock owner stepped forward 2.5 s,
twice, grants held across: it outwaits early), `locks-locker-step-back` (a
locker stepped back 3 s and cut off: it honours its grant past the owner's
outwait), `locks-holder-step-back-sealed` (the S3-cut holder, sealed, stepped
back), `fast-takeover-holder-step-forward` (F-a's cap and the root's own
table after a forward step of the holder), `strict-isolated-reader-holder-step-
forward` (the beat cap across a forward step of an S3-cut holder that keeps
beating: its honour clock follows the step, so a cap counted from beats
stamped on it is early by the step; 3 of 2 000 seeds before the beats and the
lease's end moved to the wait clock), `fast-takeover-successor-step-
forward` (the successor stepped forward inside its floor, long grants and
long critical sections), `delegated-root-step-forward`,
`delegated-delegate-step-back`, `strict-reader-step-back`, and the controls
`locks-root-step-back` (only longer waits: clean) and
`locks-holder-step-forward` (a stepped-forward locker's grants lapse early:
its I/O is fenced, counted in `SWEEP-FENCED`, no violation).

**Rate, suspend and reboot** (plan 43 C7a, commit 1). A node's host clock
state (`tests/sim/clock.rs`: `NodeClockState`, one per node for the run,
shared by its incarnations) is now an *oscillator* as well as the wall
step: boot, raw and monotonic follow it (true time except where a fault
says), the wall does not (a disciplined host) unless
`SimConfig::wall_follows_rate`. `FaultKind::RateSkew { who, ppm }` and
`SimConfig::node_rates` set its rate, `Suspend { who, ms }` stops raw and
mono for the interval while boot and the wall run on (and holds the process
as a `Pause` does: its core, beat loop and delegation lane stand, its timers
fire after it resumes), `RebootNode { node, restart_ms, step_ms }` kills a
node and restarts it on a new boot (elapsed clocks from 0, a new
`boot_id`, its wall stepped meanwhile), `CrashHolderStepped { restart_ms,
step_ms }` the same without the new boot, and `CrashSuccessorInFloor
{ restart_ms, after_marker }` kills the first fast successor in its floor (or
between its claim and its marker). `SimConfig::rate_budget_ppm` is carried to
`Config::clock_rate_budget_ppm` and the node's `ProtocolClock`, which scales
its readings by it (C7a's second commit: WAIT runs slow and HONOUR fast by the
budget; the beat cap's span is `M/(4ρ)`; budget 0 reads exactly as before; the
default is the production budget, 1 000 ppm, since C7a's sixth commit). A `SetTimer` counts to the
node's wait clock reaching the step's reading plus `after_ms`: the sim inverts
the budget's scaling and the oscillator (`Clock::instant_at_wait`) and checks
again when the sleep ends, so a timer armed across a suspend fires after the
resume. Without a fault
the sources are the paused clock's whole milliseconds as before, and the
sweeps do not move (the identity sweeps are in PROGRESS).
`AUTHORITY_SIM_RATES=1:-250000,2:250000` (and `AUTHORITY_SIM_BUDGET`) set
the rates of any configuration under `sweep_config`, for tuning one.

**The default clock-fault mix** (plan 43 C7a, commit 6; `SimConfig::
clock_faults`, `gen_clock_mix`). Every run draws, on a stream of its own seeded
from the run's (`seed ^ 0xC7A0_C10C`, so the draws `gen_faults` makes do not
move), a constant oscillator rate per node within `min(rate_budget_ppm,
1000)`, 0 to 2 wall steps (each at most 10 s, at most 10 s in sum per node;
150 ms and 200 ms until plan 43 C7b's commit 9), at most one suspend of 0.3 to 3
s (a cluster only) and at most one reboot of a node (restart in 0.3 to 3 s on a
new boot, its wall stepped meanwhile within the same bound). Since commit 9
each node also gets a constant wall offset drawn in `[-2 TTL, +2 TTL]` of the
configuration's lease TTL (`gen_clock_offsets`, a stream of its own,
`seed ^ 0xC7B0_0FF5`): the sweeps explore offsets beyond the margin. Where
directories are delegated and locks are taken (`dirs` and `lock_files`) the
lock cut and barriers across a delegation still compare walls (rows 9 and 30,
spec commit 8, after C4): those runs draw no offsets and keep the old step
bounds (`mix_step_bound_ms`). A configuration
that injects clock faults, skew, offsets or rates of its own (the C7-H1 and C7a
configurations above) is left as it is; one that asserts exact timing or no
seal sets `clock_faults: false` (`delegated-core-stall` and its variants,
`backup-lag-keeps-its-backup`; `backup-lag-in-margin` is a `live_holder`
configuration, which the mix leaves alone anyway). The lag-at-expiry family runs
the mix: a suspend or reboot of a cut holder's backup is a second failure, which
the run records as beyond the budget (`Cluster::note_s3_cut`),
and the suite's tests that pin what a seed does run unclocked (`pinned::run_seed`,
`unclocked`: no mix and no budget). `AUTHORITY_SIM_CLOCK_FAULTS=0` (with
`AUTHORITY_SIM_BUDGET=0`) reads any configuration as before the commit. The
test `the_default_clock_mix_is_bounded_deterministic_and_leaves_explicit_clock_
faults_alone` pins the bounds. A sweep that fails under the mix is read like
any other: a new failure is a bug, or a compare between nodes that C7b missed
(the offsets are beyond the sim's 500 ms margin, so a compare that still
assumes it fails within a few hundred seeds). The oracles that compare a
node's stamp with true time take the node's error off (the failure-budget
check subtracts the holder's honour reading's distance from true time,
`peek_honour`, from the lease's expiry: its offset and forward steps, not a
backward step, which its honour clock ignores). `long_strict`
no longer sets a seeded skew of its own (`clock_skew_ms: 200`): it runs the
mix.
The configurations (`AUTHORITY_SIM_CONFIG=<name>`, `sweep_config`; the
fail-before counts are in PROGRESS; the ones a later commit fixes are not in
`long_locks` or the CI tests until it lands, except the controls): rate, fixed
by C7a's second commit (clean now, pinned in four tests, `a_fast_*` and
`a_cap_from_a_slow_holders_beats_does_not_end_the_floor_early`, and in
`long_locks`): `locks-root-rate-fast` (and `-rate-skew`, the same
rate set by a fault; the lock owner 8 % fast outwaits a cut locker early),
`fast-takeover-successor-rate-fast`, `fast-takeover-holder-rate-fast`,
`strict-reader-rate-fast`, `delegated-root-rate-fast` (clean: see PROGRESS);
their controls `locks-partition-long-grants`, `fast-takeover-long-grants`,
`fast-takeover-capped-grants`, `strict-isolated-reader-long` and
`locks-rate-within-budget`; suspend, clean on the parent (the mutant
without `S` and `J` is what fails): `locks-locker-suspend`,
`strict-holder-suspend`; restart horizons, fixed by the third commit (boot
stamps; clean now, pinned in four sim tests and in `long_locks`):
`locks-root-restart-step-forward`, `locks-root-step-forward-then-restart`,
`locks-root-reboot-step-forward`, `strict-holder-restart-step-forward`,
`flex-promiser-restart-step-forward` (clean), `holder-restart-step-forward-
readopt` (clean: M4's own-lease arm, always gated) and the cost control
`locks-root-reboot` (its first lock grant after the reboot waits the span, see
PROGRESS); the persisted
floor, fixed by the fourth (clean now, pinned in `a_successor_restarted_before_
its_marker_still_owes_the_floor` and in `long_locks`): `fast-takeover-successor-
restart-before-marker`, and, clean on the parent too and kept as regressions,
`fast-takeover-successor-restart-in-floor` and its strict variant.
`delegated-long-delegation` is not a control: it fails on 5 of 100 seeds
with no clock fault (see PROGRESS).
Unit tests: `a_simulated_rate_moves_the_elapsed_clocks_and_not_the_wall`,
`a_simulated_suspend_stops_wait_and_not_honour_or_the_wall`,
`a_simulated_reboot_changes_the_boot_id_and_restarts_the_elapsed_clocks`,
`a_simulated_timer_inverts_the_rate_and_a_plain_clock_is_the_paused_one`,
`a_simulated_timer_inverts_the_budget_scaling` (commit 2).
The boot stamps of the persisted horizons (C7a's third commit) are tested
where they live: `constellation_types::clock` (`a_stamp_*`,
`stamps_map_through_the_budget`), `meta::store::horizon` (the text form: old
values, extra tokens, garbage), `meta::readdeleg::boot_stamped_horizon_tests`
(a forward step while down and after the last write, a reboot, an old-format
value, a write never lowering the loaded quarantine, a graceful shutdown
clearing a passed horizon and keeping a live one) and `meta::store::backup`
(the promise's join gate after a restart and a forward step). The harness's
`CONSTELLATION_FAULT_BOOT_ID=<hex>` overrides the daemon's boot id (a reboot
without rebooting; the engine logs it once). `Meta::clear_passed_horizons`
runs at a graceful shutdown, after the core's final flush.

Every
run checks close-to-open across nodes (`tests/sim/cto.rs`: a read
invoked after another node's write returned `Ok` must be explained by
that write's state or a later one, with the log as the version order),
enforced under `strict` with P2P and reported otherwise. Tests:
`strict_close_to_open_holds` (60 seeds, CI faults; delegations,
recalls, ReadIndex all exercised), `strict_close_to_open_holds_with_clock_skew_and_loss`
(±200 ms clocks — the sim's margin is 500 ms — and 3 % P2P loss, so
recalls are lost and outwaited), `strict_without_delegations_holds`,
`strict_with_p2p_off_tails_s3` (reported only: no ReadIndex without P2P),
and the non-vacuity seeds `bounded_mode_reads_stale` and
`delegations_without_recall_are_found` (`Config::recall_before_ack =
false`). `long_strict` (`#[ignore]`) is the long configuration in strict
mode with skew and loss. `AUTHORITY_SIM_CONFIG=strict | strict-skew |
long-strict` replays them.

Plan 30 M9: `SimConfig::strict_durability` makes two things hard
failures that the checks otherwise only report — an acknowledged op
rolled back (`acked_rolled_back`), and a refusal that observed a
tentative (acknowledged-but-unsealed) effect (`observed_tentative`);
`SimConfig::rtts` gives each link an RTT (the backup selection's budget)
and the links a `since`. `run::backup_core_config` / `ack_s3_core_config`
set the M9 knobs (short takeover and ack timeouts, `ack_s3`), and the
faults `CrashBackup`, `PartitionBackup` (the holder and its backup lose
each other; both keep S3) and `CutS3Holder` join the CI set. The run
report carries `M9Totals` (backups added / removed, appends, acks
waited, seals, takeovers, tail rows applied, `ack=s3` fast takeovers,
floor waits, streamed ahead / installed) and the failover-time samples
(holder crash → successor holds). Tests, each 20–60 seeds:
`backup_no_acked_op_lost` (three LAN nodes, CI faults: a backup is
chosen, acknowledgements wait, nothing acknowledged is lost),
`backup_failover_reships_the_tail` (holder crashes mid-burst after S3 is
cut from it: the backup seals, takes over before the TTL, re-ships its
tail), `ack_s3_no_acked_op_lost` (`ack=s3`: no backups, fast takeover on
holder silence, the log slot the only fence), `no_peer_in_budget_is_todays_behaviour`
(far peers: no backup, no appends, no seal, TTL failover),
`backup_departs_reconfigures`, `backup_partition_reconfigures_or_seals`,
`fast_failover_with_delegations_keeps_close_to_open` (strict readers
hold delegations when the holder dies inside its lease: the successor
waits the grant horizon out — `ack_floor_waits` — and close-to-open is
enforced), `pre_s3_streaming_installs_and_retires` (slow S3 makes the
stream-ahead window visible), and the non-vacuity seed
`local_policy_rollbacks_are_found` (today's `Local` policy under the
holder crash does roll an acknowledged op back, and strict durability
catches it), and `regression_refused_forward_is_not_re_executed`
(long-backup seeds 50064, 50068 and 50126, long-acks3 seed 50277: an op the
holder refused must not be executed a second time by a replay by rid
or an inbox drain, and a refusal must not leave a fast-taken-over
holder from its stale replica — the holder journals definitive
refusals as outcomes, and the answer waits for the row like any other;
backup seed 753, backup-departs seed 1122, backup-crash-slow seeds
1407 and 1402: a requester's own op that travels both on the holder's
pre-S3 stream and in its reply is one entry, whichever arrives first —
neither re-applied by a shadow, nor sent down the lease path again, nor
re-applied by the segment over later streamed rows; backup-strict seed 1328: a takeover gate waiting
out the delegation horizon ships the re-applied backup tail meanwhile;
long-backup seed 50412: a streamed refusal's `completed` row and inbox
watermark are written when its segment lands). `long_backup` (`#[ignore]`) is the long
configuration with backups, crashes and partitions (odd seeds under
`ack=s3`). `AUTHORITY_SIM_CONFIG=backup | acks3 | backup-far |
backup-strict | backup-crash | backup-crash-slow | acks3-crash |
backup-departs | backup-partition | long-backup | long-acks3` replays
them.

What a node that leaves holds for others: `leave-holds` (the root's backup),
`leave-holds-deleg` (a delegate's), `leave-holds-epoch` and
`leave-holds-epoch-blip` (a continuation epoch's member), `leave-holds-writes`
(its own rows, S3 away) and `leave-holds-both-gone` (a root and its backup, both
dead, are retired after `repair abandon --epoch`). The last has no random
faults: with S3 cut before both die, and node 3, which follows the root's stream,
down, they have the only copies of answered changes, and their loss, which the
operator accepts, fails the oracles;
`an_abandon_that_loses_answered_changes_is_announced` checks that the operator
is told first.

Known, not a loss: `leave-holds-both-gone` seed 637 fails with
`tail_claim_short`. The root's backup takes over and dies too before its log has
the rows it took over, so the lease of epoch 2 names the tail of epoch 1 as
inherited, from the same two dead nodes. `repair abandon --epoch 2` gives up
both, but the check (`Core::note_claim_short`) bounds the claim by the abandon's
cut only for epoch 2, and reports the rows of epoch 1 only those nodes had.

Plan 30 §M10's continuation epochs: `flex` (two of three nodes lose S3
and the third, form an epoch of 2/3 and keep writing) and `flex-crash`
(plus a crash with restart and random faults); `long_flex`
(`#[ignore]`, `AUTHORITY_SIM_SEEDS`) runs both. `sweep_config` takes
`AUTHORITY_SIM_CONFIG=flex | flex-crash` for large parallel sweeps
(`AUTHORITY_SIM_START`, `AUTHORITY_SIM_SEEDS`, `AUTHORITY_SIM_THREADS`)
and prints how many transactions members installed from an epoch's
stream. `flex_crash_regression_seeds` pins every flex-crash seed below
20 000 that ever failed, `flex_crash_seeds_de53bd1` the five seeds of
0..30 000 that still failed on `de53bd1`, `flex_crash_seed_30702_an_epoch_hold_goes_only_to_a_caught_up_member`
the handoff rule, and `flex_members_follow_the_epoch_holders_stream`
the epoch stream (members install the hold owner's journal and their
forwards are answered from it). `RUST_LOG=constellation_authority=debug`
narrates a replay with each line stamped `t=<simulated ms>`, the fault
log's clock.

The single-authority sampler (`sample_authority`, `tests/sim/epochs.rs`,
every 25 ms of simulated time) counts a node as an authority when it
**could acknowledge a write now**, the model's `single_authority`: an epoch
hold always, an S3 lease while it is usable on the node's own honour clock.
Paused nodes count like any other (a paused holder with a usable lease is the
GC-pause case). One state is left out: the release CAS is out
(`Core::release_cas_out`: `releasing`, job in `Release` or `ReleaseReread`).
From the send on S3 may already have let go, a peer may claim without a TTL
wait (ADR-22), and the releaser is fenced. The exclusion rests on the fence
being checked on every sample: a node with `release_cas_out` and a view that
still admits new mutations (`open_for_new_mutation`) is a "two authorities at
once" on its own. `Report::fenced_release_samples` counts the node-samples
left out, so a sweep shows the exclusion at work. The classifier is
`epochs::s3_authority` (unit test `s3_authority_classifies_the_release_states`);
non-vacuity is `flex_a_fenced_release_is_not_an_authority_but_an_open_one_is`
(flex-tight seed 366 passes with `fenced_release_samples > 0`, and fails with
`SimConfig::plant_release_admits`, which publishes `admits` without the
release fence).

The checker design, settled in phase 2: the exact log-witnessed
linearizability check runs on every seed; Stateright's
`LinearizabilityTester` additionally checks the bounded histories (≤ 80
events, ≤ 6 tentative ops) where its search finishes. A run's summary
prints both counts. Both take a call answered `EROFS` as a step with no
effect, valid anywhere ([ADR-62](../../explanation/DECISIONS.md#adr-62-the-history-oracle-takes-an-erofs-answer-as-a-step-with-no-effect)).

Round 3 added, after the tester's gate run: `RUST_LOG=constellation::authority_driver=trace`
prints one line per core step (`event`, `actions`, `job`, `handled_us`,
`refreshed_us`), one per S3 op issued and done (kind, latency), and the
forward round trip on the requester; `constellation=trace` adds the
holder's forwarded-mutate service time. The per-second `awk` over a kept
`mount.log` in PROGRESS.md's round-3 section is the intended use.

Tools and tests that need the authority without a daemon (`gc`'s
standalone tail, the shipper's bootstrap/replay tests) use
`authority_driver::Standalone`: the same `Core`, stepped inline over a
real store with no spawned tasks.

### Sticky grants (plan 46 M1.3): sweep arms and scenarios

A sticky grant behaves differently with the idle release on and under slow
lease reads, so a change to delegation, release or settle code is swept in
three arms over every affected label (the M1.3 exit asks for all labels at
2,000 seeds in each):

| Arm | Environment | Note |
|---|---|---|
| plain | none | the simulation's idle release is off by default |
| idle release | `AUTHORITY_SIM_STICKY_IDLE_MS=1200` | production releases an idle subtree by default (60 s) |
| slow lease reads | `AUTHORITY_SIM_LEASE_READS=0:0:800:1000` | replay a failing seed with the same variable |

A label with `+unsettled` also judges the unsettled `EIO`. The harness
scenarios of the sticky grants are `sticky-release-on-unmount`,
`sticky-release-cmd`, `sticky-suspend-inhibitor` (a fake logind),
`sticky-leave`, `sticky-abandon`, `sticky-holder-restart`,
`sticky-handover-alternating` and `sticky-handover-one-off` (both under
`CONSTELLATION_HARNESS_LOAD=net-wan`), `root-own-sticky`,
`root-own-sticky-bounded` and `root-own-sticky-unmount`.

### Commit-rule oracles (plan 43 C0)

The simulation checks, at the moment each could be violated, the invariants
plan 43 §4 states (I1–I5). The checks live here and in the models only: the
core carries no assert (C0 changes no behaviour). Each oracle **always
counts**; its strict flag (`SimConfig::strict_*`, config variants
`+commit`, `+identity`, `+settle`, `+lone`, `+oracles` for all four) only
decides whether a count fails the run. All default off until the milestone
that makes the invariant hold (C1-4 turns `strict_lone` and the I2 checks on
in the `strict_durability` configs; C2 `strict_commit` and `strict_settle` —
C2f turns `strict_commit` and `strict_identity` on in `far`, where the lone
root answers every other node from the archive; C3
`strict_identity` on the delegated families). Three are the exception: the cut
oracle `acked_at_or_below_cut`, I2 (c) and `member_copies_drained` are strict
on every configuration since plan 46 M1.2 step 16 (`CutMode::default()` is
`Strict`, `SimConfig::strict_verbatim` defaults to true). The label `+report`
is the opt-out: it makes the cut oracle count only (`Report::acked_past_cut`)
and leaves I2 (c) and `member_copies_drained` unjudged (unless
`strict_identity` or `strict_durability` judge them). `+cut` and
`+verbatim` name the strict settings and change nothing on the default.

| Oracle | Judged | Counter (`Report`) | Flag |
|---|---|---|---|
| I1 `acked_implies_committed` | at the answering sequencer's emission: every definitive answer (`Accepted`, `Errno`, `Exists`, `Conflict`, `LockLapsed`) of a `MutateReply` or of a node's own client reply that this node decided (`Action::Reply.source`: `Sequenced`), by reading every node's store, the bucket's lease and the log as they are then (`tests/sim/oracle.rs`, `committed_at_answer`), independently of what the core claims; what a transaction carries must be the answer's own outcome (plan 43 C2a: a completion for an acceptance, a `Refused` of the answer's code for a refusal — an `Exists` hint is `EEXIST`, a conflict `ESTALE`, a lapsed grant `ENOLCK`), and the same rid carried with another outcome by the archive, the answerer's journal or the lease holder's is a violation of its own whether or not a class holds. A requester passing another node's answer on (`Relayed`) is not judged but verified at the end of the run: an earlier judged `MutateReply` of that node with the same outcome must exist | `acks_by_class`, `uncommitted_acks` (`"{expected class}/{answer}"`), `mismatched_acks` (by answer kind), `unverified_relays`, `row_version_mismatch` (plan 46 M1.1 step 7: a row's version is not its configuration's at its position, `row_version_matches_config`; printed as `version-mismatch` in the sweep totals; must be 0), `unjournaled_refusals` (D6: a refusal that journaled no `Refused` row, e.g. a frozen epoch's `EROFS`: nothing executed, not a violation), `acks_unsourced` (an outcome no sequencer decided: a node's own error; not judged), `acks_unmapped` (must be 0); `ungated_shadows` (plan 43 C2: shadows and hints a requester installed for an answer not said to be committed, over every incarnation; a non-stealable sequencer's — a hold owner's in an open epoch, a designee's — are counted apart, `ungated_shadows_non_stealable`, and allowed; fails the run under the flag) | `strict_commit` |
| I2 `one_identity_per_op` (b) | after every event a node handles: no rid queued for execution (`pending_replays`, the core's client map) on two nodes at once (`IdentityLedger`), judged when a queued copy stands for a committed answer (its entry's class is gated: plan 43 C1-4; a stranded committed entry, an abandoned member row); the pairs of lone-branch and delegate copies are counted apart | `identity_copies`, `identity_copies_ungated` | `strict_identity`, `strict_durability` |
| I2 (c) verbatim | end of run: an OK answered under a group class is completed in the log under the identity it was committed with (the transaction's `LogRecord::TailOf`, kept through any number of re-ships, else epoch, node and journal row; or `(gen, idx)`) and with its records as one run, ignoring the `TailOf` records of either (plan 43 C1-4, D9) | `non_verbatim` | `strict_verbatim` (default on; `+report` turns it off), `strict_identity`, `strict_durability` |
| `member_copies_drained` (plan 43 C1-4) | a converged run: no node still holds a row of a member copy (the archive carries every identity, or a marker said the row was never committed) | `member_copy_rows_left` | `strict_verbatim` (default on; `+report` turns it off), `strict_durability` |
| `acked_at_or_below_cut` (plan 46 M1.2 step 3, `tests/sim/cut.rs`) | end of run: every answered row of a delegate stream, the sim's form of the model's property of that name: an answer whose transaction has the origin `(gen, idx)` with `idx` above the cut that the log's `DelegateNodeEnded { gen, through }` carries was acknowledged for a row the log will never carry. Exempt: a generation the operator abandoned (the log carries a `GroupAbandoned` of it), where the abandon exports the rid (I5's operator branch); counted apart | `acked_past_cut` (of them `acked_past_cut_refusals` were refusals), `cut_rows_judged`, `cut_abandoned` (the abandon's, exempt) | `cut_mode` (`CutMode::Strict` by default; `+report` makes it count only) |
| I4 `unacked_fails_never_lands_late` | end of run: an op answered in doubt (the first `InDoubt` answer; the sim's client resubmits, production answers `EIO` at once) that lands after an op its node invoked later; and (plan 43 C2a) a refusal that journaled no `Refused` row whose rid the log completes. Excused since 2026-12-22: an op that ran once, before its `EIO`, outcome not yet with the requester, landing behind ops that share no name, inode or changed directory ([ADR-75](../../explanation/DECISIONS.md#adr-75-an-eio-from-a-forwarded-write-may-still-land-a-holder-dark-from-its-commit-past-the-requesters-deadline), amendment) | `late_landings`, `unjournaled_landed` | `strict_settle` |
| I4, strict (plan 46 M0.3) `unsettled_eio_only_when_isolated` | at each unsettled `EIO` the core counts (`client_unsettled_eio`): whether its requester could reach a sequencer for the op during its settle window, from the run's reachability history (`sim/reach.rs`) | `unsettled_isolated`, `unsettled_violations` | `strict_unsettled` (`+unsettled`). The reachable window is judged with three corrections O1 to O3 (plan 46 M1.4, user-approved; [ADR-58](../../explanation/DECISIONS.md#adr-58-every-unsettled-eio-ends-a-settle-window-and-a-settles-refusal-waits-for-nothing)'s last amendment): O1, the delay of `SlowReplies` and the ask cycle are charged to a root run's floor; O2, a requester that was the sequencer for a moment has the root's floor; O3, a claim by TTL is done only when `f` other nodes could promise. O4 (ADR-58, 2026-12-20): a root run counts only if it also lasts the slowest S3 write, the time to commit its answer, and, when its core runs a job at the run's start, that job's slowest request. Sweep-level ceilings of the flex configurations (seeds 0..1999, `+unsettled`): class F 8, F-cl 2, G 0, settle-ask/inbox 4; the m03 test (seeds 0..99) does not encode them |
| I5 `speculation_only_lone` | end of run: an OK that was rolled back whose answer was not class Lone (a rollback is what the core counts as one: a stranded replay, not a committed row kept as a member copy, and not a refusal this node never answered) | `non_lone_rollbacks` | `strict_lone`, `strict_durability` |
| I6 `no_ttl_claim_of_a_live_lease` (plan 43 C7b) | at every lease CAS the sim's bucket accepts that replaces another node's unreleased, unfenced lease without a permit (`takeover_permit` of the claimant when it sent the CAS, naming that epoch and holder, with the backup listed or the policy `S3`): the predecessor's own honour end for the body (`holder_expires_ms` less its margin, on the clock `holder_clock` names, read with `ProtocolClock::peek_honour`, which moves no clock) against the predecessor's honour reading now. A claim before that end is a violation ("TTL claim of a live lease: node X took epoch E of node Y at true t ms, which honours it for another u ms"); a predecessor that is dead or restarted since honours nothing | `lease_ttl_claims`, `lease_live_claims` (the violations), `seals_of_a_live_holder` (a permitted claim of a `Backup` lease whose holder still honoured it: count only), `permitted_claims` | `strict_lease_claims` |

**Rules** (plan 46 M1.1 step 7 replaced the five answer classes; the oracle's
`Judged` is what it finds from the cluster's own state): `archive_waits` (an
applied, unfenced log segment carries the outcome), `group` (the lease object's
holder journal and every listed backup's tail hold the transaction; or the
delegate's journal and each backup *the answerer's own table records*
(`DelegGroup` records, plan 43 C2c: the oracle reads the answerer's store, not
the backup the delegate happens to append to) in its delegate tail, or, when
none is recorded, the root's journal once every backup the lease lists holds
the row: with none listed only the archive commits the root's copy, plan 46
M1.1), `final` (a designee, or an epoch's hold owner) and `singleton` (the
answerer's own client, its group is itself, and no peer within the RTT budget
that has been linked for the stability window — `backup_stable_ms`, the core's
own candidate rule: a link that has only just come up is not a backup candidate
yet). The first that holds is recorded; none is an I1 violation. The core says
who decided every answer it gives a client (`AnswerSource`:
`Sequenced(RowCommit)`, `Relayed { from }`, or `None` for an outcome nobody
decided) and counts its sequenced answers per rule (`Stats::ack_classes`,
`status.ack.classes`: `group`, `final`, `singleton`, `archive_waits`; the sweep
totals print them as "cores' sequenced answers by class" beside the oracle's
`acks by class`). A claim is compared with the rule of the journal row that
carries the answer, and the row's version with the configuration's
(`version-mismatch` in the totals, must be 0).

**`strict_commit` by default (plan 46 M1.1 step 7).** `run_seed` turns it on for
every delegated configuration (`SimConfig::is_delegated`: scheduled delegations
or the placement engine), so I1, the claim check and
`row_version_matches_config` fail a delegated run without `+commit`. A
configuration that cannot hold them yet carries
`SimConfig::strict_commit_exempt`, a reason naming the plan item that closes it
(a sweep's `+commit` still makes it strict); each exception goes with that item.
The exceptions on 2026-11-06 (`locks-writer-hold-delegated` and the configurations that
inherit its exemption closed at M1.2 step 15): `delegated-epoch` and
`delegated-designated` (plan 46 M1.4), and the configurations that drive the lock lane
and delegate (`lock_files > 0`; M3.1). `drop-held-chain` and `-backed`
(M2.2) and `metered-shared` (M1.2 step 16) are not delegated by configuration and stay
strict under `+commit` only.
`delegated-core-stall-root-lease6` was an exception until 2026-11-10: a singleton's answer now
leaves only on a fresh clock reading of a usable lease
([ADR-52](../../explanation/DECISIONS.md#adr-52-a-singleton-answer-leaves-only-on-a-fresh-reading-of-a-usable-lease)),
so it is strict by default and `+commit` 0 of 2,000. Since ADR-50 that configuration no longer reaches a singleton
answer (a root with a peer on its roster answers `Group`/`Archive`: `answers_held_stale_lease` is 0 and so are its
failures with the hold off), so the fail-before configuration is `singleton-stall-takeover` (one node, a client on
the fresh peer, `StallStep` at the root's next own `Submit` for 25 s across the join and the peer's claim;
`SimConfig::joiner_client`, `EventKind::OwnSubmit`): `+commit` 0 of 2,000 (1,022 answers held), `+commit+nohold` (the hold off,
`Config::stale_lease_hold_off`) fails I1 on 1,846 of 2,000 seeds, as does the parent (main with the sim support alone); pinned seeds 1, 2 and 5
(`a_stalled_lone_root_does_not_answer_after_a_peer_took_the_lease`). `sweep_config` prints the answers held
(`SWEEP-HELD-STALE-LEASE`, from `Stats::answers_held_stale_lease`; non-zero only on the stall configurations).
`SWEEP-ORACLES` (per seed with any
counter) and `SWEEP-ORACLE-TOTALS` (per sweep, with `acks_by_class`) print the
counts; `AUTHORITY_SIM_ORACLE_DEBUG=1` prints each I1 violation as judged, and (`ORACLE-END`) the relays no judged answer backs and the unjournaled refusals that landed, with every answer of the rid. The M11 configurations `delegated-crash`, `delegated-partition`, `delegated-root-crash` and `shared-dir`, `-split`, `-ranges`, `-faults` are sweep names too (plan 43 C2a).
`AUTHORITY_SIM_FINGERPRINT=1` prints `SWEEP-FP` per seed, a hash of what the
run did over the fields that predate the oracles (the per-class answer
counters of C2a are left out): two trees give the same
fingerprint seed by seed when the oracles' plumbing changed no schedule (the
identity sweep). With it, `SWEEP-BUDGET` names each seed whose faults took
every copy of acknowledged, unshipped rows down (or cut from S3) past the
point others may claim the lease (`Cluster::note_takedown`, `note_s3_cut`;
`Report::double_faults`). Since plan 43 C1-3 it waives nothing: the claim
of such a lease fetches a member's sealed tail or waits for one.

**Plan 43 C1-2/C1-3.** `SWEEP-CLAIM-TOTALS` prints, per sweep, the answers
whose class claim no judgement or journal row bears out
(`class_claim_mismatch`: an answer that says it waited for a group but only
`Lone` judges it, or whose row carries another class than the answer names
— fails under `strict_commit`, with the planted
`plant_claim_root_group_on_lone` as its non-vacuity control), the gated
answers released with the gate off whose rows were re-tagged `Lone`
(`acks-downgraded-lone`), and the rows the core journaled without setting a
class (`journal-class-from-session`, must be 0: a call site that forgot it).
The tail fetch: `Stats::tail_fetches`, `tail_fetch_attempts`,
`inherited_tail_fetches`, `groups_abandoned` and (must be 0 outside an
abandon) `ttl_claims_without_tail`. `SimConfig::abandon_after_ms` has the
operator abandon a group a claim has waited for that long
(`repair abandon`); a run that ends with a claim still waiting
(`Report::waiting_for_group`) skips the convergence checks and owes instead
that every acknowledged rid is held somewhere (`acked_held_somewhere`: the
log, a journal, a backup tail or a member copy). A dead node's disk counts there.
What a root that is gone for good confirmed while its lease listed a backup that
is still up must be in the log or on a node that is up, however the run ends
(`lost_with_the_root`; `root-busy-backup-gap-gone`, with a floor on the seeds
that judged one). `root-busy-backup-gap-gone-random` has the clock mix and no
network cut before the end, to hunt
with, not for a gate: it has seeds that wait on purpose, as 110 does (the only
holder of the rows is gone for good). New configurations:
`backup-group-cut-ttl` (the holder and its backup cut from S3 and from the
third node for a lease TTL and four takeover windows; `-holder-only` and
`-backup-only` also lose the other member for good) and `backup-chain-ttl`
(a sealing successor dies holding the predecessor's tail unshipped:
`FaultKind::CrashWhenTailUnshipped`; the third node must fetch it from the
old group, `inherited_tail_fetches`). `backup-lapse-lost` (the holder loses
its only backup and then S3 for longer than its lease, renews the same
epoch and dies with its disk while its log uploads still fail: the third
node must wait for the backup and carry the rows) and `backup-lapse-back`
(the same, but the holder comes back with its disk after the takeover).
`backup-lapse-linked`: only S3 fails, for all nodes, the links stay up, and
the holder dies with its disk after it renewed. `SWEEP-LAPSE` counts the
renewals of a lapsed lease in the same epoch, those after which answered rows
were on the backups alone, and the answers given after one. A sweep of a
`backup-lapse-` label over 20 seeds or more fails when it reached nothing:
no such answer in `-linked`, no such rows in `-lost` and `-back` (there the
backup is cut off and the uploads fail, so nothing is answered after it);
with `AUTHORITY_SIM_LEASE_READS` set the latter two are not asked, since no
backup is listed yet when it is cut off, and `-linked` covers that arm.

**Plan 43 C1-4.** `SWEEP-C14-TOTALS` prints, per sweep: committed entries
rolled back (must be 0 outside an abandon), committed entries a takeover
gate's re-applied tail superseded, rows moved to a member copy, member rows
retired by the log's identities, dropped as never committed, abandoned (queued
by an operator's `repair abandon`), tails a backup kept when its holder's
lease moved on, tail rows past a gap not re-shipped, gated rows queued for
replay (must be 0), the ungated I2 pairs, and nodes holding member rows at
convergence (must be 0: `member_copies_drained`). `strict_durability` now means
`strict_identity` (I2 (b) and (c)) and `strict_lone` too, and
`member_copies_drained`; the lone branch's answers (what the core claims
`Lone`) are the one exemption of the strict checks. The oracle judges a
re-shipped transaction by its `TailOf` identity and its records ignoring the
`TailOf`, and the completion need not be the transaction's last record (an
inbox acknowledgement rides after it). The rebuild-stub negative control no
longer runs the program-order check (see PROGRESS, plan 43 C1-4) — it does again from C2c (the delegate's acknowledgement waits for its group, so a root change
cannot overtake it).

**Plan 43 C2c.** A delegate row of a lone delegate (no recorded backup in the
answerer's table and no peer, the root included, within the budget) answered to
its own node's client is `Lone`; to another node it is `DelegGroup`. New
configuration `delegated-no-backup-root-near` (`backup_rtt_budget_ms` 50, the
root 10 ms from each delegate, the delegates 80 ms apart: no backup can be had
and the delegate is not lone), whose `deleg-group/*` answers are all committed
by the root's append. `regression_delegated_long_delegation_no_refusal_for_an_op_that_lands`
(seeds 11, 86, 200) replaces the tentative-refusal exception of
`note_rollbacks`: a refusal whose rid the log carries executed is a failure
again. `+commit` still fails on the root's own `archive/*` answers to forwards
(C2f). Two things depend on the host: the simulation drives the stores' real
writes against a simulated clock, so which seeds a fault schedule reaches
inside the 20 s setup differs between machines, and a root change inside the
setup window (a crash of the holder, a backup sealing a holder after a lost
acknowledgement) ends the setup quietly rather than failing it; and pinned
seeds that depend on a trajectory (I4's late landings, the writer hold's
unsettled control, the release-wait regression) are re-pinned from a sweep
when a change moves them.

**Plan 43 C2e.** The end of a delegation waits for its group. New configurations
`delegated-backup-and-delegate-die` (`deleg_backup_core_config`, `d1`'s delegate
and its backup, the only peer within budget, crash for good at 2 s) and
`delegated-backup-and-delegate-die-abandon` (the same with
`abandon_after_ms: 5000`). The first ends `waiting_for_group` (a root with a
generation in `status.delegation.gens` that waits, `Report::waiting_for_group`)
and owes that every acknowledged rid is held somewhere; the second has the
operator run `repair abandon --gen G` on the root after 5 s
(`GroupAbandoned` in the log), converges, and counts the acknowledged rows
the dead group alone held as `Report::operator_lost`, judged tentative
(only in a run where the operator acted). The `Group` answer of the abandoned
row of a rid that a dead requester's inbox then ran again by rid as a root row
(origins `(0, 0)`, after `GroupAbandoned`, never returned to a client) is
counted apart, as `Report::i2c_abandon_rerun`, not as `non_verbatim`
(maintainer decision 2026-11-15; ADR text in DECISIONS.md; seed 1667 pins
it). The core tests
`the_generation_end_seals_every_backup_a_record_named` (strict members waited
for, older named backups sealed once and never waited for),
`an_unanswered_seal_of_the_latest_member_holds_the_end` and
`a_drain_that_stops_short_keeps_the_generation_sealing` (the sealed tail kept
and appended again after every event) pin the rule;
`abandon_group_ends_a_waiting_generation_at_its_cursor_and_says_so_in_the_log`
the escape.

**Plan 46 M1.3 step 13: `repair abandon` of a sticky stream (`sticky-holder-dies`).**
The holder of a sticky grant on `d2` crashes at 2.5 s (it returns at 11.5 s with
its journal); node 3 is cut from the root from 3 to 5 s; the operator
(`FaultKind::AbandonNode`, 1 s after the crash) runs `repair abandon --node 2
--force` on the root once it has confirmed node 2 is down (the fault stops with
a failure when it is not). The root voids its own copy of the read delegations
the holder granted, asks the other nodes to void theirs (`DelegReadVoid`) and
ends the stream on their answers or at `read_delegation_ttl_ms + expiry_margin_ms`.
Oracles: `no_read_under_an_abandoned_stream` (strict on every configuration: no
strict read is served under a read delegation of an abandoned stream after the
abandon's answer; `Config::abandon_skips_read_recall`,
`AUTHORITY_SIM_ABANDON_SKIPS_READ_RECALL=1`, is its negative control) and the
operator's branch of I5 (`Report::i5_operator`: rows of the abandoned stream
past its cut rolled back at the returned holder, counted, not a violation).
`SWEEP-ABANDON-TOTALS` prints the abandon counters (commands, read waits,
streams ended on the readers' answers or by the deadline, ended meanwhile).

**Plan 46 M0.3: I4 strict, and the C2h configurations.** An unsettled `EIO`
(`Stats::client_unsettled_eio`: the second deadline came and no sequencer had
answered the settle) is allowed only for a requester that had no sequencer to
reach during its whole settle window; every other one is a violation. The sim
decides it from its own network and fault state, never from the requester's
logs (`sim/reach.rs`): the bus records each partition and each node's attach
and detach, the nodes the spans in which their core handles nothing (`Pause`,
`Suspend`, `RuntimeLag`, a stalled step), the bucket the cuts of a node's path
to S3, every lease body that lands and every lease GET it serves, and each
node's core publishes after a step what it holds (the lease, a continuation
epoch), its delegation grants and what it is busy with; the lease holder's
delegation table is kept each time it changes (the generation history).
Four verdicts: *isolated*, *no sequencer in time*, *generation tail
unreachable* (the three allowed ones, each counted apart) and *reachable* (the
violation).

- **Who owns the op's keys is decided at each instant** of the window from the
  generation history, not from the table at the `EIO`: while a live generation
  owns the keys its delegate is the only sequencer (the root redirects or
  parks the op while the grant lives, so it does not count); every delegate the
  keys had during the window counts while its grant lived. A generation that
  does not live (its grant ran out, it was never installed or renewed) or keys
  across generations (the recall comes first) leave the op to the root once the
  allowance is over: the root's window for the generation (the grant's end plus
  two margins and a one-way delay; `ttl + margin` from the birth of a generation
  never renewed; for a generation the root inherited, born before its tenure
  (a tenure starts at every acquisition, the same holder's after a loss or a
  crash included), the tenure's start plus the horizon, and `backup_takeover_ms`
  more only after a fast takeover) plus one recall round trip, all from the sim
  configuration's constants; keys across generations wait for the last of their
  generations' allowances. From then on the root counts if it is reachable,
  can commit and can reach a holder of the generation's tail (the delegate or a
  member of its group); a generation outliving its allowance is the product's
  lack of progress, never the requester's isolation. Before the allowance is
  over the op has no sequencer by design (`no_sequencer_in_time`). A
  generation that has a group, none of whose holders the root can reach, cannot
  be ended (the strict wait for the tail): `generation_tail_unreachable`. (A
  generation without a group has no tail elsewhere: the root ends it without
  one.)
- **A sequencer counts only if it can commit**: a root with its S3 cut and no
  backup it can reach cannot commit even a refusal.
- **A reachable stretch** must last the settle's retry interval plus a P2P
  round trip.
- **The lease path** counts as a sequencer only if the claim, as the product
  implements it, could finish inside the window: the claimant's first read of
  the latest body (the bucket's lease GETs), a TTL of its own observation (and
  the backups' claim grace for a lease with backups it is not among), the
  promise check and the CAS, and, for a lease with a group, a running member it
  can reach for the group's tail. When no root is in force and no such claim
  can finish, the requester is allowed under its own label, `no_sequencer_in_time`
  (counted apart from *isolated*), as is one that reaches S3 and is cut from nothing while the lease body still names a
  holder that holds nothing (sealed by a claimant, deposed, restarted, dead):
  no claim is open before the body runs out. A member
  that crashed since the tenure began counts again only if it restarted with
  its journal (`keep_journal`), from its restart on, and a claimant's first
  read counts no later than a read it would have made at the window's start.

Each `EIO` is counted `isolated`, `no_sequencer_in_time`,
`generation_tail_unreachable` or a violation
(`Report::unsettled_isolated`, `unsettled_no_sequencer_in_time`,
`unsettled_generation_tail_unreachable`, `unsettled_violations`, the causes in `unsettled_causes`, `SWEEP-UNSETTLED`
lines naming the rid, the time, the sequencer reached and what its core was
busy with, `SWEEP-UNSETTLED-CAUSES` per sweep); `strict_unsettled` (variant
`+unsettled`) fails the run on the first violation. The classifier's unit
tests are in `reach.rs` (both directions of the ownership rules, the commit
rule, the floor, the claim's timing and its group); `m03_*` in `sim.rs` pin a
violating seed (`long-delegated-late-answers` 8), an isolated one
(`flex-crash` 383) and the configurations that run strict. The other in-doubt
replies (a wait aborted by a deposition, a policy that does not settle) are
none of the settle's and are not classified. The counts per configuration are
in PROGRESS ("Plan 43 C2h").

`tloss-two-node` (the 2026-10-16 trace; ×5,000): two nodes, node 2 the delegate
of `d1` and the root's backup, a lone client on node 2 overwriting the files of
`d1` (`SimConfig::trunc_commit_ratio`, `Step::TruncCommit`: a size-only
`Setattr`, then a `SetManifest`), and the root stalled right after it applied the
delegate's rows (`StallStep { after_event: DelegateStream }`, 8 s) so that its
backup seals it and takes over; `history::check_trunc_commits` owes each file
the state of its last acknowledged op or of an attempt after it, and
`strict_commit` and `strict_settle` hold. `delegated-group-switch` (×2,000): four
nodes, `d1`'s delegate loses its first backup (crash at 1.5 s, back at 5.5 s)
and has the second cut off for 2 s, under `strict_commit`; on `08a2fe8e` 7 of
2,000 seeds fail it (I1 and I4: PROGRESS, "Plan 43 C2h"). The pair
`delegated-backup-and-delegate-die` and `-abandon` are C2e's (above).

**Plan 43 C7b: offsets beyond the margin.** The cross-node compares (a claimant
judging a lease by its own wall against the holder's wall expiry) are safe only
while every offset is below the margin; the configurations below set offsets of
a whole lease and more, each with I6 strict (`strict_lease_claims`; I6 is
judged last, so a seed that also fails another check reports that one, and
`AUTHORITY_SIM_LEASE_ORACLE=off|strict` sets the flag for any configuration to
count the other checks' failures alone). `SWEEP-LEASE seed N` (any seed with a
claim of a live holder or a seal of one), `SWEEP-LEASE-TOTALS` and
`SWEEP-TOKENS` (the fencing tokens judged exactly, and by their window alone,
per path: `p2p`, `local`, `inbox`, `replay`; `LockStats::tokens_judged_*`)
print the counts. Tuning knobs, read by the sweep without a rebuild:
`AUTHORITY_SIM_OFFSETS=<node>:<ms>,..` (`none`), `AUTHORITY_SIM_REQ_DELAY=<node>:<lo>:<hi>`
(`SimConfig::request_delay_to`: every token-carrying forward to that node is late),
`AUTHORITY_SIM_SUSPEND_SHORT`, `AUTHORITY_SIM_SUSPEND_MS` and `AUTHORITY_SIM_MARGIN_MS`.
The numbers are with the I6 flag off, 300 seeds unless said:

| Configuration | Fails (`f7c8fc7`; `5f3b51c` in brackets) | Mechanism |
|---|---|---|
| `locks-claimant-ahead` (nodes 2, 3 at +8 s, node 2 partitioned from the holder 1.5-5.5 s) | 51 of 300 (49); I6: 249 TTL takeovers of a live holder | node 2 reads the lease, finds it expired by its clock, claims it (row 2) |
| `locks-holder-behind` (node 1 at -8 s) | the same: a trajectory depends on relative offsets only | row 2 |
| `strict-claimant-ahead` | 0 (close-to-open passes); I6: 313 TTL claims, 219 seeds with a live one | the strict oracle does not see the two-holder window |
| `strict-reader-ahead` (node 3 reads only, +8 s, cut from node 1) | 2 000 seeds: 695, 882, 999 by the offset (187, 777, 999); 260 and 2391 fail with offset 0 too (`AUTHORITY_SIM_OFFSETS=3:0`): close-to-open | node 3 decides the live holder is dead and tails S3 past acknowledged, unshipped writes (row 28). 260 (and 217244): a requester answered a forwarded op from the log while the crashed root's recall of a conflicting read grant was still outstanding; fixed by recalling before a forwarded op executes (pinned by `a_requester_answers_a_forwarded_op_from_the_log_inside_the_holders_recall`) |
| `locks-released-takeover-ahead` | 275 of 300 (276); control `locks-released-takeover` (no offset): 5 of 2 000 with the default mix, 0 without; 7 of 2 000 on `0cd3877c`, 0 once the taker's grace is persisted before its claim CAS (plan 43 §11.2) | a taker ahead of a released lease arms no lock grace (row 23) |
| `backup-locks-ahead` (backups, no fault) | 0; I6: 9 TTL claims of a live holder (a non-backup node), 169 seals of a live holder; **spec commit 4: 0 seals of a live holder** (749 of 1 000 before, 0 after) | row 24's storm (the backup judges the lease by the holder's own durations on its wait clock), and row 2 for the non-backups |
| `fast-takeover-skewed-holder-twice` (2 000 seeds) | 8 (9); I6: 1 040 live claims | node 1, 4 s ahead, claims a live lease at the second failover |
| `fast-takeover-skewed-successor` (30 000) / `locks-holder-step-back-sealed` (10 000) | 0 (3) / 1: 157 (1: 6275); I6: 77 / 14 live claims | row 2 at the second failover; a stepped-back holder |
| `locks-skew-60s`, `strict-skew-60s` | 0, 0 (3, 0); I6 (strict): 6 and 114 | row 2 |
| `locks-stall-step-delegated-ahead`, `locks-delegate-ahead` (node 3 at +3 s) | 2 (2); 3 (2) | row 2; rows 9/30 (an outwait of node 3's grants, then a stale read) |
| `locks-delegated-partition-skew` (`clock_skew_ms 5 000`) | 4 of 300 (6); I6: 93 live claims | rows 2, 9/30 |
| `locks-executor-behind` / `-late` (row 6: node 3 at -5 s / no offset, every tagged op sent to node 3 delayed 1.5-2.5 s (`SimConfig::request_delay_to`), the client giving up after 700 ms) | 0 / 0 of 300 (also with 2.5-3.5 s and 3-5 s) on `5f3b51c`: kept clean; tokens judged by the window alone: 560 p2p, 20 local, 2 inbox, 0 replay | the non-minting executor judged a token on its own wall; spec commit 6 judges it from its receipt on its honour clock (the sweeps stay clean: the unit tests are the fail-before) |
| `flex-taker-ahead` (row 3: node 3 +20 s) | 0 | the model is the primary evidence |
| `locks-locker-suspend-coarse` (`suspend_accounting_short_ms 900`, margins 200 ms, a 1.5 s suspend) | 0 of 600 in five variants (suspends 1.3-2 s, margins 100-500 ms; `AUTHORITY_SIM_SUSPEND_MS`, `_MARGIN_MS`, `_SUSPEND_SHORT`): not failing yet | commit 7's: the boot clock counts each suspend short, as the x86 RTC path |

The known gaps are regressions now (plan 43 C7b, commit 3; the lease-claim
oracle is strict everywhere): the dozen seeds around each pass
(`regression_skewed_successor_second_failover`,
`regression_locks_holder_step_back_sealed`,
`regression_fast_takeover_skewed_holder_twice`,
`regression_a_claimant_ahead_of_the_holder_claims_nothing_live`,
`regression_the_strict_side_of_a_claimant_ahead`,
`regression_a_reader_ahead_of_the_holder_does_not_tail_past_its_writes`,
`regression_a_taker_ahead_of_a_released_lease_waits_out_its_grants`,
`regression_delegated_configurations_with_offsets_claim_nothing_live`,
`regression_backup_locks_ahead_claims_nothing_live`), and
`the_lease_claim_oracle_is_silent_without_offsets` pins I6's silence on the
failover configurations whose clocks agree.

**The sim's rebuild.** `Action::RebuildReplica` (a deposed holder's recovery
when its journal rows were not captured, or a replica the log was pruned past)
runs a real rebuild: a side `Meta` built from the bucket's log through the
node's own faulted store handle, with epoch fencing, swapped in by the
production `Meta::replace_ns_from_rebuilt`; an S3 error fails it (the failure
arm stays reachable). `SimConfig::rebuild_stub` (`+rebuild-stub`) is the old
stub that always failed, kept as the negative control. `Report::rebuilds` is
`(succeeded, failed)`; `SWEEP-REBUILD` lists the seeds where one ran.

`backup-two` (`CONSTELLATION_BACKUPS=2` on three nodes, plan 43 C6's baseline),
`far`, `backup-departs` and `backup-partition` are replay and sweep names.
`c0_i1_catches_a_planted_ungated_fast_path` runs the sim's fast path with
`Core::ack_gated` ignored (`SimConfig::plant_ungated_fast_path`, test-only) and
must fail under `+commit`.

The models carry the same invariants as properties
(`crates/model`): `acked_never_rolled_back` (`backup.rs`, knob `commit_rule`),
`acked_ops_are_never_replayed` (`delegation.rs`), `eio_never_lands_late`
(`protocol.rs`, knobs `deadlines` and `abandon`),
`hold_owner_never_deposed_except_by_retire` (`flex.rs`, checked clean in
`full_rule_is_clean`); the violating tests are named `today_*`.

### The ack=local contract oracles (ADR-87)

[ADR-87](../../explanation/DECISIONS.md#adr-87-under-acklocal-another-nodes-write-is-acknowledged-only-once-it-is-in-the-bucket-or-on-a-group)
makes another node's write final only once it is in the bucket or on an epoch
group. The simulation judges that rule with five oracles
(`tests/sim/ackfix.rs`), all strict in every configuration:

- **I1r `peer_answer_in_bucket`**, at the emission of a final `MutateReply`
  (`Accepted`, `Exists`, `Conflict`, `LockLapsed`, `Abandoned`, an errno)
  by a non-stealable holder (a sticky grant, a designation, the root's own
  sticky stream) or by a root under its epoch hold. The bucket's applied log
  must carry the outcome, or, in a hold of two or more members, the oracle's
  class for the answer must be `Group`. The scope is the reply's generation,
  not the journaled transaction: once a row is applied it has left the
  journals. The floor counter is `peer_answers_checked`.
- **`acked_in_log`** (end of run): every answer judged by I1r is in the final
  log.
- **`acked_never_replayed`** (end of run): no rid answered to another node
  ran again afterwards, completed twice, or was rolled back or queued at any
  node.
- **`no_eio_ran_nowhere`** (end of run): no client op ended in doubt while
  every send of it was answered `AwaitingArchive`, `Stale`, `Fenced`,
  `NotHolder`, `Busy` or `HolderUnreachable`, with the last `AwaitingArchive`
  sender alive and linked to the requester.
- **`positions_name_log_rows`** (end of run): a position of a non-stealable
  stream delivered to another node names, at that index, the row the log has
  for the rid that was recorded with it (read from the journal, else from the
  log). The floor counter is `positions_recorded`.
- **`barrier_forwarded_in_log`**: a `--fsync-mode s3` barrier that asks for
  the forwarded writes (`Control::Barrier { forwarded: true }`) was answered
  while a write its node was answered for by another sequencer is not in the
  applied log.
- **`abandon_ends_waits`** (end of run): an op that heard `AwaitingArchive`
  from a generation the operator abandoned, and whose wait was still open at
  the abandon, hears a final answer within one settle window plus `F` (the
  classifier's root floor) of the later of its first wait and the abandon.

`acked_in_log` and `acked_never_replayed` skip rids the operator gave up on
purpose (`drop-held`, a forced abandon). The epoch-of-one labels are exempt
from the I1r floor, because an epoch of one refuses every peer op and answers
none.

**Faults** (`FaultKind`, `tests/sim/run.rs`):

- `LoseAfterPeerExec { node, peer, restart_ms, keep }`: the first step of
  `node` that runs a non-settle forward of `peer` is let finish, with its
  sends except the frames of its delegation streams, then the node is lost.
  `keep` is what the restart finds: `Nothing` is a machine loss (a fresh
  store), `Synced` a power loss (the journal as it was at the last sync of
  the node's own streams, `Meta::truncate_unsynced_journal`, which also
  resets the generation's index counter). `restart_ms: None` leaves the node
  down for good.
- `CutHolderFromRoot { holder, for_ms }`: P2P between a sticky or designated
  holder and the lease holder only is cut, the lease holder read at the
  fault's time. S3 and every other link stay up.
- `BarrierForwarded { node }`: asks the node's forwarded `--fsync-mode s3`
  barrier when it holds an answer of another sequencer that the log lacks,
  and waits up to 30 s for it. The simulation never drove a barrier before.
- `AbandonAfterLoss { node, within_ms }`: the operator's forced `repair
  abandon --node` once the node is down. It retries for `within_ms`, and a
  node that never goes down is not abandoned (the operator forces only a node
  it has confirmed down). The operator of the `abandon_after_ms` labels also
  asks again, without recording a failure, after a `--force` refusal of a
  live non-stealable holder.
- `AbandonNode { node, force, within_ms, live }`: the operator's `repair
  abandon --node`. With `live` the operator forces the abandon of a node that
  is alive, cut from the root and answering the nodes it reaches (it took the
  node for down by what it could reach, wrongly): the generation ends at the
  root, and the holder learns of it only through the log or a renewal.
  Without `live`, a forced abandon of a node that is alive is not made.

**Cells.** Fifteen labels (replay and sweep names; the tests are
`ackfix_cell_*` in `tests/sim.rs`, 20 seeds each). The sticky cells run three
nodes with a sticky grant of `a` on node 2, node 3's first client and node
2's second client both writing `a`; the epoch cells run two nodes with
`epoch_slack` 1 and a `HolderCutEpoch` that declines, so the root's epoch has
one member.

| Label | Shape | Positive check |
|---|---|---|
| `sticky-peer-lost` | node 2 is lost for good after it ran a forward of node 3, then the operator forces the abandon | node 3's answers are in the log; its create ends |
| `designated-peer-lost` | the same with `a` an offline designation | as above (to the simulation it is the same non-stealable stream) |
| `far-root-peer-lost` | the root's own sticky stream, lost after it ran node 2's forward; a new root takes over | as above |
| `sticky-index-reuse` | lost answers make node 2 retry by rid, then node 2 loses power; the journal is cut back to its last sync and the restart journals over the lost indexes | `indexes_reused` and `positions_recorded` above 0 |
| `epoch-one-peer-lost` | the root, in an epoch of one, is lost after it ran the peer's forward | `epoch_hold_remote_awaiting` above 0 |
| `epoch-one-peer-waits` | no loss; the hold outlasts the settle cap | the peer's ops end `Accepted` after it; `Held { Archive }` answers were sent |
| `sticky-holder-root-cut` | the holder is cut from the root for two renewal windows | `ns_stale_forwards_fenced` above 0 |
| `sticky-root-failover-slow` | the root crashes and its takeover outlasts the renewal window | `ns_stale_forwards_fenced` above 0 |
| `sticky-holder-abandoned` | the holder is cut off for good and abandoned | node 3's ops end |
| `sticky-holder-abandoned-s3less` | `sticky-holder-abandoned` with node 3's own S3 and the holder's down for the run, so neither applies a segment, and the operator's forced abandon of the holder (`live`) while it still answers node 3: the probe of the lease holder is the only exit | `abandon_ends_waits`; floors `archive_wait_resends` and `archive_wait_probes` above 0 |
| `sticky-holder-root-cut-requester-too` | the holder and node 3 both cut from the root for longer than a settle window, linked to each other: only the resends to the holder keep node 3's waits fresh | no unsettled `EIO` (ceiling 0); floor `archive_wait_resends` above 0 |
| `sticky-backed-root-latency` | a backed root, node 3 within its budget, the holder far from both | I1r judged answers; `SWEEP-PARKED-WAIT` reports the waits |
| `barrier-forwarded` | node 3 forwards into a placed delegate's subtree (with a backup), then asks the forwarded barrier | the barrier passes only with the writes in the log; `barriers_forwarded_waited` above 0 |
| `barrier-forwarded-b` | a sticky holder under the negative control, with the peer-answer oracles report-only | the barrier alone waits for the log |
| `barrier-forwarded-c` | a backed root and a subscriber of its pre-S3 stream: its own forwarded writes come back as `StreamedOwn` before the log has them | as `barrier-forwarded` |

Every cell fails on a tree with main's answers, at the first seed for the
loss cells.

**`SWEEP-ACKFIX`**, one line per sweep label:
`peer_answers_checked`, `positions_recorded`, `epoch_hold_remote_awaiting`
(a peer's op refused by a root in an epoch of one),
`epoch_hold_adopted_under_s3` and `epoch_hold_refused_under_s3` (a node under
`ack=s3` is refused an epoch hold on every path, adopt, transfer and restore,
so the adopted count must stay 0; the refused count is 0 in the sweeps too,
which run one acknowledgement mode on all nodes, and rises only in a mixed-mount
test),
`ns_stale_forwards_fenced` (a forward refused for the renewal window),
`barriers_forwarded_waited`, `unsettled_held_for_holder_commit` (ADR-77's
hold), `indexes_reused` (indexes a power loss gave back that the restart
reused), `oracle_violations_in_passing_seeds` (0), `unsettled_eio_landed`
(ops told an unsettled `EIO` whose row is in the final log: the first renewal
window after a cut, handed to doubtfence, reported and never a ceiling) and
`power_loss_excused` (a node's own clients' acknowledged writes a `Keep::Synced`
power loss took from its journal, `ack=local`'s accepted loss, excused by
`check_exactly_once` for that node's own rids only). `SWEEP-FLOOR-MISSED
<label>` is printed when a sticky, designated, far-root, epoch (not
`epoch-one-*`), `flex` or continuation-epoch label judged no answer at all:
its ceiling of 0 would be vacuous. It is not a `SWEEP-FAIL`, which needs a seed
number for `cst-sweep-agg`. `eio_after_awaiting` (ceiling 0 on
`sticky-holder-root-cut-requester-too`) counts an op that heard
`AwaitingArchive` from its holder and ended in doubt while the holder answered:
only an answer to the op's current request that the core still held counts, and
only an op whose holder answered within a settle window plus F before its end
(a holder silent longer ends the op by ADR-77's silence exit). (The holder-only labels, `sticky-holder-dies`,
`-fresh`, `-restarts`, `-restarts-cut` and `-returns`, have no peer writer and
no floor); `cst-sweep-agg` fails its CHECKS for any
`SWEEP-FLOOR-MISSED` or `SWEEP-CEILING-EXCEEDED` line of the fix tree.

**Probes and resends.** The core counts the two kinds of send an op with a
fresh archive wait makes: `archive_wait_resends` (to the node that answered,
routed by its generation) and `archive_wait_probes` (the odd sends: the lease
holder, routed 0). Mutations M24 (the cached holder is asked first) and M25c
(no probe) die in the unit tests and in the two cells above: without the
resends, node 3's wait goes stale and ends in an unsettled `EIO`; without the
probe, the operator's abandon never ends it.

**Floors and ceilings on the hazard labels** (`floor_bounds`,
`FloorSums` in `tests/sim.rs`). The R2 and S4 labels (`sticky-r2-directed`,
`sticky-r2-directed-susp`, `sticky-r2-part`, `sticky-r2-susp` and
`sticky-s4-suspend`, with any variants) are judged by sums over their seeds,
printed as `SWEEP-FLOORS-ACKFIX` with a `SWEEP-FLOOR-MISSED` or
`SWEEP-CEILING-EXCEEDED` line per bound missed (not `SWEEP-FAIL`s: they carry
no seed, so `cst-sweep-agg` fails its CHECKS on a miss of the fix tree and shows them in `totals.txt`). The same function
judges the tests `ackfix_floors_*`.

- The default arm shows what the fix does instead of the hazard:
  `unsettled_held_for_holder_commit`, forwards refused `AwaitingArchive` or
  `Stale` (`ns_stale_forwards_fenced` plus `epoch_hold_remote_awaiting`) and
  archive waits heard (`archive_wait_resends` plus `archive_wait_probes`) all
  above 0; the R2 `EIO` told (`r2_told`) and `no_eio_ran_nowhere` at the
  ceiling 0.
- The `+main` arm keeps the old floors in reach: label suffix `+main`
  (`config_variant`: `main_answers`, so the peer-answer oracles only count).
  For `cst-sweep` it is an ordinary label, on the `plain` arm, for example
  `--labels sticky-r2-directed+main,sticky-r2-directed-susp+main,sticky-r2-part+main,sticky-r2-susp+main,sticky-s4-suspend+unsettled+main`.
  The negative control with strict peer-answer oracles is the env arm
  `--arm main=AUTHORITY_SIM_NS_REMOTE_FINAL=1` (then `--arms main`): its seeds
  fail I1r or `acked_in_log`, as the loss cells do. The `+main` floors: R2
  told, `r2-dark-holder` classified (the R2 labels) and unsettled `EIO`s of
  the non-stealable-holder class above 0, with I4 late landings and strict
  unsettled violations at the ceiling 0.

**The negative control** `AUTHORITY_SIM_NS_REMOTE_FINAL=1` sets
`Config::ns_remote_final` (never the engine's, the CLI's or `meta.json`'s): a
non-stealable holder, and a root in an epoch of one, answer another node from
their journal, as before ADR-87. The loss cells must then fail (I1r or
`acked_in_log`); `ackfix_loss_cells_fire_under_the_negative_control` pins it.
`+s3ack` on a label also keeps the cells green, with
`epoch_hold_adopted_under_s3` and `epoch_hold_refused_under_s3` at 0.

**`main_answers`.** The tests that pin a hazard ADR-87 removes (an `EIO` told
under a cut, an `R2` landing, a handover or own-stream control, the `S4` tags)
take their control arm through `main_answers(cfg)`: `ns_remote_final` plus
`peer_answer_oracles_report_only`. The oracles then only count: they judge
exactly the answers the control restores, and the oracle the control
demonstrates is the one that speaks. The pinned seeds and expected error text
are unchanged; no oracle is relaxed in a default configuration. Use it for
any new control of this kind rather than setting the knob alone.

Each of these controls also fires on the default configuration, so the fix's
answers do not hide the injected bug
(`the_shipping_oracle_names_a_handover_before_the_release`:
`handover_grants_before_release` in 13 of 100 seeds of `sticky-handover-from-root`,
all by `I2c`; `the_controls_also_fire_under_the_fixes_answers`:
`root_ignores_touched` in 1,111 of 2,000 of `sticky-ttl`;
`the_root_own_controls_fail_the_oracles` for the root's own stream; each pinned
seed passes without the knob). A control that fired on no
seed of 2,000 would be recorded as "masked by ADR-87" with its count, not
weakened. When the client cap
("a client op was never answered ...") is what ends a run, its failure carries
what the leave and operator oracles had already recorded ("already recorded:
..."), so `a_leave_that_keeps_the_grants_fails_the_run` fails by the oracle's own
text, in bounded time, on the default configuration.

**Unit tests** (`crates/authority/src/core/ackfix_tests.rs`, holder side;
`ackfix_req_tests.rs`, requester side and the epoch of one;
`ackfix_barrier_tests.rs`, the `--fsync-mode s3` barrier) mount through
`#[path]` in `core/tests.rs`, because the `Harness` is private to `tests`.

## Kubernetes CSI driver (plan 37)

- `make csi-sanity`: csi-sanity's Identity, Controller and Node groups —
  every group the driver advertises, the snapshot ones (`CreateSnapshot`,
  `DeleteSnapshot`, `ListSnapshots` with its pagination, `GetSnapshot`) and
  `CreateVolume` from a snapshot and from a volume included (K4) — against
  `constellation-csi --controller --in-memory-backend` and `--node
  --in-memory-backend` (no S3, no cluster, no `mount(2)`: the node's fake
  engine pods take every volume to exist and its mounts are recorded, not
  made). The in-memory engine models the real one's snapshot semantics:
  `path@name` selectors, frozen copies, the hold-owner rule, clones only
  from snapshots, every refusal `Failed`.
- `crates/csi/src/controller/tests.rs`: the Controller service over
  `InMemoryEngines`, including K4's snapshots and clones (owners, ids,
  idempotency, pagination, same-shard routing, the cross-pool and
  cross-shard refusals, an interrupted clone completed in place) and
  deletes that start no engine pod when the CO no longer has the object
  (`a_repeated_delete_after_the_pv_is_gone_starts_no_engine`).
- `tests/csi/snapshot-crds.sh`: installs the snapshot CRDs and the
  snapshot-controller (external-snapshotter's, at the chart's pinned tag)
  on a cluster; `tests/csi/kind-up.sh --install` and `harness
  k8s-scenario` run it before the chart.
- `crates/csi/src/node/tests.rs`: the Node service's state machine (stage,
  publish, an engine-pod crash and the republish restage, a plugin restart
  from its on-disk records, a lost record adopting the served view, stats,
  `NodeGetVolumeHealth` on a volume edited behind the driver's back) over
  `FakeMounter` and `InMemoryNodeEngines`.
- `crates/cli/tests/serve.rs`: `constellation serve` (the headless engine-pod
  daemon) on the local file backend, driven through `control-relay`'s stdio
  the way the CSI controller drives an engine pod over its exec relay; and,
  as root (skipped loudly otherwise), the `NodeStageVolume` shape against
  it — `fuse_mount_fd`, `view.mount{PreopenedFd}` naming the staging path,
  `SIGTERM` deferred while the view is served, `view.unmount` answering
  (K0's gap 3) and the daemon then exiting. Run it with `sudo` on a dev
  host: `sudo target/debug/deps/serve-<hash> --test-threads=1`. The
  frontend's own root test of ending a preopened session is
  `session::tests::unmounting_a_preopened_session_ends_it_without_unmounting`.
  The same file holds plan 37 K5's root tests of the FUSE session handoff
  between two `serve` processes on one state dir (37-k5a):
  `a_preopened_view_is_handed_to_a_second_serve_without_an_error` (a writer
  appends and `fsync`s through the mount while the plugin's steps run by
  hand — prepare, transfer, receive, seal, commit, resume — and sees no
  error; the second daemon serves the same mount and the writer's open
  descriptor on), `an_aborted_handoff_leaves_the_old_serve_serving`,
  `a_committed_handoff_outlasts_the_seal_deadline` (the sender exits 4 s
  after its commit, the seal allowed 1 s: the standby keeps the sessions and
  refuses an abort), `an_abort_during_a_slow_prepare_serves_again_at_once`
  (a prepare held up by `CONSTELLATION_FAULT_HANDOFF_PREPARE_DELAY_MS`) and
  `a_busy_write_back_writer_crosses_a_handoff` (`--write-mode back`, 64 KiB
  appends, an `fsync` every 2 s; prints the client-visible pause). The
  engine's `node::tests::a_local_handoff_stop_leaves_everything_to_the_successor`
  proves the commit's no-drain stop loses nothing (pending uploads and an
  unshipped journal shipped by the successor, the lease at its epoch). The
  plugin's state machine is unit-tested against `InMemoryControl`
  (`crates/csi/src/node/handoff.rs`: every failure before the commit rolls
  back; after it the resume has its own budget, an unresolved replacement
  is kept, an ended one is lost) and so is the rollout
  (`crates/csi/src/node/tests.rs`: adoption retried, never retired; kubelet
  RPCs wait on the unit gate).
- `tests/csi/k5-handoff.sh`: K5's handover on kind, run once (the 20-run
  gate is 37-k5b's). A pod appends numbered lines with `fsync` to a PV
  while `helm upgrade` changes the image tag; the node plugin hands the
  engine pod's FUSE sessions to a replacement on the new image. Checks:
  zero write or `fsync` errors, contiguous lines, the same staging mount
  (mount id) before and after, writes going on after the cutover, the old
  pod gone, a clean unstage. A second, busy writer appends 64 KiB blocks to
  another file through one long-lived descriptor and `fsync`s every 2 s
  (write-back data in flight across the handoff); the descriptor is a
  `cat` fed from a FIFO, so its `close()` status (where a write-back
  session is published) is checked — non-zero is an error — and its byte
  count is checked against the blocks written; its longest call is printed
  as the client-visible pause. The lane also prints whether the backup
  (the controller's engine pod) sealed the holder's epoch across the
  handoff and the replacement's startup phases. The class is
  `static-ephemeral` (37-k6a): both engine pods must run `--await-unlock`
  with no credential in their spec or environment, and the replacement
  must log that it took the old pod's credentials from the handoff's
  `Credentials` step (the upgraded node plugin holds none). `helm upgrade` runs
  without `--wait` (kubelet can take minutes to roll the node DaemonSet on
  a loaded host); the replacement engine pod is polled for up to
  `K5_ROLLOUT_S` (900 s). The busy file must hold exactly the blocks
  written: any byte mismatch fails the lane (the short-at-EOF loss it once
  showed was the engine's `busy-writer-loss` bug, fixed in d860148). Builds
  the image unless `CSI_SKIP_BUILD=1`
  (the second tag is the same image retagged, `CSI_IMAGE_NEXT`); deletes
  the cluster (`kind-37-k5a` by default) unless `CSI_KEEP=1`.
- `tests/csi/sanity-kind.sh`: csi-sanity's Node group (`CSI_SANITY_FOCUS`)
  against the real node plugin on kind — real FUSE staging mounts, real
  node-owned engine pods, a private floci. csi-sanity runs inside a worker's
  node container, against the plugin's hostPath socket and a controller
  replica's emptyDir socket on the same worker (through a short symlink:
  the emptyDir path is longer than a socket address may be). Builds the
  image unless `CSI_SKIP_BUILD=1`; deletes the cluster unless `CSI_KEEP=1`.
- `tests/csi/k3-smoke.sh`: the K3 gate on kind. A pool `StorageClass` with
  provisioner and node-stage secrets; non-root pods (`fsGroup`) write and
  read through a PV, across two nodes (RWX); a second PV of the pool on the
  same node still gives one engine pod per (pool, node); the engine pod is
  killed and kubelet's republish (`requiresRepublish`) restages onto its
  next incarnation; deleting the pods leaves no FUSE mount and the engine
  pods annotated idle. It also checks plan 37 §9's node half:
  - the node ServiceAccount cannot read Secrets;
  - the node pod-access policy type-checks;
  - a real bound token of worker 2's plugin cannot delete or annotate
    worker 1's engine pod, exec into one, or create an engine-shaped pod
    that runs `sh`, runs on worker 1, runs as root, has a lifecycle hook or
    mounts another host directory (each against a positive control);
  - the engine cannot make the plugin write through a symlink it planted
    (the victim file stays untouched).

  Same knobs as `sanity-kind.sh`. Reusing a kept
  cluster with a new floci leaves engine state from the old filesystem in
  `<hostRoot>`: run each lane on a fresh cluster.
- `tests/csi/k2-smoke.sh`: the K2 gate on kind. Builds the image (`make
  csi-image`; `K2_SKIP_BUILD=1` reuses `CSI_IMAGE`), brings up the cluster
  and the chart (`tests/csi/kind-up.sh`), runs a private floci on the `kind`
  docker network, provisions two PVCs from one pool `StorageClass`, checks
  they share one filesystem and one controller-owned engine pod, expands
  one, checks the chart's pod-access policy (the controller ServiceAccount
  may exec into its engine pod, not into a node-plugin pod, and may not
  create a privileged pod), restarts the controller and deletes the engine
  pod so the next expansion must rebuild it from the PV and its
  `StorageClass`, and deletes the other PVC. Deletes the cluster and the S3
  container on exit unless `K2_KEEP=1`. One kind cluster per host: set
  `KIND_CLUSTER`. Needs Kubernetes ≥ 1.30 (ValidatingAdmissionPolicy).
- Subtree quotas (`crates/engine/src/view/subtree_quota.rs`) are soft, like
  the filesystem-wide cap: a view mounted at a capped directory admits
  growth against its last walk of the subtree plus the growth it admitted
  since. What a test can observe past the cap is bounded by writes in
  flight across a walk and by growth through *other* views or nodes since
  the last walk — not by throughput × `CONSTELLATION_STATFS_TTL_S`. Freed
  space returns only when a write near the cap re-walks (at most once per
  `statfs_ttl`), so a test that deletes and immediately refills a full
  volume must set `CONSTELLATION_STATFS_TTL_S=0` or wait the TTL out. A
  subtree walk costs about 0.45 µs per entry warm; no CSI controller RPC
  pays it on a capped volume.

### Kubernetes lane: `harness k8s-scenario` (plan 37 §12, K3, K4, K5, K6, K7)

Scenarios that only exist behind the CSI driver run in their own harness
mode, `harness k8s-scenario <name>... | --all` (`--list` names them; they
are not in `harness list`, whose names are all `harness run`'s). Instead of
local `Client`s it drives a kind cluster with `kubectl` and `helm`: every
file operation runs in a non-root workload pod (`kubectl exec`, one shell
script per block of seeded operations, contents inline in base64), every
mount is the driver's (`NodeStageVolume` into a node-owned engine pod,
`NodePublishVolume` into the pod), and the oracle is the same `Model`,
compared against a listing taken in the pod (kind, size, SHA-256, symlink
target: `Model::verify_observed`). Cross-node expectations use
`eventually()`.
`--parity` runs the `linux-csi` parity lane in the same mode instead: the
`harness run` scenarios ported to pods (`--list` names them too) and every
other one reported skipped ("The `linux-csi` parity lane" above).

- **Cluster.** `--kubeconfig` (or `$KUBECONFIG`) naming a kind cluster is
  reused and left running; with neither, the harness creates `kind-harness`
  (`$KIND_CLUSTER` names another) from `tests/csi/kind-config.yaml` with a
  private kubeconfig and deletes it afterwards (`--keep` leaves it). An
  existing cluster of that name is refused, not deleted. The scenarios
  need two workers (`docker exec` into them reads their mount tables).
  `$KUBECONFIG` must name one file (a `:`-separated list is refused; pass
  the file with `--kubeconfig`).
- **A reused cluster is taken over.** The run reinstalls the driver's
  release with its own values only (`helm upgrade --install` without
  `--reuse-values` resets any others), and `csi-plugin-restart-survives`
  deletes every node- and controller-plugin pod in the driver namespace.
  Never point two runs, or a run and other work, at one cluster. The run's
  floci container (`<cluster>-k8s-floci-<run id>`) and its namespaces and
  classes carry the run id, so those do not collide.
- **Setup.** The image (`--image`, default `constellation-csi:dev`) is built
  with `make csi-image` when the local docker lacks it (or with `--build`)
  and `kind load`ed; the chart (`--chart`) is `helm upgrade --install`ed into
  `--namespace` (PodSecurity `privileged`), after the snapshot CRDs and the
  snapshot-controller (`tests/csi/snapshot-crds.sh`, external-snapshotter at
  the chart's pinned tag; idempotent); a private in-memory floci runs

  `--namespace` (PodSecurity `privileged`), with
  `credentials.watchedSecrets` naming the Secret `csi-secret-rotation`
  rotates (`constellation-k8s-harness-rotating`); a private in-memory floci runs
  on the `kind` network for the run (`<cluster>-k8s-floci-<run id>`). The
  chart is installed with the K6b lifecycle on scenario timescales: engine
  pods idle for 60 s are collected (`engineProfile.idleTtl=60s`, a GC pass
  every 5 s, which also notices a cordoned node), and the purge worker runs
  every 10 s with a 60 s grace, 500 ops/s, 16 MiB/s and 8 deletes in flight
  per pool (`k8s.rs` `HARNESS_PURGE`). Each scenario gets a namespace and a
  pool `StorageClass` whose prefix carries the run id, so a reused cluster
  never meets engine state of an earlier run's filesystem.
- **Teardown, checked.** A scenario ends by deleting its pods and asserting
  every volume it used is unstaged on every worker (no FUSE mount at
  kubelet's staging path, `<sha256(volume handle)>/globalmount`; `csi-pod-rw`
  is the positive control), then deleting its namespace (its
  `VolumeSnapshot`s with it), waiting for its PVs and `VolumeSnapshotContent`s
  to go, deleting its classes, and removing its pools' engine pods once
  (the driver's idle GC and purge-worker reap would only minutes later). They stay gone: a `DeleteVolume`/`DeleteSnapshot` the
  sidecars repeat after their object is gone starts no engine pod (plan 37
  K4; until then the controller recreated one to answer it, and the
  teardown had to delete until none had come back for 30 s).
- **Interrupted.** SIGINT or SIGTERM stops the run in order: the running
  scenario fails at its next `kubectl`/`kind` command or `eventually()`
  poll, the rest are reported SKIPPED, the results file is written, and
  what the run created goes: a cluster it created (with everything in it;
  the per-scenario teardown is skipped then, since a CI cancellation's
  second signal comes seconds later), its floci container, and on a
  reused or `--keep` cluster its namespaces, classes and engine pods. A
  second signal exits at once, leaving whatever is left; `kind-e2e`'s
  `if: always()` step removes its fixed-name clusters and floci for that
  case. A failed setup (cluster, image, chart, floci) is recorded in
  `--results-json` as every selected scenario failing with its reason.
- **SKIP.** Without `kubectl`, `helm`, `docker` or `kind` (`$KIND_BIN`) every
  selected scenario is reported SKIPPED with the missing tool. A cluster
  with fewer than two workers skips the scenarios that need two.
- `--results-json` writes `harness run`'s results format (lane
  `linux-k8s-kind`); a scenario's measurements (the handoff's durations)
  ride along in each result's `measurements`.
- **`--repeat N`** runs the selected scenarios N rounds in a row on the one
  cluster, each round on namespaces and pools of its own (the run id plus
  `-r<round>`), and reports every round. A scenario may gate one of its
  measurements: `csi-engine-pod-handoff-under-load` fails the run unless
  the p99 (nearest rank, so at 20 rounds the slowest) of its `pause_ms`
  over every round is under 2000 ms. A failed round's value is folded
  into the p99 as well (that round has already failed the run).
- **The checkout** (chart, `tests/csi/kind-config.yaml`, the scripts) is the
  one the harness binary was built in (`<checkout>/target/<profile>/harness`),
  else the working directory or the nearest checkout above it; never the
  compile-time `CARGO_MANIFEST_DIR`, which on a host with several worktrees
  can name another one. The run prints it (`=== checkout …`).
  `$KIND_CONFIG_DRAFT` still overrides the kind config.

| Scenario | What it proves |
|---|---|
| `csi-pod-rw` | A pod on worker 1 runs 4 seeded blocks through an RWO PVC, the model verified after each; the PV is staged on that worker only. After the pod is gone, a pod on worker 2 (an unstage and a fresh stage) sees the same tree and writes on. |
| `csi-rwx-across-nodes` | Two pods on two workers, one RWX PVC. Six rounds alternate the writer; each writer starts once its node shows the model (an open after the other's close) and the other node must then converge. Then both write concurrently into their own directories and both converge on the merged model. Close-to-open in its default `bounded` form: visibility is eventual (`CONVERGE` = 120 s), and nothing is asserted about what a lagging reader sees meanwhile. |
| `csi-cross-pod-locks` | Advisory locks between pods on the two workers sharing one RWX PV (plan 37 §12's `ClusterLocks` coverage; the engine pods mount with cluster locks, P2P being on). `flock` (util-linux, `-E 75` so a refusal is told from a failure): a's `LOCK_EX` refuses b's `LOCK_NB` and blocks b's blocking request until the unlock (granted ≥ 1.4 s after asking, ~1.6 s measured: `flock_handoff_ms`); a's `LOCK_SH` lets b's `LOCK_SH` in and refuses its `LOCK_EX`. `fcntl` (the pod tool): a's write lock on [0, 100) refuses b's overlapping `F_SETLK` (`EAGAIN`/`EACCES`) and `F_GETLK` names a write lock; b is granted after the unlock. Contention: both pods run 50 increments of one counter at once, each under a whole-file write lock with an `fsync`; it reads 100 on both. Release on pod deletion: a holds a `flock` and an `fcntl` lock and its pod is deleted; b is granted both (`release_on_delete_ms`, 3–10 s from the start of the delete, the pod's termination included). |
| `csi-many-pvs-one-pool` | 50 PVCs of one pool class, 10 pods alternating workers with 5 PVs each: one pool filesystem; each PV its own seeded tree, verified independently; exactly two node-owned engine pods (one per worker, 25 views each) and one controller-owned one; quotas per PV: a full 16 MiB PV refuses with `ENOSPC` while a 64 MiB one beside it (same pod, same engine) takes 24 MiB, and a 32 MiB PV on the other worker takes 24 MiB then refuses (2 MiB slack either way: the caps are soft, above, and a refusal may not come early either); the trees are intact afterwards and unstaging all 50 annotates both engine pods with 0 views. |
| `csi-secret-rotation` | Plan 37 K6a, `Refreshing(callback)`: a `credentialSource: refreshing` class (the watched Secret is also its provisioner and node-stage secret). A writer pod on worker 1 and a reader on worker 2 (as in `csi-plugin-restart-survives`) run while the Secret is rotated twice. After each rotation every engine pod of the pool — both node-owned ones and the controller-owned one — reports through `fs.list` (over `kubectl exec … control-relay`) a credentials generation one higher and its S3 clients signing with it (`credentials_in_use`), within 180 s; the writer keeps going; a PVC created afterwards binds (the controller provisions with the new pair). Each node engine's audit log has an `fs.unlock` line per unlock (the start and both rotations) by the `csi-node-plugin` service principal (uid 0), with the params digest withheld, the rotations `on_behalf_of` `secret:<namespace>/<name>`, and the stage's `view.mount` by the same principal with `on_behalf_of` naming the PV; every line of the controller-owned engine's audit log is by the `csi-controller` service principal (uid 65532, the image's allowlist), with the start and both rotations among them and a CSI call naming the PV. No pod spec, engine-process environment (`/proc/1/environ`), engine or plugin log, audit log, or file under either worker's hostRoot holds a key pair of any generation (the hostRoot is searched before and after the rotations). Every engine pod and both plugins run with `RLIMIT_CORE` 0, and the unprivileged ones are not dumpable. Zero I/O errors, the tree matches the model on both workers, the staging mounts keep their mount ids and the engine pods their uids and restart counts: no remount. floci accepts any key pair, so "the old pair stops working" is shown from the engines' side (the generation in use), not by S3 refusing it; `harness run csi-credential-revocation` shows the refusal on versitygw. |
| `csi-node-drain` | Plan 37 §7 "Drain", K6b: a `Deployment` pod preferring worker 1 mounts an RWO PVC and writes 20 files; `kubectl drain <worker 1> --ignore-daemonsets --delete-emptydir-data --force` completes (the chart's `PodDisruptionBudget` refuses the node-owned engine pod's eviction until the node plugin, seeing the node cordoned and the pod's views gone, has it `node.leave` and deletes it — the plugin's log says so, "draining"); no node-owned engine pod is left on worker 1, the pod comes up on worker 2 with the tree intact and writes on, the drained engine's registry id is gone from `peers.list` (seen from worker 2's engine: no ghost roster entry), and its node identity (`<hostRoot>/node-identity/<unit>`, and the `.left-*` copy it is moved to first) is gone from worker 1's disk. Uncordoned, worker 1 gets no engine pod back. The drain itself took 6 s on the dev box. Then a second PVC of the pool is written and deleted into the trash, and the worker running the pool's controller-owned engine pod is drained at once (a bare `emptyDir` pod: evicted with no leave, nobody asks for it again): the purge worker brings it back on another node, the trashed entry is purged through the new incarnation (its `purged trash entry` line no earlier than the new pod's creation) and is gone from `/.trash`, and the drained incarnation's registry id is retired from the roster. |
| `csi-trash-purge-under-load` | Plan 37 §"Deletion and purge", K6b, with the large-many-small-files case: five PVCs of one pool. Three are filled — 10 × 4 KiB, 64 × 1 MiB of known content (one chunk each, so the harness knows their 64 chunk keys), 100 directories × 1000 empty files (the per-entry cost; non-empty files would add a chunk PUT each) — and deleted while timed writers on both workers write the other two. Every trash entry is purged (the controller's `purged trash entry` log lines; the 100 000-file one in exactly 100 101 unlinks and rmdirs, no recursive fallback), within 3× the budgets' time plus the grace and two intervals, and none faster than its budget allows; the trash is empty through the controller-owned pod. The writers keep going with zero errors and no iteration over 10 s, and their volumes match the model. GC (`constellation gc verify` from the host with the horizon at 0) finds none of del-big's chunks unreferenced before the delete, none while del-big sits in the trash unpurged (looked at inside the grace, the entry seen whole — 64 files — before and after the look), and all 64 after the purge, and the chunk-object census did not shrink: the purge deleted no S3 object (that stays GC's). |
| `csi-pod-security` | Plan 37 §9 / K6 gate, a kube-bench-style check of the privilege split: every driver pod's spec is re-created by a server dry run in a throwaway namespace enforcing PodSecurity `restricted` (ServiceAccount, node and priority stripped). The controller replicas and the controller-owned engine pod are admitted; the node-owned engine pod is refused for its hostPath volumes and nothing else (its containers meet `restricted`'s rules: non-root, no capability, no escalation, read-only root, `RuntimeDefault` seccomp); the node plugin is refused as privileged. |
| `csi-plugin-restart-survives` | A writer pod on worker 1 (a 4 KiB file + a log line + a read-back every 100 ms) and a reader on worker 2 run while every node-plugin pod and every controller replica is deleted. They are replaced and Ready, both loops go on with zero errors, the tree matches the model on both nodes and in a new pod published by the restarted plugin, a PVC created afterwards binds and stages, and the engine pods holding the FUSE sessions are the same incarnations with no restarts. |
| `csi-snapshot-clone-mount` | A pod on worker 1 writes a seeded tree and a 64 MiB file into a PVC; a `VolumeSnapshot` of it is ready with the handle `<volume handle>@snapshot-<uid>` and a `restoreSize` of at least the data; the source then moves on (more ops, the big file removed). A PVC restored from the snapshot and a PVC cloned from the source bind in the source's pool filesystem, and the controller logged a metadata-only `clone.create` for each (under 10 s with the 64 MiB file in the tree; the run prints the times). A pod on worker 2 sees the restore as the tree at the snapshot (big file's SHA-256 intact) and the clone as the tree now; writes into the clone and the restore leave the source's tree as it was. |
| `csi-engine-pod-handoff-under-load` | Plan 37 K5's headline gate (§8). A pod on worker 1 runs `upgrade-under-load`'s trio against an RWO PV of a `static-ephemeral` pool class: `constellation-pod-load` (`crates/pod-load`, a static binary in the CSI image) appends 4 KiB records through one held descriptor at 512 KiB/s with an `fsync` every 16, creates and closes 10 files a second, and re-reads a 256 KiB file 10 times a second through a held descriptor and a fresh `open`; every call is timed, every failure counted by errno (a short write or a wrong read counts as one), the final `fsync` and every `close(2)` checked. Then the chart's image tag flips (`<image>` ↔ `<image>-next`, the same image under a second tag; `helm upgrade --reuse-values`, no `--wait`), and the restarted node plugin hands the engine pod's FUSE session to a replacement. Checks: the replacement on the new image is Ready on worker 1 and the old pod is gone (within 900 s); the plugin logged the handoff as succeeded at the first attempt (no rollback, loss or partial resume for the unit); the replacement took its credentials from the handoff; the staging mount has the same mount id; the trio keeps going 10 s past the cutover; **zero errors of any kind**. A `VolumeSnapshot` is requested as soon as the replacement waits as a standby; when it was cut is reported (bracketed by the request, or the `VolumeSnapshotContent`'s creation if later, and the engine's snapshot row, the content's `status.creationTime`), not required to fall inside the handoff, but it must be cut within 5 s of the handoff's end (or of the request, if that came later): before `handoff-snapshot-late` a request racing the handoff's start waited out the CSI controller's 30 s deadline and was cut on the snapshotter's retry. The engines' `snapshot batch:` lines (logged at `info` only when a forwarded batch follows a moving lease or its holder's new endpoint) are printed. After the load pod is gone and the volume unstaged, a pod on worker 2 (its own engine pod) reads every file back: the tree equals the model rebuilt from the seed and the trio's counts (sizes and SHA-256, every acknowledged byte); the PVC restored from the snapshot holds a state the trio went through (`fixed` whole, every other file a prefix of its final contents, nothing else) and at least what was acknowledged before the cut's lower bound (every record a returned `fsync` covered, every `created/` file a returned `close` ended; the trio timestamps each). Measured per run: `pause_ms` (the trio's longest call overlapping the plugin's window, counted whole: the client-visible pause, and the gated value; 0 when no call of 100 ms or more overlapped it), `handoff_ms` (the plugin's `elapsed`, `Prepare` sent to `Resumed` seen), the longest call overall and when it started relative to the window, the rollout time, the call count, and the snapshot's request and cut bracket relative to the window (`snapshot_asked_ms`, `snapshot_cut_from_ms`, `snapshot_cut_by_ms`; `snapshot_after_handoff_ms` is the cut's latest bound relative to the window's end) with its records and the records acknowledged before it. Diagnostics: the old engine pod's, the replacement's and the pool's root's logs are followed (`kubectl logs -f`; a root that appears later is followed from then, and a follow that cannot start is printed), and printed around every error (the old pod is gone by the verdict); a call caught by the handoff that outlasts its window by over 1 s prints what the replacement and the root logged meanwhile; a snapshot cut over 5 s after its request prints what the engines logged about snapshots or as warnings meanwhile. |
| `csi-clone-cross-pool-refused` | Two pool classes (two filesystems). Within the source's pool, a PVC clone and a restore from a `VolumeSnapshot` bind in the source's filesystem and hold its tree (read on the other worker). The same clone and restore with the other pool's class get a `ProvisioningFailed` warning with `InvalidArgument` naming both filesystems, and stay `Pending` (plan 37 settled decision 8: never a silent full copy). |
| `csi-static-provisioning` | Plan 37 K7, settled decision 17. A human (a `Workstation`: a privileged container on the `kind` network running the image's `constellation` CLI, outside Kubernetes) mounts the pool's root (`constellation mount pool:/ … --s3 s3://<bucket>/<prefix>`) and seeds `/datasets/set1` with 3 seeded blocks. A `PersistentVolume` with `volumeHandle: <fs-uuid>/datasets/set1`, the pool in `volumeAttributes`, `ReadOnlyMany`, `Retain`, no class, binds a PVC by name; read-only pods on both workers see the human's tree, and a write fails `EROFS`. No `CreateVolume` happened: the controller's log never names the PV and the pool's `/volumes` holds only the scope's one dynamic volume. 20 more operations by the human reach both pods. |
| `csi-human-cli-mount` | Plan 37 K7, settled decision 18. A pod on worker 1 uses three PVs; the human mounts one with `constellation mount pool:/volumes/<pv> /mnt/shared`. Four rounds alternate the writer (pod, then human, each starting once its side shows the model): both converge (close-to-open). The 32 MiB PV's quota governs the human. 24 MiB fit, and 16 MiB more are refused (`ENOSPC`). Once the partial write is removed, the pod's `df` shows exactly the human's 24 MiB, and the pod's own 16 MiB write is refused too. The human's `rm -rf` of a third, staged volume's directory is not prevented. Worker 1's node plugin then reports it `DATA_LOSS`/`VolumeRemoved` (`NodeGetVolumeHealth`, read with `constellation-csi --volume-health` in the plugin's container), while the other volumes stay healthy. The human leaves the pool's cluster (`constellation leave`) at the end. |
| `csi-shard-routing` | Plan 37 K7, §2.3 and settled decisions 7 and 8. 16 PVCs of a `shards: 4` class. Each handle's shard is FNV-1a of the PV name mod 4 (the harness's copy is pinned to the driver's by unit tests), each shard is one filesystem, and no two shards share one. Two pods, eight PVs each, one per worker. Node-owned engine pods exist for exactly the `(shard, node)` pairs in use, each serving its shard's filesystem (`fs-uuid` label, `…/shard-<k>` location). After every PV restages on the other worker, the trees are intact and the engine pods converge to the new pairs (idle ones collected). Clones from two shards bind in their sources' shards (not their own names') with the sources' trees. A clone of a shard-2/3 volume through a 2-shard class of the same pool is refused `INVALID_ARGUMENT` naming the source's filesystem, and stays `Pending`. |

Gate run on the dev box (a created cluster, a prebuilt image; the tag must
exist in the local docker, or the harness builds it with `make csi-image`):

```bash
make csi-image CSI_IMAGE=constellation-csi:k4
KIND_CLUSTER=kind-37-k4 target/release/harness k8s-scenario --all \
    --image constellation-csi:k4
```

On an existing cluster, `kind get kubeconfig --name <cluster> >
/tmp/kubeconfig` and add `--kubeconfig /tmp/kubeconfig` (it is taken over,
above).

K5's gate is 20 consecutive handoffs (plan 37 §15), with a snapshot
across each and `csi-snapshot-clone-mount` beside them:

```bash
make csi-image CSI_IMAGE=constellation-csi:k5b
KIND_CLUSTER=kind-37-k5b target/release/harness k8s-scenario \
    csi-engine-pod-handoff-under-load csi-snapshot-clone-mount --repeat 20 \
    --image constellation-csi:k5b --results-json handoff.json
```

**Kubernetes external storage e2e (plan 37 K7, §12).** `tests/csi/e2e.sh`
runs the upstream `e2e.test` (its version must match the kind node image's
Kubernetes: `$E2E_TEST_BIN`) with
`-ginkgo.focus='External.Storage' -storage.testdriver=tests/csi/testdriver.yaml`
against the chart on kind, with a private floci on the `kind` network and
the two classes the driver definition names (`constellation-e2e`: a pool
`StorageClass` with `allowVolumeExpansion`, and a `VolumeSnapshotClass`).
`testdriver.yaml` declares exactly the driver's capabilities, each line
saying why. There is no skip regex. Every spec the suite skips is listed
with the suite's reason in `tests/csi/e2e-skips.md` (v1.37.0: 89 specs, 64
passed, 25 skipped). With the `ginkgo` CLI it runs `$E2E_PROCS` (default
4) processes. `tests/csi/e2e-tally.py` turns the JUnit report into the
tally (`target/csi-e2e/<name>.summary.txt`). `E2E_SETUP_ONLY=1` sets the
cluster up and keeps it, and `E2E_REUSE=1` (with an `E2E_FOCUS` starting
`External.Storage`) runs against it:

```bash
E2E_TEST_BIN=~/.local/bin/e2e.test GINKGO_BIN=~/.local/bin/ginkgo \
    KIND_CLUSTER=csi-e2e tests/csi/e2e.sh
```

**The chart (plan 37 K7, §14).** `make csi-chart` runs
`tests/csi/chart-check.sh` (no cluster: `helm lint --strict` with the
defaults and with every optional template on; every number the chart
renders, set large through `--set`, `--set-json` and a values file, comes
out as an integer and never in exponent form, the regression K7a hit through
`helm upgrade --reuse-values`; a fractional number is refused at render
time; the `helm test` hook renders with and without a class), then packages
the chart to `target/dist/csi/`. `make csi-image-dist` builds the
image and saves it there as a tarball (`make csi-image` only builds it). `tests/csi/e2e.sh`'s setup runs the chart's own
**`helm test`** on its pool class (`templates/tests/volume-roundtrip.yaml`:
a PVC, a pod writing and reading back 4 MiB, a second pod verifying it on a
fresh mount and emptying it), before the suite.

**PodSecurity check (plan 37 K6 gate).** `tests/csi/podsecurity-check.sh`
asserts, kube-bench style (`[PASS]`/`[FAIL] <id> <what>`, non-zero exit on
any FAIL), that the installed driver's pods hold exactly §9's privilege
split: the node plugin's `constellation-csi` container privileged with
`Bidirectional` propagation on exactly its three host mounts and its
sidecars unprivileged; the controller non-root, read-only, unprivileged, no
hostPath; both kinds of engine pod non-root 65532 with `RuntimeDefault`
seccomp, no token, the permission-less engine ServiceAccount, no host
namespace or init container, one container under `restricted`'s rules; the
controller-owned one on `emptyDir`s only, the node-owned one on its own
unit's three `type: Directory` hostPaths (the grant read-only); and across
the namespace no added capability and no privileged container but the node
plugins'. With `PSC_STORAGE_CLASS=<a pool class>` it first stages a volume
of that class on a worker so both kinds of engine pod exist (a missing
kind is a FAIL):

```bash
KUBECONFIG=/tmp/kubeconfig PSC_STORAGE_CLASS=<class> PSC_IMAGE=<image> \
    tests/csi/podsecurity-check.sh
```

CI: `csi-unit` (`ci.yml`) runs `cargo test -p constellation-csi` and `make
csi-chart`; nightly's
`csi-sanity` runs `make csi-sanity` on a hosted runner and `kind-e2e` runs
`tests/csi/sanity-kind.sh`, `tests/csi/e2e.sh` (the e2e.test and ginkgo of
the Kubernetes test tarball matching the pinned `KIND_NODE_IMAGE`; `helm
test` in its setup), `harness k8s-scenario --all` and the `linux-csi` lane
(`--parity`) on a
self-hosted runner labelled `fuse` (plan 37 "K0 results", question 5: a
hosted runner's kind nodes are unverified). `kind-e2e` runs only when the
repository variable `CONSTELLATION_FUSE_RUNNER` is `true`, so a nightly
without such a runner skips it instead of queueing forever. Nightly's
`upgrade-under-load` (plan 37 §13, after `kind-e2e`, same runner and
condition) is the release gate for §8's headline guarantee: `harness
k8s-scenario csi-engine-pod-handoff-under-load --repeat 20` on a cluster of
its own, failing on any error in any round or a `pause_ms` p99 of 2 s or
more; its results file carries every round's measurements. `kind-e2e`'s
`--all` runs the handoff scenario too (one round, gated the same way),
and leaves the chart on the `<tag>-next` image it flipped to.

### Credential revocation on a signature-checking S3 (plan 37 K6a)

```bash
tests/ci/install-native-s3.sh /var/tmp/native-s3     # once: versitygw
CONSTELLATION_VERSITYGW_BIN=/var/tmp/native-s3/versitygw \
    target/release/harness run csi-credential-revocation
```

floci accepts any key pair, so the kind lane cannot show S3 refusing an old
one. `csi-credential-revocation` runs `constellation serve --await-unlock
--create` (an engine pod's command, minus Kubernetes) on a versitygw of its
own with its internal IAM (cache off): two accounts, `A` and `B`. Unlocked
with `A` over the control socket, a writer writes and reads back a file
every 50 ms (`browse.write`/`browse.read`); the scenario rotates to `B`
(`fs.unlock`), waits until `fs.list` says the S3 clients sign with it,
revokes `A`, and requires the writer to carry on with no error. A rotation
to the revoked `A` and one to `B` with a wrong secret are refused
(`Denied`, naming `InvalidAccessKeyId`/`SignatureDoesNotMatch`) with the
generation unchanged. A fresh engine (new state dir) then refuses `A` at its
credential gate, starts with `B` and reads every file back. The audit log
holds the two accepted and two refused `fs.unlock`, and no error text, log
or audit line holds a key id, a secret or S3's error body (versitygw echoes
the key id and the string to sign there). It needs no docker; without a
versitygw binary it fails, naming the install script.

## CI notes

- `ci.yml`'s `build` job compiles `constellation`, `harness` and `chaos`
  (release) once and tars them (`actions/upload-artifact` zips its
  payload, which drops the executable bit); `integration`, `harness` and
  `transport-dev-fuse` each `needs: build` and extract the tarball
  (`.github/actions/download-ci-bin`) instead of compiling their own copy
  — no Rust toolchain in those three jobs. `build` runs inside the
  `rust:1-bookworm` container (not bare `ubuntu-latest`): `integration`
  runs the binary inside a `debian:bookworm-slim` image
  (`tests/docker/Dockerfile`'s `runtime-base`), and a binary linked
  against `ubuntu-latest`'s (newer) glibc refuses to start there
  (`GLIBC_2.39' not found`, confirmed locally); bookworm's glibc is older,
  so the same binary runs fine everywhere else too (glibc is
  backward-compatible, not forward-compatible). `tests/docker/Dockerfile`'s
  `build` stage takes a `CI_PREBUILT` arg: set, it copies `ci-bin/{constellation,harness}`
  (placed there by the `integration` job, from the shared build) instead of
  running `cargo build` itself; unset (the default, including local
  `docker compose build`), it compiles as before.
- Unit tests build once (`cargo nextest archive --workspace`,
  `unit-test-archive`) and run as 6 parallel slices of that archive
  (`unit-test`'s matrix, `cargo nextest run --archive-file … --partition
  count:i/6`), each downloading the archive — no recompile. `count:i/N`
  splits by test count, not measured duration: a handful of
  `constellation-authority::sim` / `constellation-model` property tests
  (randomized, many iterations) run 1–7 minutes each and land unevenly
  across slices (confirmed locally: one slice of 4 ran 22 such tests back
  to back for 430s on a 32-core box); retune `N` (the matrix list and the
  `/N` divisor together) from observed per-partition wall time in the
  Actions UI rather than guessing, and consider carving the slowest sim/
  property tests into a slice of their own if `count` partitioning stays
  imbalanced. nextest runs each test in its own process, which incidentally
  fixes a latent class of flakiness `cargo test --workspace` had: several
  tests mutate process-global env vars (`CONSTELLATION_P2P`,
  `CONSTELLATION_REGISTRY`, …) that `cargo test`'s thread-per-test model
  shares across whatever else is running in that binary. nextest does not
  run doctests; `doctest` (`cargo test --doc --workspace`) covers them in
  its own job, sharing lint/unit-test-archive's dependency cache (same
  `dev` profile). `csi-unit` keeps running `constellation-csi`'s tests on
  their own too (plan 37 §13) — intentional duplication with the archive's
  `--workspace` run, not an oversight.
- `lint`, `unit-test-archive`, `doctest` and `csi-unit` share one
  dependency cache (`Swatinem/rust-cache`'s `shared-key: dev`, all `dev`
  profile); `build` has its own (`shared-key: release`); `cross-check` has
  its own too (different target triples, darwin + windows-gnu, entirely
  separate `target/` subtrees). All three save only on `main`
  (`save-if`) to avoid thrashing one shared entry from every PR branch.
- The `integration` job builds the runner image via buildx with
  `type=gha` layer caching. With `CI_PREBUILT=1` the compile layer is
  just a `cp`, so a cold build is dominated by the image pulls and the
  (non-Rust) pjdfstest build, not by cargo.
- `SMOKE_IMAGE` tells `tests/compose-test.sh` to use the pre-built image
  instead of building via compose.
- Lint gates are `cargo fmt --all --check` and
  `cargo clippy --workspace --all-targets -- -D warnings`.
- Nightly (`nightly.yml`) also runs `harness-lanes-linux` (the
  `linux-fuse-process` lane: `--s3-backend process`, natives installed by
  `tests/ci/install-native-s3.sh`), `conformance`
  (`cargo test -p constellation-vfs --features conformance`) and `parity`,
  which downloads every `harness-*` artifact (each carries its
  `results-<lane>.json`; the `harness` job's is `results-linux-fuse.json`),
  runs the checker's unit tests, then `tests/parity.py` and appends its
  table to the job summary. It also gets `kind-e2e`'s `harness-linux-csi`
  artifact: `linux-csi` is required when `CONSTELLATION_FUSE_RUNNER` is
  `true` and declared `--absent-lane` otherwise. The harness steps use `set -o pipefail` so the
  run's exit status survives `tee`.

## doubtfence phase 1 (ADR-88): journaled refusals, floors and the echo at every executor

Directed tests, `crates/authority/src/core/doubtfence_tests.rs` (and their
neighbours in `tests.rs` and `crates/meta/src/store/floor.rs`). Each fails on
the tree before the fix for the behaviour it names; the ones marked guard pass
on both and pin a rule the fix must keep.

| Test | What it pins |
|---|---|
| D7 | every final refusal of a forward is journaled before it is answered (an untouched `EROFS`, a cross-subtree `EXDEV`), a rid never in an inbox included |
| D7b | seed 438's client-visible order: the current request is answered `EXDEV`, the designation ends, the delayed first copy dedups to the journaled refusal instead of running |
| D7d | a re-tag the store fails answers a non-final `Held` (a peer's forward, a parked reply, this node's own op), never `EIO` for a row that stands |
| D13 | a shadow install that fails after the sequencer accepted the op waits for the log and is answered `Accepted` |
| D2c | the root refuses a forward past its echo budget (`Stale { Expired }`), challenges one with no echo, answers a decided rid from its row; the same at a park's release |
| D10b | guard: a best-effort atime batch is exempt from the echo |
| D11 (meta) | `prune_completed` drops a row only if the retention passed and its rid is dead by the requester's logged floor; a row above the floor, a pinned one, one of a requester with no floor and one of this node's own unshipped journal stay |
| D11b | a row outlives the age-based prune while its rid is live; a late copy dedups |
| D11c | a copy of a rid below its requester's floor, not pinned, is not run or journaled |
| D11d | a client settle below the floor with no row is `Held` (`settle_below_floor`), nothing journaled |
| D11e | guard: reported seqs advance the published floor |
| D11f (meta) | `recent`'s cap evicts only dead outcomes; pinned ones survive and the overflow is counted |
| D11g2 | an answered op stays pinned, however long, until the log brings its outcome to its requester |
| D9k A | guard: a journal replay below the floor runs |
| D11b3 | guard: a journal replay in an inbox batch (`InboxOp::from_journal`, of an earlier incarnation) and a best-effort atime batch are not skipped as dead |
| D11b4 | an own replay of the batch's own incarnation (a node deposed in a live process) is flagged by its requester and runs below the floor at the drain; the replay pins its decided rid again, which the executor's kept floor does not learn |
| D11j | a settle of another node's rid carries no floor: the executor keeps the quiet requester's seen and logged floor, and its next op runs |
| D11k | a restarted node's replay of an earlier incarnation's row carries no floor: that incarnation's rows outlive the retention |
| floor range cap (meta) | past 256 pin ranges the floor is held back; every seq it covers is dead or listed; the most pins fit an eighth of a frame (engine `echo_wire`) |

Oracles (strict on every configuration): **O2** a final refusal a requester is
sent has the decider's row before it leaves (an `Unvouched` for the one that
decides nothing; `unjournaled_refusals`, the forward-reply subset, except a frozen epoch's `EROFS`, which its requester
holds back); **O6** a rid with both an executed and a refusal row in the log
(`refused_and_completed`); **O7** a journal replay (`DoubtFence::from_journal`)
is never answered `Fenced { gen: 0 }`, the below-floor discard, and an inbox
batch position of one (`InboxOp::from_journal`) is never acknowledged in the
log without an outcome of its rid (the drain skipped it). Sim pins:
`sticky-leave+settle` and `sticky-s4-leave+settle` seed 438 (`I4
unjournaled_then_landed` on main).

O7 also counts a replay refused because its outcome may have been trimmed
(`OUTCOME_TRIMMED_CODE`, `LogRecord::Unvouched`): with pinned floors the rule
never applies.

Trimmed outcomes, `crates/authority/src/core/deadrid_tests.rs`: a requester that
slept, or was cut off, for longer than the retention, with an answered op or a
queued one, against a holder that stayed, one that tailed the log and one loaded
from a commit; an outcome the requester has from the log before the refusal, and
one it does not; an answered op lost with its holder, which must run; the inbox
path; an own replay; a held row of a holder and of a delegate below the
published floor. `crates/meta/src/store/trims_tests.rs` has the marks.
`AUTHORITY_SIM_TRIM_MS=<ms>` makes every simulated store trim, that often, each
outcome ADR-88 lets it trim, without a retention. The label
`trimmed-before-the-second-takeover` does so on its own (`SimConfig::trim_every_ms`):
rows of a crashed root's tail are re-shipped while one of them still waits for its
chunk, the next root crashes once their outcomes are trimmed, and the one after it
gets them again from a member that has not seen the re-ship
(`FaultKind::TakeoversPastATrim`). They must not take effect twice. With an epoch slack
of 1 the second root waits for that member's answer, and its lease names it; without a
slack nobody asks it. A floor holds the label to at least one seed that gets there.

Counters (`Stats`): `final_refusals_journaled`, `unjournaled_final_refusals`,
`answer_row_mismatch`, `requester_answer_mismatch_log` and
`truncates_answered_early` (ceiling 0 each),
`requester_answer_withheld_own_row` (no ceiling: a deposed holder that has not
learned of its deposition withholds a refusal for its own row until the
recovery rolls it back), `held_unrecorded`, `shadow_install_waits`,
`echo_bound_root`, `echo_exempt_best_effort`, `echo_exempt_journal_replay`,
`below_floor_fenced`, `below_floor_batch_ops_skipped`,
`replay_retired_below_floor`, `settle_below_floor` (ceiling 0; a nonzero count
is a client settle copy delayed past its op's decision, discarded without a
row, see ADR-88), `requester_floors_journaled`, `recent_over_cap`, and the
gauges `floor_lag` and `floor_pins` (also in `status.ack`). Per seed,
`SWEEP-DOUBT` prints their sums (the gauges' maxima) to the file named by
`AUTHORITY_SIM_DOUBT_FILE`, one line written whole under one lock (stderr can
splice lines under threads).

Control arm knob: `Config::echo_scope_before_adr88` (test-only; the sim's
`AUTHORITY_SIM_ECHO_SCOPE_BEFORE_ADR88`; the engine never sets it) makes the
echo bind only what it bound before DF4. The two ADR-55 controls that used it
(a deposed root that strands its own stream, a stream honoured on its record
alone) no longer need it: `the_root_own_controls_fail_the_oracles` runs them on
arrangements of their own, with the product's answers.

### Own-stream ops beside appends that cannot ship (ADR-55 amendment)

- `far-root-own-appends`: the root loses S3 alone, goes on appending its peers'
  rows and serving its own clients in `d1`, and is deposed; nodes 2 and 3 cannot
  reach each other around the takeover, so the new root has the old root's own
  stream before a peer's rows. An own-stream op answered on an unshipped append
  fails as a causal cut: 275 of 2,000 seeds before the rule, 0 with it. The
  label is not green: 44 seeds still end "a client op was never answered"
  (before the rule, 41), from two other, open defects. In 43 the holder of a
  stream it is releasing drops it while its last rows have not shipped, and the
  subtree stays blocked. In one (1860) the log holds the op's outcome and the
  client never gets the reply. (Each failing seed attributed by its trace; the
  schedules move with every change of the rule, and a few seeds with them.) Until
  they are fixed, judge this label by failure class.
- `far-root-deposed-own-rows`: the root alone writes `d1` in its own stream, then
  loses S3 for 9 s and its links for 14 s, and a peer takes the lease: it learns of
  the new root while answered rows of its stream are still with it (100 of 100
  seeds use the stream). `far-root-deposed-held-rows` is the same with chunks that
  take 12 s to upload, so rows of the root's own journal are rolled back beside the
  stream.
- `far-root-own-appends-dark`: S3 is gone for every node for longer than an op's
  deadline, so a waiting op ends at its deadline. Not green either: the same
  19 of 2,000 seeds fail before and after the rule, all by that missing reply.

`SimConfig::ignore_unshipped_appends` takes the rule out (the control). Every run
also fails if a node holds an own op by the rule that no armed deadline ends.

Tests: `the_own_stream_rests_on_no_unshipped_append` (with the
control) and `an_own_op_held_for_an_append_ends_at_its_deadline` (sim);
`root_own_sticky::*append*` and
`a_deposition_takes_back_no_answered_op_of_the_own_stream` (core);
`store::premise` (meta: the rule at the write, a strand, a restart);
`the_fast_path_leaves_an_op_on_an_unshipped_append_to_the_core` (engine).
