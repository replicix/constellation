//! Constellation entry point: CLI, daemon, and FUSE mount in one binary.

mod cli_target;
mod control;
mod daemon_lock;
mod daemonize;
mod handoff_socket;
mod handover;
mod node_runtime;
mod parallelism;
mod policy_cli;
mod restart;
mod sched_cli;
mod serve;
mod snapshot_cli;
mod startup;
mod umount;

// Plan 31 C3: the engine modules live in `constellation-engine`; importing
// them here keeps every `crate::<module>::…` path in this crate as it was.
use constellation_engine::control::settled;
use constellation_engine::manager::{self, Manager};
use constellation_engine::savefile::NewFile;
use constellation_engine::{
    atime, backend, cto, doctor, e2e_pin, fsck, gc, healkeep, lease, locks, log_buffer, logcheck,
    registry, shipper, target, writeback,
};

use anyhow::{bail, Context, Result};
use clap::{Parser, Subcommand};
use cli_target::{FsPath, RawTarget, WholeFs};
use constellation_control::methods as cm;
use constellation_control::proto::types as api;
use constellation_control::shell_word;
use constellation_store_s3::{ChunkStore, FsMeta};
use constellation_types::Code;
use replicix_chunkfmt::CompressionSetting;
use std::path::{Path, PathBuf};
use zeroize::Zeroizing;

#[derive(Parser)]
#[command(
    name = "constellation",
    version = env!("CONSTELLATION_VERSION"),
    about = "Distributed POSIX filesystem on S3"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

// `Mount` carries every daemon flag there is, so it is far larger than
// the other variants. One of these is parsed per process, on the stack of
// `main`, and `Box`ing it would buy a heap allocation and cost clap's
// flat `#[arg]` ergonomics for every flag.
#[allow(clippy::large_enum_variant)]
#[derive(Subcommand)]
enum Command {
    /// Filesystem lifecycle.
    Fs {
        #[command(subcommand)]
        command: FsCommand,
    },
    /// Mount a filesystem by name — see below for `TARGET`/`MOUNTPOINT`.
    Mount {
        /// A name ("myfs"; registered by its first mount when new), a
        /// name with a subtree/snapshot selector ("myfs:/data"), or a
        /// literal path/selector ("/", "/data") for an ad-hoc, unregistered
        /// mount, which needs `--s3` and `--state-dir`.
        target: FsPath,
        /// Where to mount. Omit to reuse the target's stored mountpoint,
        /// or (for a bare name with no subtree) to mount every view
        /// already registered for that name.
        mountpoint: Option<PathBuf>,
        /// Backend: s3://bucket/prefix, file:///path, or absolute path.
        /// Refused if it contradicts an already-populated state dir
        /// (identity is pinned to the name); fills in an empty one.
        #[arg(long)]
        s3: Option<String>,
        /// Local state directory (metadata DB + chunk cache). Required
        /// for an ad-hoc, unregistered mount; for a name, it becomes the
        /// name's state dir: new or empty, and refused while the name's
        /// current one is in use.
        #[arg(long)]
        state_dir: Option<PathBuf>,
        /// Run in the foreground instead of backgrounding.
        #[arg(long, short = 'f')]
        foreground: bool,
        /// Chunk cache budget (e.g. 10G, 512MiB). Suffixes are binary.
        #[arg(long, value_parser = parse_byte_size)]
        cache_size: Option<u64>,
        /// Allow other users to access the mount.
        #[arg(long)]
        allow_other: bool,
        /// Filesystem source name reported by mount tools.
        #[arg(long)]
        fs_name: Option<String>,
        /// What fsync() waits for: "local" (the file's queued chunks in
        /// S3, the journal on disk; background ship) or "s3" (also the
        /// record durable in the shared log).
        #[arg(long)]
        fsync_mode: Option<String>,
        /// Plan 39: bound how long fsync() waits for an unreachable S3
        /// (e.g. 30s, 2m); when it elapses fsync returns EIO with the data
        /// still pending (it keeps uploading in the background). Unset, the
        /// default, waits until the data is durable, like an NFS `hard`
        /// mount — an EIO then only ever means a failure waiting cannot fix.
        /// Like nfs(5)'s `soft`, a timeout trades integrity for
        /// responsiveness: an application that treats EIO as "lost" may
        /// discard data that was not. CONSTELLATION_FSYNC_TIMEOUT supplies
        /// the default.
        #[arg(long)]
        fsync_timeout: Option<String>,
        /// Close-to-open consistency (plan 30 §M8): "bounded" (the
        /// default: an open reads the local replica, which follows the
        /// log within the visibility bound) or "strict" (an open or lookup
        /// sees every close another node completed before it started: one
        /// ReadIndex round trip to the sequencer, then local under a read
        /// delegation). `CONSTELLATION_CTO` supplies the default.
        #[arg(long)]
        cto: Option<String>,
        /// File locks (plan 30 §M14): "cluster" (the default with P2P:
        /// `flock`/`fcntl` locks exclude each other across nodes, leased
        /// from the file's sequencer) or "local" (each node's kernel keeps
        /// its own locks, as before). Cluster locks need P2P; without it
        /// the mode is local, and an explicit "cluster" fails the mount.
        /// `CONSTELLATION_LOCKS` supplies the default.
        #[arg(long)]
        locks: Option<String>,
        /// Chunk close policy: "through" waits for S3; "back" returns
        /// after the local durable queue is journaled.
        #[arg(long)]
        write_mode: Option<String>,
        /// Enrol this state directory as a read-only cluster member.
        /// Only valid on its first mount; RO members do not count toward
        /// a continuation epoch's write-eligible roster.
        #[arg(long)]
        read_only_member: bool,
        /// Read-time access-time updates: off (default), relatime, or
        /// lazy (plan 20). Best-effort and eventually consistent;
        /// overridable by CONSTELLATION_ATIME.
        #[arg(long)]
        atime: Option<String>,
        /// When a disk-cache read re-hashes the chunk file it read (plan
        /// 38 §2.3): "admit" (the default) verifies a chunk once — while
        /// it streams in from S3 or a peer, or on the first read of a
        /// file a restart found on disk — and trusts the local copy
        /// afterwards; "always" re-hashes every disk read, catching local
        /// corruption after admission at the cost of a blake3 pass per
        /// read. CONSTELLATION_CACHE_VERIFY supplies the default.
        #[arg(long)]
        cache_verify: Option<String>,
        /// FUSE transport for this daemon's plain mounts (plan 38 §2.4):
        /// "auto" (the default; "dev-fuse" under CONSTELLATION_PROFILE=mobile)
        /// runs the transport ladder, taking FUSE-over-io_uring when this
        /// build, the running kernel (6.14+ with `fuse.enable_uring=Y`) and
        /// the process's sandbox all grant it, and falling back to
        /// `/dev/fuse` — logged, and visible in `node.status` — whenever one
        /// of them does not. A mount with cluster locks (`--locks cluster`,
        /// the default with P2P) takes the ring too, where a burst of
        /// contended blocking lock waits past the queue's budget is
        /// answered ENOLCK.
        /// "dev-fuse" is the `/dev/fuse` `writev` path
        /// every kernel and platform has. A mount that ends up on a ring
        /// **cannot be handed over**, so `daemon --upgrade`/`node.handoff`
        /// refuses to detach it; mounts somebody else handed us a
        /// descriptor for stay on `/dev/fuse` regardless.
        /// CONSTELLATION_FUSE_TRANSPORT overrides it. Node-wide, not
        /// per-view: a `mount` that attaches a view to an already-running
        /// daemon cannot change it.
        #[arg(long)]
        fuse_transport: Option<String>,
        /// Ring entries per kernel queue when the transport is a ring
        /// (default 8; 32 for a mount with cluster locks). The ring's
        /// reserved address space is `queues x depth x payload` (plan 38
        /// §4), and at most `depth - 1` of a queue's entries wait for
        /// locks, so this is the knob for an operator who has measured
        /// their own trade-off. CONSTELLATION_FUSE_URING_QUEUE_DEPTH
        /// overrides it.
        #[arg(long)]
        fuse_uring_queue_depth: Option<usize>,
        /// Mount a snapshot selector through an automatically created clone.
        #[arg(long)]
        rw: bool,
        /// Destination path/name for `--rw`.
        #[arg(long, requires = "rw")]
        clone_name: Option<String>,
        /// Create a temporary clone and remove it on clean unmount.
        #[arg(long, requires = "rw", conflicts_with = "clone_name")]
        ephemeral: bool,
        /// Confine hard links to the view (plan 31 §6.12): `link()` of a
        /// file none of whose names lies in the destination's link domain
        /// (the view's root, or the nearest directory marked
        /// `trusted.constellation.link_domain`) fails with EXDEV, as does
        /// moving one of several names of a file across domains.
        #[arg(long)]
        confine_links: bool,
        /// Serve the embedded control UI on localhost. Zero disables it.
        /// Bare `--web-ui` listens on 8080; `--web-ui <port>` picks a port.
        #[arg(
            long,
            env = "CONSTELLATION_WEB_UI_PORT",
            num_args = 0..=1,
            default_missing_value = "8080"
        )]
        web_ui: Option<u16>,
    },
    /// Detach a view (`umount myfs:/sub`) or every currently-mounted
    /// view (`umount myfs`). The daemon exits once its last view is
    /// gone, after its clean-unmount drain (pending uploads into the
    /// backend, the journal shipped); `umount` of that last view waits
    /// for the drain and the exit, reporting progress, and fails if the
    /// drain could not ship everything. Ctrl-C stops waiting (the daemon
    /// drains on in the background).
    Umount {
        /// A name ("myfs": every view) or a name with a subtree selector
        /// ("myfs:/data": only that view). A name that is not registered
        /// here needs --state-dir, and so does a bare subtree ("/data").
        target: FsPath,
        #[arg(long)]
        state_dir: Option<PathBuf>,
        /// Return once the views are detached, leaving the daemon to
        /// drain and exit in the background (a `mount` meanwhile waits
        /// for it).
        #[arg(long)]
        no_wait: bool,
        /// Unmount even if the writes of some files cannot be published:
        /// they are lost, and named. Without it such a view stays mounted.
        #[arg(long)]
        force: bool,
    },
    /// Permanently remove a registered filesystem: leave the cluster (if
    /// ever mounted), detach every view, delete the state dir, and drop
    /// the registry row. The only way to un-register a name.
    Export {
        name: String,
        /// Proceed even if the daemon is unreachable or slow to
        /// close — the local state may be left mid-shutdown; safe
        /// because lease expiry and replica recovery on the next mount
        /// handle it, not a silent data-loss shortcut.
        #[arg(long)]
        force: bool,
    },
    /// Verify backend capabilities (conditional writes, filesystem state).
    Doctor {
        target: WholeFs,
        #[arg(long)]
        s3: Option<String>,
    },
    /// The running daemon of a filesystem. `--upgrade` replaces its binary
    /// in place while every view stays mounted (plan 31 C4b): the daemon
    /// detaches its FUSE sessions (queued requests wait in the kernel),
    /// shuts its node down cleanly, and `exec`s the new binary, which
    /// resumes the same connections under the same pid — no unmount, no
    /// `ENOTCONN` for a process with a file open on the mount. Refused
    /// (nothing changes) while a cluster lock is held or waited for, and
    /// while an unlinked file has writes that cannot be published (a
    /// long-lived unlinked temporary file defers the upgrade until no
    /// descriptor refers to it any more: closed, and forgotten by the
    /// kernel).
    Daemon {
        /// A registered name; or only `--state-dir`.
        target: Option<WholeFs>,
        #[arg(long)]
        state_dir: Option<PathBuf>,
        /// Upgrade the running daemon in place.
        #[arg(long)]
        upgrade: bool,
        /// The binary to upgrade to (default: the path the daemon was
        /// started from, as it is on disk now).
        #[arg(long, requires = "upgrade")]
        binary: Option<PathBuf>,
        /// How long to wait for the new image to serve.
        #[arg(long, default_value_t = 300)]
        timeout_s: u64,
        /// (internal) Print this binary's handover version.
        #[arg(long, hide = true)]
        handover_abi: bool,
        /// (internal) Print the FUSE transports this build can negotiate
        /// (`dev_fuse`, and `uring` with the io-uring feature), one per line.
        #[arg(long, hide = true)]
        fuse_transports: bool,
        /// (internal) Resume a handed-over daemon from this memfd.
        #[arg(long, hide = true)]
        resume_from: Option<i32>,
    },
    /// Serve a filesystem's control API with no FUSE mount of its own: a
    /// Kubernetes engine pod (plan 37). Views arrive later over the
    /// control socket (`view.mount` with a preopened descriptor); the
    /// node keeps running with none until SIGTERM/SIGINT.
    Serve {
        /// Backend: s3://bucket/prefix, file:///path, or absolute path.
        #[arg(long)]
        s3: String,
        /// Local state directory (metadata DB + chunk cache).
        #[arg(long)]
        state_dir: PathBuf,
        /// Where to bind the control socket.
        #[arg(long)]
        control_socket: PathBuf,
        /// Create the filesystem at `--s3` first if there is none there
        /// (with the creation flags below; an existing one is served as
        /// it is).
        #[arg(long)]
        create: bool,
        /// With `--create`: chunk size in bytes (power of two, 1-64 MiB).
        #[arg(long, default_value_t = constellation_fs_core::DEFAULT_CHUNK_SIZE)]
        chunk_size: u32,
        /// With `--create`: root compression (raw, zstd, zstd:LEVEL).
        #[arg(long, default_value = "zstd:3")]
        compression: String,
        /// With `--create`: an E2E filesystem; the passphrase comes from
        /// CONSTELLATION_PASSPHRASE.
        #[arg(long)]
        e2e: bool,
        /// Chunk cache budget (e.g. 1G). Default 1 GiB.
        #[arg(long, value_parser = parse_byte_size)]
        cache_size: Option<u64>,
        /// Chunk close policy: "through" (default) or "back".
        #[arg(long)]
        write_mode: Option<String>,
        /// Plan 37 §8: when another process holds the state dir (the
        /// engine pod this one replaces), wait as a handoff standby on this
        /// socket instead of failing, and serve once its sessions are
        /// handed over and it has exited.
        #[arg(long)]
        handoff_socket: Option<PathBuf>,
        /// Take the S3 credentials (and an E2E passphrase) from the first
        /// `fs.unlock` on the control socket, never from the environment:
        /// until then the socket answers only `node.ping` and `fs.unlock`
        /// (a Kubernetes engine pod, plan 37 §9).
        #[arg(long)]
        await_unlock: bool,
    },
    /// (internal) Relay stdin/stdout to a control socket, so a caller with
    /// only an exec stream into this host (the CSI controller, plan 37)
    /// speaks the control protocol; `--ping` sends one `node.ping` and
    /// exits 0 when it is answered (an engine pod's readiness probe).
    #[command(hide = true)]
    ControlRelay {
        #[arg(long)]
        socket: PathBuf,
        #[arg(long)]
        ping: bool,
        /// With `--ping`: also answered by a ping on this socket (an engine
        /// pod's startup and liveness probes: a handoff standby answers on
        /// its handoff socket only, plan 37 §8).
        #[arg(long, requires = "ping")]
        or_socket: Option<PathBuf>,
    },
    /// (internal) The daemon's zombie reaper: watches the daemon that
    /// spawned it and, once the kernel has killed it but a thread wedged
    /// inside a FUSE notification keeps it a zombie holding its mounts,
    /// lock and socket (campaign 6 B-1), aborts those mounts' FUSE
    /// connections so the zombie can go.
    #[command(hide = true)]
    ZombieReaper {
        #[arg(long)]
        parent: u32,
        #[arg(long)]
        state_dir: PathBuf,
        /// Start the daemon again after a store fault.
        #[arg(long)]
        restart: bool,
    },
    /// Show filesystem information from the backend, or live daemon
    /// status (spool backlog, cache, every mounted view) from a
    /// registered name / mount's state dir. Stdout is the JSON only (for
    /// scripts); the human summary (snapshot scheduler, accounting, and the
    /// "snapshots are silently not being taken" warning) goes to stderr.
    Status {
        target: Option<WholeFs>,
        #[arg(long, conflicts_with = "state_dir")]
        s3: Option<String>,
        /// State dir of a running mount: query its control socket.
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// List the kept changes of this node: not in the shared log, though
    /// the program that made them may have been told they succeeded. With
    /// `--export`, write the content one of them gave a file to a new file.
    /// With `--settled`, take changes off the list that you have dealt with.
    /// Nothing here runs a change again. Keep the state directory while there
    /// are any.
    KeptAside {
        target: WholeFs,
        /// State dir of a running mount: query its control socket.
        #[arg(long)]
        state_dir: Option<PathBuf>,
        /// The `id` of the change to export.
        #[arg(long, requires = "to", group = "what")]
        export: Option<String>,
        /// The `id`s of changes that are put right, or are not wanted. Each is
        /// written in full, with the content it had, to a tar archive (`--to`),
        /// and is removed from this node when that is synced and read back.
        /// If one of them changed meanwhile, none is removed.
        #[arg(long, value_name = "ID", num_args = 1.., requires = "where", group = "what")]
        settled: Vec<String>,
        /// The file to create. It must not exist. With `--settled`, it can't be
        /// on constellation, in memory, in a pod or in the node's state directory;
        /// `-` writes the archive to standard output, and nothing is removed.
        #[arg(long, requires = "what", group = "where")]
        to: Option<PathBuf>,
        /// With `--settled`, after `--to -`: remove the changes, whose archive has
        /// this checksum where it is now. Take it from that file (`sha256sum`).
        #[arg(
            long,
            value_name = "SHA256",
            requires = "settled",
            conflicts_with = "export",
            group = "where"
        )]
        saved: Option<String>,
        /// With `--settled`: some of the content is in no file of the file system,
        /// and the archive may be its only copy.
        #[arg(long, requires = "settled")]
        only_copy: bool,
        /// Which file, where the change wrote more than one.
        #[arg(long, requires = "export")]
        ino: Option<u64>,
    },
    /// Keep a subtree fully cached on this node and follow its changes.
    Pin {
        /// `myfs`, `myfs:/data`, or (with `--state-dir`) a literal path.
        /// A bare name means the whole filesystem (root).
        target: FsPath,
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Stop keeping a subtree resident; its chunks become evictable.
    Unpin {
        target: FsPath,
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// List this node's pinned subtrees.
    Pins {
        target: WholeFs,
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Designate this node for exclusive local-speed writes under a
    /// subtree while it stays reachable.
    Offline {
        target: FsPath,
        #[arg(long)]
        state_dir: Option<PathBuf>,
        /// Grant a read guarantee (pin) without write authority; other
        /// nodes' writes under `path` remain unrestricted.
        #[arg(long)]
        ro: bool,
    },
    /// Release this node's designation for a subtree.
    Online {
        target: FsPath,
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// List active offline designations visible to this node.
    Designations {
        target: WholeFs,
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Plan 30 §M11: delegate a directory's subtree to a node (this
    /// node must hold the lease).
    Delegate {
        target: FsPath,
        #[arg(long)]
        state_dir: Option<PathBuf>,
        /// The delegate's node id.
        #[arg(long)]
        to: u64,
        /// A sticky grant: the TTL and the placement never take it back;
        /// it ends by the holder's release or an operator action
        /// (`undelegate`).
        #[arg(long)]
        sticky: bool,
    },
    /// Plan 30 §M11: recall the delegation on a directory (a sticky grant
    /// ends when its holder releases it; `repair abandon` is the way out
    /// when the holder is unreachable).
    Undelegate {
        target: FsPath,
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Plan 46 M1.3 step 6: hand this node's sticky grants back to the root
    /// (the holder's own release: it drains its own ops in the subtree, then
    /// journals the release). Without a file system, every registered file
    /// system that has a running node here; `NAME:/path` or `--dirs` name the
    /// subtrees (default: all). With `--wait` it returns once the root's
    /// acknowledgement covers the release row, and exits non-zero when that
    /// does not happen in the core's bound (the reason is printed, for
    /// example "drop pending"). An unmount and a suspension do this by
    /// themselves; this is for a planned network change.
    Release {
        target: Option<FsPath>,
        #[arg(long)]
        state_dir: Option<PathBuf>,
        /// Subtrees to release (paths inside the file system).
        #[arg(long, num_args = 1..)]
        dirs: Vec<String>,
        /// Wait for the root's acknowledgement of the release row.
        #[arg(long)]
        wait: bool,
    },
    /// Plan 30 §M11: list the live delegation table.
    Delegations {
        target: WholeFs,
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Run this node's deposition recovery now: roll back the journal a
    /// deposition stranded and queue its ops for replay by rid through the
    /// current holder (plan 30 M3b; it also runs by itself on the next sync
    /// round).
    Reintegrate {
        target: WholeFs,
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Permanently leave the cluster (tombstone the registry record).
    /// Omit `--node-id` to leave this mount; pass `--node-id` to retire
    /// a different (unreachable) member via a still-mounted peer: changes
    /// that only that node has can't be recovered afterwards, so if it can
    /// come back, start it and run the leave there. The
    /// node's delegations are ended first (the admin form runs on the node
    /// that holds the root lease).
    Leave {
        target: WholeFs,
        #[arg(long)]
        state_dir: Option<PathBuf>,
        /// Admin form: retire a different node id. Without `--force` a node
        /// that is or may be alive is refused, but that is judged by P2P
        /// alone: a node that runs and reaches only S3 looks dead. Retired,
        /// it loses every change it had accepted and not shipped to S3 yet.
        /// Make sure that it is down.
        #[arg(long)]
        node_id: Option<u64>,
        /// Skip courtesy refusals (live designation / live foreign lease)
        /// and, with `--node-id`, the refusal of a node that is or may be
        /// alive, which gives up what only it has. Never skips an open
        /// epoch, a stranded deposed journal or, for this mount's own leave,
        /// the check that nothing is left behind.
        #[arg(long)]
        force: bool,
    },
    /// Change a running mount's write policy. Switching to `through`
    /// drains the durable pending-upload queue before it takes effect.
    WriteMode {
        target: WholeFs,
        mode: String,
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Plan 31 C8: deliver a host lifecycle event to a running mount's
    /// engine (`node.lifecycle`) and print what it did — how a desktop or
    /// the harness exercises what a phone's OS drives: `foreground`,
    /// `background`, `low-power`, `suspending --deadline-ms N` (every view
    /// published, the journal shipped, the lease released, P2P quiet),
    /// `resumed`, `network --reachable B --metered B`.
    Lifecycle {
        target: WholeFs,
        /// foreground, background, low-power, suspending, resumed, network.
        event: String,
        /// `suspending`: how long until the host suspends the process.
        #[arg(long, default_value_t = 10_000)]
        deadline_ms: u64,
        /// `network`: whether the network is reachable.
        #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
        reachable: bool,
        /// `network`: whether it is metered.
        #[arg(long, default_value_t = false, action = clap::ArgAction::Set)]
        metered: bool,
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Get or set the cluster-wide logical size cap.
    Quota {
        #[command(subcommand)]
        command: QuotaCommand,
    },
    /// Manage retention prune policies (plan 22).
    Prune {
        #[command(subcommand)]
        command: PruneCommand,
    },
    /// Inspect one file or directory through the running daemon.
    Inspect {
        target: FsPath,
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Inspect local cache state.
    Cache {
        #[command(subcommand)]
        command: CacheCommand,
    },
    /// Read recent daemon logs.
    Log {
        #[command(subcommand)]
        command: LogCommand,
    },
    /// Create, list, hold and delete immutable subtree snapshots.
    Snapshot {
        #[command(subcommand)]
        command: SnapshotCommand,
    },
    /// Create an ordinary writable subtree from a snapshot.
    Clone {
        /// `myfs:/path@name` or (with `--state-dir`) a literal selector.
        target: FsPath,
        /// Plain path, same filesystem as `target` implied (clone
        /// cannot cross filesystems).
        destination: String,
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Low-level inspection commands.
    Debug {
        #[command(subcommand)]
        command: DebugCommand,
    },
    /// Coordinated bucket garbage collection.
    Gc {
        #[command(subcommand)]
        command: GcCommand,
    },
    /// Check bucket, replica, and cache consistency.
    Fsck {
        target: WholeFs,
        #[arg(long)]
        s3: Option<String>,
        #[arg(long)]
        state_dir: Option<PathBuf>,
        #[arg(long)]
        repair: bool,
        /// Compare a metadata commit with the log, replayed from its first segment,
        /// instead. Reads only the bucket and changes nothing. Exit code: 0 the same,
        /// 10 different, 11 only times differ, 12 not checkable, 13 as the log but
        /// inconsistent in itself, 1 no result.
        #[arg(long, conflicts_with_all = ["repair", "state_dir"])]
        from_log: bool,
        /// The commit to check; the newest one by default.
        #[arg(long, requires = "from_log", value_name = "N")]
        commit: Option<u64>,
        /// Where to put the check's temporary folder; the system's by default.
        #[arg(long, requires = "from_log", value_name = "DIR")]
        work_dir: Option<PathBuf>,
        /// List this many differences. All are counted.
        #[arg(long, requires = "from_log", value_name = "K", default_value_t = 100)]
        max_differences: usize,
    },
    /// Get out what only one node has.
    Heal {
        #[command(subcommand)]
        command: HealCommand,
    },
    /// Repair verbs for a running mount (plan 30 §M4).
    Repair {
        #[command(subcommand)]
        command: RepairCommand,
    },
}

/// `constellation heal ...`.
#[derive(Subcommand)]
enum HealCommand {
    /// Write out the file contents and changes that only the state directory of
    /// a stopped node has, as far as it and the bucket tell. Changes neither.
    ///
    /// The result is the new folder --to names: files, list.txt, list.json,
    /// node.json and SHA256SUMS. It exists only when it is finished. Keep the
    /// state directory as well. Exit code: 0 nothing that only this node has;
    /// 10 saved, all complete; 13 saved, something is missing; 14 saved, but
    /// some rows couldn't be read (before 13 and 10); 12 the node can't be
    /// compared with the log, nothing saved; 1 failed or refused, nothing saved.
    #[command(verbatim_doc_comment)]
    Keep {
        /// The file system, as for the other commands.
        target: WholeFs,
        /// Its bucket, where TARGET doesn't say it.
        #[arg(long)]
        s3: Option<String>,
        /// The stopped node's state directory.
        #[arg(long, value_name = "DIR")]
        state_dir: Option<PathBuf>,
        /// The new folder for the result, on another disk if the node's is in doubt.
        #[arg(long, value_name = "KEEP")]
        to: PathBuf,
        /// List what a run would keep, and keep nothing.
        #[arg(long)]
        dry_run: bool,
        /// Needed for an encrypted file system: the contents and names are
        /// written unencrypted.
        #[arg(long)]
        plain: bool,
    },
}

/// `constellation repair ...`.
#[derive(Subcommand)]
enum RepairCommand {
    /// Discard the journal records held back behind an inode's
    /// unrecoverable pending chunk(s) (`status`'s `held` section) into a
    /// `.constellation-conflict/` copy whose lost chunks read as zeros.
    /// Records that only depended on them are rolled back and replayed; one that needs
    /// the lost content can fail then, and is lost too or ends as a conflict copy.
    /// Prints the changes that it touches, and how each may end, the copies' paths and the bytes that will
    /// be zeros, and drops only with --confirm and the path of the file, and with
    /// --may-lose-other-changes. (The time in a copy's name is
    /// that of the drop.) Drops nothing if a lost chunk is there after all, or
    /// if another node that wrote them may still have them.
    ///
    /// It is NOT SAFE if a node's machine went down (a power cut, a crash) while the file
    /// system was mounted there and the node was not stopped and started cleanly
    /// since (with S3 and all nodes there), if S3 was away or is, or if a node that keeps copies of the changes cannot be
    /// reached. An older copy of a dropped change can then go into the file system
    /// after all, over newer content; and if this node is gone for good before it has run
    /// again what the drop takes along, those changes are missing, and so is the conflict
    /// copy of what was lost: the other nodes list them (`constellation kept-aside`).
    /// The command names what this node sees of that and what it does not know. Look at
    /// the other nodes too, and copy the folders of the files it names before you confirm.
    ///
    /// There is NO WAY BACK to an older program after it: one that does not know the record
    /// that a drop writes stops there and cannot read on. Update all nodes first.
    ///
    /// Known limit: tests found that after a drop, later changes can stay on one node's disk and
    /// never reach the others, so report the held content before you use it.
    DropHeld {
        target: WholeFs,
        /// The inode `status` lists under `held.inodes` (or, with
        /// `--remote`, under `held.remote`).
        ino: u64,
        /// The inode's records wait for chunks another node forwarded as
        /// pending (`held.remote`) and that node is gone for good: declare
        /// those chunks unrecoverable and drop the records the same way.
        /// Never use it for a node that will come back: its chunks would
        /// upload and the write would ship by itself.
        #[arg(long)]
        remote: bool,
        /// The path of the file that loses content, as the command prints it
        /// without this option. Nothing is dropped without it.
        #[arg(long, value_name = "FILE")]
        confirm: Option<String>,
        /// This node wrote the content, is registered and not connected, and is
        /// gone for good. Never for one that can come back: it uploads the
        /// content by itself. Repeat it for each such node.
        #[arg(long, value_name = "NODE")]
        writer_gone: Vec<u64>,
        /// You have read when the drop is not safe (see above) and want it all the
        /// same. Nothing is dropped without it.
        #[arg(long)]
        may_lose_other_changes: bool,
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// End what the cluster cannot end by itself: a lease claim's wait for a
    /// lost group (--epoch), a generation waiting for its lost group or a
    /// sticky/designated stream whose holder is gone (--gen, on the root),
    /// or every such stream of a node (--node, on the root). It can give up
    /// acknowledged changes of nodes that come back: look at `status` on all
    /// nodes first. Rows only that
    /// group or holder held may be lost to the log; a returned holder
    /// replays its copies by rid (refused ones become conflict copies; a delete,
    /// a rename or the like that could hit something newer is kept aside there,
    /// see `kept-aside`). Until then programs read the files without them, also
    /// under a file lock whose previous holder had seen them.
    /// Afterwards, never start a node whose changes were given up with its data
    /// folder: it could bring them back over newer contents. Keep the folder, and
    /// mount that node with a new one. The
    /// log records the decision. A sticky or designated stream is ended
    /// after the read delegations its holder granted are recalled, or
    /// waited out (read_delegation_ttl_ms + the expiry margin).
    ///
    /// Known limit: what it gives up cannot be brought back, and it cannot tell a node that is
    /// gone from one that is only cut off, so report the wait before you use it.
    #[command(group(clap::ArgGroup::new("what").required(true).multiple(true).args(["epoch", "gen", "node"])))]
    Abandon {
        target: WholeFs,
        /// The epoch `status.lease.waiting_for_group` names.
        #[arg(long, conflicts_with_all = ["gen", "node", "force"])]
        epoch: Option<u64>,
        /// The delegation generation `status.delegation.gens` lists; run it
        /// on that status's node (the root). With --node: only this one of
        /// the node's streams (checked to be its).
        #[arg(long)]
        gen: Option<u64>,
        /// Every live stream the root lists for this node.
        #[arg(long)]
        node: Option<u64>,
        /// Required for a sticky or designated stream (refused without it,
        /// whatever the root heard): its holder may be alive and cut off,
        /// still answering its own clients from rows the log does not have,
        /// and the abandon gives up every write the holder acknowledged to
        /// its own clients past the root's cursor (writes it acknowledged
        /// to other nodes are in the bucket or on the epoch's group, and are kept). Also: abandon
        /// although the root heard from a delegate or a member within the
        /// delegation's ttl (refused otherwise), or a previous root is
        /// unsettled. Report it first, and confirm from elsewhere that those
        /// nodes are down: a node cut from the root only may hold the rows, and may
        /// still answer readers that did not get the root's request to drop
        /// its read delegations.
        #[arg(long)]
        force: bool,
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Make a state directory the node again after the bucket's mount record
    /// went back or vanished under it (a bucket restored to an earlier state,
    /// or failed over to a replica that lags), which its mount refuses. Runs
    /// without a daemon. Refused in every other case: for an older copy of the
    /// directory there is no such repair.
    MountRecord {
        target: WholeFs,
        /// You vouch for what the bucket cannot show any more: no newer
        /// directory of this node exists anywhere. If one does, writes only it
        /// holds are lost and it is refused from then on.
        #[arg(long, required = true)]
        no_newer_directory: bool,
        #[arg(long)]
        s3: Option<String>,
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Show a damaged `offline` designation, and with --set-aside end the claim
    /// it held: a designation object in the bucket that cannot be parsed keeps
    /// the node it may name from leaving, and paths it may cover from being
    /// taken offline. Restore the object from an earlier version or a backup if
    /// there is one. Runs without a daemon.
    Designation {
        target: WholeFs,
        /// The object's name as the error gives it: `designations/<NAME>.json`.
        name: String,
        /// Keep a copy under `quarantine/` and free the path.
        #[arg(long)]
        set_aside: bool,
        #[arg(long)]
        s3: Option<String>,
    },
}

#[derive(Subcommand)]
enum GcCommand {
    /// Mark, condemn, wait, and sweep eligible objects.
    Run {
        target: WholeFs,
        #[arg(long)]
        s3: Option<String>,
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Run the mark phase only and print deletion evidence.
    Verify {
        target: WholeFs,
        #[arg(long)]
        s3: Option<String>,
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
}

#[derive(Subcommand)]
enum SnapshotCommand {
    /// `myfs:/path@name` — a selector always names a path; `@name` is
    /// required.
    Create {
        target: FsPath,
        /// Take it already held, so it is never exposed to pruning
        /// (plan 32 §0.4).
        #[arg(long)]
        hold: bool,
        /// Who owns the hold: `user:<name>` or `csi:<id>`. Implies
        /// `--hold`.
        #[arg(long = "by")]
        held_by: Option<String>,
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// `myfs[:/path]`: the snapshots of that directory and of everything
    /// below it; a bare name, or no target with `--state-dir`, lists them
    /// all. A table (plan 32 Step 5). `USED` (bytes only this snapshot
    /// holds), `WRITTEN` (new since the previous snapshot of the same
    /// directory), `REFER` and `LSIZE` come from the node's accounting
    /// index — logical bytes, before compression, as of the commit the
    /// footer names; the first listing under CONSTELLATION_SNAPACCT=auto
    /// builds it and shows `building (N%)` meanwhile. `KEPT BY` names
    /// what keeps an auto snapshot (`5m·1h·1d`, `last`, `grace`, `held…`)
    /// and `EXPIRES` when its policy will delete it (`in 6d 23h`, `now`,
    /// `never`; `-` when no policy decides: orphaned or paused).
    Ls {
        target: Option<FsPath>,
        /// Columns, comma separated: name, created, origin, used, written,
        /// refer, kept-by, expires, lsize, id, seq, creator, policy.
        #[arg(short = 'o', value_name = "COLS")]
        columns: Option<String>,
        /// Sort by this column (ascending); `-s used` finds the snapshot
        /// eating the space.
        #[arg(short = 's', value_name = "COL")]
        sort: Option<String>,
        /// Exact integers: bytes without units, times as Unix ms; `-` for
        /// a size not available; no footer.
        #[arg(short = 'p')]
        parsable: bool,
        /// The records as JSON (the shape scripts parse), sizes included.
        #[arg(long)]
        json: bool,
        /// Only snapshots a policy took.
        #[arg(long, conflicts_with_all = ["manual", "orphaned"])]
        auto: bool,
        /// Only snapshots taken by hand.
        #[arg(long, conflicts_with = "orphaned")]
        manual: bool,
        /// Only auto snapshots whose policy is gone or does not parse
        /// (`auto (orphaned)`: never expired automatically).
        #[arg(long)]
        orphaned: bool,
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Where the space goes (plan 32 Step 5, ZFS's `usedby*`): live data,
    /// what deleting every snapshot would return, how much of that is
    /// unique to one snapshot or shared, and what is awaiting GC — for the
    /// filesystem, or (`myfs:/path`) the snapshots of directories at or
    /// under a path. Logical bytes, from the node's accounting index.
    Space {
        target: Option<FsPath>,
        /// Check the index against a full walk of every snapshot first,
        /// print `0 mismatches` or the differences; exit non-zero on a
        /// mismatch. Walks every snapshot: slow on a large filesystem.
        #[arg(long)]
        verify: bool,
        /// The raw `snapshot.space` (and `--verify`) results.
        #[arg(long)]
        json: bool,
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Delete snapshots: `myfs:/path@name`, `myfs:/path@a%b` (that
    /// directory's snapshots from `a` to `b`), `myfs:/path@prefix*`, or a
    /// bare id with `--state-dir`. More than one asks first. A held
    /// snapshot is refused; release it first, or pass `--force`. Exits
    /// non-zero when any snapshot was not deleted (after deleting the
    /// rest); a `--dry-run` exits 0 even when it lists refusals. The dry
    /// run and the confirmation say what the delete would give back after
    /// GC (`would reclaim ≈ X in N chunks`).
    Delete {
        #[arg(required = true, num_args = 1..)]
        targets: Vec<FsPath>,
        /// List what would be deleted (and refused); delete nothing.
        /// Exits 0 whatever it would refuse.
        #[arg(long)]
        dry_run: bool,
        /// Do not ask before deleting more than one.
        #[arg(long)]
        yes: bool,
        /// Delete held snapshots too.
        #[arg(long)]
        force: bool,
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Keep snapshots forever. Takes the selectors `snapshot delete`
    /// takes; a bare snapshot id needs `--state-dir` (an id names no
    /// filesystem, so there is nothing to look up in the registry).
    Hold {
        #[arg(required = true, num_args = 1..)]
        targets: Vec<FsPath>,
        /// The hold's owner: `user:<name>` or `csi:<id>`.
        #[arg(long = "by")]
        by: Option<String>,
        /// Take over a hold recorded under another owner (admin).
        #[arg(long)]
        force: bool,
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Release holds, so the snapshots can expire and be deleted again.
    /// Takes the same targets as `snapshot hold`.
    Release {
        #[arg(required = true, num_args = 1..)]
        targets: Vec<FsPath>,
        /// The owner releasing it; must match the recorded owner.
        #[arg(long = "by")]
        by: Option<String>,
        /// Release a hold recorded under another owner (admin).
        #[arg(long)]
        force: bool,
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Automatic snapshot policies (plan 32): schedule expressions such
    /// as '5m:1d 1h:7d 1d:30d'.
    Policy {
        #[command(subcommand)]
        command: SnapshotPolicyCommand,
    },
    /// This node's snapshot scheduler (plan 32): `status` (whether it
    /// leads, its counters, every policy root's state and next snapshot)
    /// and `run` (one tick now).
    Sched {
        #[command(subcommand)]
        command: SnapshotSchedCommand,
    },
}

/// `constellation snapshot sched …` (plan 32 Step 5). The scheduler is
/// per node: `status` reports the node the target's state dir names (run
/// it on every node to find the leader), `run` ticks that node.
#[derive(Subcommand)]
enum SnapshotSchedCommand {
    /// Whether this node leads, its counters (created, skipped-empty,
    /// create-failed, refused-*), and per policy root: PATH, POLICY, STATE
    /// (due, armed, capped, paused, gone, unparseable), NEXT, LAST CREATED,
    /// ERROR.
    Status {
        /// A registered filesystem name (`myfs`); or `--state-dir`.
        target: Option<WholeFs>,
        /// The raw `snapshot.sched.status` report.
        #[arg(long)]
        json: bool,
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Run one scheduler tick now on this node: take the scheduler's lease
    /// if it is free and create every due snapshot (never deletes). Exits
    /// non-zero when refused (another node leads, a refusal gate is up)
    /// or when a snapshot was not taken.
    Run {
        target: Option<WholeFs>,
        /// Report what a tick would create; take no lease, create nothing.
        #[arg(long)]
        dry_run: bool,
        /// The raw `snapshot.sched.run` result.
        #[arg(long)]
        json: bool,
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
}

/// `constellation snapshot policy …` (plan 32 Step 5). Every target is
/// `myfs:/path` (or a bare `/path` with `--state-dir`); the daemon
/// evaluates, the CLI prints what it returns.
#[derive(Subcommand)]
enum SnapshotPolicyCommand {
    /// Bind a policy to a directory. Shows the delta first (what it
    /// creates, how many existing snapshots it would expire); asks before
    /// writing one that would expire any. Exit 2 on a parse error.
    Set {
        /// `myfs:/path`: the directory.
        target: FsPath,
        /// The policy, e.g. '5m:1d 1h:7d 1d:30d; tz=Europe/Budapest'.
        expr: String,
        /// Do not ask before a change that would expire snapshots.
        #[arg(long)]
        yes: bool,
        /// Show the delta; write nothing.
        #[arg(long)]
        dry_run: bool,
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// A directory's policy, its state, and its auto snapshots with what
    /// keeps each (or `expire`).
    Show {
        target: FsPath,
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Every policy root and orphaned auto-snapshot stream: PATH, INO,
    /// POLICY, STATE (armed, paused, unparseable, orphaned), AUTO
    /// SNAPSHOTS. `myfs:/path` keeps the roots at or below that directory.
    Ls {
        target: Option<FsPath>,
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Remove a directory's policy (asks first). Its auto snapshots are
    /// kept, orphaned, and never expired automatically — unless
    /// `--expire`.
    Rm {
        target: FsPath,
        /// Also delete the policy's non-held auto snapshots, after
        /// confirming their count (held ones are kept).
        #[arg(long)]
        expire: bool,
        /// Do not ask.
        #[arg(long)]
        yes: bool,
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Stop the policy creating and expiring snapshots; it stays set.
    Pause {
        target: FsPath,
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Undo `pause`.
    Resume {
        target: FsPath,
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Explain a policy expression without setting it: its canonical
    /// form, the steady-state upper bound, a simulated count and any
    /// warnings. Runs locally; `--against` asks the daemon to evaluate it
    /// over a directory's real snapshots. Exit 2 on a parse error.
    Check {
        /// The policy, e.g. '5m:1d 1h:7d 1d:30d 1mo:1y; tz=Europe/Budapest'.
        expr: String,
        /// How long to simulate (`30d`, `12w`, `6mo`, `1y`; `m` is
        /// minutes). Default: until the count settles (a year with a `*`
        /// tier).
        #[arg(long)]
        simulate: Option<String>,
        /// `myfs:/path`: evaluate the policy over that directory's
        /// snapshots, as if it were the directory's policy, and list what
        /// it would expire.
        #[arg(long)]
        against: Option<FsPath>,
        /// The raw `snapshot.policy.check` result.
        #[arg(long)]
        json: bool,
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
}

#[derive(Subcommand)]
enum QuotaCommand {
    /// Show the current cap and used logical bytes.
    Get {
        target: WholeFs,
        #[arg(long)]
        state_dir: Option<PathBuf>,
        /// A directory (absolute path inside the filesystem) whose own
        /// subtree cap and usage to show, instead of the filesystem's.
        #[arg(long)]
        subtree: Option<String>,
    },
    /// Set the cap (`10G`, `unlimited`, or `0` to clear).
    Set {
        target: WholeFs,
        /// Byte size (`10G`), or `unlimited`/`0` to clear the cap.
        size: String,
        #[arg(long)]
        state_dir: Option<PathBuf>,
        /// Cap one directory's subtree (absolute path inside the
        /// filesystem) instead of the whole filesystem. Enforced for
        /// views mounted at that directory.
        #[arg(long)]
        subtree: Option<String>,
    },
}

#[derive(Subcommand)]
enum PruneCommand {
    /// Validate a policy expression without writing it. Exit 2 on error.
    Check {
        /// The policy, e.g. 'age(90d)' or 'lru(high=85%, low=70%)'.
        expr: String,
    },
    /// Write a policy onto a directory (validated first).
    Set {
        /// A directory inside a mount.
        path: PathBuf,
        /// The policy expression.
        expr: String,
        /// Arm the policy for real deletion (otherwise dry-run).
        #[arg(long)]
        arm: bool,
    },
    /// Remove the arming token, leaving the policy in dry-run.
    Disarm { path: PathBuf },
    /// Delete the policy from a directory.
    Rm { path: PathBuf },
    /// Show the effective policy for a path and where it is inherited from.
    Show { path: PathBuf },
    /// List every marked prune root (via the daemon).
    Ls {
        target: WholeFs,
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Run one prune pass now (via the daemon).
    Run {
        target: WholeFs,
        #[arg(long)]
        state_dir: Option<PathBuf>,
        /// Restrict to the marked root governing this path.
        #[arg(long)]
        path: Option<String>,
        /// Evaluate and report without deleting.
        #[arg(long)]
        dry_run: bool,
    },
    /// Show the prune counters (via the daemon).
    Status {
        target: WholeFs,
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
}

#[derive(Subcommand)]
enum CacheCommand {
    Ls {
        target: WholeFs,
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    Stat {
        target: WholeFs,
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Drop clean LRU chunks from the local cache (pinned/dirty kept).
    #[command(visible_alias = "evict")]
    Prune {
        target: WholeFs,
        #[arg(long)]
        state_dir: Option<PathBuf>,
        /// Keep at most this many bytes used (e.g. `1G`, `512MiB`).
        /// Default `0` frees every clean chunk.
        #[arg(long, default_value = "0", value_parser = parse_byte_size)]
        target_bytes: u64,
    },
}

#[derive(Subcommand)]
enum LogCommand {
    Tail {
        target: WholeFs,
        #[arg(long)]
        state_dir: Option<PathBuf>,
        #[arg(long, default_value_t = 100)]
        lines: usize,
    },
}

#[derive(Subcommand)]
enum DebugCommand {
    /// `debug snap-refs myfs <id>` — the id is a separate positional
    /// since a snapshot id is never path-shaped.
    SnapRefs {
        target: WholeFs,
        id: String,
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
}

#[derive(Subcommand)]
enum FsCommand {
    /// Create a filesystem at `--s3` and register it as NAME (no views yet:
    /// `mount NAME` adds those). Refused when a filesystem already exists
    /// there (`mount NAME MOUNTPOINT --s3 URL` registers an existing one).
    /// NAME is one path component with no `:`; a NAME registered at another
    /// URL is repointed only while its state dir is not in use (no replica,
    /// no daemon) — `export NAME` first otherwise.
    Create {
        name: String,
        #[arg(long)]
        s3: String,
        /// Chunk size in bytes (power of two, 1-64 MiB).
        #[arg(long, default_value_t = constellation_fs_core::DEFAULT_CHUNK_SIZE)]
        chunk_size: u32,
        /// Root compression setting (raw, zstd, zstd:LEVEL).
        #[arg(long, default_value = "zstd:3")]
        compression: String,
        /// Protect content and filename-bearing metadata with a passphrase.
        #[arg(long)]
        e2e: bool,
        /// Optional logical size cap (e.g. 10G). Unbounded when omitted.
        #[arg(long, value_parser = parse_byte_size)]
        max_size: Option<u64>,
        /// Acknowledgement policy of the filesystem (plan 30 §M9), for
        /// every mount and every lease tenure: "local" (default; a
        /// mutation is acknowledged once journaled by its sequencer, and
        /// held by a backup peer within the RTT budget when there is one)
        /// or "s3" (every acknowledgement waits for the record to land in
        /// the shared log; a silent holder is taken over fast). Fixed at
        /// creation. `CONSTELLATION_ACK` supplies the default.
        #[arg(long)]
        ack_policy: Option<String>,
        /// Plan 30 §M10: how many write-eligible nodes a continuation
        /// epoch may form without (`f`, default 0: every node must be a
        /// member). With f > 0 an S3 takeover needs f other nodes'
        /// heartbeat promises.
        #[arg(long, default_value_t = 0)]
        epoch_slack: u32,
    },
    /// Change a filesystem setting stored in `meta.json`.
    Set {
        #[command(subcommand)]
        setting: FsSetting,
    },
    /// Change an E2E filesystem's passphrase without re-encrypting data.
    Passwd {
        target: WholeFs,
        #[arg(long)]
        s3: Option<String>,
    },
    /// Repair: write `gc/condemned.json`, the list of chunks GC is about to
    /// delete, for a filesystem that has lost it. NOT NEEDED with this
    /// version: it deletes no chunk, and every node writes the object itself
    /// when it starts. STOP EVERY NODE FIRST (every mount, `serve` and
    /// `gc run`, on every host): a GC round that is still running could go on
    /// deleting chunks the new, empty list does not name, which loses data.
    /// Refused when the object exists, while any lease lasts, and for a lease
    /// TTL after a node's last heartbeat; a node that is suspended or cut off
    /// is not noticed. Takes one lease TTL.
    RestoreGcPointer {
        target: WholeFs,
        #[arg(long)]
        s3: Option<String>,
    },
    /// List every registered filesystem and its views.
    List,
}

#[derive(Subcommand)]
enum FsSetting {
    /// Plan 30 §M10: set `epoch_slack` (`f`). Refused when `f` is at
    /// least the write-eligible roster size; warns when `f > N − 2` (a
    /// single crashed holder then blocks TTL failover until it returns):
    /// with few nodes leave it at 0.
    /// Mounted nodes pick it up within a minute; a node still on the old
    /// value keeps advertising it in its heartbeat, and a taker honours
    /// the largest advertised.
    EpochSlack {
        target: WholeFs,
        slack: u32,
        #[arg(long)]
        s3: Option<String>,
    },
}

/// `kept-aside --settled`.
async fn settle_kept_aside(
    dir: &Path,
    ids: &[String],
    only_copy: bool,
    to: Option<&Path>,
    saved: Option<&str>,
) -> Result<()> {
    let removed = match (to, saved) {
        (Some(to), _) if to == Path::new("-") => {
            let client = control::connect(dir).await?;
            settled::send(&client, ids, only_copy, &mut std::io::stdout().lock()).await?;
            eprintln!(
                "Nothing is removed yet. Run `sha256sum` on the file that has the archive now, and \
                 give what it prints with --saved instead of --to"
            );
            return Ok(());
        }
        (Some(to), _) => {
            let file = NewFile::create(to, dir)?;
            let client = control::connect(dir).await?;
            let (file, removed) =
                settled::settle(&client, ids, only_copy, file, |_| Ok(())).await?;
            println!("{}", file.display());
            removed
        }
        (None, Some(saved)) => {
            let client = control::connect(dir).await?;
            settled::settle_saved(&client, ids, only_copy, saved).await?
        }
        (None, None) => bail!("--settled needs --to or --saved"),
    };
    println!("{removed}");
    Ok(())
}

/// Write an export to `to`, which this creates: an existing file is refused.
/// A file not written to its end is removed again.
async fn export_kept_aside(
    dir: &std::path::Path,
    params: api::KeptAsideExportParams,
    to: &std::path::Path,
) -> Result<()> {
    use std::io::Write;
    let client = control::connect(dir).await?;
    let mut chunks = client
        .call_chunks::<cm::NodeKeptAsideExport>(params)
        .await
        .map_err(|e| anyhow::anyhow!("{}", e.message))?;
    let mut out = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(to)
        .with_context(|| format!("creating {}", to.display()))?;
    let written = async {
        while let Some(chunk) = futures::StreamExt::next(&mut chunks).await {
            out.write_all(&chunk.map_err(|e| anyhow::anyhow!("{}", e.message))?)?;
        }
        out.sync_all()?;
        anyhow::Ok(())
    }
    .await;
    if written.is_err() {
        drop(out);
        if let Err(error) = std::fs::remove_file(to) {
            eprintln!("{} is incomplete and stays: {error}", to.display());
        }
    }
    written
}

/// Shared boilerplate for the many control commands that take
/// `TARGET [--state-dir DIR]`: load the registry, resolve `target`
/// against it, then resolve the effective state dir (explicit wins,
/// else the registry, else an error naming what's missing).
fn resolve_target(
    target: &impl RawTarget,
    state_dir: Option<PathBuf>,
) -> Result<(target::Target, PathBuf)> {
    let t = resolve(target)?;
    let dir = target::state_dir(state_dir, &t)?;
    Ok((t, dir))
}

/// The filesystem manager (plan 31 §4) every `fs` command, `doctor`,
/// `export`, `mount`'s registration and every `NAME[:path]` go through:
/// this host's registry and E2E pins, `meta.json` reads waiting as long as
/// the store's default.
fn manager() -> &'static Manager {
    static MANAGER: std::sync::OnceLock<Manager> = std::sync::OnceLock::new();
    MANAGER.get_or_init(Manager::native)
}

/// A manager refusal as the CLI reports it: its message.
fn refusal(e: constellation_control::proto::ControlError) -> anyhow::Error {
    anyhow::anyhow!(e.message)
}

/// `raw` (`myfs`, `myfs:/data`, `/data`) against the registry.
fn resolve(target: &impl RawTarget) -> Result<target::Target> {
    manager().resolve(target.raw()).map_err(refusal)
}

fn passphrase(env: &str, prompt: &str) -> Result<Zeroizing<String>> {
    if let Ok(value) = std::env::var(env) {
        if value.is_empty() {
            bail!("{env} must not be empty");
        }
        return Ok(Zeroizing::new(value));
    }
    let value = rpassword::prompt_password(prompt)?;
    if value.is_empty() {
        bail!("passphrase must not be empty");
    }
    Ok(Zeroizing::new(value))
}

/// `allow_other` needs `user_allow_other` in `/etc/fuse.conf` for a
/// non-root user; without it the FUSE mount fails deep in the daemon with
/// no useful message. Check it up front so the error is actionable and
/// reaches the caller's terminal. Root is exempt (the kernel allows it).
fn ensure_allow_other_supported(enabled: bool) -> Result<()> {
    if !enabled {
        return Ok(());
    }
    if constellation_platform::native().process.effective_ids().0 == 0 {
        return Ok(());
    }
    let enabled_in_conf = std::fs::read_to_string("/etc/fuse.conf")
        .unwrap_or_default()
        .lines()
        .any(|line| {
            let code = line.split('#').next().unwrap_or("").trim();
            code == "user_allow_other"
        });
    if !enabled_in_conf {
        bail!(
            "--allow-other requires `user_allow_other` in /etc/fuse.conf. \
             Add or uncomment that line (as root) in /etc/fuse.conf, or run the mount as root."
        );
    }
    Ok(())
}

/// Is a daemon already serving this state dir? A `Ping` answered within
/// the control timeout means yes — a new `mount` will attach to it rather
/// than unlock the keyring itself, so it needs no passphrase. A bare
/// `connect` succeeding is not enough (campaign 6 B-1: a daemon the
/// kernel has killed keeps its listener while one thread is stuck on its
/// way out, and accepts connections it will never answer). Runs through
/// a throwaway runtime that is fully dropped before the caller forks.
fn daemon_socket_is_live(state_dir: &Path) -> bool {
    if constellation_control::transport::locate_socket(state_dir).is_none() {
        return false;
    }
    let Ok(rt) = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    else {
        return false;
    };
    let live = rt.block_on(control::ping(state_dir, daemon_lock::control_timeout()));
    drop(rt);
    match live {
        Ok(live) => live,
        Err(e) => {
            tracing::warn!(
                state_dir = %state_dir.display(),
                error = %e,
                "a daemon holds this state dir's control socket but does not answer; \
                 not attaching to it"
            );
            false
        }
    }
}

/// For an interactive E2E mount, prompt for the passphrase *before* the
/// daemon fork (the child has no terminal). Returns `None` — deferring to
/// the env var or an in-daemon prompt — when the env var is set (it
/// survives the fork) or the filesystem is not E2E. Reads `meta.json`
/// through a throwaway runtime that is fully dropped before the caller
/// forks, so no runtime threads leak into the daemon child.
/// Print the backend preflight's per-operation report (`fs create`,
/// `serve --create`); the manager refuses a backend whose required
/// operations failed (e.g. Backblaze B2 rejecting the conditional-write
/// headers) with the list.
fn print_preflight(checks: &[replicix_objcas::PreflightCheck]) {
    for c in checks {
        let status = match &c.outcome {
            Ok(()) => "ok".to_string(),
            Err(reason) if c.required => format!("FAILED: {reason}"),
            Err(reason) => format!("unavailable: {reason}"),
        };
        eprintln!("  {:.<40} {}", format!("{} ", c.name), status);
    }
}

/// `fs create`'s side of a create: the preflight report on stderr, and the
/// new E2E filesystem's passphrase (`CONSTELLATION_PASSPHRASE`, else a
/// prompt), asked only once the backend passed and before anything is
/// written, so an abort at the prompt leaves no orphan `meta.json`.
struct CliCreate;

impl manager::CreateHooks for CliCreate {
    fn preflight(&mut self, checks: &[replicix_objcas::PreflightCheck]) {
        print_preflight(checks);
    }

    fn passphrase(
        &mut self,
    ) -> std::result::Result<Zeroizing<String>, constellation_control::proto::ControlError> {
        passphrase("CONSTELLATION_PASSPHRASE", "New filesystem passphrase: ")
            .map_err(|e| constellation_control::proto::ControlError::failed(format!("{e:#}")))
    }
}

/// What [`check_fs_before_mount`] learned from `meta.json`.
struct MountCheck {
    /// Whether to prompt for a passphrase: `meta.json`'s `e2e`, already
    /// held against this machine's pin (see [`e2e_pin`]).
    e2e: bool,
    /// The S3 endpoint `meta.json` was read from (`None`: local backend).
    endpoint: Option<String>,
}

/// Read `meta.json` before the daemon forks, so a missing filesystem
/// fails here — on this terminal, explained by
/// [`backend::load_fs_explained`] (where the command looked, and whether
/// it reached the store the name was created on) — and so an interactive
/// E2E mount knows to prompt for the passphrase before the child loses
/// the terminal. A downgrade from, or change of, the E2E state this
/// machine pinned fails here too, before any prompt. The pin itself is
/// written by the daemon once the passphrase has opened the keyring. Runs
/// through a throwaway runtime that is fully dropped before the caller
/// forks, so no runtime threads leak into the daemon child.
fn check_fs_before_mount(
    s3: &str,
    registered_endpoint: Option<&str>,
    pin: &e2e_pin::PinTarget,
) -> Result<MountCheck> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let check = rt.block_on(async {
        let (backend, info) = backend::open_backend_described(s3).await?;
        let meta = backend::load_fs_explained(&backend, &info, registered_endpoint).await?;
        e2e_pin::check(pin, &meta)?;
        anyhow::Ok(MountCheck {
            e2e: meta.e2e,
            endpoint: info.endpoint().map(str::to_string),
        })
    })?;
    drop(rt);
    Ok(check)
}

/// Remember the endpoint a name's `meta.json` was read from (best effort:
/// diagnostics only, see `FsEntry::endpoint`).
fn remember_endpoint(name: &str, endpoint: &str) {
    manager().remember_endpoint(name, endpoint);
}

/// Drops iroh's `could not close last open path` event and nothing else.
///
/// iroh logs it at ERROR when its own path bookkeeping lists a second IP path
/// that noq has already abandoned: noq refuses the close and the connection
/// keeps its remaining path, so it is benign (vendor/ISSUE-iroh.md). The
/// event has no target of its own, so it is matched by module and message;
/// every other event of that module (`Opening path failed`, ...) is kept.
///
/// This is a per-layer filter, not a layer. A layer registered next to the
/// output layer is consulted for every callsite and, with no level hint of
/// its own, keeps every callsite on (spans included) whatever `RUST_LOG`
/// says; each of iroh's and noq's per-packet spans was then built and torn
/// down in the registry and thrown away by the output layer's filter, 15-21
/// percent of the daemon's CPU on the P2P chunk path. As a filter it joins
/// the output layer's `EnvFilter` (see [`log_stack`]) and only matters for
/// the events that filter already let through.
struct IrohNoise {
    /// Off when `RUST_LOG` names the module itself.
    active: bool,
}

const IROH_NOISE_TARGET: &str = "iroh::socket::remote_map::remote_state";
const IROH_NOISE_MESSAGE: &str = "could not close last open path";

impl<S: tracing::Subscriber> tracing_subscriber::layer::Filter<S> for IrohNoise {
    fn enabled(
        &self,
        _meta: &tracing::Metadata<'_>,
        _cx: &tracing_subscriber::layer::Context<'_, S>,
    ) -> bool {
        true
    }

    /// Never decides a callsite on its own: the `EnvFilter` it is paired
    /// with does. Only the suppressed module's events answer `sometimes`:
    /// `event_enabled` may only veto an event whose callsite is asked again
    /// through `enabled` (which resets the per-thread filter state), and
    /// `sometimes` anywhere else would re-ask for every span and event.
    fn callsite_enabled(
        &self,
        meta: &'static tracing::Metadata<'static>,
    ) -> tracing::subscriber::Interest {
        if self.active && meta.is_event() && meta.target() == IROH_NOISE_TARGET {
            tracing::subscriber::Interest::sometimes()
        } else {
            tracing::subscriber::Interest::always()
        }
    }

    /// No cap of its own; `None` would drop the paired filter's cap too.
    fn max_level_hint(&self) -> Option<tracing::level_filters::LevelFilter> {
        Some(tracing::level_filters::LevelFilter::TRACE)
    }

    fn event_enabled(
        &self,
        event: &tracing::Event<'_>,
        _cx: &tracing_subscriber::layer::Context<'_, S>,
    ) -> bool {
        if !self.active || event.metadata().target() != IROH_NOISE_TARGET {
            return true;
        }
        struct Message(bool);
        impl tracing::field::Visit for Message {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                if field.name() == "message" {
                    self.0 = format!("{value:?}") == IROH_NOISE_MESSAGE;
                }
            }
        }
        let mut m = Message(false);
        event.record(&mut m);
        !m.0
    }
}

/// The daemon's log stack: `layer` writes the events `filter` and the
/// `IrohNoise` suppression (when `drop_iroh_noise`) let through. One filter
/// on the one layer, so a callsite `filter` disables stays disabled for the
/// whole subscriber.
fn log_stack<L>(
    layer: L,
    filter: tracing_subscriber::EnvFilter,
    drop_iroh_noise: bool,
) -> impl tracing::Subscriber + Send + Sync
where
    L: tracing_subscriber::Layer<tracing_subscriber::Registry> + Send + Sync + 'static,
{
    use tracing_subscriber::filter::FilterExt;
    use tracing_subscriber::layer::SubscriberExt;
    tracing_subscriber::registry().with(layer.with_filter(filter.and(IrohNoise {
        active: drop_iroh_noise,
    })))
}

/// Start the daemon's non-blocking log writer (plan 44): from here on a
/// log line is queued and the thread that logged it carries on; one writer
/// thread (`cst-log-writer`) writes the queue to stderr (`daemon.log`, a
/// harness `mount.log`, a container's pipe).
///
/// Called by every daemon — `mount` (`--foreground` and the daemonized
/// child), `serve`, a resumed `daemon --resume-from` — at its top, and for
/// the daemonizer **after** its fork: the fork copies only the calling
/// thread, so a writer thread started earlier would be dead in the child.
/// A short-lived command never calls it: its stderr stays in step with its
/// own `eprintln!` output, written by the thread that logs. Idempotent.
///
/// Also installs what keeps the tail of the log when the process ends on
/// purpose: a panic's message goes through the queue (in order, without
/// waiting for the sink), and an `atexit` hook flushes it with a bound
/// (`exit(3)` runs it, so every `std::process::exit` and a return from
/// `main` are covered; the handover's `exec` and the authority driver's
/// abort flush on their own paths).
pub(crate) fn start_daemon_logging(buffer: &log_buffer::LogBuffer) {
    /// An exit is not on a latency path, but the second-signal exit
    /// promises to be prompt and a container restart waits for it.
    const EXIT_FLUSH: std::time::Duration = std::time::Duration::from_secs(1);
    extern "C" fn flush_at_exit() {
        let _ = std::panic::catch_unwind(|| log_buffer::flush_process(EXIT_FLUSH));
    }
    static ATEXIT: std::sync::Once = std::sync::Once::new();

    log_buffer::set_process(buffer);
    let config = log_buffer::QueueConfig::from_env();
    let warning = config.warning.clone();
    if let Err(error) = buffer.start(config, Box::new(log_buffer::StderrSink)) {
        // No thread to write with: every line is written by the thread that
        // logs it, as before.
        tracing::warn!(%error, "could not start the log writer thread; logging stays synchronous");
    }
    // A handover's old image may have carried its unwritten log over: it goes
    // to the sink before anything this image logs.
    handover::adopt_log_tail_from_env();
    log_buffer::install_panic_hook();
    ATEXIT.call_once(|| {
        // SAFETY: registers a handler that only reads the process's
        // buffer; `atexit` returns nonzero only when out of memory, which
        // costs the exit flush, not correctness.
        unsafe { libc::atexit(flush_at_exit) };
    });
    if let Some(warning) = warning {
        tracing::warn!("{warning}");
    }
}

/// A command that is a daemon from its first log line and never forks starts
/// the writer before any line is logged: a line written synchronously by the
/// main thread would wait for a stalled sink, and for a resumed daemon
/// (`daemon --resume-from`, the new image of a handover: the same process)
/// that wait is inside the application-visible gap (an `upgrade-under-load`
/// under a 6 s sink stall showed a 6.6 s gap). `mount` forks later and starts
/// its writer after the fork.
fn daemon_from_the_first_line(command: &Command) -> bool {
    matches!(
        command,
        Command::Serve { .. }
            | Command::Daemon {
                resume_from: Some(_),
                ..
            }
    )
}

fn main() -> std::process::ExitCode {
    constellation_store_s3::adapters::install();
    match run() {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => exit_with_error(&error),
    }
}

/// What std's `main` does for an `Err` (`Error: {error:?}`, exit status 1),
/// except in a daemon: its stderr may be a stalled sink, and the print would
/// wait for it before `exit`'s bounded flush could run. There the error goes
/// through the queue and the process leaves after a flush that is bounded.
fn exit_with_error(error: &anyhow::Error) -> std::process::ExitCode {
    // Past `RUST_LOG`'s filter, like a panic's message.
    if log_buffer::queue_last_words(&format!("Error: {error:?}")) {
        log_buffer::flush_process(std::time::Duration::from_secs(1));
    } else {
        eprintln!("Error: {error:?}");
    }
    std::process::ExitCode::FAILURE
}

fn run() -> Result<()> {
    let log_buffer = log_buffer::LogBuffer::default();
    let log_writer = log_buffer.clone();
    // aws_config logs the loaded credentials (access key id included) at
    // INFO on every command: keep it at WARN even under an explicit
    // `RUST_LOG=info` or `debug`, unless RUST_LOG names aws_config itself.
    let rust_log = std::env::var("RUST_LOG").unwrap_or_default();
    let mut filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    if !rust_log.contains("aws_config") {
        filter = filter.add_directive("aws_config=warn".parse().expect("static directive"));
    }
    // The one iroh line that is benign noise at ERROR (see `IrohNoise`) is
    // dropped unless RUST_LOG names its module.
    {
        use tracing_subscriber::util::SubscriberInitExt;
        log_stack(
            tracing_subscriber::fmt::layer().with_writer(log_writer),
            filter,
            !rust_log.contains("remote_state"),
        )
        .init();
    }
    let cli = Cli::parse();
    // (See [`daemon_from_the_first_line`].)
    if daemon_from_the_first_line(&cli.command) {
        start_daemon_logging(&log_buffer);
    }
    let threads = parallelism::thread_plan();
    tracing::info!(
        cpus = threads.cpus,
        fuse_threads = threads.fuse,
        tokio_threads = threads.tokio,
        blocking_threads = threads.blocking,
        "selected host-aware thread plan"
    );
    // `mount` builds its own tokio runtime *after* `daemonize::fork_if_needed`
    // decides whether to fork (plan 21, step 5): forking after a
    // multi-thread runtime's worker threads exist would hand the
    // daemonized child a corpse runtime (the calling thread survives
    // `fork()`, but its other worker threads do not), so every
    // `block_on`/`spawn` in the child would hang forever waiting for
    // work no thread is left to poll. Every other command is unaffected
    // by that constraint and shares one runtime built below as before.
    if let Command::Mount {
        target,
        mountpoint,
        s3,
        state_dir,
        foreground,
        cache_size,
        allow_other,
        fs_name,
        fsync_mode,
        fsync_timeout,
        cto,
        locks,
        write_mode,
        read_only_member,
        atime,
        cache_verify,
        fuse_transport,
        fuse_uring_queue_depth,
        rw,
        clone_name,
        ephemeral,
        confine_links,
        web_ui,
    } = cli.command
    {
        return cmd_mount(
            threads,
            MountArgs {
                target: target.0,
                mountpoint,
                s3,
                state_dir,
                foreground,
                cache_size,
                allow_other,
                fs_name,
                fsync_mode,
                fsync_timeout,
                cto,
                locks,
                write_mode,
                read_only_member,
                atime,
                cache_verify,
                fuse_transport,
                fuse_uring_queue_depth,
                rw,
                clone_name,
                ephemeral,
                confine_links,
                web_ui,
            },
            log_buffer,
        );
    }

    // Like `mount`, `serve` builds its own runtime.
    if let Command::Serve {
        s3,
        state_dir,
        control_socket,
        create,
        chunk_size,
        compression,
        e2e,
        cache_size,
        write_mode,
        handoff_socket,
        await_unlock,
    } = cli.command
    {
        return serve::cmd_serve(
            threads,
            serve::ServeArgs {
                s3,
                state_dir,
                control_socket,
                create,
                chunk_size,
                compression,
                e2e,
                cache_size,
                write_mode,
                handoff_socket,
                await_unlock,
            },
            log_buffer,
        );
    }

    // Plan 31 C4b: the new image of an upgraded daemon (builds its own
    // runtime, like `mount`), and the preflight's probe.
    if let Command::Daemon {
        resume_from,
        handover_abi,
        fuse_transports,
        ..
    } = &cli.command
    {
        if *handover_abi {
            println!("{}", handover::handover_abi());
            return Ok(());
        }
        if *fuse_transports {
            println!("dev_fuse");
            if constellation_frontend_fuse::URING_BUILT {
                println!("uring");
            }
            return Ok(());
        }
        if let Some(fd) = *resume_from {
            return handover::resume_main(fd, threads, log_buffer);
        }
    }

    // No `tokio::task::LocalSet` on this runtime: the engine's store writes
    // from async tasks use `block_in_place` (`store_io`), which panics
    // under one.
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(threads.tokio)
        .max_blocking_threads(threads.blocking)
        .enable_all()
        .build()?;

    match cli.command {
        Command::Fs {
            command:
                FsCommand::Create {
                    name,
                    s3,
                    chunk_size,
                    compression,
                    e2e,
                    max_size,
                    ack_policy,
                    epoch_slack,
                },
        } => {
            let req = manager::CreateRequest {
                name: Some(name.clone()),
                chunk_size: Some(chunk_size),
                compression: Some(compression),
                e2e,
                max_size,
                ack_policy,
                epoch_slack,
                ..manager::CreateRequest::new(s3.clone(), manager::Existing::Refuse)
            };
            let created = rt
                .block_on(manager().create(req, &mut CliCreate))
                .map_err(refusal)?;
            let meta = &created.meta;
            println!("created filesystem {} at {s3}", meta.uuid);
            println!("  name:        {name}");
            println!("  chunk_size:  {chunk_size}");
            println!("  compression: {}", created.compression);
            println!("  e2e:         {e2e}");
            if let Some(cap) = meta.max_logical_bytes {
                println!("  max_size:    {cap}");
            }
            if let Some(p) = &meta.ack_policy {
                println!("  ack_policy:  {p}");
            }
            if epoch_slack > 0 {
                println!("  epoch_slack: {epoch_slack}");
            }
            Ok(())
        }
        Command::Fs {
            command:
                FsCommand::Set {
                    setting: FsSetting::EpochSlack { target, slack, s3 },
                },
        } => {
            let t = resolve(&target)?;
            let s3 = target::s3_url(s3, &t)?;
            let backend = rt
                .block_on(backend::open_backend(&s3))
                .context("opening backend")?;
            let store = ChunkStore::new(backend.clone());
            if slack > 0 {
                let ttl = crate::lease::lease_ttl_ms();
                constellation_store_s3::PromiseConfig::from_env(ttl)
                    .validate(ttl)
                    .map_err(|why| anyhow::anyhow!("epoch-slack {slack}: {why}"))?;
            }
            let roster = rt
                .block_on(constellation_store_s3::write_eligible_roster(
                    backend.clone(),
                ))
                .context("reading the write-eligible roster")?;
            use constellation_store_s3::heartbeat::{check_epoch_slack, SlackFit};
            match check_epoch_slack(slack, roster.len()) {
                // No node enrolled yet (set before the first mount): the
                // roster decides nothing (formation applies the quorum).
                _ if roster.is_empty() => {}
                SlackFit::Invalid => bail!(
                    "epoch-slack {slack} leaves no member out of a {}-node write-eligible roster",
                    roster.len()
                ),
                SlackFit::NoTtlFailover => eprintln!(
                    "warning: epoch-slack {slack} > N - 2 (N = {}): an S3 takeover needs {slack} \
                     other live nodes' promises, so one crashed holder blocks TTL failover \
                     until it returns (seal-based and ack=s3 failover are unaffected). With few \
                     nodes leave it at 0",
                    roster.len()
                ),
                SlackFit::Ok => {}
            }
            let previous = rt
                .block_on(store.set_epoch_slack(slack))
                .context("updating meta.json")?;
            println!("epoch_slack: {previous} -> {slack}");
            if slack < previous {
                println!(
                    "  nodes still on {previous} keep advertising it until they adopt {slack}; \
                     takeovers honour the largest advertised meanwhile"
                );
            }
            Ok(())
        }
        Command::Fs {
            command: FsCommand::RestoreGcPointer { target, s3 },
        } => {
            let t = resolve(&target)?;
            let s3 = target::s3_url(s3, &t)?;
            eprintln!("this takes one lease TTL");
            let grace_ms = rt.block_on(async {
                let backend = backend::open_backend(&s3).await?;
                let chunks = ChunkStore::new(backend.clone());
                chunks.load_fs().await?;
                let mode = lease_mode(&chunks).await?;
                gc::restore_condemned_pointer(backend, mode).await
            })?;
            println!(
                "gc/condemned.json written, with a grace of {grace_ms} ms; the nodes can be \
                 started again"
            );
            Ok(())
        }
        Command::Fs {
            command: FsCommand::Passwd { target, s3 },
        } => {
            let t = resolve(&target)?;
            let s3 = target::s3_url(s3, &t)?;
            let req = manager::PasswdRequest {
                pin: e2e_pin::PinTarget::for_target(&t, &s3),
                url: s3,
                credentials: None,
            };
            // Asked only once the filesystem is known to be E2E.
            let mut secrets = || {
                let ask = |env, prompt| {
                    passphrase(env, prompt).map_err(|e| {
                        constellation_control::proto::ControlError::failed(format!("{e:#}"))
                    })
                };
                Ok((
                    ask("CONSTELLATION_PASSPHRASE", "Current passphrase: ")?,
                    ask(
                        "CONSTELLATION_NEW_PASSPHRASE",
                        "New filesystem passphrase: ",
                    )?,
                ))
            };
            let outcome = rt
                .block_on(manager().passwd(req, &mut secrets))
                .map_err(refusal)?;
            if let Some(warning) = outcome.warning {
                eprintln!("warning: {warning}");
            }
            println!(
                "passphrase changed; data-encryption keys were not rotated \
                 and mounted nodes need no remount"
            );
            Ok(())
        }
        Command::Fs {
            command: FsCommand::List,
        } => cmd_fs_list(&rt),
        Command::ZombieReaper {
            parent,
            state_dir,
            restart,
        } => daemon_lock::run_reaper(parent, &state_dir, restart),
        Command::Daemon {
            target,
            state_dir,
            upgrade,
            binary,
            timeout_s,
            ..
        } => {
            if !upgrade {
                bail!("nothing to do: `constellation daemon --upgrade <TARGET>`");
            }
            let dir = match (target, state_dir) {
                (Some(target), state_dir) => resolve_target(&target, state_dir)?.1,
                (None, Some(dir)) => dir,
                (None, None) => bail!("TARGET (a registered filesystem name) or --state-dir"),
            };
            let done = rt.block_on(cmd_daemon_upgrade(
                &dir,
                binary,
                std::time::Duration::from_secs(timeout_s),
            ))?;
            println!("{done}");
            Ok(())
        }
        Command::Doctor { target, s3 } => {
            let t = resolve(&target)?;
            let s3 = target::s3_url(s3, &t)?;
            let report = rt.block_on(manager().doctor(&s3, None)).map_err(refusal)?;
            println!("backend ........................... {}", report.backend);
            let caps = report.capabilities.map_err(anyhow::Error::msg)?;
            let yn = |b: bool| if b { "ok" } else { "MISSING" };
            println!(
                "create-if-absent (If-None-Match) ... {}",
                yn(caps.create_if_absent)
            );
            println!("etag CAS (If-Match) ............... {}", yn(caps.etag_cas));
            if !caps.create_if_absent {
                bail!("backend lacks create-if-absent; unusable as a constellation backend");
            }
            if !caps.etag_cas {
                println!(
                    "note: etag CAS unavailable; single-node mounts work (leases degrade to \
                     create-only, single-writer assumed), but lease renew/takeover — and \
                     therefore multi-node mounts — need If-Match"
                );
            }
            // Plan 30 §M4 items 1 and 4: what each CAS edge answers, and
            // bucket versioning.
            let cas = report
                .cas
                .context("the CAS probes did not run")?
                .map_err(anyhow::Error::msg)?;
            doctor::print_cas_report(&cas)?;
            print!("filesystem at prefix .............. ");
            match report
                .filesystem
                .context("the filesystem check did not run")?
            {
                manager::FsState::Missing(found) => {
                    println!("none — {found} (run `constellation fs create`)")
                }
                manager::FsState::Present {
                    uuid,
                    format_version,
                } => println!("ok ({uuid}, format v{format_version})"),
                manager::FsState::Unreadable(e) => bail!(e),
            }
            if let Some(pointer) = report.gc_pointer {
                println!(
                    "gc/condemned.json ................. {}",
                    pointer.map_or_else(|e| format!("NOT READABLE: {e}"), |()| "ok".into())
                );
            }
            Ok(())
        }
        Command::KeptAside {
            target,
            state_dir,
            export,
            settled,
            to,
            saved,
            only_copy,
            ino,
        } => {
            let (_, dir) = resolve_target(&target, state_dir)?;
            if !settled.is_empty() {
                let to = to.as_deref();
                let settle = settle_kept_aside(&dir, &settled, only_copy, to, saved.as_deref());
                return rt.block_on(settle);
            }
            match export.zip(to) {
                None => ctl::<cm::NodeKeptAside>(&rt, &dir, Default::default(), |l| {
                    if l.not_yet_judged > 0 {
                        eprintln!(
                            "{} more wait: this node has not read the log far enough to tell \
                             whether they are in it",
                            l.not_yet_judged
                        );
                    }
                    print_json(&l.entries)
                }),
                Some((id, to)) => {
                    let params = api::KeptAsideExportParams { id, ino };
                    rt.block_on(export_kept_aside(&dir, params, &to))
                }
            }
        }
        Command::Status {
            target,
            s3,
            state_dir,
        } => {
            if let Some(s3) = s3 {
                let (backend, info) = rt
                    .block_on(backend::open_backend_described(&s3))
                    .context("opening backend")?;
                let meta = rt.block_on(backend::load_fs_explained(&backend, &info, None))?;
                println!("{}", serde_json::to_string_pretty(&meta)?);
                return Ok(());
            }
            let target =
                target.context("TARGET (a registered filesystem name) or --s3 is required")?;
            let (_, dir) = resolve_target(&target, state_dir)?;
            // Bounded: a daemon the kernel has killed but that still holds
            // its listener (campaign 6 B-1) must not park `status` forever.
            let s = rt.block_on(control::call_bounded::<cm::NodeStatus>(
                &dir,
                Default::default(),
                daemon_lock::control_timeout(),
            ))?;
            print_json(&s)?;
            // The human blocks go to stderr: stdout stays the JSON that
            // scripts and the harness parse.
            for line in render_status_head(&s) {
                eprintln!("{line}");
            }
            if let Some(error) = &s.spool.last_ship_error {
                eprintln!("the last sync failed: {error}");
            }
            for line in restart::lost_views(&dir) {
                eprintln!("{line}");
            }
            if let Some(line) = render_waiting_for_group(&s.lease) {
                eprintln!("{line}");
            }
            for line in render_heard_unanswering(s.node_id, &s.p2p) {
                eprintln!("{line}");
            }
            if let Some(line) = render_removal_wait(&s.ack) {
                eprintln!("{line}");
            }
            if let Some(why) = &s.epoch.writes_stopped {
                eprintln!("no writes on this node: {why}");
            }
            if let Some(node) = s.epoch.close_waits_for {
                eprintln!(
                    "S3 is back, but the continuation epoch, which carries node {node}'s lease, is not closed: \
                     start each of its members that is down and read their status (the one that says \
                     `no writes on this node` is the cause); keep every node and its data folder"
                );
            }
            for line in render_waiting_generations(&s.delegation) {
                eprintln!("{line}");
            }
            for line in render_waiting_ends(&s.held) {
                eprintln!("{line}");
            }
            for line in render_sticky(&s.delegation.sticky) {
                eprintln!("{line}");
            }
            eprint!(
                "{}",
                sched_cli::render_node_summary(&s.snapsched, &s.snapacct)
            );
            Ok(())
        }
        Command::Pin { target, state_dir } => {
            let (t, dir) = resolve_target(&target, state_dir)?;
            let path = target::effective_path(&t);
            ctl::<cm::PinAdd>(&rt, &dir, api::PathParams { path }, print_ack)
        }
        Command::Unpin { target, state_dir } => {
            let (t, dir) = resolve_target(&target, state_dir)?;
            let path = target::effective_path(&t);
            ctl::<cm::PinRemove>(&rt, &dir, api::PathParams { path }, print_ack)
        }
        Command::Pins { target, state_dir } => {
            let (_, dir) = resolve_target(&target, state_dir)?;
            ctl::<cm::PinList>(&rt, &dir, Default::default(), |l| {
                print_list(&l.pins, "no pinned subtrees")
            })
        }
        Command::Offline {
            target,
            state_dir,
            ro,
        } => {
            let (t, dir) = resolve_target(&target, state_dir)?;
            let path = target::effective_path(&t);
            ctl::<cm::DesignationOffline>(
                &rt,
                &dir,
                api::OfflineParams {
                    path,
                    read_only: ro,
                },
                print_ack,
            )
        }
        Command::Online { target, state_dir } => {
            let (t, dir) = resolve_target(&target, state_dir)?;
            let path = target::effective_path(&t);
            ctl::<cm::DesignationOnline>(&rt, &dir, api::PathParams { path }, print_ack)
        }
        Command::Designations { target, state_dir } => {
            let (_, dir) = resolve_target(&target, state_dir)?;
            ctl::<cm::DesignationList>(&rt, &dir, Default::default(), |l| {
                print_list(&l.designations, "no active designations")
            })
        }
        Command::Delegate {
            target,
            state_dir,
            to,
            sticky,
        } => {
            let (t, dir) = resolve_target(&target, state_dir)?;
            let path = target::effective_path(&t);
            ctl::<cm::DesignationDelegate>(
                &rt,
                &dir,
                api::DelegateParams {
                    path,
                    node: to,
                    sticky,
                },
                print_ack,
            )
        }
        Command::Undelegate { target, state_dir } => {
            let (t, dir) = resolve_target(&target, state_dir)?;
            let path = target::effective_path(&t);
            ctl::<cm::DesignationUndelegate>(&rt, &dir, api::PathParams { path }, print_ack)
                .map_err(|e| e.context(UNDELEGATE_STICKY_HINT))
        }
        Command::Release {
            target,
            state_dir,
            dirs,
            wait,
        } => release_command(&rt, target, state_dir, dirs, wait),
        Command::Delegations { target, state_dir } => {
            let (_, dir) = resolve_target(&target, state_dir)?;
            ctl::<cm::DesignationListDelegations>(&rt, &dir, Default::default(), |l| {
                print_json(&l.delegations)
            })
        }
        Command::Reintegrate { target, state_dir } => {
            let (_, dir) = resolve_target(&target, state_dir)?;
            ctl::<cm::NodeReintegrate>(&rt, &dir, Default::default(), print_ack)
        }
        Command::Repair {
            command:
                RepairCommand::DropHeld {
                    target,
                    ino,
                    remote,
                    confirm,
                    writer_gone,
                    may_lose_other_changes,
                    state_dir,
                },
        } => {
            let (_, dir) = resolve_target(&target, state_dir)?;
            let params = api::DropHeldParams {
                ino,
                remote,
                at_unix: None,
                confirm,
                writers_gone: writer_gone,
                may_lose_other_changes,
            };
            drop_held(&rt, &dir, params)
        }
        Command::Repair {
            command:
                RepairCommand::Abandon {
                    target,
                    epoch,
                    gen,
                    node,
                    force,
                    state_dir,
                },
        } => {
            let (_, dir) = resolve_target(&target, state_dir)?;
            eprintln!(
                "Once this is done, never start a node whose changes are given up with its data \
                 folder: it could bring them back over newer contents. Keep the folder, and mount \
                 that node with a new one."
            );
            ctl::<cm::RepairAbandon>(
                &rt,
                &dir,
                api::AbandonParams {
                    epoch,
                    gen,
                    node,
                    force,
                },
                print_ack,
            )
        }
        Command::Repair {
            command:
                RepairCommand::MountRecord {
                    target,
                    no_newer_directory: _,
                    s3,
                    state_dir,
                },
        } => {
            let t = resolve(&target)?;
            let s3 = target::s3_url(s3, &t)?;
            let dir = target::state_dir(state_dir, &t)?;
            let (node, record) = rt.block_on(async {
                let (store, info) = backend::open_backend_described(&s3).await?;
                constellation_engine::mount_record::reassert(store, &info, &dir).await
            })?;
            println!(
                "node {node}: the mount record is this directory's again (incarnation {}); mount it",
                record.incarnation
            );
            Ok(())
        }
        Command::Repair {
            command:
                RepairCommand::Designation {
                    target,
                    name,
                    set_aside,
                    s3,
                },
        } => {
            let t = resolve(&target)?;
            let s3 = target::s3_url(s3, &t)?;
            let said = rt.block_on(async {
                let (store, info) = backend::open_backend_described(&s3).await?;
                constellation_engine::designation::repair(store, &info, &name, set_aside).await
            })?;
            println!("{said}");
            Ok(())
        }
        Command::Leave {
            target,
            state_dir,
            node_id,
            force,
        } => {
            let (_, dir) = resolve_target(&target, state_dir)?;
            ctl::<cm::NodeLeave>(&rt, &dir, api::LeaveParams { node_id, force }, print_ack)
        }
        Command::WriteMode {
            target,
            mode,
            state_dir,
        } => {
            let mode: writeback::WriteMode = mode.parse().map_err(anyhow::Error::msg)?;
            let (_, dir) = resolve_target(&target, state_dir)?;
            ctl::<cm::NodeSetWriteMode>(
                &rt,
                &dir,
                api::SetWriteModeParams {
                    mode: mode.as_str().into(),
                },
                print_ack,
            )
        }
        Command::Lifecycle {
            target,
            event,
            deadline_ms,
            reachable,
            metered,
            state_dir,
        } => {
            let event = match event.as_str() {
                "foreground" => api::LifecycleEventSpec::Foreground,
                "background" => api::LifecycleEventSpec::Background,
                "low-power" => api::LifecycleEventSpec::LowPower,
                "suspending" | "suspend" => api::LifecycleEventSpec::Suspending {
                    deadline_in_ms: deadline_ms,
                },
                "resumed" | "resume" => api::LifecycleEventSpec::Resumed,
                "network" => api::LifecycleEventSpec::NetworkChanged { reachable, metered },
                other => bail!(
                    "unknown lifecycle event {other:?}: expected foreground, background, \
                     low-power, suspending, resumed or network"
                ),
            };
            let (_, dir) = resolve_target(&target, state_dir)?;
            ctl::<cm::NodeLifecycle>(&rt, &dir, api::LifecycleParams { event }, |report| {
                print_json(&report)
            })
        }
        Command::Quota { command } => match command {
            QuotaCommand::Get {
                target,
                state_dir,
                subtree,
            } => {
                let (_, dir) = resolve_target(&target, state_dir)?;
                ctl::<cm::QuotaGet>(
                    &rt,
                    &dir,
                    api::QuotaGetParams {
                        subtree,
                        cap_only: false,
                    },
                    print_quota,
                )
            }
            QuotaCommand::Set {
                target,
                size,
                state_dir,
                subtree,
            } => {
                let max_bytes = parse_quota_arg(&size)?;
                let (_, dir) = resolve_target(&target, state_dir)?;
                let params = api::SetQuotaParams { max_bytes, subtree };
                ctl::<cm::QuotaSet>(&rt, &dir, params, |_| {
                    match max_bytes {
                        Some(cap) => println!("quota set to {cap} bytes"),
                        None => println!("quota cleared (unlimited)"),
                    }
                    Ok(())
                })
            }
        },
        Command::Prune { command } => run_prune_command(&rt, command),
        Command::Inspect { target, state_dir } => {
            let (t, dir) = resolve_target(&target, state_dir)?;
            let path = target::effective_path(&t);
            ctl::<cm::BrowseInspect>(&rt, &dir, api::PathParams { path }, |e| print_json(&e))
        }
        Command::Cache { command } => match command {
            CacheCommand::Ls { target, state_dir } => {
                let (_, dir) = resolve_target(&target, state_dir)?;
                ctl::<cm::CacheList>(&rt, &dir, Default::default(), |l| print_json(&l.entries))
            }
            CacheCommand::Stat { target, state_dir } => {
                let (_, dir) = resolve_target(&target, state_dir)?;
                ctl::<cm::NodeStatus>(&rt, &dir, Default::default(), |s| print_json(&s))
            }
            CacheCommand::Prune {
                target,
                state_dir,
                target_bytes,
            } => {
                let (_, dir) = resolve_target(&target, state_dir)?;
                ctl::<cm::CachePrune>(&rt, &dir, api::CachePruneParams { target_bytes }, |r| {
                    println!("{}", r.detail);
                    Ok(())
                })
            }
        },
        Command::Log {
            command:
                LogCommand::Tail {
                    target,
                    state_dir,
                    lines,
                },
        } => {
            let (_, dir) = resolve_target(&target, state_dir)?;
            rt.block_on(async {
                use std::io::Write;
                let client = control::connect(&dir).await?;
                let mut chunks = client
                    .call_chunks::<cm::NodeLogsTail>(api::LogTailParams {
                        lines,
                        follow: false,
                    })
                    .await
                    .map_err(|e| anyhow::anyhow!("{}", e.message))?;
                let mut out = std::io::stdout().lock();
                while let Some(chunk) = futures::StreamExt::next(&mut chunks).await {
                    out.write_all(&chunk.map_err(|e| anyhow::anyhow!("{}", e.message))?)?;
                }
                out.flush()?;
                Ok(())
            })
        }
        Command::Snapshot { command } => {
            match command {
                SnapshotCommand::Create {
                    target,
                    hold,
                    held_by,
                    state_dir,
                } => {
                    let (t, dir) = resolve_target(&target, state_dir)?;
                    let selector = snapshot_selector(&t, "create")?;
                    ctl::<cm::SnapshotCreate>(
                        &rt,
                        &dir,
                        api::SnapshotCreateParams {
                            selector,
                            hold: api::Hold::flag(hold),
                            held_by,
                        },
                        |c| {
                            println!("{}", c.detail);
                            Ok(())
                        },
                    )
                }
                SnapshotCommand::Ls {
                    target,
                    columns,
                    sort,
                    parsable,
                    json,
                    auto,
                    manual,
                    orphaned,
                    state_dir,
                } => {
                    let (path, dir) = match (target, state_dir) {
                        (Some(target), state_dir) => match resolve_target(&target, state_dir)? {
                            (target::Target::Named { path, .. }, dir) => (path, dir),
                            (target::Target::Raw(raw), dir) => (Some(raw), dir),
                        },
                        (None, Some(dir)) => (None, dir),
                        (None, None) => {
                            bail!("TARGET (a registered filesystem name, `myfs[:/path]`) or --state-dir")
                        }
                    };
                    let columns = match columns {
                        Some(raw) => snapshot_cli::Column::parse_list(&raw)?,
                        None => snapshot_cli::DEFAULT_COLUMNS.to_vec(),
                    };
                    let sort = sort
                        .map(|raw| snapshot_cli::Column::parse(&raw))
                        .transpose()?;
                    let filter = match (auto, manual, orphaned) {
                        (true, _, _) => snapshot_cli::OriginFilter::Auto,
                        (_, true, _) => snapshot_cli::OriginFilter::Manual,
                        (_, _, true) => snapshot_cli::OriginFilter::Orphaned,
                        _ => snapshot_cli::OriginFilter::All,
                    };
                    // The whole subtree: `ls myfs:/projects` lists
                    // `/projects/web@…` too, and `/` lists everything.
                    // `snapshot.list`'s own `path` is an exact match.
                    let path = path.map(|p| format!("/{}", p.trim_matches('/')));
                    // Sizes are a request (under `auto` the first one
                    // builds the index): only when they are shown.
                    let sizes = snapshot_cli::wants_sizes(json, &columns, sort);
                    let params = api::SnapshotListParams { path: None, sizes };
                    let orphaned = if snapshot_cli::wants_orphans(filter, &columns, sort, json) {
                        let (set, warning) = snapshot_cli::orphans_or_degrade(
                            filter,
                            rt.block_on(control::call::<cm::SnapshotPolicyList>(
                                &dir,
                                Default::default(),
                            )),
                        )?;
                        if let Some(w) = warning {
                            eprintln!("{w}");
                        }
                        set
                    } else {
                        Default::default()
                    };
                    ctl::<cm::SnapshotList>(&rt, &dir, params, |l| {
                        let rows: Vec<_> = l
                            .snapshots
                            .into_iter()
                            .filter(|row| {
                                filter.keep(row, &orphaned)
                                    && path
                                        .as_deref()
                                        .is_none_or(|p| snapshot_cli::under(&row.path, p))
                            })
                            .collect();
                        if json {
                            print_json(&rows)
                        } else {
                            print!(
                                "{}",
                                snapshot_cli::render_table(
                                    &rows, &columns, sort, parsable, &orphaned
                                )
                            );
                            if !parsable {
                                let now = snapshot_cli::now_ms();
                                if let Some(footer) =
                                    snapshot_cli::size_footer(&rows, &columns, now)
                                {
                                    println!("{footer}");
                                }
                            }
                            Ok(())
                        }
                    })
                }
                SnapshotCommand::Space {
                    target,
                    verify,
                    json,
                    state_dir,
                } => {
                    let (path, dir) = match (target, state_dir) {
                        (Some(target), state_dir) => match resolve_target(&target, state_dir)? {
                            (target::Target::Named { path, .. }, dir) => (path, dir),
                            (target::Target::Raw(raw), dir) => (Some(raw), dir),
                        },
                        (None, Some(dir)) => (None, dir),
                        (None, None) => {
                            bail!("TARGET (a registered filesystem name, `myfs[:/path]`) or --state-dir")
                        }
                    };
                    rt.block_on(snapshot_cli::space(&dir, path, verify, json))
                }
                SnapshotCommand::Delete {
                    targets,
                    dry_run,
                    yes,
                    force,
                    state_dir,
                } => {
                    let (dir, selectors) = snapshot_targets(&targets, state_dir, "delete")?;
                    rt.block_on(snapshot_cli::delete(&dir, selectors, dry_run, yes, force))
                }
                SnapshotCommand::Hold {
                    targets,
                    by,
                    force,
                    state_dir,
                } => {
                    let (dir, selectors) = snapshot_targets(&targets, state_dir, "hold")?;
                    rt.block_on(snapshot_cli::hold(&dir, selectors, true, by, force))
                }
                SnapshotCommand::Release {
                    targets,
                    by,
                    force,
                    state_dir,
                } => {
                    let (dir, selectors) = snapshot_targets(&targets, state_dir, "release")?;
                    rt.block_on(snapshot_cli::hold(&dir, selectors, false, by, force))
                }
                SnapshotCommand::Policy { command } => run_snapshot_policy_command(&rt, command),
                SnapshotCommand::Sched { command } => match command {
                    SnapshotSchedCommand::Status {
                        target,
                        json,
                        state_dir,
                    } => {
                        let dir = node_state_dir(target, state_dir)?;
                        rt.block_on(sched_cli::status(&dir, json))
                    }
                    SnapshotSchedCommand::Run {
                        target,
                        dry_run,
                        json,
                        state_dir,
                    } => {
                        let dir = node_state_dir(target, state_dir)?;
                        rt.block_on(sched_cli::run(&dir, dry_run, json))
                    }
                },
            }
        }
        Command::Clone {
            target,
            destination,
            state_dir,
        } => {
            let (t, dir) = resolve_target(&target, state_dir)?;
            let selector = match &t {
                target::Target::Named { path: Some(p), .. } => p.clone(),
                target::Target::Named { path: None, .. } => {
                    bail!("clone needs a path/selector: myfs:/path@name")
                }
                target::Target::Raw(raw) => raw.clone(),
            };
            ctl::<cm::CloneCreate>(
                &rt,
                &dir,
                api::CloneParams {
                    selector,
                    destination,
                },
                print_ack,
            )
        }
        Command::Debug {
            command:
                DebugCommand::SnapRefs {
                    target,
                    id,
                    state_dir,
                },
        } => {
            let (_, dir) = resolve_target(&target, state_dir)?;
            ctl::<cm::SnapshotRefs>(&rt, &dir, api::SnapRefsParams { id }, |r| {
                for hash in r.hashes {
                    println!("{hash}");
                }
                Ok(())
            })
        }
        Command::Gc { command } => {
            let (target, s3, state_dir, verify_only) = match command {
                GcCommand::Run {
                    target,
                    s3,
                    state_dir,
                } => (target, s3, state_dir, false),
                GcCommand::Verify {
                    target,
                    s3,
                    state_dir,
                } => (target, s3, state_dir, true),
            };
            let t = resolve(&target)?;
            let s3 = target::s3_url(s3, &t)?;
            let dir = target::state_dir_opt(state_dir, &t);
            let pin = e2e_pin::PinTarget::for_target(&t, &s3);
            let report = rt.block_on(run_gc_cli(&s3, &pin, dir, verify_only))?;
            println!("{}", serde_json::to_string_pretty(&report)?);
            Ok(())
        }
        Command::Fsck {
            target,
            s3,
            state_dir,
            repair,
            from_log,
            commit,
            work_dir,
            max_differences,
        } => {
            let t = resolve(&target)?;
            let s3 = target::s3_url(s3, &t)?;
            if from_log {
                let pin = e2e_pin::PinTarget::for_target(&t, &s3);
                let check = check_from_log(&s3, &pin, commit, work_dir, max_differences);
                let code = match rt.block_on(check) {
                    Ok(report) => {
                        println!("{}", serde_json::to_string_pretty(&report)?);
                        eprintln!("{}", report.summary());
                        report.exit_code()
                    }
                    Err(error) => {
                        eprintln!("The check did not finish: {error:#}. No result. Run it again.");
                        1
                    }
                };
                std::process::exit(code);
            }
            let dir = target::state_dir_opt(state_dir, &t);
            let pin = e2e_pin::PinTarget::for_target(&t, &s3);
            let report = rt.block_on(run_fsck_cli(&s3, &pin, dir, repair))?;
            let code = report.exit_code();
            println!("{}", serde_json::to_string_pretty(&report)?);
            if code != 0 {
                std::process::exit(code);
            }
            Ok(())
        }
        Command::Heal {
            command:
                HealCommand::Keep {
                    target,
                    s3,
                    state_dir,
                    to,
                    dry_run,
                    plain,
                },
        } => {
            let t = resolve(&target)?;
            let s3 = target::s3_url(s3, &t)?;
            let pin = e2e_pin::PinTarget::for_target(&t, &s3);
            let Some(state_dir) = target::state_dir_opt(state_dir, &t) else {
                bail!("name the node's state directory with --state-dir");
            };
            let request = HealKeep {
                state_dir,
                to,
                dry_run,
                plain,
                progress: Box::new(|line| eprintln!("{line}")),
            };
            std::process::exit(match rt.block_on(heal_keep(&s3, &pin, request)) {
                Ok(outcome) => {
                    if dry_run {
                        print!("{}", outcome.listing);
                    }
                    eprintln!("{}", outcome.summary);
                    outcome.code
                }
                Err(error) => {
                    eprintln!("{error}\n{}", healkeep::NOTHING_SAVED);
                    error.exit_code()
                }
            });
        }
        Command::ControlRelay {
            socket,
            ping,
            or_socket,
        } => rt.block_on(serve::control_relay(&socket, ping, or_socket.as_deref())),
        Command::Serve { .. } => unreachable!("Command::Serve is handled earlier in main()"),
        Command::Mount { .. } => unreachable!(
            "Command::Mount is handled earlier in main(), before the shared runtime is built"
        ),
        Command::Umount {
            target,
            state_dir,
            no_wait,
            force,
        } => rt.block_on(umount::cmd_umount(target, state_dir, no_wait, force)),
        Command::Export { name, force } => rt.block_on(cmd_export(name, force)),
    }
}

/// Raw `Command::Mount` fields, bundled so `cmd_mount` stays under
/// clippy's too-many-arguments threshold. Every `Option`-typed field
/// (besides `mountpoint`/`state_dir`, which are inherently optional) is
/// `None` when the flag was not given on this invocation — that is what
/// lets `merge_and_save` implement "any explicit argument overwrites the
/// stored value, an absent one leaves it alone."
struct MountArgs {
    target: String,
    mountpoint: Option<PathBuf>,
    s3: Option<String>,
    state_dir: Option<PathBuf>,
    foreground: bool,
    cache_size: Option<u64>,
    allow_other: bool,
    fs_name: Option<String>,
    fsync_mode: Option<String>,
    fsync_timeout: Option<String>,
    cto: Option<String>,
    locks: Option<String>,
    write_mode: Option<String>,
    read_only_member: bool,
    atime: Option<String>,
    cache_verify: Option<String>,
    fuse_transport: Option<String>,
    fuse_uring_queue_depth: Option<usize>,
    rw: bool,
    clone_name: Option<String>,
    ephemeral: bool,
    confine_links: bool,
    web_ui: Option<u16>,
}

/// One view this invocation of `mount` needs to bring up.
struct ViewSpec {
    /// Registry convention: `""` is root.
    subtree: String,
    mountpoint: PathBuf,
    allow_other: bool,
    fs_name: String,
    rw: bool,
    clone_name: Option<String>,
    ephemeral: bool,
    confine_links: bool,
}

impl ViewSpec {
    fn from_entry(e: &registry::MountEntry) -> Self {
        Self {
            subtree: e.subtree.clone(),
            mountpoint: e.mountpoint.clone(),
            allow_other: e.allow_other,
            fs_name: if e.fs_name.is_empty() {
                "constellation".to_string()
            } else {
                e.fs_name.clone()
            },
            rw: e.rw,
            clone_name: e.clone_name.clone(),
            ephemeral: e.ephemeral,
            confine_links: e.confine_links,
        }
    }

    /// The clone with a name that the stopped daemon made for this view is there: it is
    /// opened, not made again.
    fn open_its_clone(&mut self) {
        let clone = self.clone_name.as_deref();
        if let Some(clone) = restart::clone_to_open(&self.subtree, self.rw, clone) {
            self.subtree = clone;
            (self.rw, self.clone_name) = (false, None);
        }
    }

    /// `""` (root) in registry convention is `"/"` in `ViewConfig`'s
    /// `inner_path` convention — the one place these two spellings meet.
    fn inner_path(&self) -> String {
        if self.subtree.is_empty() {
            "/".to_string()
        } else {
            self.subtree.clone()
        }
    }

    fn view_config(&self, fuse_threads: usize) -> node_runtime::ViewConfig {
        node_runtime::ViewConfig {
            inner_path: self.inner_path(),
            mountpoint: self.mountpoint.clone(),
            allow_other: self.allow_other,
            fs_name: self.fs_name.clone(),
            fuse_threads,
            rw_snapshot: self.rw,
            clone_name: self.clone_name.clone(),
            ephemeral: self.ephemeral,
            confine_links: self.confine_links,
            labels: Default::default(),
            qos: Default::default(),
        }
    }

    /// `view.mount`'s parameters for attaching this view to a running
    /// daemon.
    fn mount_params(&self) -> api::ViewMountParams {
        api::ViewMountParams {
            subtree: self.inner_path(),
            source: api::MountSource::Path {
                mountpoint: self.mountpoint.clone(),
                opts: api::MountViewOpts {
                    allow_other: self.allow_other,
                    fs_name: Some(self.fs_name.clone()),
                    fuse_threads: None,
                    rw: self.rw,
                    clone_name: self.clone_name.clone(),
                    ephemeral: self.ephemeral,
                },
            },
            labels: Default::default(),
            qos: Default::default(),
            confine_links: self.confine_links,
        }
    }
}

/// `Command::Mount`'s dispatch (plan 21, step 4): resolve the target and
/// merge any explicit flags into the registry, fork unless
/// `--foreground`, take the per-name `daemon.lock`, then either attach
/// to an already-running daemon (`MountAdd`) or become the daemon
/// (`NodeRuntime::start` + `add_mount`).
fn cmd_mount(
    threads: parallelism::ThreadPlan,
    args: MountArgs,
    log_buffer: log_buffer::LogBuffer,
) -> Result<()> {
    let MountArgs {
        target,
        mountpoint,
        s3,
        state_dir,
        foreground,
        cache_size,
        allow_other,
        fs_name,
        fsync_mode,
        fsync_timeout,
        cto,
        locks,
        write_mode,
        read_only_member,
        atime,
        cache_verify,
        fuse_transport,
        fuse_uring_queue_depth,
        rw,
        clone_name,
        ephemeral,
        confine_links,
        web_ui,
    } = args;
    let cto_strict = crate::cto::strict_from(cto.as_deref())?;
    // Plan 39: refused here, before the fork, like `--cache-verify`. No
    // flag leaves the engine to `CONSTELLATION_FSYNC_TIMEOUT`, else to wait
    // until durable; an explicit `0`/`off`/`hard` is `hard` whatever the
    // environment says (the flag wins, as documented).
    let fsync_timeout = match fsync_timeout.as_deref() {
        None => None,
        Some(raw) => Some(
            constellation_engine::fsync_wait::parse_timeout(raw)
                .map_err(|e| anyhow::anyhow!("invalid --fsync-timeout: {e}"))?,
        ),
    };
    // Plan 38 §2.3. Refused here, before the fork, so a typo reaches this
    // terminal rather than dying as "daemon exited before reporting
    // status" — as `--cto`, `--locks` and `--atime` below also do. The env
    // override is the deliberate exception (`profile::cache_verify` warns
    // and falls through): a stale shell profile must not brick a mount.
    let cache_verify = match cache_verify.as_deref() {
        None => None,
        Some(raw) => Some(
            constellation_fs_core::cache::CacheVerify::parse(raw).ok_or_else(|| {
                anyhow::anyhow!("invalid --cache-verify {raw:?} (expected admit or always)")
            })?,
        ),
    };
    // The env override is accepted-but-ignored on a bad value, so say so
    // here too: the daemon's `tracing::warn!` only reaches whoever reads
    // the mount log, and the operator typing `alwyas` to harden a suspect
    // host is standing right here.
    if let Ok(raw) = std::env::var(constellation_engine::CACHE_VERIFY_ENV) {
        let raw = raw.trim();
        if !raw.is_empty() && constellation_fs_core::cache::CacheVerify::parse(raw).is_none() {
            eprintln!(
                "warning: ignoring {}={raw:?} (expected admit or always); the mount uses {}",
                constellation_engine::CACHE_VERIFY_ENV,
                cache_verify.unwrap_or_default()
            );
        }
    }
    // Plan 38 §4. Resolved here, before the fork, for the same reason
    // `--cache-verify` is: a typo must reach this terminal. Unlike
    // `--cache-verify`, a bad *env* value is an error too
    // (`TransportConfig::resolve`'s doc says why): an ignored `auto`
    // silently leaves the kernel's fast path off, which is the opposite
    // of what whoever set it asked for.
    let fuse_transport_flag = match fuse_transport.as_deref() {
        None => None,
        Some(raw) => Some(
            constellation_frontend_fuse::TransportPolicy::parse(raw).ok_or_else(|| {
                anyhow::anyhow!("invalid --fuse-transport {raw:?} (expected auto or dev-fuse)")
            })?,
        ),
    };
    if fuse_uring_queue_depth == Some(0) {
        bail!("invalid --fuse-uring-queue-depth 0 (expected a positive integer)");
    }
    let fuse_transport = constellation_frontend_fuse::TransportConfig::resolve(
        fuse_transport_flag,
        fuse_uring_queue_depth,
        crate::node_runtime::profile_transport()?,
    )
    .map_err(anyhow::Error::msg)?;
    // Plan 30 §M14: refuse an explicit `--locks cluster` with P2P turned
    // off here, before forking (the daemon re-checks against the endpoint
    // it actually started).
    let locks = crate::locks::cluster_flag(locks.as_deref())?;
    crate::locks::cluster_effective(locks, constellation_net::enabled())?;
    // Resolve once: env CONSTELLATION_ATIME overrides the --atime flag.
    let atime_mode =
        crate::atime::AtimeMode::resolve(atime.as_deref().and_then(crate::atime::AtimeMode::parse));
    if let Some(raw) = &atime {
        if crate::atime::AtimeMode::parse(raw).is_none() {
            bail!("invalid --atime {raw:?} (expected off, relatime, or lazy)");
        }
    }
    // Fail fast and clearly on an unusable `--allow-other`, before we
    // touch the registry (so a doomed attempt never persists the option)
    // and before the daemon forks (so the error reaches this terminal
    // instead of dying as "daemon exited before reporting status").
    ensure_allow_other_supported(allow_other)?;

    // Held from the resolution of the target to its registration: the
    // manager's identity rules are checked against what is written.
    let mut reg = manager().registry_locked().map_err(refusal)?;
    let mut resolved = target::resolve(&target, &reg);
    // `mount` is the one command allowed to *create* a name: a target
    // that is syntactically name-shaped but not yet registered (first
    // `mount myfs --s3 ...` for that name) must not fall into the
    // ad-hoc path just because `resolve` only returns `Named` for names
    // that already exist. With `--state-dir` too: that is the name's
    // state dir (below), not a reason to read `myfs` as a subtree path.
    // The ad-hoc escape hatch is a literal path/selector (`/`, `/sub`).
    if let target::Target::Raw(raw) = &resolved {
        if let Some((name, path)) = target::split_name(raw) {
            resolved = target::Target::Named {
                name,
                path,
                entry: registry::FsEntry::default(),
            };
        }
    }

    // Before the registry or a directory is written to: a start by the reaper is for
    // the state directory of the daemon that stopped.
    let again = restart::Again::from_env()?;
    if let Some(again) = &again {
        let named = match &resolved {
            target::Target::Named { entry, .. } => Some(entry.state_dir.as_path()),
            target::Target::Raw(_) => None,
        };
        again.check(state_dir.as_deref().or(named))?;
    }

    // Build the plan: which views to bring up, the node-level config,
    // and (for a named target) the registry writes to make first.
    let mut registered_endpoint: Option<String> = None;
    let (name, state_dir, node_s3, node_cache_size, node_fsync_mode, node_write_mode, views): (
        Option<String>,
        PathBuf,
        String,
        u64,
        String,
        String,
        Vec<ViewSpec>,
    ) = match &resolved {
        target::Target::Named {
            name,
            path,
            entry: current,
        } => {
            let mount_override = (mountpoint.is_some() || path.is_some()).then(|| {
                let subtree = path.clone().unwrap_or_default();
                let stored = current.mount(&subtree);
                registry::MountEntry {
                    subtree: subtree.clone(),
                    mountpoint: mountpoint.clone().unwrap_or_else(|| {
                        stored.map(|m| m.mountpoint.clone()).unwrap_or_default()
                    }),
                    // Authoritative from this command line, not sticky:
                    // an explicit `mount NAME MOUNTPOINT` redefines the
                    // view, so omitting `--allow-other` turns it back off.
                    // (A bare `mount NAME` keeps the stored views as-is.)
                    allow_other,
                    fs_name: fs_name
                        .clone()
                        .or_else(|| stored.map(|m| m.fs_name.clone()))
                        .unwrap_or_else(|| name.clone()),
                    rw: rw || stored.is_some_and(|m| m.rw),
                    clone_name: clone_name
                        .clone()
                        .or_else(|| stored.and_then(|m| m.clone_name.clone())),
                    ephemeral: ephemeral || stored.is_some_and(|m| m.ephemeral),
                    // Like `allow_other`: an access policy this command
                    // line states (a bare `mount NAME` keeps it as stored).
                    confine_links,
                }
            });
            if let Some(view) = &mount_override {
                if view.mountpoint.as_os_str().is_empty() {
                    bail!(
                        "{name}{}: no stored mountpoint on record; pass MOUNTPOINT",
                        path.as_deref().map(|p| format!(":{p}")).unwrap_or_default()
                    );
                }
            }
            // Identity is pinned to the name: the manager refuses an `--s3`
            // that would repoint a state dir in use, and a `--state-dir`
            // that would move one, is not new or empty, or is another
            // name's (`Registry::explicit_state_dir`). An explicit
            // `--state-dir` is the name's state dir from now on, as every
            // other explicit argument overwrites the stored value.
            let entry = manager()
                .save_mount(
                    &mut reg,
                    name,
                    s3.as_deref(),
                    state_dir.as_deref(),
                    registry::FsOverrides {
                        cache_size: cache_size.map(|b| format!("{b}")),
                        cache_dir: None,
                        fsync_mode: fsync_mode.clone(),
                        write_mode: write_mode.clone(),
                        read_only_member: read_only_member.then_some(true),
                        web_ui,
                        mount: mount_override,
                        ..Default::default()
                    },
                )
                .map_err(refusal)?;
            registered_endpoint = (!entry.endpoint.is_empty()).then(|| entry.endpoint.clone());
            let views = if path.is_none() && mountpoint.is_none() {
                // Bare `mount NAME`: every registered view.
                if entry.mounts.is_empty() {
                    bail!(
                        "no views registered for {name}; run `mount {name} MOUNTPOINT` to add one"
                    );
                }
                entry.mounts.iter().map(ViewSpec::from_entry).collect()
            } else {
                let subtree = path.clone().unwrap_or_default();
                let m = entry
                    .mount(&subtree)
                    .unwrap_or_else(|| panic!("just-saved view {subtree:?} missing"));
                vec![ViewSpec::from_entry(m)]
            };
            (
                Some(name.clone()),
                entry.state_dir.clone(),
                entry.s3.clone(),
                parse_byte_size(&entry.cache_size).unwrap_or(10 * 1024 * 1024 * 1024),
                if entry.fsync_mode.is_empty() {
                    "local".to_string()
                } else {
                    entry.fsync_mode.clone()
                },
                if entry.write_mode.is_empty() {
                    "through".to_string()
                } else {
                    entry.write_mode.clone()
                },
                views,
            )
        }
        target::Target::Raw(raw) => {
            // Ad-hoc, unregistered mount: never touches the registry.
            let s3 = s3.context("--s3 is required for an unregistered mount")?;
            let mountpoint = mountpoint.context("MOUNTPOINT is required")?;
            let dir = state_dir
                .clone()
                .context("--state-dir is required for an unregistered mount")?;
            let view = ViewSpec {
                subtree: raw.clone(),
                mountpoint,
                allow_other,
                fs_name: fs_name.unwrap_or_else(|| "constellation".to_string()),
                rw,
                clone_name,
                ephemeral,
                confine_links,
            };
            (
                None,
                dir,
                s3,
                cache_size.unwrap_or(10 * 1024 * 1024 * 1024),
                fsync_mode.unwrap_or_else(|| "local".to_string()),
                write_mode.unwrap_or_else(|| "through".to_string()),
                vec![view],
            )
        }
    };
    // The name's state dir becomes "in use" (`Registry::check_repoint`,
    // `explicit_state_dir`) before the registry's lock is let go: a
    // concurrent `fs create NAME --s3 OTHER` or `fs.create{name}` must not
    // see it free between here and the daemon taking `daemon.lock` (after
    // the meta.json check, the passphrase prompt and the fork), repoint the
    // row, and have this daemon fill a replica of the old URL under it.
    // `daemon.lock` is a `flock`: the forked daemon inherits the very lock.
    let held = HeldStateDir::take(&state_dir)?;
    drop(reg); // release the registry's own advisory lock before forking

    let mut views = views;
    if let Some(again) = &again {
        views.retain(|view| again.wants(&view.mountpoint));
        if views.is_empty() {
            bail!("this mount has none of the views that come back");
        }
        views.iter_mut().for_each(ViewSpec::open_its_clone);
    }
    let only_node = again.map(|again| again.node);

    // A view may enable allow_other from the registry rather than this
    // command line; validate the effective value too.
    for view in &views {
        ensure_allow_other_supported(view.allow_other)?;
    }

    let fsync_s3 = match node_fsync_mode.as_str() {
        "local" => false,
        "s3" => true,
        other => bail!("invalid fsync_mode {other:?} (expected local or s3)"),
    };
    let initial_write_mode: writeback::WriteMode =
        node_write_mode.parse().map_err(anyhow::Error::msg)?;
    let pin_target = match &name {
        Some(name) => e2e_pin::PinTarget::named(name, &node_s3),
        None => e2e_pin::PinTarget::unnamed(&node_s3),
    };

    // Read meta.json before the fork (a missing filesystem fails on this
    // terminal, explained), and collect the E2E passphrase in the
    // FOREGROUND: the daemon child is `setsid()`'d away from its
    // controlling terminal and cannot prompt. `fork()` inherits the secret
    // in memory. The prompt is skipped in `--foreground` (the body keeps
    // the terminal); both are skipped when a daemon already serves this
    // state dir (we will attach, not unlock).
    let mount_passphrase = if daemon_socket_is_live(&state_dir) {
        // The transport is the daemon's, fixed when it started: the views
        // this invocation attaches are served the way it serves its own.
        if fsync_timeout.is_some() {
            eprintln!(
                "warning: a daemon already serves this state dir; --fsync-timeout is ignored \
                 (the daemon's fsync policy is the one it started with; `constellation status` \
                 reports it as fsync.mode)"
            );
        }
        if fuse_transport_flag.is_some() || fuse_uring_queue_depth.is_some() {
            eprintln!(
                "warning: a daemon already serves this state dir; --fuse-transport and \
                 --fuse-uring-queue-depth are ignored (the new views get the transport that \
                 daemon started with; `constellation status` reports each mount's)"
            );
        }
        None
    } else {
        let check = check_fs_before_mount(&node_s3, registered_endpoint.as_deref(), &pin_target)?;
        if let (Some(name), Some(endpoint)) = (&name, &check.endpoint) {
            if registered_endpoint.as_deref() != Some(endpoint.as_str()) {
                remember_endpoint(name, endpoint);
            }
        }
        if foreground || !check.e2e || std::env::var_os("CONSTELLATION_PASSPHRASE").is_some() {
            None
        } else {
            Some(passphrase(
                "CONSTELLATION_PASSPHRASE",
                "Filesystem passphrase: ",
            )?)
        }
    };

    match daemonize::fork_if_needed(foreground, &state_dir)? {
        daemonize::Outcome::Foreground => cmd_mount_body(
            threads,
            &state_dir,
            node_s3,
            node_cache_size,
            fsync_s3,
            fsync_timeout,
            cto_strict,
            locks,
            initial_write_mode,
            read_only_member,
            atime_mode,
            cache_verify,
            fuse_transport,
            web_ui.unwrap_or(0),
            log_buffer,
            views,
            mount_passphrase,
            pin_target,
            held.into_guard(),
            only_node,
            None,
        ),
        daemonize::Outcome::Daemon(verdict) => {
            let result = cmd_mount_body(
                threads,
                &state_dir,
                node_s3,
                node_cache_size,
                fsync_s3,
                fsync_timeout,
                cto_strict,
                locks,
                initial_write_mode,
                read_only_member,
                atime_mode,
                cache_verify,
                fuse_transport,
                web_ui.unwrap_or(0),
                log_buffer,
                views,
                mount_passphrase,
                pin_target,
                held.into_guard(),
                only_node,
                Some(verdict),
            );
            // `cmd_mount_body` already reported success/failure through
            // the verdict before it could reach this point in the
            // "became the daemon" case (it blocks serving after that);
            // reaching here means either the attach path (verdict
            // already sent) or an error before the verdict was sent.
            result
        }
    }
}

/// Take the exclusive `daemon.lock` for `state_dir` and decide which of
/// the two step-4 paths applies: attach to a live daemon, or become one.
enum LockOutcome {
    /// No daemon is running for this state dir; the lock is now held for
    /// this process's lifetime (leaked intentionally — released only by
    /// process exit, which is what "for the daemon's whole lifetime"
    /// means. Any `control.sock`/`daemon.pid` found here was stale.
    BecomeDaemon,
    /// A daemon already owns this state dir; talk to it.
    Attach,
}

/// `held`: `daemon.lock` already taken by this process (`mount`'s
/// [`HeldStateDir`]), used instead of taking it again.
fn take_state_dir_lock(
    state_dir: &Path,
    held: Option<replicix_platform_lite::LockGuard>,
) -> Result<LockOutcome> {
    let guard = match held {
        Some(guard) => Some(guard),
        None => daemon_lock::try_lock(state_dir)?,
    };
    match guard {
        Some(guard) => {
            // We hold it now. Leak the guard so the lock survives for the
            // rest of this process's life (released automatically on
            // exit, by the kernel closing every fd) rather than dropping
            // here.
            // Plan 31 C4b: an in-place upgrade hands this very lock on.
            handover::set_lock_fd(std::os::fd::AsRawFd::as_raw_fd(guard.file()));
            std::mem::forget(guard);
            constellation_control::transport::forget_socket(state_dir);
            let _ = std::fs::remove_file(state_dir.join("daemon.pid"));
            constellation_engine::shipper::delete_leftover_rebuild(state_dir);
            Ok(LockOutcome::BecomeDaemon)
        }
        None => Ok(LockOutcome::Attach),
    }
}

/// `mount`'s hold on its state dir from its registration on: `daemon.lock`,
/// taken before the registry's lock is released (see `cmd_mount`), so the
/// name is in use from the row's write until the daemon serves it. `None`
/// inside when another process holds it — a daemon of this state dir,
/// which makes it in use already; the attach path then deals with it. A
/// mount that fails before it hands the lock on removes the lock file, and
/// the state dir when it made it (an empty dir it created, left behind,
/// would no longer be "new or empty" for `--state-dir`).
struct HeldStateDir {
    guard: Option<replicix_platform_lite::LockGuard>,
    created: Option<PathBuf>,
}

impl HeldStateDir {
    fn take(state_dir: &Path) -> Result<HeldStateDir> {
        let created = (!state_dir.exists()).then(|| state_dir.to_path_buf());
        let guard = daemon_lock::try_lock(state_dir)?;
        Ok(HeldStateDir { guard, created })
    }

    /// Hand the lock on to the daemon (`take_state_dir_lock`).
    fn into_guard(mut self) -> Option<replicix_platform_lite::LockGuard> {
        self.created = None;
        self.guard.take()
    }
}

impl Drop for HeldStateDir {
    fn drop(&mut self) {
        if self.guard.is_none() {
            return;
        }
        if let Some(dir) = &self.created {
            // Unlinked while still locked, then closed (the guard drops
            // after this): a waiter re-opens by path and gets a new file.
            let _ = std::fs::remove_file(dir.join(daemon_lock::LOCK_NAME));
            let _ = std::fs::remove_dir(dir);
        }
    }
}

/// Everything after daemonization has been decided: take the state-dir
/// lock, then either attach to a live daemon (`MountAdd` per view, all
/// or nothing) or become the daemon (`NodeRuntime::start` + `add_mount`
/// per view, rolling back on any failure) and report the verdict.
#[allow(clippy::too_many_arguments)]
fn cmd_mount_body(
    threads: parallelism::ThreadPlan,
    state_dir: &Path,
    s3: String,
    cache_size: u64,
    fsync_s3: bool,
    fsync_timeout: Option<Option<std::time::Duration>>,
    cto_strict: bool,
    locks: Option<bool>,
    initial_write_mode: writeback::WriteMode,
    read_only_member: bool,
    atime_mode: crate::atime::AtimeMode,
    cache_verify: Option<constellation_fs_core::cache::CacheVerify>,
    // Plan 38 Z1b: the transport knob, already resolved (env over flag).
    fuse_transport: constellation_frontend_fuse::TransportConfig,
    web_ui: u16,
    log_buffer: log_buffer::LogBuffer,
    views: Vec<ViewSpec>,
    passphrase: Option<Zeroizing<String>>,
    pin_target: e2e_pin::PinTarget,
    mut held: Option<replicix_platform_lite::LockGuard>,
    only_node: Option<u64>,
    verdict: Option<daemonize::Verdict>,
) -> Result<()> {
    // After the daemonizer's fork (the writer thread must not exist at it).
    start_daemon_logging(&log_buffer);
    // The `eprintln!`s below stay direct: they are a `mount`'s own words to
    // the terminal that ran it (and, daemonized, the verdict pipe's relay of
    // the same), written by the main thread before and while views attach,
    // never by a thread that serves. A sink that stalls delays this startup
    // output, nothing else; sending it through the log would change what a
    // foreground mount prints.
    let fuse_threads = threads.fuse;
    // Built here, strictly after `daemonize::fork_if_needed` has already
    // decided whether (and forked if so) — never before it. See the
    // comment at this function's only two call sites in `cmd_mount`.
    // No `tokio::task::LocalSet` on this runtime: the engine's store writes
    // from async tasks use `block_in_place` (`store_io`), which panics
    // under one.
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(threads.tokio)
        .max_blocking_threads(threads.blocking)
        .enable_all()
        .build()?;
    // A daemon that is draining before exit still holds `daemon.lock` and
    // still serves `control.sock`, so we would otherwise `Attach` and add
    // a view onto a process about to exit (which orphans the mount). If
    // the attach is refused for that reason, wait for the old daemon to
    // release the lock, then loop: the next `take_state_dir_lock` will
    // return `BecomeDaemon`.
    //
    // Campaign 6 B-1: the lock holder may be a daemon the kernel has
    // already killed whose last thread is stuck in the kernel; it keeps
    // its lock and its listener, and never answers. Every wait here is
    // bounded (`daemon_lock::attach_timeout`), the holder is pinged
    // before anything is asked of it, and a holder the kernel says can
    // never run again is taken over (`daemon_lock::take_over`); a holder
    // that is alive but mute makes this mount fail, explained, within
    // the bound.
    startup::phase("taking daemon.lock");
    let mut attach_started = std::time::Instant::now();
    let attach_deadline = daemon_lock::attach_timeout();
    let mut took_over = false;
    let mut dead_since = None;
    let fail = |verdict: Option<daemonize::Verdict>, msg: String| -> Result<()> {
        if let Some(v) = verdict {
            v.failure(&msg)?;
            std::process::exit(1);
        }
        bail!(msg)
    };
    let lock_outcome = loop {
        match take_state_dir_lock(state_dir, held.take())? {
            LockOutcome::Attach => {
                startup::phase("probing the daemon that holds daemon.lock");
                let probe = rt.block_on(control::ping(state_dir, daemon_lock::control_timeout()));
                match probe {
                    Ok(true) => {}
                    other => {
                        // A dead daemon can wait for its own probe's mount and hold the
                        // lock without looking like its holder. Where the abort works,
                        // the lock is free in a moment.
                        let probes = daemon_lock::abort_dead_probes(state_dir);
                        let probes: String = probes
                            .iter()
                            .map(|(pid, stale)| match stale.aborted {
                                Some(_) => {
                                    format!(
                                        "; daemon {pid} is dead and waits for its probe {stale}"
                                    )
                                }
                                None => format!(
                                    "; the probe {stale} is left over from a daemon that had pid \
                                     {pid} and can't be identified now, so it is left alone"
                                ),
                            })
                            .collect();
                        let holder = daemon_lock::holder_for_takeover(state_dir);
                        match (&other, &holder) {
                            (_, daemon_lock::Holder::Wedged { pid, why, .. }) if !took_over => {
                                // (One in a normal exit looks the same for a moment, and
                                // still has its store.)
                                let since = match dead_since {
                                    Some((dead, since)) if dead == *pid => since,
                                    _ => std::time::Instant::now(),
                                };
                                dead_since = Some((*pid, since));
                                if since.elapsed() < daemon_lock::REAPER_GRACE {
                                    std::thread::sleep(std::time::Duration::from_millis(100));
                                    continue;
                                }
                                tracing::warn!(
                                    pid,
                                    why,
                                    "daemon.lock is held by a daemon the kernel has killed; \
                                     taking the state dir over"
                                );
                                if daemon_lock::take_over(state_dir, *pid)? {
                                    let said = format!(
                                        "previous daemon (pid {pid}) is dead but still held this \
                                         state dir: {why}; took it over"
                                    );
                                    match &verdict {
                                        Some(verdict) => verdict.progress(&said),
                                        None => eprintln!("{said}"),
                                    }
                                    took_over = true;
                                    continue;
                                }
                            }
                            _ => {}
                        }
                        let detail = match &other {
                            Ok(_) => "its control socket is not up".to_string(),
                            Err(e) => format!("{e:#}"),
                        };
                        if attach_started.elapsed() >= attach_deadline {
                            return fail(
                                verdict,
                                format!(
                                    "another daemon holds {}/daemon.lock but could not be attached \
                                     to within {attach_deadline:?}: {detail}; {holder}{probes}. Not taking \
                                     its state dir over while it can still run: if it is stuck, \
                                     kill it and retry; if it then lingers as a zombie, its last \
                                     thread is stuck in the kernel (abort its FUSE connection under \
                                     /sys/fs/fuse/connections/*/abort) and the next mount takes over",
                                    state_dir.display()
                                ),
                            );
                        }
                        tracing::info!(
                            %holder,
                            detail,
                            probes,
                            waited_s = attach_started.elapsed().as_secs(),
                            "daemon.lock is held; retrying the attach"
                        );
                        std::thread::sleep(std::time::Duration::from_millis(500));
                        continue;
                    }
                }
                startup::phase("attaching views to the running daemon");
                let remaining = attach_deadline.saturating_sub(attach_started.elapsed());
                match rt.block_on(attach_views(state_dir, &views, remaining))? {
                    AttachOutcome::Attached => {
                        for view in &views {
                            println!("mounted {} at {}", view.subtree, view.mountpoint.display());
                        }
                        startup::done("attached");
                        if let Some(v) = verdict {
                            v.success_attached()?;
                        }
                        return Ok(());
                    }
                    AttachOutcome::DaemonUpgrading => {
                        // Views already attached stay; `MountAdd` of one
                        // already mounted is refused below the next time,
                        // so retry only while the deadline allows.
                        if attach_started.elapsed() >= attach_deadline {
                            return fail(
                                verdict,
                                "the daemon was being upgraded for the whole attach timeout"
                                    .to_string(),
                            );
                        }
                        std::thread::sleep(std::time::Duration::from_millis(500));
                        continue;
                    }
                    AttachOutcome::DaemonShuttingDown => {
                        // The daemon is draining for its exit (its last
                        // view was unmounted): its engine has stopped and
                        // cannot serve a view again, so this mount waits
                        // for it to exit and becomes the next daemon,
                        // which takes up whatever the drain left. For as
                        // long as the drain takes — it gives up by
                        // itself when it stops making progress
                        // (`CONSTELLATION_SHUTDOWN_STALL_S`) — saying how
                        // far it is; only a daemon that stops answering
                        // for the attach timeout fails this mount. (It
                        // used to wait at most 600 s, silently, under the
                        // phase name "attaching views", and then fail.)
                        startup::phase("waiting for the previous daemon's clean-unmount drain");
                        let daemon_pid = match daemon_lock::holder(state_dir) {
                            daemon_lock::Holder::Live { pid, .. } => Some(pid),
                            _ => None,
                        };
                        let mut report = |line: String| {
                            tracing::info!("{line}");
                            match &verdict {
                                Some(v) => v.progress(&line),
                                None => eprintln!("{line}"),
                            }
                        };
                        report(
                            "the filesystem's daemon is draining for its exit (its last view was \
                             unmounted); this mount waits for it, then starts the next daemon"
                                .to_string(),
                        );
                        let waited = rt.block_on(wait_for_daemon_exit(
                            state_dir,
                            daemon_pid,
                            std::time::SystemTime::now(),
                            std::time::Duration::from_secs(5),
                            Some(attach_deadline),
                            &mut report,
                        ));
                        if let Err(e) = waited {
                            return fail(
                                verdict,
                                format!("{e:#}; not taking over (retry once it has exited)"),
                            );
                        }
                        // Old daemon is gone: loop and re-take the lock,
                        // which now yields `BecomeDaemon` — with the whole
                        // attach timeout again for whatever comes next.
                        startup::phase("taking daemon.lock");
                        attach_started = std::time::Instant::now();
                        continue;
                    }
                }
            }
            LockOutcome::BecomeDaemon => break LockOutcome::BecomeDaemon,
        }
    };
    match lock_outcome {
        LockOutcome::Attach => unreachable!("attach handled in the loop above"),
        LockOutcome::BecomeDaemon => {
            tracing::info!(
                state_dir = %state_dir.display(),
                took_over,
                "daemon.lock taken: this process becomes the daemon"
            );
            // Whatever the previous daemon of this state dir left
            // mounted serves nothing any more; a mount it left wedged
            // (campaign 6 B-1) would hang the stale-mountpoint check
            // below and keep its zombie alive until aborted.
            for stale in daemon_lock::abort_stale_mounts(state_dir) {
                tracing::warn!(
                    %stale,
                    "a mount of the previous daemon of this state dir was left behind"
                );
                if stale.connection.is_some() {
                    eprintln!("previous daemon's mount left behind: {stale}");
                }
            }
            // And should this daemon end the same way, its reaper does
            // the abort within seconds instead of at the next mount.
            // (A passphrase typed at the terminal cannot be asked for again.)
            let restart = verdict.is_some() && passphrase.is_none();
            match daemon_lock::spawn_reaper(state_dir, restart) {
                Ok(pid) => {
                    handover::set_reaper_pid(pid);
                    tracing::info!(reaper_pid = pid, "zombie reaper started")
                }
                Err(e) => tracing::warn!(error = %e, "the zombie reaper could not be started"),
            }
            startup::phase("starting the node runtime");
            let handle = rt.handle().clone();
            let node = match node_runtime::NodeRuntime::start(
                node_runtime::NodeConfig {
                    fs_id: constellation_engine::FsId::new(state_dir.display().to_string()),
                    engine: constellation_engine::EngineConfig {
                        state_dir: Some(state_dir.to_path_buf()),
                        only_node,
                        cache_size,
                        fsync_s3,
                        fsync_timeout,
                        cto_strict,
                        locks,
                        initial_write_mode,
                        read_only_member,
                        atime_mode,
                        cache_verify,
                        // Collected in the foreground before the fork, or
                        // (in `--foreground`) the env var / a prompt, only
                        // if the filesystem turns out to be encrypted.
                        passphrase: match passphrase {
                            Some(secret) => constellation_engine::PassphraseSource::Given(secret),
                            None => constellation_engine::PassphraseSource::Ask(Box::new(|| {
                                crate::passphrase(
                                    "CONSTELLATION_PASSPHRASE",
                                    "Filesystem passphrase: ",
                                )
                            })),
                        },
                        pin_target: Some(pin_target),
                        version: env!("CONSTELLATION_VERSION").to_string(),
                        ..constellation_engine::EngineConfig::new(s3)
                    },
                    web_ui,
                    log_buffer,
                    resumed: None,
                    fuse_transport,
                    control_socket: None,
                    persistent: false,
                    signals: None,
                    profile: None,
                },
                handle,
            ) {
                Ok(node) => node,
                Err(e) => {
                    if let Some(v) = verdict {
                        v.failure(&format!("{e:#}"))?;
                        std::process::exit(1);
                    }
                    return Err(e);
                }
            };
            // All-or-nothing: collect every failure, then roll back only
            // what this invocation added.
            let mut added = Vec::new();
            let mut errors = Vec::new();
            startup::phase("mounting views");
            for view in &views {
                match node.add_mount(view.view_config(fuse_threads)) {
                    Ok(id) => added.push((id, view)),
                    Err(e) => errors.push(format!("{}: {e:#}", view.mountpoint.display())),
                }
            }
            if !errors.is_empty() {
                for (id, _) in &added {
                    let _ = node.remove_mount(*id);
                }
                let message = errors.join("; ");
                if !added.is_empty() {
                    // Rollback emptied the node; it already ran its own
                    // shutdown when the last view was removed.
                } else {
                    // Never got a single view up: nothing will trigger
                    // shutdown on its own, so run it explicitly.
                    let _ = node.shutdown();
                }
                for e in &errors {
                    eprintln!("mount failed: {e}");
                }
                if let Some(v) = verdict {
                    v.failure(&message)?;
                    std::process::exit(1);
                }
                bail!(message);
            }
            startup::done("daemon serving");
            restart::over(state_dir, only_node.is_none());
            if let Some(v) = verdict {
                v.success_daemon()?;
            }
            // Block on every view; the process exits once the last one's
            // thread has completed its own teardown (see
            // `NodeRuntime::add_mount`'s thread body) — and not while an
            // in-place upgrade is handing the views over.
            drop(added);
            node.wait_all();
            let failed = node.shutdown_error();
            drop(node);
            // Never wait indefinitely for a blocking task a failed drain
            // left behind: the exit is what the caller is waiting for.
            rt.shutdown_timeout(std::time::Duration::from_secs(10));
            match failed {
                // Already logged in full by `NodeRuntime::shutdown`.
                Some(message) => bail!(message),
                None => Ok(()),
            }
        }
    }
}

/// Outcome of trying to attach views to an already-running daemon.
enum AttachOutcome {
    /// Every view attached.
    Attached,
    /// The daemon is mid-shutdown (draining before exit) and refused the
    /// attach. The caller should wait for it to exit and retry the whole
    /// lock/become-daemon flow rather than orphaning a mount on a dying
    /// process.
    DaemonShuttingDown,
    /// Plan 31 C4b: the daemon is handing its views over to a new image
    /// (`daemon --upgrade`); the same daemon answers again shortly.
    DaemonUpgrading,
}

/// Attach every view through the running daemon's control socket. Each
/// `MountAdd` is bounded by what is left of `within` (campaign 6 B-1: a
/// listener nobody serves must not park this process forever).
async fn attach_views(
    state_dir: &Path,
    views: &[ViewSpec],
    within: std::time::Duration,
) -> Result<AttachOutcome> {
    let started = std::time::Instant::now();
    for view in views {
        let remaining = within
            .saturating_sub(started.elapsed())
            .max(std::time::Duration::from_secs(1));
        let resp =
            control::try_call::<cm::ViewMount>(state_dir, view.mount_params(), Some(remaining))
                .await
                .with_context(|| format!("attaching {}", view.mountpoint.display()))?;
        match resp {
            Ok(_) => {}
            Err(e) if e.message.contains(node_runtime::SHUTTING_DOWN) => {
                return Ok(AttachOutcome::DaemonShuttingDown);
            }
            Err(e) if e.message.contains(node_runtime::UPGRADING) => {
                return Ok(AttachOutcome::DaemonUpgrading);
            }
            Err(e) => bail!("{}: {}", view.mountpoint.display(), e.message),
        }
    }
    Ok(AttachOutcome::Attached)
}

/// What the daemon still ships, for whoever waits for its end.
fn drain_left(status: &api::StatusReport) -> String {
    let left = (
        status.writeback.pending_uploads,
        status.spool.journal_backlog,
    );
    match left {
        (Some(0), Some(0)) => "shipping its last records and releasing its leases".into(),
        (Some(uploads), Some(records)) => format!(
            "{uploads} uploads ({}B) and {records} journal records left",
            snapshot_cli::human_bytes(status.writeback.dirty_bytes)
        ),
        _ => format!(
            "what is left could not be read ({})",
            status.held.not_read.join(", ")
        ),
    }
}

/// The control socket the state dir's locator names, by identity (device
/// and inode): a daemon that binds the same path anew has another one.
fn socket_identity(state_dir: &Path) -> Option<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    let sock = constellation_control::transport::locate_socket(state_dir)?;
    let meta = std::fs::metadata(sock).ok()?;
    Some((meta.dev(), meta.ino()))
}

/// Wait for the daemon of `state_dir`, which is shutting down (draining
/// before its exit), to be gone: its process `pid` exited (or, when it is
/// not known, the control socket it had bound removed or replaced), so a
/// `mount` right after starts the next daemon at once. Every `every`,
/// `report` gets a line on how far the drain is. Returns the outcome the
/// daemon recorded for this shutdown (`since`: when it was asked for),
/// `None` when it recorded none (it died — was killed — before its drain
/// ended). `mute_limit`: fail once the daemon has not answered for that
/// long (`None`: keep waiting, saying so).
///
/// What is watched is the daemon, not the socket's path: a `mount` that
/// takes over the moment the old daemon lets go of `daemon.lock` binds the
/// same path again at once (and then answers `status` with an empty
/// queue for good). While the old process lives it holds `daemon.lock`,
/// so whoever answers on its socket meanwhile is that daemon.
async fn wait_for_daemon_exit(
    state_dir: &Path,
    pid: Option<u32>,
    since: std::time::SystemTime,
    every: std::time::Duration,
    mute_limit: Option<std::time::Duration>,
    report: &mut dyn FnMut(String),
) -> Result<Option<node_runtime::ShutdownResult>> {
    use std::time::{Duration, Instant};
    let started = Instant::now();
    let mut last_report = started;
    let mut last_answer = started;
    let mut drained: Option<Instant> = None;
    let mut said_exiting = false;
    let socket = socket_identity(state_dir);
    loop {
        let ours = socket.is_some() && socket_identity(state_dir) == socket;
        let gone = match pid {
            Some(pid) => !daemon_lock::alive(pid),
            None => !ours,
        };
        if gone {
            return Ok(node_runtime::read_shutdown_result(state_dir, pid, since));
        }
        if !ours {
            // Its drain is over (the socket goes last); the process exits.
            let drained = *drained.get_or_insert_with(Instant::now);
            if !said_exiting && drained.elapsed() >= Duration::from_secs(2) {
                if let Some(pid) = pid {
                    report(format!(
                        "the daemon's drain has ended; waiting for it (pid {pid}) to exit…"
                    ));
                }
                said_exiting = true;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
            continue;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
        if last_report.elapsed() < every {
            continue;
        }
        last_report = Instant::now();
        let elapsed = started.elapsed().as_secs();
        let status = control::call_bounded::<cm::NodeStatus>(
            state_dir,
            Default::default(),
            daemon_lock::control_timeout(),
        )
        .await;
        // Taken only from the daemon waited for: the socket may have
        // changed hands while the call was out.
        if socket_identity(state_dir) != socket {
            continue;
        }
        match status {
            Ok(status) => {
                last_answer = Instant::now();
                report(format!(
                    "waiting for the daemon's clean-unmount drain: {} ({elapsed}s)…",
                    drain_left(&status)
                ));
            }
            Err(error) => {
                let mute = last_answer.elapsed();
                if let Some(limit) = mute_limit {
                    if mute >= limit {
                        bail!(
                            "the daemon draining {} has not answered for {}s ({error:#}); {}",
                            state_dir.display(),
                            mute.as_secs(),
                            daemon_lock::holder(state_dir)
                        );
                    }
                }
                report(format!(
                    "waiting for the daemon's clean-unmount drain: it has not answered for {}s \
                     ({elapsed}s)…",
                    mute.as_secs()
                ));
            }
        }
    }
}

/// `constellation export NAME` (plan 21, step 6): the only way to
/// un-register a name. Leaves the cluster (if ever mounted) *while the
/// daemon is still up* — self-leave drains the journal and releases
/// leases through the running sync task — then deletes the state dir and
/// the registry row: `Manager::export`, reaching the daemon through this
/// CLI's control client (`control::CliDaemons`).
async fn cmd_export(name: String, force: bool) -> Result<()> {
    let mut notes = |note: manager::ExportNote| match note {
        manager::ExportNote::Left(detail) => println!("{detail}"),
        manager::ExportNote::LeaveRefused(message) => {
            eprintln!("leave failed (continuing: --force): {message}")
        }
        manager::ExportNote::Retired(node_id) => {
            println!("retired node {node_id} in the registry (daemon was unreachable)")
        }
        manager::ExportNote::Discarded(what) => {
            // (Not buffered: it is out before the deletion starts.)
            eprintln!("--force: {what}")
        }
    };
    manager()
        .export(&name, force, &control::CliDaemons, &mut notes)
        .await
        .map_err(refusal)?;
    println!("exported {name}: registry entry and state dir removed");
    Ok(())
}

/// `constellation fs list` (plan 21, step 7): every registered
/// filesystem and its views, analogous to `zfs list`/`zpool list`.
fn cmd_fs_list(rt: &tokio::runtime::Runtime) -> Result<()> {
    let entries = manager().list().map_err(refusal)?;
    println!(
        "{:<16} {:<32} {:<40} {:<16} {:<24} MOUNTED?",
        "NAME", "S3", "STATE-DIR", "SUBTREE", "MOUNTPOINT"
    );
    for (name, entry) in &entries {
        let live: Vec<api::ViewInfo> = rt
            .block_on(control::call::<cm::ViewList>(
                &entry.state_dir,
                Default::default(),
            ))
            .map(|l| l.views)
            .unwrap_or_default();
        if entry.mounts.is_empty() {
            println!(
                "{:<16} {:<32} {:<40} {:<16} {:<24} no",
                name,
                entry.s3,
                entry.state_dir.display(),
                "-",
                "-"
            );
            continue;
        }
        for m in &entry.mounts {
            let subtree = if m.subtree.is_empty() {
                "/"
            } else {
                &m.subtree
            };
            let mounted = live
                .iter()
                .any(|lm| lm.mountpoint == m.mountpoint.display().to_string());
            println!(
                "{:<16} {:<32} {:<40} {:<16} {:<24} {}",
                name,
                entry.s3,
                entry.state_dir.display(),
                subtree,
                m.mountpoint.display(),
                if mounted { "yes" } else { "no" }
            );
        }
    }
    Ok(())
}

/// How a one-shot command takes a lease on this store.
async fn lease_mode(chunks: &ChunkStore) -> Result<replicix_objcas::LeaseMode> {
    let caps = chunks.probe_conditional_writes().await?;
    Ok(if caps.etag_cas {
        replicix_objcas::LeaseMode::Cas
    } else {
        replicix_objcas::LeaseMode::SingleWriter
    })
}

async fn run_gc_cli(
    s3: &str,
    pin: &e2e_pin::PinTarget,
    state_dir: Option<PathBuf>,
    verify_only: bool,
) -> Result<gc::GcReport> {
    let backend = backend::open_backend(s3).await?;
    let plain = ChunkStore::new(backend.clone());
    let fsmeta = plain.load_fs().await?;
    let pin = e2e_pin::check(pin, &fsmeta)?;
    let keys = if fsmeta.e2e {
        let secret = passphrase("CONSTELLATION_PASSPHRASE", "Filesystem passphrase: ")?;
        Some(fsmeta.unlock(&secret)?)
    } else {
        None
    };
    pin.confirm(keys.as_deref())?;
    let chunks = std::sync::Arc::new(match &keys {
        Some(keys) => ChunkStore::new_e2e(backend.clone(), keys.clone()),
        None => plain,
    });
    let logs = match keys {
        Some(keys) => constellation_store_s3::LogStore::new_e2e(backend.clone(), keys),
        None => constellation_store_s3::LogStore::new(backend.clone()),
    };
    let dir = state_dir.unwrap_or_else(|| default_state_dir(&fsmeta));
    std::fs::create_dir_all(&dir)?;

    // `fjall` (unlike the old SQLite/WAL engine) refuses a second
    // process's open of the same metadata store directory while a mount
    // daemon holds it. If one is up for this state dir, run GC inside it
    // over the control socket instead of racing it for the lock; a
    // failed/absent connection means nothing is mounted here, so fall
    // through to opening the store directly exactly as before.
    match control::try_call::<cm::GcRun>(&dir, api::GcRunParams { verify_only }, None).await {
        Ok(Ok(report)) => return Ok(serde_json::from_value(report.report.0)?),
        Ok(Err(e)) => bail!("gc failed in the running daemon: {}", e.message),
        Err(_) => {}
    }

    without_daemon(&dir, &logs, |meta| async {
        let mode = lease_mode(&chunks).await?;
        let tail = gc::GcTail::standalone(logs.clone(), &meta)?;
        gc::run(backend, chunks, meta, mode, verify_only, None, &tail).await
    })
    .await
}

/// `work` on the metadata store in `dir`, for which no daemon answered. `daemon.lock` is
/// held to the end: a daemon that starts has its store closed for a while. A store
/// loaded for this command goes with it, since no node claims it.
async fn without_daemon<T, F: std::future::Future<Output = Result<T>>>(
    dir: &Path,
    logs: &constellation_store_s3::LogStore,
    work: impl FnOnce(std::sync::Arc<constellation_meta::Meta>) -> F,
) -> Result<T> {
    let Some(_lock) = daemon_lock::try_lock(dir)? else {
        bail!(
            "{}/daemon.lock is held by another process, which does not answer: a daemon that \
             starts, ends or is stuck, or another command like this one. Nothing was changed; \
             try again once it answers or is gone",
            dir.display()
        );
    };
    let (meta, loaded) = shipper::open_offline(dir, logs).await?;
    let result = work(std::sync::Arc::new(meta)).await;
    let db = dir.join("meta.db");
    if loaded {
        if let Err(e) = constellation_meta::removal::remove_store(&db) {
            tracing::error!("removing {}, loaded for this command: {e}", db.display());
        }
    }
    result
}

/// `fsck --from-log`. Apart from everything else `fsck` does: no state directory,
/// no daemon, and nothing written to the bucket.
async fn check_from_log(
    s3: &str,
    pin: &e2e_pin::PinTarget,
    commit: Option<u64>,
    work_dir: Option<PathBuf>,
    max_differences: usize,
) -> Result<logcheck::Report> {
    backend::refuse_missing_folder(s3)?;
    let backend = constellation_engine::guard::read_only(backend::open_backend(s3).await?);
    let fsmeta = ChunkStore::new(backend.clone()).load_fs().await?;
    let pin = e2e_pin::check(pin, &fsmeta)?;
    let keys = if fsmeta.e2e {
        let secret = passphrase("CONSTELLATION_PASSPHRASE", "Filesystem passphrase: ")?;
        Some(fsmeta.unlock(&secret)?)
    } else {
        None
    };
    pin.confirm(keys.as_deref())?;
    let (stop, stopped) = tokio::sync::watch::channel(false);
    tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            // (Its folder is deleted before the command ends.)
            let _ = stop.send(true);
        }
    });
    let options = logcheck::Options {
        commit,
        work_dir,
        max_differences,
        stop: stopped,
        progress: Box::new(|line| eprintln!("{line}")),
    };
    logcheck::run(backend, keys, options).await
}

struct HealKeep {
    state_dir: PathBuf,
    to: PathBuf,
    dry_run: bool,
    plain: bool,
    progress: Box<dyn Fn(&str) + Send + Sync>,
}

/// `heal keep`. The state directory's `daemon.lock` is held from before the
/// first read to the end: a daemon that starts would evict chunks from the
/// cache and delete what was written and not closed.
async fn heal_keep(
    s3: &str,
    pin: &e2e_pin::PinTarget,
    request: HealKeep,
) -> Result<healkeep::Outcome, healkeep::Error> {
    let HealKeep {
        state_dir,
        to,
        dry_run,
        plain,
        progress,
    } = request;
    // (Before the lock: taking it makes the directory.)
    if !state_dir.join("meta.db").is_dir() {
        return Err(anyhow::anyhow!(
            "{} has no meta.db: it is no node's state directory",
            state_dir.display()
        )
        .into());
    }
    let Some(_lock) = daemon_lock::try_lock(&state_dir)? else {
        return Err(anyhow::anyhow!(
            "a daemon runs on {} or is starting; stop it first",
            state_dir.display()
        )
        .into());
    };
    backend::refuse_missing_folder(s3)?;
    let backend = constellation_engine::guard::read_only(backend::open_backend(s3).await?);
    let fsmeta = ChunkStore::new(backend.clone())
        .load_fs()
        .await
        .map_err(anyhow::Error::from)?;
    let pin = e2e_pin::check(pin, &fsmeta)?;
    let keys = if fsmeta.e2e {
        if !plain {
            return Err(anyhow::anyhow!(
                "this file system is encrypted, and the contents are written unencrypted: \
                 pass --plain to do that"
            )
            .into());
        }
        let secret = passphrase("CONSTELLATION_PASSPHRASE", "Filesystem passphrase: ")?;
        Some(fsmeta.unlock(&secret).map_err(anyhow::Error::from)?)
    } else {
        None
    };
    pin.confirm(keys.as_deref())?;
    let (stop, stopped) = tokio::sync::watch::channel(false);
    tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            let _ = stop.send(true);
        }
    });
    let bucket_folder =
        (!s3.starts_with("s3://")).then(|| PathBuf::from(s3.strip_prefix("file://").unwrap_or(s3)));
    let options = healkeep::Options {
        state_dir,
        to,
        dry_run,
        bucket_folder,
        stop: stopped,
        progress,
        step: Box::new(|_| Ok(())),
    };
    healkeep::run(backend, keys, &fsmeta, options).await
}

async fn run_fsck_cli(
    s3: &str,
    pin: &e2e_pin::PinTarget,
    state_dir: Option<PathBuf>,
    repair: bool,
) -> Result<fsck::FsckReport> {
    let backend = backend::open_backend(s3).await?;
    let plain = ChunkStore::new(backend.clone());
    let fsmeta = plain.load_fs().await?;
    let pin = e2e_pin::check(pin, &fsmeta)?;
    let keys = if fsmeta.e2e {
        let secret = passphrase("CONSTELLATION_PASSPHRASE", "Filesystem passphrase: ")?;
        Some(fsmeta.unlock(&secret)?)
    } else {
        None
    };
    pin.confirm(keys.as_deref())?;
    let chunks = std::sync::Arc::new(match &keys {
        Some(keys) => ChunkStore::new_e2e(backend.clone(), keys.clone()),
        None => plain,
    });
    let logs = match keys {
        Some(keys) => constellation_store_s3::LogStore::new_e2e(backend.clone(), keys),
        None => constellation_store_s3::LogStore::new(backend.clone()),
    };
    let dir = state_dir.unwrap_or_else(|| default_state_dir(&fsmeta));
    std::fs::create_dir_all(&dir)?;

    // Same lock-avoidance routing as `constellation gc` (plan 29 M3a):
    // `fjall` refuses a second process's open of the metadata store
    // while a mount daemon holds it, so run `fsck` inside the daemon
    // over the control socket when one is up for this state dir; a
    // failed/absent connection means nothing is mounted here, so fall
    // through to opening the store directly exactly as before.
    match control::try_call::<cm::FsckRun>(&dir, api::FsckRunParams { repair }, None).await {
        Ok(Ok(report)) => return Ok(serde_json::from_value(report.report.0)?),
        Ok(Err(e)) => bail!("fsck failed in the running daemon: {}", e.message),
        Err(_) => {}
    }

    without_daemon(&dir, &logs, |meta| async {
        let tail = gc::GcTail::standalone(logs.clone(), &meta)?;
        let caps = chunks.probe_conditional_writes().await?;
        let mode = if caps.etag_cas {
            replicix_objcas::LeaseMode::Cas
        } else {
            replicix_objcas::LeaseMode::SingleWriter
        };
        let compression: CompressionSetting = fsmeta
            .compression
            .parse()
            .map_err(|error| anyhow::anyhow!("{error}"))?;
        fsck::run(
            backend,
            chunks,
            &logs,
            meta,
            Some(&dir),
            compression,
            mode,
            repair,
            &tail,
        )
        .await
    })
    .await
}

///
/// A daemon-side refusal (over budget, no such path) comes back as
/// `Response::Error` and must exit non-zero: `pin` failing silently would
/// leave the user believing a subtree is resident when it is not.
/// The `constellation prune ...` subcommands. The tree-editing ones
/// (`check`/`set`/`disarm`/`rm`/`show`) act directly on the mounted path
/// via xattr syscalls — `set` still goes through the daemon's validation
/// gate, this just gives a good client-side error first. The rest are
/// daemon round-trips.
fn run_prune_command(rt: &tokio::runtime::Runtime, command: PruneCommand) -> Result<()> {
    use constellation_meta::prune::Policy;
    use constellation_meta::prune::PRUNE_XATTR;
    match command {
        PruneCommand::Check { expr } => match Policy::parse(&expr) {
            Ok(policy) => {
                println!("ok: {policy}");
                Ok(())
            }
            Err(e) => {
                eprintln!("{}", e.render(&expr));
                std::process::exit(2);
            }
        },
        PruneCommand::Set { path, expr, arm } => {
            let mut policy = match Policy::parse(&expr) {
                Ok(p) => p,
                Err(e) => {
                    eprintln!("{}", e.render(&expr));
                    std::process::exit(2);
                }
            };
            if arm && !policy.off {
                policy.armed = true;
            }
            let value = policy.to_string();
            xattr_set(&path, PRUNE_XATTR, value.as_bytes())
                .with_context(|| format!("setting prune policy on {}", path.display()))?;
            println!("{}: {value}", path.display());
            Ok(())
        }
        PruneCommand::Disarm { path } => {
            let raw = xattr_get(&path, PRUNE_XATTR)?
                .ok_or_else(|| anyhow::anyhow!("no prune policy on {}", path.display()))?;
            let expr = String::from_utf8_lossy(&raw);
            let mut policy = Policy::parse(&expr).map_err(|e| anyhow::anyhow!("{}", e))?;
            policy.armed = false;
            let value = policy.to_string();
            xattr_set(&path, PRUNE_XATTR, value.as_bytes())?;
            println!("{}: {value}", path.display());
            Ok(())
        }
        PruneCommand::Rm { path } => {
            xattr_remove(&path, PRUNE_XATTR)?;
            println!("{}: prune policy removed", path.display());
            Ok(())
        }
        PruneCommand::Show { path } => {
            let mut cur = path.canonicalize().unwrap_or(path.clone());
            loop {
                if let Some(raw) = xattr_get(&cur, PRUNE_XATTR)? {
                    let expr = String::from_utf8_lossy(&raw);
                    let armed = Policy::parse(&expr).map(|p| p.armed).unwrap_or(false);
                    println!(
                        "{}\n  policy: {}\n  from:   {}\n  armed:  {}",
                        path.display(),
                        expr,
                        cur.display(),
                        armed
                    );
                    return Ok(());
                }
                match cur.parent() {
                    Some(parent) if parent != cur => cur = parent.to_path_buf(),
                    _ => break,
                }
            }
            println!("{}: no prune policy", path.display());
            Ok(())
        }
        PruneCommand::Ls { target, state_dir } => {
            let (_, dir) = resolve_target(&target, state_dir)?;
            ctl::<cm::PruneList>(rt, &dir, Default::default(), |l| {
                print_list(&l.roots, "no prune policies")
            })
        }
        PruneCommand::Run {
            target,
            state_dir,
            path,
            dry_run,
        } => {
            let (_, dir) = resolve_target(&target, state_dir)?;
            ctl::<cm::PruneRun>(rt, &dir, api::PruneRunParams { path, dry_run }, print_ack)
        }
        PruneCommand::Status { target, state_dir } => {
            let (_, dir) = resolve_target(&target, state_dir)?;
            let report = rt.block_on(control::call_bounded::<cm::NodeStatus>(
                &dir,
                Default::default(),
                daemon_lock::control_timeout(),
            ))?;
            print_json(&report.prune)
        }
    }
}

/// Set an extended attribute on `path` via libc (no `xattr` crate dep).
fn xattr_set(path: &std::path::Path, name: &str, value: &[u8]) -> Result<()> {
    use std::os::unix::ffi::OsStrExt;
    let cpath = std::ffi::CString::new(path.as_os_str().as_bytes())?;
    let cname = std::ffi::CString::new(name)?;
    // macOS's `setxattr` has two extra arguments over Linux's: a
    // resource-fork `position` (0: the data fork, the only one here) and
    // `options` (0: follow symlinks, matching the Linux call below).
    #[cfg(target_os = "macos")]
    let rc = unsafe {
        libc::setxattr(
            cpath.as_ptr(),
            cname.as_ptr(),
            value.as_ptr() as *const libc::c_void,
            value.len(),
            0,
            0,
        )
    };
    #[cfg(not(target_os = "macos"))]
    let rc = unsafe {
        libc::setxattr(
            cpath.as_ptr(),
            cname.as_ptr(),
            value.as_ptr() as *const libc::c_void,
            value.len(),
            0,
        )
    };
    if rc != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    Ok(())
}

/// Read an extended attribute; `Ok(None)` when it is absent.
fn xattr_get(path: &std::path::Path, name: &str) -> Result<Option<Vec<u8>>> {
    use std::os::unix::ffi::OsStrExt;
    let cpath = std::ffi::CString::new(path.as_os_str().as_bytes())?;
    let cname = std::ffi::CString::new(name)?;
    // See `xattr_set`: macOS's `getxattr` takes the same extra `position`/
    // `options` pair.
    #[cfg(target_os = "macos")]
    let size = unsafe {
        libc::getxattr(
            cpath.as_ptr(),
            cname.as_ptr(),
            std::ptr::null_mut(),
            0,
            0,
            0,
        )
    };
    #[cfg(not(target_os = "macos"))]
    let size = unsafe { libc::getxattr(cpath.as_ptr(), cname.as_ptr(), std::ptr::null_mut(), 0) };
    if size < 0 {
        let err = std::io::Error::last_os_error();
        return match Code::from_io_error(&err) {
            Code::NoData => Ok(None),
            _ => Err(err.into()),
        };
    }
    let mut buf = vec![0u8; size as usize];
    #[cfg(target_os = "macos")]
    let got = unsafe {
        libc::getxattr(
            cpath.as_ptr(),
            cname.as_ptr(),
            buf.as_mut_ptr() as *mut libc::c_void,
            buf.len(),
            0,
            0,
        )
    };
    #[cfg(not(target_os = "macos"))]
    let got = unsafe {
        libc::getxattr(
            cpath.as_ptr(),
            cname.as_ptr(),
            buf.as_mut_ptr() as *mut libc::c_void,
            buf.len(),
        )
    };
    if got < 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    buf.truncate(got as usize);
    Ok(Some(buf))
}

/// Remove an extended attribute.
fn xattr_remove(path: &std::path::Path, name: &str) -> Result<()> {
    use std::os::unix::ffi::OsStrExt;
    let cpath = std::ffi::CString::new(path.as_os_str().as_bytes())?;
    let cname = std::ffi::CString::new(name)?;
    // macOS's `removexattr` takes an extra `options` argument (0: follow
    // symlinks, matching the Linux call below).
    #[cfg(target_os = "macos")]
    let rc = unsafe { libc::removexattr(cpath.as_ptr(), cname.as_ptr(), 0) };
    #[cfg(not(target_os = "macos"))]
    let rc = unsafe { libc::removexattr(cpath.as_ptr(), cname.as_ptr()) };
    if rc != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    Ok(())
}

/// Run one control call against the daemon of `dir` and print its answer
/// the way the CLI always has (plan 31 C5 kept every command's output).
/// Plan 46 M1.3 step 4 review: what `undelegate` says when it fails or does
/// not finish. A sticky grant is never outwaited (the root does not time it
/// out): the call ends when the holder releases it.
const UNDELEGATE_STICKY_HINT: &str =
    "undelegate recalls the grant and waits for the holder's release; \
     a sticky grant is not outwaited, so if its holder is unreachable the wait does not end \
     until it returns: start it with its data folder. If it does not come back, change nothing, \
     keep every node's data folder, don't restart or unmount \
     anything until you have saved the logs, and follow \
     docs/how-to-guides/operations/stuck-changes.md";

fn ctl<M: constellation_control::Method>(
    rt: &tokio::runtime::Runtime,
    dir: &Path,
    params: M::Params,
    print: impl FnOnce(M::Result) -> Result<()>,
) -> Result<()> {
    print(rt.block_on(control::call::<M>(dir, params))?)
}

/// The `status` line for a lease claim that waits for the tail of a lost
/// group (plan 43 C1-3), or `None` when nothing waits.
fn render_waiting_for_group(lease: &api::LeaseStatus) -> Option<String> {
    let w = lease.waiting_for_group.as_ref()?;
    Some(if w.asking {
        format!(
            "lease claim waits for the tail of epoch {}'s group ({} s so far): {}",
            w.epoch,
            w.waited_ms / 1000,
            w.advice
        )
    } else {
        format!(
            "the last lease claim ended waiting for the tail of epoch {}'s group, last asked \
             {} s ago: {}",
            w.epoch,
            w.asked_ms_ago / 1000,
            w.advice
        )
    })
}

/// The first `status` lines: what to know before anything else, then what is pending.
fn render_status_head(s: &api::StatusReport) -> Vec<String> {
    let stuck = s
        .cannot_follow_log
        .as_ref()
        .map(|w| format!("WARNING: {w}"));
    stuck
        .into_iter()
        .chain(render_old_contents(s.old_contents.as_ref()))
        .chain([s.pending.clone()])
        .collect()
}

/// The `status` line of a node that may show old file contents.
fn render_old_contents(old: Option<&api::OldContentsStatus>) -> Option<String> {
    let old = old?;
    Some(match &old.error {
        Some(error) => format!("WARNING: {} ({error})", old.warning),
        None => format!(
            "WARNING: {} (first found in epoch {} from number {}; found {} time(s), {} change(s) \
             kept aside)",
            old.warning, old.epoch, old.first_number, old.times, old.kept_changes
        ),
    })
}

/// A `status` line for each node this one hears but gets no answer from.
fn render_heard_unanswering(me: u64, p2p: &api::P2pStatus) -> Vec<String> {
    (p2p.peers.iter().filter(|p| p.heard_unanswering))
        .map(|p| {
            format!(
                "WARNING: node {me} hears from node {} but gets no answer to its requests; the \
                 network between them may work in one direction only, and operations may fail \
                 until requests get through again",
                p.node_id
            )
        })
        .collect()
}

/// The `status` line for a backup that cannot be removed yet.
fn render_removal_wait(ack: &api::AckStatus) -> Option<String> {
    let w = ack.removal_waits.as_ref()?;
    let nodes: Vec<String> = w.backups.iter().map(u64::to_string).collect();
    Some(format!(
        "backup node {} does not answer and cannot be removed yet ({} s so far): it may hold \
         answered changes that are not in S3. New changes wait until those are uploaded or the \
         backup is back",
        nodes.join(", "),
        w.waited_ms / 1000
    ))
}

/// The `status` lines for the non-stealable streams (plan 46 M1.3 step 17):
/// one per stream, and the last end.
fn render_sticky(sticky: &api::StickyStatus) -> Vec<String> {
    let mut lines: Vec<String> = sticky
        .streams
        .iter()
        .map(|s| {
            let mut line = format!(
                "{} node {} gen {} age {}s: {}",
                s.kind,
                s.node,
                gen_label(s.gen),
                s.age_ms / 1000,
                s.paths.join(", ")
            );
            if !s.sealed_backups.is_empty() {
                let nodes: Vec<String> = s.sealed_backups.iter().map(u64::to_string).collect();
                line += &format!(
                    " (no copy of its rows any more on node(s) {})",
                    nodes.join(", ")
                );
            }
            if s.awaits_root {
                line += " (held: nothing runs here until the root confirms it)";
            }
            if s.disk_only {
                line.push_str(
                    " (this node's changes there are confirmed on this machine's disk only, \
                     before they are in the bucket)",
                );
            }
            match s.lost_row {
                Some(row) => format!(
                    "{line} (row {row} was lost in a rebuild of this node's replica: the \
                     stream is ending, and what this node answered in it since runs again)"
                ),
                None => line,
            }
        })
        .collect();
    // (First: it is what needs doing.)
    for s in sticky.streams.iter().rev() {
        let Some(b) = &s.blocked else { continue };
        lines.insert(
            0,
            format!(
                "BLOCKED: {}: node {} holds it and has not been reached for {}s; {} request(s) \
                 wait here, new changes there are refused: {}",
                s.paths.join(", "),
                s.node,
                b.unreachable_ms / 1000,
                b.waiting_requests,
                b.todo
            ),
        );
    }
    if let Some(e) = &sticky.last_end {
        lines.push(format!(
            "last sticky end: {} (gen {}, {} s ago)",
            e.reason,
            gen_label(e.gen),
            e.ago_ms / 1000
        ));
    }
    lines
}

/// The `status` lines for delegations whose end or release waits for a chunk
/// (`HeldStatus::waiting_ends`), and what waits with it.
fn render_waiting_ends(held: &api::HeldStatus) -> Vec<String> {
    let names = |list: &[api::HeldFileStatus]| {
        let names: Vec<String> = list
            .iter()
            .map(|f| match &f.path {
                Some(path) => format!("{path} (inode {})", f.ino),
                None => format!("inode {}", f.ino),
            })
            .collect();
        names.join(", ")
    };
    held.waiting_ends
        .iter()
        .map(|end| {
            let source = if end.uploaders.is_empty() {
                format!("The node that wrote them, normally node {},", end.node)
            } else {
                let nodes: Vec<String> = end.uploaders.iter().map(u64::to_string).collect();
                format!("Node {}", nodes.join(", "))
            };
            // (Without the nodes that may still have it, no advice to discard anything.)
            let advice = if let Some(error) = &end.uploaders_error {
                format!(
                    "Which node has it is not known now (could not be read: {error}): keep every \
                     node, start those that are down, and ask `status` again"
                )
            } else {
                format!(
                    "{source} still has it and uploads it by itself: if it is down, start it; if \
                     it holds uploads back on a metered network, run `sync <file>` there. If it \
                     does not come back: {}",
                    constellation_fs_core::KEEP_AND_REPORT
                )
            };
            format!(
                "new delegations are paused (locks are not), and directories that other nodes give \
                 back wait too: delegation {} of node {} ended or gives directories back ({}), and its \
                 changes there have waited for {} s for a chunk of {} that S3 does not have yet. \
                 {advice}",
                end.gen,
                end.node,
                names(&end.dirs),
                end.age_s,
                names(&end.files),
            )
        })
        .collect()
}

/// The `status` lines for delegation generations that cannot end because no
/// member of their group has handed over the tail (plan 43 C2e): the
/// members and when each was last asked, lost, or heard from, and the
/// command (which loses rows) only for a group none of whose members has
/// been heard from.
fn render_waiting_generations(delegation: &api::DelegationReport) -> Vec<String> {
    let ago = |t: Option<u64>| t.map_or("never".to_string(), |ms| format!("{} s ago", ms / 1000));
    delegation
        .waiting
        .iter()
        .map(|w| {
            let members: Vec<String> = w
                .members
                .iter()
                .map(|m| {
                    format!(
                        "node {}{} (asked {}, unreachable {}, answered {}, heard {})",
                        m.node,
                        if m.previous_root {
                            ", previous root"
                        } else if m.strict {
                            ""
                        } else {
                            ", older record"
                        },
                        ago(m.asked_ms),
                        ago(m.failed_ms),
                        ago(m.answered_ms),
                        ago(m.heard_ms)
                    )
                })
                .collect();
            let head = format!(
                "delegation generation {} (directory inodes {:?}, delegate node {}, heard {}) cannot end ({} s): members {}",
                gen_label(w.gen),
                w.dirs,
                w.delegate,
                ago(w.delegate_heard_ms),
                w.waited_ms / 1000,
                members.join("; ")
            );
            match &w.tail {
                Some(t) => format!(
                    "{head}. Node {}'s tail is in hand and appended through {} of {}; it waits for a dependency in the log, \
                     this group is not lost",
                    t.from, t.cursor, t.end
                ),
                None => format!(
                    "{head}. Start the members that are off. If they do not come back: {}",
                    constellation_fs_core::KEEP_AND_REPORT
                ),
            }
        })
        .collect()
}

/// A delegation generation number for a person: it is `epoch << 32 | n`
/// (ADR-43), so past the first epoch it is shown as `epoch:n`, as the
/// daemon's log lines show it (`GenLabel`), with the number itself, which is
/// what `--gen` takes.
fn gen_label(gen: u64) -> String {
    if constellation_meta::delegation::gen_epoch(gen) == 0 {
        gen.to_string()
    } else {
        format!("{} ({gen})", constellation_meta::delegation::GenLabel(gen))
    }
}

/// The sticky subtrees a `release` of `target` names; none: all of them.
fn release_paths(target: &target::Target, dirs: Vec<String>) -> Result<Vec<String>> {
    match target::subtree(target).filter(|path| path != "/") {
        Some(_) if !dirs.is_empty() => {
            bail!("name the subtrees with NAME:/path or with --dirs, not both")
        }
        Some(path) => Ok(vec![path]),
        None => Ok(dirs),
    }
}

/// `constellation release` (plan 46 M1.3 step 6). With a target, one node;
/// without, every registered file system whose node answers on this host (a
/// file system with no running node is skipped: it holds no grant).
fn release_command(
    rt: &tokio::runtime::Runtime,
    target: Option<FsPath>,
    state_dir: Option<PathBuf>,
    dirs: Vec<String>,
    wait: bool,
) -> Result<()> {
    if let Some(target) = target {
        let (t, dir) = resolve_target(&target, state_dir)?;
        let paths = release_paths(&t, dirs)?;
        return ctl::<cm::StickyRelease>(
            rt,
            &dir,
            api::StickyReleaseParams { paths, wait },
            print_ack,
        );
    }
    if state_dir.is_some() {
        bail!("--state-dir names one node: give its file system as well");
    }
    let mut failed = Vec::new();
    for (name, entry) in manager().list().map_err(refusal)? {
        if !control::socket_exists(&entry.state_dir) {
            continue;
        }
        let params = api::StickyReleaseParams {
            paths: dirs.clone(),
            wait,
        };
        match rt.block_on(control::call::<cm::StickyRelease>(&entry.state_dir, params)) {
            Ok(ack) => println!("{name}: {}", ack.detail),
            Err(e) => {
                eprintln!("{name}: {e:#}");
                failed.push(name);
            }
        }
    }
    if failed.is_empty() {
        Ok(())
    } else {
        bail!("not released: {}", failed.join(", "))
    }
}

fn render_writer(writer: &api::DropHeldWriter) -> String {
    let state = match (writer.registered, writer.connected) {
        (false, _) => "not registered any more",
        (true, true) => "running",
        (true, false) => "registered, not connected",
    };
    let seen = writer.last_seen_unix.map_or_else(
        || "never seen from here".into(),
        |unix| format!("last seen {} UTC", snapshot_cli::utc_minutes(unix * 1000)),
    );
    format!("written by node {}: {state}, {seen}", writer.node)
}

/// What a drop takes out, and when it is not safe.
fn render_drop_changes(preview: &api::DropHeldPreview) -> Vec<String> {
    let mut out = Vec::new();
    for change in &preview.changes {
        let end = match (change.end, change.asker) {
            (api::DropHeldEnd::GivenUp, _) => "given up, its content goes to a copy".to_owned(),
            (api::DropHeldEnd::TriedAgain, asker) => {
                let by = asker.map_or_else(String::new, |node| {
                    format!(" (if it had no answer yet, only when node {node} asks again)")
                });
                format!(
                    "taken out and tried again after the drop{by}. It builds on content that is \
                     gone: it can fail, and is then lost or ends as a conflict copy"
                )
            }
            (api::DropHeldEnd::Stays, _) => "stays, applied again without the lost change".into(),
        };
        let request = change.rid.as_deref().unwrap_or("none");
        out.push(format!(
            "{} (request {request}): {end}",
            change.changes.join(", ")
        ));
    }
    out.push(
        "This is not safe if a node's machine went down (a power cut, a crash) while the file \
         system was mounted there and the node was not stopped and started cleanly since \
         (with S3 and all nodes there), if S3 \
         was away or is, or if a node that keeps copies of the changes cannot be reached: an \
         older copy of a dropped change can then come back over newer content. And if this node \
         is gone for good before it has run again what the drop takes along, those changes are \
         missing, and so is the conflict copy of what was lost: the other nodes list them \
         (`constellation kept-aside`). Copy the folders of the files named here first."
            .into(),
    );
    out.push(
        "No older program can read the file system after a drop: update all nodes first.".into(),
    );
    out.extend(preview.risks.iter().map(|risk| format!("Now: {risk}.")));
    let not_known = preview.not_known.iter();
    out.extend(not_known.map(|what| format!("Not known here: {what}.")));
    out
}

/// `repair drop-held`: say what the copies will hold, then drop.
fn drop_held(
    rt: &tokio::runtime::Runtime,
    dir: &Path,
    mut params: api::DropHeldParams,
) -> Result<()> {
    let preview = rt.block_on(control::call::<cm::LocksDropHeldPreview>(
        dir,
        params.clone(),
    ))?;
    println!(
        "{} stays at its last complete version. The change after it goes to a copy:",
        shell_word(&preview.file)
    );
    for copy in &preview.copies {
        println!("{}", shell_word(&copy.path));
        for zeros in &copy.zeros {
            println!(
                "  content gone, reads as zeros: bytes {} to {}",
                zeros.offset,
                zeros.offset + zeros.len
            );
        }
    }
    for line in render_drop_changes(&preview) {
        println!("{line}");
    }
    for writer in &preview.writers {
        println!("{}", render_writer(writer));
    }
    if let Some(why) = preview.refused {
        bail!("nothing was dropped: {why}");
    }
    params.at_unix = Some(preview.at_unix);
    match rt.block_on(control::try_call::<cm::LocksDropHeld>(dir, params, None))? {
        Ok(ack) => print_ack(ack),
        Err(e) => bail!("{}", drop_failed(&e)),
    }
}

/// Why a drop did not succeed. A daemon that stopped before it answered (its disk
/// failed, say) may have decided it.
fn drop_failed(error: &constellation_control::ControlError) -> String {
    use constellation_control::ErrorKind;
    match error.kind {
        ErrorKind::Unavailable | ErrorKind::Cancelled => format!(
            "{}. It is not known whether the drop is decided: it may go out after the next \
             start. `status` then lists the file under `held.inodes` if it was not dropped, and \
             the copies under `held.copies_with_zeros` if it was",
            error.message
        ),
        _ => error.message.clone(),
    }
}

fn print_ack(ack: api::Ack) -> Result<()> {
    println!("{}", ack.detail);
    Ok(())
}

/// The state dir and selectors of a multi-target `snapshot` subcommand:
/// every target must name the same filesystem (one daemon resolves them
/// all together).
fn snapshot_targets(
    targets: &[FsPath],
    state_dir: Option<PathBuf>,
    verb: &str,
) -> Result<(PathBuf, Vec<String>)> {
    let mut dir: Option<PathBuf> = None;
    let mut selectors = Vec::new();
    for raw in targets {
        let (t, this) = resolve_target(raw, state_dir.clone())?;
        match &dir {
            Some(first) if *first != this => {
                bail!(
                    "snapshot {verb}: {:?} names another filesystem than the targets before it",
                    raw.raw()
                )
            }
            _ => dir = Some(this),
        }
        selectors.push(snapshot_selector(&t, verb)?);
    }
    let dir = dir.context("no snapshot targets")?;
    Ok((dir, selectors))
}

/// The selector (or snapshot id) a `snapshot` subcommand was given: a
/// registered name always carries a path, a raw target is used verbatim
/// (which is what lets `snapshot hold <id>` take a bare id — a raw target
/// resolves no state directory, so that spelling needs `--state-dir`).
fn snapshot_selector(t: &target::Target, verb: &str) -> Result<String> {
    match t {
        target::Target::Named { path: Some(p), .. } => Ok(p.clone()),
        target::Target::Named { path: None, .. } => {
            bail!("snapshot {verb} needs a path/selector: myfs:/path@name")
        }
        target::Target::Raw(raw) => Ok(raw.clone()),
    }
}

/// `constellation snapshot policy …` (plan 32 Step 5).
fn run_snapshot_policy_command(
    rt: &tokio::runtime::Runtime,
    command: SnapshotPolicyCommand,
) -> Result<()> {
    use constellation_meta::snapsched::{check, SnapPolicy};
    match command {
        SnapshotPolicyCommand::Check {
            expr,
            simulate,
            against,
            json,
            state_dir,
        } => {
            let simulate_ms = simulate
                .as_deref()
                .map(|s| {
                    check::parse_horizon(s)
                        .map(|ms| ms as u64)
                        .map_err(|e| anyhow::anyhow!("--simulate {s}: {}", e.msg))
                })
                .transpose()?;
            let local = || {
                constellation_engine::control::snapsched::check_expression(
                    &expr,
                    simulate_ms,
                    replicix_objcas::lease::now_unix_ms(),
                )
            };
            let result = match against {
                None => local(),
                // A typo should not need a daemon to be pointed out, and
                // is reported in the same shape (caret or `--json`) as
                // without `--against`.
                Some(_) if SnapPolicy::parse(&expr).is_err() => local(),
                Some(target) => {
                    let (t, dir) = resolve_target(&target, state_dir)?;
                    let path = target::effective_path(&t);
                    rt.block_on(control::call::<cm::SnapshotPolicyCheck>(
                        &dir,
                        api::SnapPolicyCheckParams {
                            expr: expr.clone(),
                            against: Some(path),
                            simulate_ms,
                        },
                    ))?
                }
            };
            if json {
                print_json(&result)?;
                if !result.ok {
                    std::process::exit(2);
                }
                return Ok(());
            }
            print_policy_check(&expr, &result);
            if !result.ok {
                std::process::exit(2);
            }
            Ok(())
        }
        SnapshotPolicyCommand::Set {
            target,
            expr,
            yes,
            dry_run,
            state_dir,
        } => {
            let (dir, path) = policy_target(&target, state_dir)?;
            rt.block_on(policy_cli::set(&dir, path, expr, yes, dry_run))
        }
        SnapshotPolicyCommand::Show { target, state_dir } => {
            let (dir, path) = policy_target(&target, state_dir)?;
            rt.block_on(policy_cli::show(&dir, path))
        }
        SnapshotPolicyCommand::Ls { target, state_dir } => {
            let (dir, under) = match (target, state_dir) {
                (Some(target), state_dir) => {
                    let (dir, path) = policy_target(&target, state_dir)?;
                    (dir, Some(path))
                }
                (None, Some(dir)) => (dir, None),
                (None, None) => {
                    bail!("TARGET (a registered filesystem name, `myfs`) or --state-dir")
                }
            };
            rt.block_on(policy_cli::ls(&dir, under))
        }
        SnapshotPolicyCommand::Rm {
            target,
            expire,
            yes,
            state_dir,
        } => {
            let (dir, path) = policy_target(&target, state_dir)?;
            rt.block_on(policy_cli::rm(&dir, path, expire, yes))
        }
        SnapshotPolicyCommand::Pause { target, state_dir } => {
            let (dir, path) = policy_target(&target, state_dir)?;
            rt.block_on(policy_cli::pause(&dir, path, true))
        }
        SnapshotPolicyCommand::Resume { target, state_dir } => {
            let (dir, path) = policy_target(&target, state_dir)?;
            rt.block_on(policy_cli::pause(&dir, path, false))
        }
    }
}

/// The state dir of a node-wide command's optional target: `myfs` or
/// `--state-dir`.
fn node_state_dir(target: Option<WholeFs>, state_dir: Option<PathBuf>) -> Result<PathBuf> {
    match (target, state_dir) {
        (Some(target), state_dir) => Ok(resolve_target(&target, state_dir)?.1),
        (None, Some(dir)) => Ok(dir),
        (None, None) => bail!("TARGET (a registered filesystem name, `myfs`) or --state-dir"),
    }
}

/// A `snapshot policy` target's state dir and directory path: `myfs`
/// is the root, `myfs:/path` that directory, and a bare `/path` (with
/// `--state-dir`) is taken as given.
fn policy_target(target: &FsPath, state_dir: Option<PathBuf>) -> Result<(PathBuf, String)> {
    let (t, dir) = resolve_target(target, state_dir)?;
    Ok((dir, target::effective_path(&t)))
}

/// `snapshot policy check`'s report. Every figure is the method's: this
/// only lays it out.
fn print_policy_check(expr: &str, r: &api::SnapPolicyCheckResult) {
    if let Some(e) = &r.error {
        // The same two-line caret rendering as `prune check`.
        let e = constellation_meta::policy_lex::PolicyError {
            offset: usize::try_from(e.offset).unwrap_or(usize::MAX),
            msg: e.message.clone(),
        };
        eprintln!("{}", e.render(expr));
        return;
    }
    println!("ok: {}", r.canonical.as_deref().unwrap_or(expr));
    match r.steady_state_bound {
        Some(bound) => println!("steady-state bound: <= {bound} snapshots"),
        None => println!("steady-state bound: none (a `*` tier keeps forever)"),
    }
    if let (Some(count), Some(horizon)) = (r.simulated_count, r.simulate_horizon_ms) {
        if r.simulate_truncated {
            // The count is where the simulation stopped, not the horizon.
            let reached = r.simulate_reached_ms.unwrap_or(0);
            println!(
                "simulated: at least {count} snapshots after {} (stopped early: the policy \
                 keeps too many to simulate the full {})",
                fmt_span_ms(reached),
                fmt_span_ms(horizon)
            );
        } else {
            println!(
                "simulated: {count} snapshots after {}",
                fmt_span_ms(horizon)
            );
        }
    }
    for w in &r.warnings {
        println!("warning: {w}");
    }
    if let Some(a) = &r.against {
        println!(
            "against {} (ino {}): would expire {} of {} snapshots",
            a.path, a.policy_ino, a.would_expire, a.snapshots
        );
        if !a.verdicts.is_empty() {
            println!("  {:<32} {:<17} KEPT BY", "NAME", "CREATED (UTC)");
            for v in &a.verdicts {
                println!(
                    "  {:<32} {:<17} {}",
                    v.name,
                    fmt_utc_ms(v.created_unix_ms),
                    policy_cli::kept_by(v)
                );
            }
        }
    }
}

fn fmt_utc_ms(ms: i64) -> String {
    jiff::Timestamp::from_millisecond(ms)
        .map(|t| t.strftime("%Y-%m-%d %H:%M").to_string())
        .unwrap_or_else(|_| ms.to_string())
}

/// A span in the units `--simulate` takes, largest first, zero units
/// left out: `8d`, `1d12h`, `1y1m` (a 365-day year and a minute: `m` is
/// minutes, as in the policy grammar), `0s`.
fn fmt_span_ms(ms: u64) -> String {
    let mut secs = ms / 1000;
    let mut out = String::new();
    for (unit, len) in [
        ("y", 365 * 86_400),
        ("d", 86_400),
        ("h", 3_600),
        ("m", 60),
        ("s", 1),
    ] {
        if secs >= len {
            out.push_str(&format!("{}{unit}", secs / len));
            secs %= len;
        }
    }
    if out.is_empty() {
        out.push_str("0s");
    }
    out
}

fn print_json<T: serde::Serialize>(value: &T) -> Result<()> {
    println!("{}", serde_json::to_string_pretty(value)?);
    Ok(())
}

/// A listing, or `empty` when there is nothing in it.
fn print_list<T: serde::Serialize>(rows: &[T], empty: &str) -> Result<()> {
    if rows.is_empty() {
        println!("{empty}");
        Ok(())
    } else {
        print_json(&rows)
    }
}

fn print_quota(q: api::QuotaStatus) -> Result<()> {
    match q.max_bytes {
        Some(cap) => println!("quota: {} / {cap} bytes used", q.used_bytes),
        None => println!("quota: {} bytes used (unlimited)", q.used_bytes),
    }
    Ok(())
}

/// `constellation daemon --upgrade`: ask the daemon to hand its views
/// over (`handover`), then wait until the new image answers `status`
/// with a higher generation.
///
/// A new image that cannot take the views over (it cannot read the handoff,
/// whose shape changes in place, `handover::HANDOVER_VERSION`, or cannot
/// resume) hands them back, and the previous binary resumes them as a
/// rollback, at a higher generation too. The daemon's process then still runs
/// the file that it ran before ([`program_of`]). If another one was wanted,
/// that fails the command: the views are intact, and a remount moves them to
/// the new build. Without `--binary` that is the one that is now at the path
/// of the daemon's program ([`installed_over`]). If it is the same file, or
/// none, the command can't tell: a path follows its file when that is
/// renamed, and the one that the daemon re-executes only the daemon knows. So
/// the answer says that it is the same program. (The versions don't tell: two
/// builds can carry the same. Nor would a word in `status`: it is the old
/// build that answers then.)
///
/// The daemon answers the request before it hands over, and the `exec`
/// can close the call's connection before that answer is out (with
/// nothing to drain it comes about a millisecond after the answer is
/// queued). A call that ends that way (`control::went_away`) is no refusal:
/// the command goes by `status` the same way, and only an answered refusal
/// fails it as "upgrade refused". When nobody listens on the daemon's
/// socket any more (the listener crosses the `exec`, so that means the
/// process is gone) it fails at once with "is gone" instead of waiting out
/// `within`.
async fn cmd_daemon_upgrade(
    state_dir: &Path,
    binary: Option<PathBuf>,
    within: std::time::Duration,
) -> Result<String> {
    let status =
        |timeout| control::call_bounded::<cm::NodeStatus>(state_dir, Default::default(), timeout);
    let before = status(daemon_lock::control_timeout())
        .await
        .context("no daemon answers for this state dir")?;
    let binary = binary
        .map(|b| std::fs::canonicalize(&b).with_context(|| format!("{}", b.display())))
        .transpose()?;
    let wanted = match &binary {
        Some(binary) => Some(file_of(binary)?),
        None => installed_over(before.handover.pid),
    };
    let old = program_of(before.handover.pid);
    match control::try_call::<cm::NodeHandoff>(
        state_dir,
        api::HandoffParams {
            target: api::HandoffTarget::Exec { binary },
            ..Default::default()
        },
        Some(within),
    )
    .await?
    {
        Ok(report) => println!("{}", report.detail),
        // The daemon answers before it hands over, and the handover runs
        // on a thread of its own: with nothing to drain it reaches the
        // `exec` in about a millisecond, and the `exec` closes this call's
        // connection (close-on-exec) — before the answer is out when the
        // control server's task was not scheduled first. That is no
        // refusal: the daemon's `status` says how the handover went.
        Err(e) if control::went_away(&e) => eprintln!(
            "no answer to the upgrade request ({}); going by the daemon's status instead",
            e.message
        ),
        Err(e) => bail!("upgrade refused: {}", e.message),
    }
    let started = std::time::Instant::now();
    let mut gone = 0;
    loop {
        if started.elapsed() > within {
            bail!("the upgraded daemon did not report serving within {within:?}");
        }
        // The new image answers once it serves; during the handover the
        // connection waits in the listener's backlog.
        let now = status(std::time::Duration::from_secs(5)).await;
        // The listener crosses the `exec` (it is inherited, so during a
        // handover a connection waits in its backlog): nobody listening
        // means the daemon's process is gone (the new image and its
        // rollback both failed to start, or it exited), not a handover
        // still under way. Two observations in a row, not one, so that a
        // single refused connect (a full backlog's `EAGAIN` reads as
        // unreachable too) does not end a healthy upgrade. This holds for
        // an answered upgrade as much as for a lost answer.
        if now.is_err()
            && matches!(
                control::ping(state_dir, std::time::Duration::from_secs(5)).await,
                Ok(false)
            )
        {
            gone += 1;
            if gone >= 2 {
                bail!(
                    "the daemon of {} is gone: it exited during the upgrade (its log says why)",
                    state_dir.display()
                );
            }
        } else {
            gone = 0;
        }
        if let Ok(now) = now {
            if now.handover.generation > before.handover.generation && !now.handover.upgrading {
                let pid = now.handover.pid;
                let serving = format!(
                    "pid {pid} generation {} version {} serving {} view(s)",
                    now.handover.generation,
                    now.version,
                    now.mounts.len()
                );
                let unchecked = || {
                    format!(
                        "the daemon was asked to upgrade and serves again ({serving}), but \
                         which program it runs could not be checked; see its log for \
                         `rolling back`"
                    )
                };
                let old = old.with_context(unchecked)?;
                if program_of(pid).with_context(unchecked)? != old {
                    return Ok(format!("upgraded: {serving}"));
                }
                if wanted.is_some_and(|wanted| wanted != old) {
                    bail!(
                        "the running program could not be replaced: it goes on serving unchanged \
                         ({serving}). The new one could not take the views over and rolled back; \
                         the daemon's log says why. Unmount and mount again to move to the new \
                         build"
                    );
                }
                return Ok(format!(
                    "upgraded: {serving} (still runs the same program file as before: if a new one \
                     was installed, it could not take the views over, and the daemon's log says \
                     why)"
                ));
            }
            if !now.handover.upgrading {
                if let Some(error) = now.handover.last_error {
                    bail!("the upgrade failed: {error}");
                }
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
}

/// The file that process `pid` runs, wherever its path leads by now.
fn program_of(pid: u32) -> Result<(u64, u64)> {
    file_of(Path::new(&format!("/proc/{pid}/exe")))
}

/// The file that is now at the path of the program that process `pid` runs.
fn installed_over(pid: u32) -> Option<(u64, u64)> {
    let path = std::fs::read_link(format!("/proc/{pid}/exe")).ok()?;
    let path = path.to_str()?;
    // (So the kernel names a file that is gone, or that another one has replaced.)
    file_of(Path::new(path.strip_suffix(" (deleted)").unwrap_or(path))).ok()
}

/// Which file `path` leads to (device and inode).
fn file_of(path: &Path) -> Result<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    let meta = std::fs::metadata(path).with_context(|| format!("{}", path.display()))?;
    Ok((meta.dev(), meta.ino()))
}

/// `<data dir>/<uuid>` (`constellation_engine::default_state_dir`, for
/// the one-shot commands that open a state dir without an engine).
fn default_state_dir(meta: &FsMeta) -> PathBuf {
    constellation_engine::default_state_dir(constellation_platform::native(), meta)
}

/// Parse a human-readable byte size for CLI flags (`10G`, `512MiB`, bare
/// integer). Suffixes K/M/G/T (and KiB/MiB/…, KB/MB/…) are binary
/// (1024-based): `10G` means 10 GiB, matching the common cache-budget
/// convention rather than SI decimal.
fn parse_byte_size(input: &str) -> Result<u64, String> {
    let s = input.trim();
    if s.is_empty() {
        return Err("empty byte size".into());
    }
    let digits = s
        .char_indices()
        .take_while(|(_, c)| c.is_ascii_digit())
        .last()
        .map(|(i, _)| i + 1)
        .unwrap_or(0);
    if digits == 0 {
        return Err(format!("invalid byte size: {input}"));
    }
    let num: u64 = s[..digits]
        .parse()
        .map_err(|e| format!("invalid byte size: {e}"))?;
    let unit = s[digits..].trim().to_ascii_lowercase();
    let mult: u64 = match unit.as_str() {
        "" | "b" => 1,
        "k" | "kb" | "ki" | "kib" => 1 << 10,
        "m" | "mb" | "mi" | "mib" => 1 << 20,
        "g" | "gb" | "gi" | "gib" => 1 << 30,
        "t" | "tb" | "ti" | "tib" => 1 << 40,
        _ => return Err(format!("unknown size unit in {input:?}")),
    };
    num.checked_mul(mult)
        .ok_or_else(|| format!("byte size overflow: {input}"))
}

/// Parse `constellation quota set` argument: `unlimited`/`0` → clear,
/// otherwise a byte size via [`parse_byte_size`].
fn parse_quota_arg(input: &str) -> Result<Option<u64>> {
    let s = input.trim();
    if s.eq_ignore_ascii_case("unlimited") || s == "0" {
        return Ok(None);
    }
    let n = parse_byte_size(s).map_err(anyhow::Error::msg)?;
    if n == 0 {
        Ok(None)
    } else {
        Ok(Some(n))
    }
}

#[cfg(test)]
mod iroh_noise_tests {
    use super::{log_stack, IROH_NOISE_TARGET};
    use std::sync::{Arc, Mutex};
    use tracing_subscriber::EnvFilter;

    struct Collect(Arc<Mutex<Vec<String>>>);
    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Collect {
        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            _: tracing_subscriber::layer::Context<'_, S>,
        ) {
            struct V(String);
            impl tracing::field::Visit for V {
                fn record_debug(&mut self, f: &tracing::field::Field, v: &dyn std::fmt::Debug) {
                    if f.name() == "message" {
                        self.0 = format!("{v:?}");
                    }
                }
            }
            let mut v = V(String::new());
            event.record(&mut v);
            self.0
                .lock()
                .unwrap()
                .push(format!("{} {}", event.metadata().level(), v.0));
        }
    }

    #[test]
    fn drops_only_the_close_last_path_line() {
        assert_eq!(IROH_NOISE_TARGET, "iroh::socket::remote_map::remote_state");
        let seen = Arc::new(Mutex::new(Vec::new()));
        let sub = log_stack(Collect(seen.clone()), EnvFilter::new("trace"), true);
        tracing::subscriber::with_default(sub, || {
            tracing::error!(target: "iroh::socket::remote_map::remote_state", "could not close last open path");
            tracing::error!(target: "iroh::socket::remote_map::remote_state", "Opening path failed");
            tracing::warn!(target: "iroh::socket::remote_map::remote_state", "multipath not negotiated");
            tracing::error!(target: "iroh::socket::remote_map::remote_state", "could not close last open path: other");
            tracing::error!(target: "other::module", "could not close last open path");
            tracing::error!("unrelated");
        });
        assert_eq!(
            *seen.lock().unwrap(),
            [
                "ERROR Opening path failed",
                "WARN multipath not negotiated",
                "ERROR could not close last open path: other",
                "ERROR could not close last open path",
                "ERROR unrelated",
            ]
        );
    }

    /// The module named in `RUST_LOG` is not filtered at all.
    #[test]
    fn a_rust_log_naming_the_module_keeps_the_line() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let sub = log_stack(Collect(seen.clone()), EnvFilter::new("trace"), false);
        tracing::subscriber::with_default(sub, || {
            tracing::error!(target: "iroh::socket::remote_map::remote_state", "could not close last open path");
        });
        assert_eq!(
            *seen.lock().unwrap(),
            ["ERROR could not close last open path"]
        );
    }

    /// The stack caps the level like its `EnvFilter` does; `None` (no hint)
    /// would keep every callsite's level check on the slow path.
    #[test]
    fn the_stack_keeps_the_env_filters_level_hint() {
        let sub = log_stack(
            Collect(Arc::default()),
            EnvFilter::new("info,iroh=warn"),
            true,
        );
        assert_eq!(
            tracing::Subscriber::max_level_hint(&sub),
            Some(tracing::level_filters::LevelFilter::INFO)
        );
    }

    /// Counts the spans the subscriber builds.
    struct Spans(Arc<Mutex<u32>>);
    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Spans {
        fn on_new_span(
            &self,
            _: &tracing::span::Attributes<'_>,
            _: &tracing::span::Id,
            _: tracing_subscriber::layer::Context<'_, S>,
        ) {
            *self.0.lock().unwrap() += 1;
        }
    }

    /// With `iroh=warn`, the iroh noise of the P2P chunk path (info events,
    /// debug and trace spans) is dropped before a span is built, while its
    /// warnings and errors stay visible. A span the filter keeps still counts.
    #[test]
    fn a_target_the_filter_disables_builds_no_span_and_keeps_warn_and_error() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let built = Arc::new(Mutex::new(0));
        struct Both(Collect, Spans);
        impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Both {
            fn on_new_span(
                &self,
                a: &tracing::span::Attributes<'_>,
                i: &tracing::span::Id,
                c: tracing_subscriber::layer::Context<'_, S>,
            ) {
                self.1.on_new_span(a, i, c);
            }
            fn on_event(
                &self,
                e: &tracing::Event<'_>,
                c: tracing_subscriber::layer::Context<'_, S>,
            ) {
                self.0.on_event(e, c);
            }
        }
        let sub = log_stack(
            Both(Collect(seen.clone()), Spans(built.clone())),
            EnvFilter::new("info,iroh=warn"),
            true,
        );
        tracing::subscriber::with_default(sub, || {
            for _ in 0..10 {
                let span = tracing::debug_span!(target: "iroh::socket::transports", "poll_send");
                let _in = span.enter();
                tracing::info!(target: "iroh::socket::transports", "noise");
            }
            let _kept = tracing::info_span!(target: "constellation", "kept").entered();
            tracing::warn!(target: "iroh::socket::remote_map::remote_state", "w");
            tracing::error!(target: "iroh::socket::transports", "e");
            tracing::error!(target: "iroh::socket::remote_map::remote_state", "could not close last open path");
        });
        assert_eq!(*built.lock().unwrap(), 1, "only the info span of ours");
        assert_eq!(*seen.lock().unwrap(), ["WARN w", "ERROR e"]);
    }
}

#[cfg(test)]
mod fmt_span_tests {
    use super::fmt_span_ms;

    #[test]
    fn spans_print_every_nonzero_unit_largest_first() {
        assert_eq!(fmt_span_ms(8 * 86_400_000), "8d");
        assert_eq!(fmt_span_ms(36 * 3_600_000), "1d12h");
        // The review's `525601m`: a year and a minute.
        assert_eq!(fmt_span_ms(525_601 * 60_000), "1y1m");
        assert_eq!(fmt_span_ms(4095 * 60_000 + 1500), "2d20h15m1s");
        assert_eq!(fmt_span_ms(999), "0s");
    }
}

#[cfg(test)]
mod state_dir_lock_tests {
    use super::*;

    /// `gc` and `fsck` without a daemon: not beside a process that has the state
    /// directory, never on or over a store that nothing says whose it is, and a store
    /// loaded for the command goes with it.
    #[test]
    fn a_command_without_a_daemon_removes_only_what_it_loaded() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let tmp = tempfile::tempdir().unwrap();
        let (state, db) = (tmp.path(), tmp.path().join("meta.db"));
        let memory = object_store::memory::InMemory::new();
        let logs = constellation_store_s3::LogStore::new(std::sync::Arc::new(memory));
        let run = |ok: bool| {
            let work = |meta: std::sync::Arc<constellation_meta::Meta>| async move {
                assert_eq!(meta.kv_get("node_id")?, None);
                anyhow::ensure!(ok, "the work failed");
                Ok(())
            };
            let done = rt.block_on(without_daemon(state, &logs, work));
            done.map_err(|e| format!("{e:#}"))
        };
        let held = daemon_lock::try_lock(state).unwrap().expect("free");
        assert!(run(true).unwrap_err().contains("daemon.lock is held"));
        assert!(!db.exists());
        drop(held);
        run(true).unwrap();
        assert!(!db.exists());
        assert_eq!(run(false).unwrap_err(), "the work failed");
        assert!(!db.exists());
        let meta = constellation_meta::Meta::open(&db).unwrap();
        meta.kv_set_durable("whose", "unknown").unwrap();
        drop(meta);
        let err = run(true).unwrap_err();
        assert!(
            err.contains("has no node id") && err.contains("move it away"),
            "{err}"
        );
        let meta = constellation_meta::Meta::open(&db).unwrap();
        assert_eq!(meta.kv_get("whose").unwrap().as_deref(), Some("unknown"));
    }

    /// The store of a node that is not mounted stays when the command ends.
    #[test]
    fn a_command_without_a_daemon_keeps_the_nodes_own_store() {
        use constellation_engine::{Engine, EngineConfig, EngineProfile, P2pMode};
        let rt = tokio::runtime::Runtime::new().unwrap();
        let tmp = tempfile::tempdir().unwrap();
        let (bucket, state) = (tmp.path().join("bucket"), tmp.path().join("state"));
        std::fs::create_dir(&bucket).unwrap();
        let url = format!("file://{}", bucket.display());
        let store = rt.block_on(backend::open_backend(&url)).unwrap();
        let fs = FsMeta::new(1024 * 1024, "raw");
        rt.block_on(ChunkStore::new(store.clone()).create_fs(&fs))
            .unwrap();
        // (A runtime of its own: its last tasks end with it, as with a daemon's process.)
        let daemon = tokio::runtime::Runtime::new().unwrap();
        let config = EngineConfig {
            state_dir: Some(state.clone()),
            cache_size: 64 * 1024 * 1024,
            runtime: Some(daemon.handle().clone()),
            ..EngineConfig::new(url)
        };
        let profile = EngineProfile {
            p2p: P2pMode::Off,
            ..EngineProfile::desktop()
        };
        let host = constellation_platform::HostServices::native();
        let engine = Engine::start(config, host, profile).unwrap();
        engine.shutdown().unwrap();
        drop(engine);
        daemon.shutdown_timeout(std::time::Duration::from_secs(10));
        let closed = || constellation_meta::Meta::open(state.join("meta.db")).is_ok();
        assert!((0..20).any(|_| closed()));
        let logs = constellation_store_s3::LogStore::new(store);
        let node = |meta: std::sync::Arc<constellation_meta::Meta>| async move {
            Ok(meta.kv_get("node_id")?)
        };
        for _ in 0..2 {
            let found = rt.block_on(without_daemon(&state, &logs, node)).unwrap();
            assert_eq!(found.as_deref(), Some("1"));
        }
    }

    /// What an unfinished rebuild left goes, by its exact names, before the store
    /// opens, and only when no other process has the state directory.
    #[test]
    fn a_leftover_rebuild_goes_with_the_lock_only() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path();
        let left = [
            ".replica-rebuild.db",
            ".replica-rebuild.bootstrap-nodes",
            "meta.bootstrap-nodes",
        ];
        let kept = ["meta.db", ".replica-rebuild.db.old", "cache"];
        for name in left.iter().chain(&kept) {
            std::fs::create_dir(state.join(name)).unwrap();
            std::fs::write(state.join(name).join("file"), "x").unwrap();
        }
        let there = |name: &&str| state.join(name).join("file").exists();
        let held = daemon_lock::try_lock(state).unwrap().expect("free");
        let other = take_state_dir_lock(state, None).unwrap();
        assert!(matches!(other, LockOutcome::Attach));
        assert!(left.iter().all(there), "another process has the lock");
        let ours = take_state_dir_lock(state, Some(held)).unwrap();
        assert!(matches!(ours, LockOutcome::BecomeDaemon));
        assert!(!left.iter().any(there));
        assert!(kept.iter().all(there));
    }
}

#[cfg(test)]
mod parse_byte_size_tests {
    use super::*;

    #[test]
    fn binary_suffixes() {
        assert_eq!(parse_byte_size("10G").unwrap(), 10 << 30);
        assert_eq!(parse_byte_size("10GiB").unwrap(), 10 << 30);
        assert_eq!(parse_byte_size("10g").unwrap(), 10 << 30);
        assert_eq!(parse_byte_size("64M").unwrap(), 64 << 20);
        assert_eq!(parse_byte_size("64MiB").unwrap(), 64 << 20);
        assert_eq!(parse_byte_size("512KiB").unwrap(), 512 << 10);
        assert_eq!(parse_byte_size("1T").unwrap(), 1 << 40);
    }

    #[test]
    fn bare_bytes_and_whitespace() {
        assert_eq!(parse_byte_size("10737418240").unwrap(), 10 << 30);
        assert_eq!(parse_byte_size(" 64M ").unwrap(), 64 << 20);
        assert_eq!(parse_byte_size("0").unwrap(), 0);
    }

    #[test]
    fn rejects_junk() {
        assert!(parse_byte_size("").is_err());
        assert!(parse_byte_size("G").is_err());
        assert!(parse_byte_size("10X").is_err());
        assert!(parse_byte_size("10.5G").is_err());
    }

    #[test]
    fn mount_default_is_unset_and_falls_back_at_mount_time() {
        // Plan 21, step 4: cache_size is now `Option<u64>` so
        // `merge_and_save` can tell "not given" from "given as zero";
        // the 10 GiB default is applied when actually mounting, not by
        // clap. See `cmd_mount`.
        let cli = Cli::try_parse_from([
            "constellation",
            "mount",
            "/",
            "/mnt",
            "--s3",
            "file:///tmp/x",
        ])
        .unwrap();
        match cli.command {
            Command::Mount { cache_size, .. } => assert_eq!(cache_size, None),
            _ => panic!("expected Mount"),
        }
    }

    #[test]
    fn mount_accepts_human_cache_size() {
        let cli = Cli::try_parse_from([
            "constellation",
            "mount",
            "/",
            "/mnt",
            "--s3",
            "file:///tmp/x",
            "--cache-size",
            "64M",
        ])
        .unwrap();
        match cli.command {
            Command::Mount { cache_size, .. } => assert_eq!(cache_size, Some(64 << 20)),
            _ => panic!("expected Mount"),
        }
    }

    #[test]
    fn bare_web_ui_defaults_to_8080() {
        let cli = Cli::try_parse_from([
            "constellation",
            "mount",
            "/",
            "/mnt",
            "--s3",
            "file:///tmp/x",
            "--web-ui",
        ])
        .unwrap();
        match cli.command {
            Command::Mount { web_ui, .. } => assert_eq!(web_ui, Some(8080)),
            _ => panic!("expected Mount"),
        }
    }

    #[test]
    fn repair_mount_record_needs_the_operators_word() {
        let parse = |extra: &[&str]| {
            let mut args = vec!["constellation", "repair", "mount-record", "fs"];
            args.extend_from_slice(extra);
            Cli::try_parse_from(args)
        };
        assert!(parse(&["--state-dir", "/d"]).is_err());
        assert!(parse(&["--no-newer-directory", "--state-dir", "/d"]).is_ok());
    }

    #[test]
    fn repair_abandon_parses() {
        let parse = |extra: &[&str]| {
            let mut args = vec!["constellation", "repair", "abandon", "fs"];
            args.extend_from_slice(extra);
            Cli::try_parse_from(args)
        };
        let fields = |extra: &[&str]| match parse(extra).unwrap().command {
            Command::Repair {
                command:
                    RepairCommand::Abandon {
                        epoch,
                        gen,
                        node,
                        force,
                        ..
                    },
            } => (epoch, gen, node, force),
            _ => panic!("expected repair abandon"),
        };
        assert_eq!(fields(&["--epoch", "7"]), (Some(7), None, None, false));
        assert_eq!(fields(&["--gen", "2"]), (None, Some(2), None, false));
        assert_eq!(
            fields(&["--gen", "2", "--force"]),
            (None, Some(2), None, true)
        );
        assert_eq!(fields(&["--node", "3"]), (None, None, Some(3), false));
        assert_eq!(
            fields(&["--node", "3", "--gen", "2", "--force"]),
            (None, Some(2), Some(3), true)
        );
        // `--force` is for a stream.
        assert!(parse(&["--epoch", "7", "--force"]).is_err());
        // One of the three; a lease claim's group does not go with a stream.
        assert!(parse(&[]).is_err());
        assert!(parse(&["--epoch", "7", "--gen", "2"]).is_err());
        assert!(parse(&["--epoch", "7", "--node", "3"]).is_err());
        // The old name is gone (no alias).
        let mut old = vec!["constellation", "repair", "abandon-group", "fs"];
        old.extend_from_slice(&["--epoch", "7"]);
        assert!(Cli::try_parse_from(old).is_err());
    }

    #[test]
    fn a_generation_is_shown_as_its_epoch_and_counter() {
        assert_eq!(gen_label(10), "10");
        assert_eq!(gen_label((3 << 32) | 7), "3:7 (12884901895)");
    }

    #[test]
    fn status_lines_name_the_sticky_streams_and_the_last_end() {
        let mut st = api::StickyStatus::default();
        assert!(render_sticky(&st).is_empty());
        st.streams.push(api::StickyStreamStatus {
            node: 2,
            gen: 7,
            dirs: vec![5, 6],
            paths: vec!["/a".into(), "/b".into()],
            kind: "sticky".into(),
            age_ms: 12_500,
            mine: false,
            lost_row: None,
            sealed_backups: Vec::new(),
            awaits_root: false,
            disk_only: false,
            blocked: None,
        });
        st.last_end = Some(api::StickyEndStatus {
            reason: "command".into(),
            gen: 6,
            dirs: vec![4],
            ago_ms: 3_000,
        });
        let lines = render_sticky(&st);
        assert_eq!(lines.len(), 2, "{lines:?}");
        assert!(lines[0].contains("node 2"), "{}", lines[0]);
        assert!(lines[0].ends_with("age 12s: /a, /b"), "{}", lines[0]);
        st.streams[0].lost_row = Some(4);
        assert!(render_sticky(&st)[0].contains("/a, /b (row 4 was lost"));
        st.streams[0].lost_row = None;
        st.streams[0].sealed_backups = vec![4];
        st.streams[0].awaits_root = true;
        let line = &render_sticky(&st)[0];
        assert!(line.contains("no copy of its rows any more on node(s) 4"));
        assert!(line.contains("until the root confirms it"), "{line}");
        st.streams[0].disk_only = true;
        assert!(render_sticky(&st)[0].contains("confirmed on this machine's disk only"));
        // A holder that is not reached: said first, with what to do.
        st.streams[0].blocked = Some(api::BlockedSubtreeStatus {
            unreachable_ms: 61_000,
            waiting_requests: 2,
            todo: "node 2 holds this folder".into(),
        });
        assert_eq!(
            render_sticky(&st)[0],
            "BLOCKED: /a, /b: node 2 holds it and has not been reached for 61s; 2 request(s) \
             wait here, new changes there are refused: node 2 holds this folder"
        );
        assert!(lines[1].contains("command"), "{}", lines[1]);
    }

    /// An unmount that waits must not read as nearly done on a number nobody read.
    #[test]
    fn the_wait_for_the_drain_says_what_it_could_not_read() {
        let mut status = api::StatusReport::default();
        status.held.not_read = vec!["pending_uploads: damaged".into()];
        for (uploads, records, says) in [
            (Some(0), Some(0), "shipping its last records"),
            (
                Some(2),
                Some(0),
                "2 uploads (0B) and 0 journal records left",
            ),
            (
                None,
                Some(0),
                "could not be read (pending_uploads: damaged)",
            ),
            (Some(0), None, "could not be read"),
        ] {
            status.writeback.pending_uploads = uploads;
            status.spool.journal_backlog = records;
            let line = drain_left(&status);
            assert!(line.contains(says), "{uploads:?} {records:?}: {line}");
        }
    }

    #[test]
    fn status_line_names_the_waiting_generation() {
        let mut d = api::DelegationReport::default();
        assert!(render_waiting_generations(&d).is_empty());
        d.waiting.push(api::WaitingGenerationStatus {
            gen: 10,
            dirs: vec![6],
            delegate: 3,
            waited_ms: 61_000,
            delegate_heard_ms: Some(70_000),
            tail: None,
            members: vec![api::WaitingMemberStatus {
                node: 4,
                strict: true,
                previous_root: false,
                asked_ms: Some(2_000),
                failed_ms: Some(2_000),
                answered_ms: None,
                heard_ms: None,
            }],
        });
        d.waiting.push(api::WaitingGenerationStatus {
            gen: 11,
            dirs: vec![7],
            delegate: 3,
            waited_ms: 5_000,
            delegate_heard_ms: None,
            tail: Some(api::TailInHandStatus {
                from: 4,
                cursor: 3,
                end: 9,
            }),
            members: Vec::new(),
        });
        let lines = render_waiting_generations(&d);
        assert_eq!(lines.len(), 2, "{lines:?}");
        assert!(
            lines[0].contains("delegation generation 10 "),
            "{}",
            lines[0]
        );
        assert!(lines[0].contains("answered never"), "{}", lines[0]);
        assert!(lines[0].contains("unreachable 2 s ago"), "{}", lines[0]);
        assert!(
            lines[0].contains("delegate node 3, heard 70 s ago"),
            "{}",
            lines[0]
        );
        assert!(lines[0].contains("heard never"), "{}", lines[0]);
        assert!(
            lines[0].contains("If they do not come back"),
            "{}",
            lines[0]
        );
        // A tail in hand is no lost group: no command offered.
        assert!(!lines[1].contains("repair abandon"), "{}", lines[1]);
        assert!(!lines[1].contains("stuck-changes"), "{}", lines[1]);
        assert!(lines[1].contains("appended through 3 of 9"), "{}", lines[1]);
    }

    #[test]
    fn status_line_says_why_delegations_are_paused() {
        let mut held = api::HeldStatus::default();
        assert!(render_waiting_ends(&held).is_empty());
        let named = |ino, path: Option<&str>| api::HeldFileStatus {
            ino,
            path: path.map(str::to_string),
        };
        held.waiting_ends.push(api::WaitingEndStatus {
            gen: "10".into(),
            node: 3,
            dirs: vec![named(6, Some("/a"))],
            files: vec![named(7, None)],
            uploaders: vec![],
            uploaders_error: None,
            age_s: 90,
        });
        let lines = render_waiting_ends(&held);
        assert_eq!(lines.len(), 1, "{lines:?}");
        for part in [
            "new delegations are paused (locks are not)",
            "directories that other nodes give back wait too",
            "waited for 90 s",
            "delegation 10 of node 3 ended or gives directories back (/a (inode 6))",
            "a chunk of inode 7 ",
        ] {
            assert!(lines[0].contains(part), "{part}: {}", lines[0]);
        }
        // The node to start comes first, what loses changes last.
        let start = lines[0].find("normally node 3").unwrap();
        assert!(start < lines[0].find("does not come back").unwrap());
        assert!(lines[0].find("does not come back") < lines[0].find("change nothing"));
        // Another node said that it has the chunk.
        held.waiting_ends[0].uploaders = vec![5];
        let lines = render_waiting_ends(&held);
        assert!(lines[0].contains("Node 5 still has it"), "{}", lines[0]);
        assert!(!lines[0].contains("repair drop-held"), "{}", lines[0]);
        assert!(lines[0].contains("stuck-changes"), "{}", lines[0]);
        // Who has it could not be read: no node is named, and nothing is to be discarded.
        held.waiting_ends[0].uploaders = vec![];
        held.waiting_ends[0].uploaders_error = Some("damaged".into());
        let line = render_waiting_ends(&held).remove(0);
        assert!(line.contains("not known now (could not be read: damaged)"));
        assert!(
            !line.contains("normally")
                && !line.contains("drop-held")
                && !line.contains("stuck-changes"),
            "{line}"
        );
    }

    #[test]
    fn a_drop_shows_what_it_takes_and_its_risks() {
        let preview = api::DropHeldPreview {
            changes: vec![
                api::DropHeldChange {
                    rid: Some("1.2.3".into()),
                    changes: vec!["write /f".into()],
                    ..Default::default()
                },
                api::DropHeldChange {
                    end: api::DropHeldEnd::TriedAgain,
                    asker: Some(7),
                    ..Default::default()
                },
                api::DropHeldChange {
                    end: api::DropHeldEnd::Stays,
                    ..Default::default()
                },
            ],
            risks: vec!["S3 is away".into()],
            not_known: vec!["the weather".into()],
            ..Default::default()
        };
        let lines = render_drop_changes(&preview);
        assert_eq!(
            lines[0],
            "write /f (request 1.2.3): given up, its content goes to a copy"
        );
        for word in ["tried again", "node 7 asks again", "can fail", "lost"] {
            assert!(lines[1].contains(word), "{lines:?}");
        }
        assert!(lines[2].contains("stays"), "{lines:?}");
        assert!(lines[3].starts_with("This is not safe if"), "{lines:?}");
        assert_eq!(
            lines[4..],
            [
                "No older program can read the file system after a drop: update all nodes first.",
                "Now: S3 is away.",
                "Not known here: the weather."
            ]
        );
    }

    #[test]
    fn status_names_a_node_that_is_heard_and_does_not_answer() {
        let peer = |node_id, heard_unanswering| api::PeerStatus {
            node_id,
            heard_unanswering,
            ..Default::default()
        };
        let p2p = api::P2pStatus {
            peers: vec![peer(1, true), peer(3, false)],
            ..Default::default()
        };
        assert_eq!(
            render_heard_unanswering(2, &p2p),
            [
                "WARNING: node 2 hears from node 1 but gets no answer to its requests; the \
                 network between them may work in one direction only, and operations may fail \
                 until requests get through again"
            ]
        );
    }

    #[test]
    fn status_line_names_the_waiting_group() {
        let mut lease = api::LeaseStatus::default();
        assert_eq!(render_waiting_for_group(&lease), None);
        lease.waiting_for_group = Some(api::WaitingForGroupStatus {
            epoch: 4,
            waited_ms: 12_000,
            sources: vec![2, 3],
            refused_by: vec![],
            advice: "no answer from node(s) 2, 3".into(),
            asking: true,
            asked_ms_ago: 0,
        });
        let line = render_waiting_for_group(&lease).unwrap();
        assert!(line.contains("epoch 4"), "{line}");
        assert!(line.contains("2, 3"), "{line}");
        assert!(line.contains("12 s"), "{line}");

        let w = lease.waiting_for_group.as_mut().unwrap();
        w.refused_by = vec![2];
        w.advice = "node(s) 2 refused".into();
        let line = render_waiting_for_group(&lease).unwrap();
        assert!(line.contains("node(s) 2 refused"), "{line}");

        let w = lease.waiting_for_group.as_mut().unwrap();
        (w.asking, w.asked_ms_ago) = (false, 90_000);
        let line = render_waiting_for_group(&lease).unwrap();
        assert!(line.contains("ended waiting"), "{line}");
        assert!(line.contains("last asked 90 s ago"), "{line}");
    }

    #[test]
    fn web_ui_port_override() {
        let cli = Cli::try_parse_from([
            "constellation",
            "mount",
            "/",
            "/mnt",
            "--s3",
            "file:///tmp/x",
            "--web-ui",
            "9090",
        ])
        .unwrap();
        match cli.command {
            Command::Mount { web_ui, .. } => assert_eq!(web_ui, Some(9090)),
            _ => panic!("expected Mount"),
        }
    }
}

#[cfg(test)]
mod target_tests {
    use super::*;
    use clap::CommandFactory;

    /// What a command does with `myfs:/sub`.
    #[derive(Debug, PartialEq, Eq)]
    enum Takes {
        /// Acts on that subtree.
        Subtree,
        /// Is refused.
        WholeFs,
        /// Is refused, and points to this option of its own.
        WholeFsOr(&'static str),
    }
    use Takes::*;

    /// `--from-log` never writes, so it has nothing to do with a repair or a
    /// node's state, and its options mean nothing without it.
    #[test]
    fn fsck_from_log_goes_with_its_own_options_only() {
        for (args, fits) in [
            ("--from-log", true),
            (
                "--from-log --commit 3 --work-dir /tmp --max-differences 5",
                true,
            ),
            ("--from-log --repair", false),
            ("--from-log --state-dir /s", false),
            ("--commit 3", false),
            ("--work-dir /tmp", false),
            ("--max-differences 5", false),
            ("", true),
            ("--repair --state-dir /s", true),
        ] {
            let command = ["constellation", "fsck", "myfs"].into_iter();
            let parsed = Cli::try_parse_from(command.chain(args.split_whitespace()));
            assert_eq!(parsed.is_ok(), fits, "{args:?}");
        }
    }

    /// A bucket that is not there is an error, and is not made.
    #[test]
    fn fsck_from_log_does_not_make_a_missing_bucket() {
        let dir = tempfile::tempdir().unwrap();
        let bucket = dir.path().join("bucket");
        let url = format!("file://{}", bucket.display());
        let pin = e2e_pin::PinTarget::for_target(&target::Target::Raw("fs".into()), &url);
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(check_from_log(&url, &pin, None, None, 1))
            .unwrap_err();
        assert!(!bucket.exists());
    }

    /// `heal keep` holds the directory's lock until it has its result, takes
    /// none where there is no store, and refuses one that is held.
    #[test]
    fn heal_keep_holds_the_lock_and_makes_no_state_directory() {
        let dir = tempfile::tempdir().unwrap();
        let bucket = dir.path().join("bucket");
        std::fs::create_dir(&bucket).unwrap();
        let url = format!("file://{}", bucket.display());
        let pin = e2e_pin::PinTarget::for_target(&target::Target::Raw("fs".into()), &url);
        let rt = tokio::runtime::Runtime::new().unwrap();
        let fsmeta = FsMeta::new(1 << 20, "raw");
        let backend = rt.block_on(backend::open_backend(&url)).unwrap();
        rt.block_on(ChunkStore::new(backend).create_fs(&fsmeta))
            .unwrap();
        let state = dir.path().join("state");
        let asked = |progress: Box<dyn Fn(&str) + Send + Sync>| HealKeep {
            state_dir: state.clone(),
            to: dir.path().join("keep"),
            dry_run: false,
            plain: false,
            progress,
        };
        let none = rt.block_on(heal_keep(&url, &pin, asked(Box::new(|_| {}))));
        assert!(none.is_err());
        assert!(!state.exists());

        let meta = constellation_meta::Meta::open(state.join("meta.db")).unwrap();
        meta.kv_set("fs_uuid", &fsmeta.uuid.to_string()).unwrap();
        drop(meta);
        let held = daemon_lock::try_lock(&state).unwrap().unwrap();
        let Err(refused) = rt.block_on(heal_keep(&url, &pin, asked(Box::new(|_| {})))) else {
            panic!("a result beside a daemon");
        };
        assert!(refused.to_string().contains("a daemon runs"), "{refused}");
        drop(held);

        // At every stage, the lock can't be taken.
        let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let (told, of) = (seen.clone(), state.clone());
        let progress = Box::new(move |line: &str| {
            let free = daemon_lock::try_lock(&of).unwrap().is_some();
            told.lock().unwrap().push((line.to_string(), free));
        });
        rt.block_on(heal_keep(&url, &pin, asked(progress))).unwrap();
        let seen = seen.lock().unwrap();
        let last = seen.iter().any(|(line, _)| line == "writing the files");
        assert!(last, "{seen:?}");
        assert!(seen.iter().all(|(_, free)| !free), "{seen:?}");
        assert!(daemon_lock::try_lock(&state).unwrap().is_some());
    }

    /// The contents are written unencrypted, so an encrypted file system
    /// wants `--plain`.
    #[test]
    fn heal_keep_of_an_encrypted_file_system_wants_plain() {
        let dir = tempfile::tempdir().unwrap();
        let bucket = dir.path().join("bucket");
        std::fs::create_dir(&bucket).unwrap();
        let url = format!("file://{}", bucket.display());
        let pin = e2e_pin::PinTarget::for_target(&target::Target::Raw("fs".into()), &url);
        let rt = tokio::runtime::Runtime::new().unwrap();
        let mut fsmeta = FsMeta::new(1 << 20, "raw");
        fsmeta.e2e = true;
        fsmeta.keyring = Some(replicix_chunkfmt::create_keyring_block("pw").unwrap());
        let backend = rt.block_on(backend::open_backend(&url)).unwrap();
        rt.block_on(ChunkStore::new(backend).create_fs(&fsmeta))
            .unwrap();
        let state = dir.path().join("state");
        let meta = constellation_meta::Meta::open(state.join("meta.db")).unwrap();
        meta.kv_set("fs_uuid", &fsmeta.uuid.to_string()).unwrap();
        drop(meta);
        let keep = dir.path().join("keep");
        let request = HealKeep {
            state_dir: state,
            to: keep.clone(),
            dry_run: false,
            plain: false,
            progress: Box::new(|_| {}),
        };
        let Err(refused) = rt.block_on(heal_keep(&url, &pin, request)) else {
            panic!("contents of an encrypted file system without --plain");
        };
        assert!(refused.to_string().contains("--plain"), "{refused}");
        assert!(!keep.exists());
    }

    /// Every command with a TARGET (written `@`).
    const COMMANDS: &[(&str, Takes)] = &[
        ("mount @", Subtree),
        ("umount @", Subtree),
        ("pin @", Subtree),
        ("unpin @", Subtree),
        ("offline @", Subtree),
        ("online @", Subtree),
        ("delegate @ --to 1", Subtree),
        ("undelegate @", Subtree),
        ("release @", Subtree),
        ("inspect @", Subtree),
        ("clone @ /copy", Subtree),
        ("snapshot create @", Subtree),
        ("snapshot ls @", Subtree),
        ("snapshot space @", Subtree),
        ("snapshot delete @", Subtree),
        ("snapshot hold @", Subtree),
        ("snapshot release @", Subtree),
        ("snapshot policy set @ 1h:1d", Subtree),
        ("snapshot policy show @", Subtree),
        ("snapshot policy ls @", Subtree),
        ("snapshot policy rm @", Subtree),
        ("snapshot policy pause @", Subtree),
        ("snapshot policy resume @", Subtree),
        ("snapshot policy check 1h:1d --against @", Subtree),
        ("doctor @", WholeFs),
        ("daemon @ --upgrade", WholeFs),
        ("status @", WholeFs),
        ("pins @", WholeFs),
        ("kept-aside @", WholeFs),
        ("designations @", WholeFs),
        ("delegations @", WholeFs),
        ("reintegrate @", WholeFs),
        ("leave @", WholeFs),
        ("write-mode @ back", WholeFs),
        ("lifecycle @ resumed", WholeFs),
        ("fsck @", WholeFs),
        ("heal keep @ --to /k", WholeFs),
        ("repair drop-held @ 5", WholeFs),
        ("repair abandon @ --epoch 1", WholeFs),
        ("repair designation @ 5", WholeFs),
        ("repair mount-record @ --no-newer-directory", WholeFs),
        ("gc run @", WholeFs),
        ("gc verify @", WholeFs),
        ("snapshot sched status @", WholeFs),
        ("snapshot sched run @", WholeFs),
        ("quota get @", WholeFsOr("--subtree")),
        ("quota set @ 10G", WholeFsOr("--subtree")),
        ("prune ls @", WholeFs),
        ("prune run @", WholeFsOr("--path")),
        ("prune status @", WholeFs),
        ("cache ls @", WholeFs),
        ("cache stat @", WholeFs),
        ("cache prune @", WholeFs),
        ("log tail @", WholeFs),
        ("debug snap-refs @ id", WholeFs),
        ("fs passwd @", WholeFs),
        ("fs restore-gc-pointer @", WholeFs),
        ("fs set epoch-slack @ 1", WholeFs),
    ];

    /// A command for a whole file system refuses a subtree as it is parsed, and
    /// says what to type: `quota set myfs:/sub 10G` capped the whole file system.
    #[test]
    fn a_command_takes_a_subtree_or_refuses_it() {
        for (command, takes) in COMMANDS {
            let parse = |target: &str| {
                let args = command
                    .split(' ')
                    .map(|a| if a == "@" { target } else { a });
                Cli::try_parse_from(std::iter::once("constellation").chain(args)).map(drop)
            };
            for whole in ["myfs", "myfs:", "myfs:/", "/"] {
                parse(whole).unwrap_or_else(|e| panic!("{command} on {whole}: {e}"));
            }
            for (target, whole) in [("myfs:/sub", "myfs"), ("/sub", "/")] {
                let option = match takes {
                    Subtree => {
                        parse(target).unwrap_or_else(|e| panic!("{command} on {target}: {e}"));
                        continue;
                    }
                    WholeFs => None,
                    WholeFsOr(option) => Some(option),
                };
                let refused = parse(target).expect_err(command);
                assert_eq!(refused.exit_code(), 2, "{command}");
                let said = refused.to_string();
                let name = command.split(" @").next().unwrap();
                let directory = match option {
                    Some(option) => format!("`{whole} {option} /sub`"),
                    None => "not available for a directory".into(),
                };
                for part in [
                    format!("`constellation {name}` acts on the whole file system"),
                    "not only on /sub".into(),
                    format!("give `{whole}`"),
                    directory,
                ] {
                    assert!(said.contains(&part), "{command}: no {part:?} in {said}");
                }
            }
        }
    }

    /// No command with a TARGET is missing above.
    #[test]
    fn every_command_with_a_target_is_in_the_table() {
        fn walk(command: &clap::Command, path: &str, found: &mut Vec<String>) {
            for sub in command.get_subcommands() {
                let path = format!("{path} {}", sub.get_name());
                let targets = ["target", "targets", "against"];
                if sub
                    .get_arguments()
                    .any(|a| targets.contains(&a.get_id().as_str()))
                {
                    found.push(path.trim().to_string());
                }
                walk(sub, &path, found);
            }
        }
        let mut found = Vec::new();
        walk(&Cli::command(), "", &mut found);
        found.sort();
        let named = |command: &str| {
            let command = command.split(" @").next().unwrap();
            command.split(" 1h:1d").next().unwrap().to_string()
        };
        let mut listed: Vec<String> = COMMANDS.iter().map(|(c, _)| named(c)).collect();
        listed.sort();
        assert_eq!(found, listed);
    }

    /// `release pool:/sub` of a name the registry does not know released every
    /// sticky grant of the node.
    #[test]
    fn release_names_only_the_subtree_it_was_given() {
        let root = tempfile::tempdir().unwrap();
        let registry = root.path().join("registry.toml");
        let mut reg = registry::Registry::load_locked_at(registry.clone()).unwrap();
        let known = registry::FsOverrides {
            s3: Some("file:///nowhere".into()),
            ..Default::default()
        };
        reg.merge_and_save("myfs", known).unwrap();
        drop(reg);
        let manager = manager::Manager::at(registry, constellation_platform::native().clone());
        let paths = |target: &str, dirs: &[&str]| {
            let dirs = dirs.iter().map(|d| d.to_string()).collect();
            release_paths(&manager.resolve(target).unwrap(), dirs)
        };
        for target in ["myfs:/sub", "pool:/sub", "/sub"] {
            assert_eq!(paths(target, &[]).unwrap(), ["/sub"], "{target}");
            paths(target, &["/d"]).expect_err(target);
        }
        for target in ["myfs", "pool", "myfs:/", "pool:/", "/"] {
            assert!(paths(target, &[]).unwrap().is_empty(), "{target}");
            assert_eq!(paths(target, &["/d"]).unwrap(), ["/d"], "{target}");
        }
    }
}

#[cfg(test)]
mod upgrade_tests {
    use super::*;
    use constellation_control::transport::{ensure_socket_dir, record_socket, UnixSocketListener};

    /// How the stand-in daemon of
    /// [`upgrade_goes_by_the_new_images_status_when_the_handoff_answer_is_lost`]
    /// leaves the `node.handoff` call.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum OldImage {
        /// It "execs" before the answer is out: the call's connection
        /// closes unanswered and the next image serves the inherited
        /// listener at the next generation.
        ExecsBeforeAnswering,
        /// It refuses the upgrade (an answered refusal).
        Refuses,
        /// It exits before answering, and no image serves after it.
        ExitsBeforeAnswering,
    }

    #[test]
    fn a_node_that_cannot_follow_the_log_says_so_first() {
        let mut s = status(1, 0);
        s.pending = api::NOTHING_PENDING.into();
        assert_eq!(render_status_head(&s), [api::NOTHING_PENDING]);

        s.cannot_follow_log = Some("this node cannot follow the log".into());
        s.pending = "3 journal row(s)".into();
        assert_eq!(
            render_status_head(&s),
            [
                "WARNING: this node cannot follow the log",
                "3 journal row(s)"
            ]
        );
    }

    #[test]
    fn a_node_that_may_show_old_contents_says_so_first() {
        assert_eq!(render_old_contents(None), None);
        let mut old = api::OldContentsStatus {
            warning: api::OLD_CONTENTS_WARNING.into(),
            epoch: 3,
            first_number: 7,
            times: 2,
            kept_changes: 5,
            ..Default::default()
        };
        let line = render_old_contents(Some(&old)).unwrap();
        assert_eq!(
            line,
            format!(
                "WARNING: {} (first found in epoch 3 from number 7; found 2 time(s), 5 change(s) \
                 kept aside)",
                api::OLD_CONTENTS_WARNING
            )
        );
        old.error = Some("boom".into());
        let line = render_old_contents(Some(&old)).unwrap();
        assert!(line.ends_with("(boom)"), "{line}");
    }

    fn status(generation: u32, pid: u32) -> api::StatusReport {
        api::StatusReport {
            handover: api::HandoverStatus {
                generation,
                pid,
                upgrading: false,
                last_error: None,
            },
            version: env!("CONSTELLATION_VERSION").to_string(),
            ..Default::default()
        }
    }

    /// The old image answers `node.handoff` before it hands over, and the
    /// handover runs on a thread of its own: with nothing to drain it
    /// reaches the `exec` in about a millisecond, and the `exec` closes
    /// the call's connection (close-on-exec) — before the answer is out
    /// when the control server's task was not scheduled first. The upgrade
    /// happened (the new image serves the inherited listener at the next
    /// generation), so `daemon --upgrade` must report it, not "upgrade
    /// refused: the daemon closed the connection" (the plan 31 closing
    /// gate's delegate-handoff-renewal, unprivileged linux-fuse lane).
    #[test]
    fn upgrade_goes_by_the_new_images_status_when_the_handoff_answer_is_lost() {
        upgrade_of_a_stand_in(OldImage::ExecsBeforeAnswering)
            .expect("daemon --upgrade failed although the next image serves");
    }

    /// The old image closes the call unanswered and nothing serves after
    /// it: the command says the daemon is gone, at once.
    #[test]
    fn upgrade_reports_a_daemon_that_is_gone() {
        let error = upgrade_of_a_stand_in(OldImage::ExitsBeforeAnswering)
            .expect_err("an upgrade of a daemon that exited succeeded");
        let error = format!("{error:#}");
        assert!(
            error.contains("is gone: it exited during the upgrade"),
            "{error}"
        );
    }

    /// A refusal the daemon answers is still the command's error.
    #[test]
    fn an_answered_refusal_still_fails_the_upgrade() {
        let error = upgrade_of_a_stand_in(OldImage::Refuses).expect_err("a refusal succeeded");
        let error = format!("{error:#}");
        assert!(
            error.contains("upgrade refused: a handover is already under way"),
            "{error}"
        );
    }

    /// A running program at `path`.
    struct Running {
        process: std::process::Child,
        path: PathBuf,
    }

    impl Running {
        fn in_dir(dir: &Path) -> Self {
            let path = dir.join("sleep");
            // (Copied by another process: a descriptor of ours that is open for writing
            // could go to a child of another test, and the file could not be run.)
            let script = "cp \"$(command -v sleep)\" \"$0\"";
            let copied = std::process::Command::new("sh")
                .args(["-c", script])
                .arg(&path)
                .status();
            assert!(copied.unwrap().success());
            let process = std::process::Command::new(&path).arg("600").spawn();
            Self {
                process: process.unwrap(),
                path,
            }
        }

        fn pid(&self) -> u32 {
            self.process.id()
        }
    }

    impl Drop for Running {
        fn drop(&mut self) {
            let _ = self.process.kill();
            let _ = self.process.wait();
        }
    }

    const REPLACED: &str = "could not be replaced: it goes on serving unchanged";
    const SAME: &str = "still runs the same program file as before";

    /// The new program hands the views back, and the old one serves on, at the next
    /// generation: the command fails, although both carry the same version. So it does
    /// without `--binary` if the new file has replaced the old one.
    #[test]
    fn an_upgrade_that_was_rolled_back_fails() {
        for named in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let old = Running::in_dir(dir.path());
            let new = dir.path().join("new");
            std::fs::write(&new, "new").unwrap();
            let binary = if named {
                Some(new)
            } else {
                std::fs::rename(&new, &old.path).unwrap();
                None
            };
            let error = upgrade_to(binary, old.pid(), old.pid()).expect_err("the old one serves");
            let error = format!("{error:#}");
            assert!(error.contains(REPLACED), "named {named}: {error}");
        }
    }

    /// The same program serves afterwards. It was asked for, or nobody here can know: the
    /// old file was moved away before the new one was installed. The answer says so.
    #[test]
    fn an_upgrade_to_the_same_program_says_so() {
        let dir = tempfile::tempdir().unwrap();
        let old = Running::in_dir(dir.path());
        let moved = dir.path().join("sleep.old");
        let same = Some(old.path.clone());
        let mut answers = vec![
            upgrade_to(same, old.pid(), old.pid()),
            upgrade_to(None, old.pid(), old.pid()),
        ];
        std::fs::rename(&old.path, moved).unwrap();
        std::fs::write(&old.path, "new").unwrap();
        answers.push(upgrade_to(None, old.pid(), old.pid()));
        for answer in answers {
            let answer = answer.unwrap();
            assert!(answer.starts_with("upgraded: pid "), "{answer}");
            assert!(answer.contains(SAME), "{answer}");
        }
    }

    /// Another program serves afterwards.
    #[test]
    fn an_upgrade_that_took_place_succeeds() {
        let dir = tempfile::tempdir().unwrap();
        let new = Running::in_dir(dir.path());
        for binary in [Some(new.path.clone()), None] {
            let answer = upgrade_to(binary, std::process::id(), new.pid()).unwrap();
            assert!(answer.starts_with("upgraded: pid "), "{answer}");
            assert!(!answer.contains(SAME), "{answer}");
        }
    }

    /// It serves, but nobody can say which program: no process has that number.
    #[test]
    fn an_upgrade_that_cannot_be_checked_says_so() {
        let error = upgrade_to(None, std::process::id(), u32::MAX).expect_err("it was not checked");
        let error = format!("{error:#}");
        assert!(
            error.contains("serves again") && error.contains("could not be checked"),
            "{error}"
        );
    }

    fn upgrade_of_a_stand_in(old: OldImage) -> Result<String> {
        upgrade(old, None, std::process::id(), std::process::id())
    }

    /// Process `pid` serves before it, and `next_pid` after it.
    fn upgrade_to(binary: Option<PathBuf>, pid: u32, next_pid: u32) -> Result<String> {
        upgrade(OldImage::ExecsBeforeAnswering, binary, pid, next_pid)
    }

    fn upgrade(old: OldImage, binary: Option<PathBuf>, pid: u32, next_pid: u32) -> Result<String> {
        let root = tempfile::tempdir().unwrap();
        let state_dir = root.path().join("state");
        std::fs::create_dir_all(&state_dir).unwrap();
        let run = root.path().join("run");
        ensure_socket_dir(&run).unwrap();
        let socket = run.join("control.sock");

        let old_rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let (events, stand_in_events) = std::sync::mpsc::channel::<bool>();
        let exec_tx = events.clone();
        let mut router = constellation_control::Router::new();
        router.register::<cm::NodeStatus, _, _>(move |_, _| async move { Ok(status(0, pid)) });
        router.register::<cm::NodeHandoff, _, _>(move |_, _| {
            let exec_tx = exec_tx.clone();
            async move {
                if old == OldImage::Refuses {
                    return Err(constellation_control::ControlError::failed(
                        "a handover is already under way",
                    ));
                }
                let _ = exec_tx.send(true);
                std::future::pending::<
                    Result<api::HandoffReport, constellation_control::ControlError>,
                >()
                .await
            }
        });
        let (server, inherited) = {
            let _guard = old_rt.enter();
            let listener = UnixSocketListener::bind(&socket)
                .unwrap()
                .keep_path_on_drop();
            let inherited = listener.try_clone_std().unwrap();
            record_socket(&state_dir, &socket).unwrap();
            (
                constellation_control::server::serve_router(listener, std::sync::Arc::new(router))
                    .unwrap(),
                inherited,
            )
        };
        let sock = socket.clone();
        let stand_in = std::thread::spawn(move || {
            if stand_in_events.recv() != Ok(true) {
                drop(server);
                old_rt.shutdown_background();
                return None;
            }
            // The exec: the old image's runtime, its connections and its
            // descriptor of the listener go at once, unanswered.
            drop(server);
            old_rt.shutdown_background();
            if old == OldImage::ExitsBeforeAnswering {
                drop(inherited);
                return None;
            }
            let new_rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .enable_all()
                .build()
                .unwrap();
            let mut router = constellation_control::Router::new();
            router.register::<cm::NodeStatus, _, _>(
                move |_, _| async move { Ok(status(1, next_pid)) },
            );
            let server = {
                let _guard = new_rt.enter();
                let listener = UnixSocketListener::from_std(inherited, &sock).unwrap();
                constellation_control::server::serve_router(listener, std::sync::Arc::new(router))
                    .unwrap()
            };
            Some((new_rt, server))
        });

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let result = rt
            .block_on(async {
                tokio::time::timeout(
                    std::time::Duration::from_secs(60),
                    cmd_daemon_upgrade(&state_dir, binary, std::time::Duration::from_secs(30)),
                )
                .await
            })
            .expect("daemon --upgrade hung");
        drop(rt);
        let _ = events.send(false);
        if let Some((new_rt, _server)) = stand_in.join().unwrap() {
            new_rt.shutdown_background();
        }
        result
    }
}

/// Plan 44 §7.2: the exit and panic paths of [`start_daemon_logging`], in
/// child processes (they install a process-wide panic hook and `atexit`
/// handler, and end with `exit`). Each test re-executes this test binary on
/// itself with `CST_P44_CHILD` set and stderr a file.
#[cfg(test)]
mod log_child_tests {
    use super::*;
    use std::process::{Command, Stdio};
    use std::time::{Duration, Instant};

    const CHILD: &str = "CST_P44_CHILD";

    /// A daemon's logging in this process: the writer started, a subscriber
    /// writing into it (no ANSI), held for the process's life.
    fn daemon_logging() {
        let buffer = log_buffer::LogBuffer::default();
        start_daemon_logging(&buffer);
        let subscriber = tracing_subscriber::fmt()
            .with_writer(buffer)
            .with_ansi(false)
            .finish();
        std::mem::forget(tracing::subscriber::set_default(subscriber));
    }

    /// Run `test` as the child `mode`, its stderr in a temp file; its exit
    /// status, how long it ran, what it printed and what it wrote.
    fn run_child(
        test: &str,
        mode: &str,
        envs: &[(&str, &str)],
    ) -> (bool, Duration, String, String) {
        let dir = tempfile::tempdir().unwrap();
        let log = std::fs::File::create(dir.path().join("stderr.log")).unwrap();
        let started = Instant::now();
        let out = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", test, "--nocapture"])
            .env(CHILD, mode)
            .envs(envs.iter().copied())
            .stdout(Stdio::piped())
            .stderr(Stdio::from(log))
            .output()
            .unwrap();
        (
            out.status.success(),
            started.elapsed(),
            String::from_utf8_lossy(&out.stdout).into_owned(),
            std::fs::read_to_string(dir.path().join("stderr.log")).unwrap(),
        )
    }

    #[test]
    fn a_panic_reaches_the_log_in_order() {
        const TEST: &str = "log_child_tests::a_panic_reaches_the_log_in_order";
        if std::env::var(CHILD).is_ok() {
            daemon_logging();
            // The first line's write stalls (the fault point): the panicking
            // thread must neither wait for it nor overtake it.
            tracing::info!("p44 before the panic");
            let started = Instant::now();
            let _ = std::thread::Builder::new()
                .name("p44-panicker".into())
                .spawn(|| panic!("p44 boom"))
                .unwrap()
                .join();
            println!("PANIC_JOIN_MS={}", started.elapsed().as_millis());
            tracing::info!("p44 after the panic");
            std::process::exit(0);
        }
        let dir = tempfile::tempdir().unwrap();
        let fault = dir.path().join("stall");
        std::fs::write(&fault, "600 once").unwrap();
        let (ok, _, out, log) = run_child(
            TEST,
            "panic",
            &[(
                "CONSTELLATION_FAULT_LOG_STALL_FILE",
                fault.to_str().unwrap(),
            )],
        );
        assert!(ok, "{log}");
        let joined: u64 = out
            .lines()
            .find_map(|l| l.strip_prefix("PANIC_JOIN_MS="))
            .unwrap()
            .parse()
            .unwrap();
        assert!(
            joined < 400,
            "the panicking thread waited {joined} ms behind a 600 ms sink stall"
        );
        // The line of each (std's own message has the thread's id after
        // its name, ours does not: match on the parts they share).
        let at = |parts: &[&str]| {
            let hits: Vec<usize> = log
                .lines()
                .enumerate()
                .filter(|(_, l)| parts.iter().all(|p| l.contains(p)))
                .map(|(i, _)| i)
                .collect();
            assert_eq!(hits.len(), 1, "{parts:?} must be there once:\n{log}");
            hits[0]
        };
        let (a, p, b) = (
            at(&["p44 before the panic"]),
            at(&["p44-panicker", "panicked at"]),
            at(&["p44 after the panic"]),
        );
        assert!(a < p && p < b, "out of order:\n{log}");
        assert!(log.contains("p44 boom"));
    }

    /// The commands that start the log writer before their first line (the
    /// resumed daemon's first line must not wait for a stalled sink inside
    /// the handover's gap), and `mount`, which forks first, does not.
    #[test]
    fn the_resumed_daemon_and_serve_start_their_writer_first() {
        use clap::Parser;
        let first = |args: &[&str]| {
            let cli =
                Cli::try_parse_from(std::iter::once("constellation").chain(args.iter().copied()))
                    .unwrap();
            daemon_from_the_first_line(&cli.command)
        };
        assert!(first(&["daemon", "--resume-from", "7"]));
        assert!(first(&[
            "serve",
            "--s3",
            "file:///tmp/x",
            "--state-dir",
            "/tmp/s",
            "--control-socket",
            "/tmp/s/c.sock"
        ]));
        assert!(!first(&["daemon", "--upgrade"]));
        assert!(!first(&["mount", "x", "/mnt/x"]));
    }

    /// A daemon's `main` returning `Err` does not print the error to a
    /// stalled sink before the bounded flush: it queues it and leaves within
    /// the bound (before, std's print waited out the stall: 2 s here).
    #[test]
    fn an_error_return_leaves_within_the_flush_bound() {
        const TEST: &str = "log_child_tests::an_error_return_leaves_within_the_flush_bound";
        if std::env::var(CHILD).is_ok() {
            daemon_logging();
            tracing::info!("p44 first line, stalled");
            // The writer is in its stalled write, holding std's stderr lock.
            std::thread::sleep(Duration::from_millis(200));
            let started = Instant::now();
            let _ = exit_with_error(&anyhow::anyhow!("p44 the error"));
            println!("EXIT_MS={}", started.elapsed().as_millis());
            std::process::exit(1);
        }
        let dir = tempfile::tempdir().unwrap();
        let fault = dir.path().join("stall");
        std::fs::write(&fault, "2000 once").unwrap();
        let (_, _, out, _) = run_child(
            TEST,
            "error",
            &[(
                "CONSTELLATION_FAULT_LOG_STALL_FILE",
                fault.to_str().unwrap(),
            )],
        );
        let ms: u64 = out
            .lines()
            .find_map(|l| l.strip_prefix("EXIT_MS="))
            .unwrap()
            .parse()
            .unwrap();
        assert!(
            (1_000..1_500).contains(&ms),
            "the error return took {ms} ms behind a 2 s stall (bound: the 1 s flush)"
        );
    }

    /// A daemon's last words do not depend on `RUST_LOG`: with a filter that
    /// hides this crate's events the error still reaches the log (it went
    /// through `tracing::error!` and was filtered out before).
    #[test]
    fn the_error_return_is_logged_whatever_the_filter() {
        use tracing_subscriber::layer::SubscriberExt;
        use tracing_subscriber::Layer;
        const TEST: &str = "log_child_tests::the_error_return_is_logged_whatever_the_filter";
        if std::env::var(CHILD).is_ok() {
            let buffer = log_buffer::LogBuffer::default();
            start_daemon_logging(&buffer);
            let subscriber = tracing_subscriber::registry().with(
                tracing_subscriber::fmt::layer()
                    .with_writer(buffer)
                    .with_ansi(false)
                    .with_filter(tracing_subscriber::EnvFilter::new(
                        "constellation_authority=debug",
                    )),
            );
            std::mem::forget(tracing::subscriber::set_default(subscriber));
            tracing::info!("p44 an event the filter hides");
            let _ = exit_with_error(&anyhow::anyhow!("p44 hidden error").context("p44 context"));
            std::process::exit(1);
        }
        let (_, _, _, log) = run_child(TEST, "filter", &[]);
        assert!(!log.contains("p44 an event the filter hides"), "{log}");
        assert!(
            log.contains("ERROR constellation: Error: p44 context"),
            "{log}"
        );
        assert!(log.contains("p44 hidden error"), "{log}");
    }

    #[test]
    fn exit_flushes_the_tail() {
        const TEST: &str = "log_child_tests::exit_flushes_the_tail";
        if std::env::var(CHILD).is_ok() {
            daemon_logging();
            let started = Instant::now();
            for i in 0..1_000 {
                tracing::info!(i, "p44 tail line");
            }
            println!("LOGGED_MS={}", started.elapsed().as_millis());
            std::process::exit(0);
        }
        let lines = |log: &str| log.matches("p44 tail line").count();
        // A healthy sink: every line is in the file.
        let (ok, _, _, log) = run_child(TEST, "idle", &[]);
        assert!(ok);
        assert_eq!(lines(&log), 1_000);
        // The first write stalls for 2 s: the exit waits 1 s for it, no more.
        let dir = tempfile::tempdir().unwrap();
        let fault = dir.path().join("stall");
        std::fs::write(&fault, "2000 once").unwrap();
        let (ok, took, out, log) = run_child(
            TEST,
            "stalled",
            &[(
                "CONSTELLATION_FAULT_LOG_STALL_FILE",
                fault.to_str().unwrap(),
            )],
        );
        assert!(ok);
        let logged: u64 = out
            .lines()
            .find_map(|l| l.strip_prefix("LOGGED_MS="))
            .unwrap()
            .parse()
            .unwrap();
        let exit_took = took.saturating_sub(Duration::from_millis(logged));
        assert!(
            exit_took >= Duration::from_millis(1_000) && exit_took < Duration::from_millis(1_800),
            "the exit took {exit_took:?} behind a 2 s stall (child ran {took:?})"
        );
        assert!(lines(&log) < 1_000, "the stalled sink wrote it all?");
        assert!(!fault.exists(), "the stall fired once");
    }
}
