//! The reaper starts the daemon again after a store fault (ADR-65, "Writes").
//!
//! The daemon stops when its metadata store takes no writes. Often the cause goes
//! by itself: a disk that was full for a moment. The reaper, which outlives the
//! daemon and keeps its dead mounts in place, repeats the `mount` that started it
//! until the store opens. Not after any other end, and only for a daemon that
//! `mount` put into the background: one in the foreground has a supervisor.
//!
//! It ends: after [`STARTS`] tries it says so and stops. A daemon that stops
//! again soon after such a start does not begin a new count.
//!
//! The `mount` that is repeated learns whose start it is ([`Again`]) and refuses any
//! other state directory or store: the registry may be lost, or the disk away.

use crate::control;
use crate::daemon_lock::{self, StaleMount};
use anyhow::Context;
use constellation_control::methods as cm;
use constellation_control::proto::types::{MountSource, ViewMountParams};
use constellation_engine::snapshot;
use serde::{Deserialize, Serialize};
use std::ffi::{OsStr, OsString};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

/// The pauses of ADR-65 before a start: doubled each time.
const FIRST_PAUSE: Duration = Duration::from_secs(30);
const LAST_PAUSE: Duration = Duration::from_secs(600);

/// So many tries, over about an hour. (Also one that found no disk, or a full one.)
const STARTS: u32 = 10;

/// Carries [`Again`] to a `mount`, and by its daemon to that one's own reaper.
const AGAIN_ENV: &str = "CONSTELLATION_RESTART";

/// What the reaper of a stopped daemon tells the `mount` it repeats.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Again {
    /// Which try this is.
    attempt: u32,
    /// The stopped daemon's node and state directory, both free of symlinks.
    pub node: u64,
    state_dir: PathBuf,
    /// Where it had views that come back. The command may name more: what the user has
    /// unmounted since, or an ephemeral view.
    places: Vec<PathBuf>,
}

impl Again {
    /// What this process was told: `None` if no reaper started it.
    ///
    /// # Errors
    /// It is there and not readable: nothing may be started then.
    pub fn from_env() -> anyhow::Result<Option<Self>> {
        std::env::var_os(AGAIN_ENV)
            .map(|told| Self::parse(&told).with_context(|| format!("unreadable {AGAIN_ENV}")))
            .transpose()
    }

    fn parse(told: &OsStr) -> Option<Self> {
        serde_json::from_str(told.to_str()?).ok()
    }

    /// (`None`: a path that is no UTF-8.)
    fn to_env(&self) -> Option<String> {
        serde_json::to_string(self).ok()
    }

    /// Whether the view that the command has at `mountpoint` comes back.
    pub fn wants(&self, mountpoint: &Path) -> bool {
        self.places.contains(&daemon_lock::place_of(mountpoint))
    }

    /// Refuses a start in another directory than the stopped daemon's, or while that
    /// one is not there. (The engine then looks whose store it is.)
    pub fn check(&self, found: Option<&Path>) -> anyhow::Result<()> {
        let ours = &self.state_dir;
        let same = found.is_some_and(|dir| dir.canonicalize().is_ok_and(|dir| dir == *ours));
        anyhow::ensure!(
            same && has_store(ours),
            "this restart is for the daemon of {}, and {}. Nothing was started or created. Mount \
             again by hand with --state-dir",
            ours.display(),
            if same {
                "its store is not there (is its disk mounted?)".to_owned()
            } else {
                found.filter(|dir| !dir.as_os_str().is_empty()).map_or_else(
                    || "the registry no longer names it".to_owned(),
                    |dir| format!("the mount would use {}", dir.display()),
                )
            }
        );
        Ok(())
    }
}

fn has_store(state_dir: &Path) -> bool {
    std::fs::read_dir(state_dir.join("meta.db")).is_ok_and(|mut d| d.next().is_some())
}

/// A daemon that ran this long is a new case: the starts before it do not count.
const STEADY: Duration = Duration::from_secs(3600);

/// How long a view the daemon has to mount again may take.
const ATTACH_TIMEOUT: Duration = Duration::from_secs(60);

/// The command that started a daemon.
#[derive(Debug, Clone)]
pub struct Restart {
    exe: PathBuf,
    args: Vec<OsString>,
    dir: PathBuf,
    /// The daemon's state directory, free of symlinks.
    state_dir: PathBuf,
    /// The tries that led to this daemon, and since when it runs.
    starts: u32,
    since: Instant,
    /// Whether its `mount` has succeeded.
    served: bool,
}

/// A view that a daemon left, and that comes back.
struct Wanted<'a> {
    mount: &'a StaleMount,
    /// A start that failed has unmounted it. (Any other that is gone was unmounted by the
    /// user, who doesn't want it any more: what the user unmounts during such a start does
    /// come back.)
    taken: bool,
}

impl<'a> Wanted<'a> {
    fn new(mount: &'a StaleMount) -> Self {
        let taken = false;
        Self { mount, taken }
    }

    /// (A view of `view.mount` has its parameters.)
    fn of_command(&self) -> bool {
        self.mount.params.is_none()
    }

    fn is_mounted(&self) -> bool {
        daemon_lock::is_still_mounted(self.mount)
    }

    /// Whether it still comes back; the log says why not. A bare directory was open to
    /// everybody meanwhile: only an empty one is mounted over.
    fn is_wanted(&self, state_dir: &Path) -> bool {
        let place = &self.mount.mountpoint;
        if self.is_mounted() {
            return true;
        }
        if !self.taken {
            let at = place.display();
            let said = format!("view at {at} was unmounted and does not come back");
            log(state_dir, &said);
            return false;
        }
        // (That start's daemon can have stopped on a store fault as well.)
        if daemon_lock::dead_key(self.mount).is_some() {
            return true;
        }
        let mounts = &constellation_platform::native().mounts;
        let bare = mounts.is_mountpoint(place).is_ok_and(|mounted| !mounted);
        let empty = std::fs::read_dir(place).is_ok_and(|mut dir| dir.next().is_none());
        if !(bare && empty) {
            let why = "its directory is not empty any more, or something is mounted there";
            NotBack::left_out(self.mount, why).log(state_dir);
        }
        bare && empty
    }
}

/// What a round found.
#[derive(Debug, PartialEq, Eq)]
enum Round {
    /// Try to start it, holding this file open: the disk of the state directory
    /// cannot be unmounted meanwhile, and an empty one never takes its place.
    Start,
    /// The state directory is not there (its disk is not mounted).
    Wait,
    /// The disk has too little space: the daemon would stop again at once.
    Full(String),
    /// Nobody wants this start any more.
    Done(&'static str),
}

impl Restart {
    /// The command line of the running daemon `pid`. (`None` where `/proc` has none.)
    pub fn of(pid: u32, state_dir: &Path) -> Option<Self> {
        use std::os::unix::ffi::OsStringExt;
        let line = std::fs::read(format!("/proc/{pid}/cmdline")).ok()?;
        let line = line.strip_suffix(b"\0").unwrap_or(&line);
        let args = line.split(|b| *b == 0).skip(1);
        Some(Self {
            exe: exe_of(pid)?,
            args: args.map(|a| OsString::from_vec(a.to_vec())).collect(),
            dir: std::fs::read_link(format!("/proc/{pid}/cwd")).ok()?,
            state_dir: state_dir.canonicalize().ok()?,
            starts: Again::from_env().ok()?.map_or(0, |again| again.attempt),
            since: Instant::now(),
            served: false,
        })
    }

    /// The daemon `pid` is dead. (Its `daemon.pid` is written right before its `mount`
    /// succeeds.)
    pub fn ended(&mut self, pid: u32) {
        let named = std::fs::read_to_string(self.state_dir.join("daemon.pid"));
        self.served = named.is_ok_and(|named| named.trim() == pid.to_string());
    }

    /// Follows an upgrade in place of `pid` to its new binary.
    pub fn follow(&mut self, pid: u32) {
        if let Some(exe) = exe_of(pid) {
            self.exe = exe;
        }
    }

    /// Starts the daemon that left `mounts` again, until one serves them, nobody
    /// wants it any more, or [`STARTS`] are used up.
    pub fn until_it_serves(&self, state_dir: &Path, mounts: &[StaleMount]) {
        // (It never served: the start that made it has failed, and the reaper that tried
        // it goes on, which knows all the views.)
        if self.starts > 0 && !self.served {
            return;
        }
        let left = mounts.iter().filter(|m| daemon_lock::is_still_mounted(m));
        let (lost, left): (Vec<_>, Vec<_>) = left.partition(|m| m.clone.is_some());
        for (view, clone) in lost.iter().filter_map(|m| Some((m, m.clone.as_ref()?))) {
            NotBack::ephemeral(view, clone).log(state_dir);
        }
        let Some(node) = left.iter().find_map(|m| m.node) else {
            log(
                state_dir,
                &format!("{OVER}the daemon left no mount, or could not record it"),
            );
            return;
        };
        let mut wanted: Vec<Wanted> = left.into_iter().map(Wanted::new).collect();
        let before = if self.since.elapsed() < STEADY {
            self.starts
        } else {
            0
        };
        for (attempt, pause) in starts_after(before) {
            let plan = format!(
                "start {attempt} of the daemon follows in {} s",
                pause.as_secs()
            );
            log(state_dir, &plan);
            let planned = last_line(state_dir);
            std::thread::sleep(pause);
            let held = std::fs::File::open(state_dir.join(daemon_lock::LOCK_NAME));
            wanted.retain(|view| view.is_wanted(state_dir));
            let free = || crate::control::free_bytes(state_dir).unwrap_or(u64::MAX);
            match round(state_dir, !wanted.is_empty(), free) {
                Round::Wait => continue,
                Round::Full(why) => {
                    log(state_dir, &format!("start {attempt} failed: {why}"));
                    continue;
                }
                Round::Done(why) => {
                    if !another_wrote(state_dir, planned.as_deref()) {
                        log(state_dir, &format!("{OVER}{why}"));
                    }
                    return;
                }
                Round::Start => {}
            }
            let of_command = wanted.iter().filter(|view| view.of_command());
            let places: Vec<_> = of_command
                .map(|view| view.mount.mountpoint.clone())
                .collect();
            if places.is_empty() {
                log(
                    state_dir,
                    "no start: none of the views is left that the command which started the \
                     daemon mounts. Mount the others again by hand, with the same state directory",
                );
                return;
            }
            let started = self.start(&Again {
                attempt,
                node,
                state_dir: self.state_dir.clone(),
                places,
            });
            drop(held);
            match started {
                Ok(()) => {
                    log(
                        state_dir,
                        &format!("start {attempt}: the daemon serves again"),
                    );
                    return attach(state_dir, &wanted);
                }
                Err(why) => {
                    log(state_dir, &format!("start {attempt} failed: {why}"));
                    for view in &mut wanted {
                        view.taken |= view.of_command() && !view.is_mounted();
                    }
                }
            }
        }
        log(
            state_dir,
            &format!(
                "no more starts after {STARTS} tries. Once the cause is gone, mount again with the same state \
                 directory"
            ),
        );
        for view in wanted.iter().filter(|view| view.taken) {
            let why = "no start has brought it back";
            NotBack::left_out(view.mount, why).log(state_dir);
        }
    }

    fn start(&self, again: &Again) -> Result<(), String> {
        let done = Command::new(&self.exe)
            .args(&self.args)
            .env(AGAIN_ENV, again.to_env().ok_or("a path is no UTF-8")?)
            .current_dir(&self.dir)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .output()
            .map_err(|e| format!("{}: {e}", self.exe.display()))?;
        if done.status.success() {
            return Ok(());
        }
        let said = String::from_utf8_lossy(&done.stderr);
        let last = said.lines().rfind(|l| !l.trim().is_empty());
        Err(last.map_or_else(|| done.status.to_string(), str::to_owned))
    }
}

/// The starts that are left after `before` of them, each with the pause before it.
fn starts_after(before: u32) -> impl Iterator<Item = (u32, Duration)> {
    (before + 1..=STARTS).map(|n| (n, (FIRST_PAUSE * (1 << (n - 1))).min(LAST_PAUSE)))
}

/// The binary `pid` runs, by the path a new process would find it under: an
/// upgrade may have replaced the file.
fn exe_of(pid: u32) -> Option<PathBuf> {
    let exe = std::fs::read_link(format!("/proc/{pid}/exe")).ok()?;
    let path = exe.to_str()?;
    Some(path.strip_suffix(" (deleted)").unwrap_or(path).into())
}

fn round(state_dir: &Path, mounted: bool, free: impl Fn() -> u64) -> Round {
    if !mounted {
        return Round::Done("its mounts were unmounted");
    }
    // Never a start on another directory than the one the daemon left: it would
    // make a new store there, without the changes that are not shipped yet.
    if !state_dir.join(daemon_lock::LOCK_NAME).exists() || !has_store(state_dir) {
        return Round::Wait;
    }
    let Some(_ours) = daemon_lock::try_take_lock_in_place(state_dir) else {
        return Round::Done("another daemon has the state directory");
    };
    // It may be what fills the disk.
    constellation_engine::shipper::delete_leftover_rebuild(state_dir);
    match crate::control::nearly_full(state_dir, free()) {
        Some(why) => Round::Full(why),
        None => Round::Start,
    }
}

/// Mounts what the dead daemon had mounted by `view.mount`; the command line has brought
/// back its own views. Those that are not back are named until they are.
fn attach(state_dir: &Path, wanted: &[Wanted]) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build();
    for view in wanted {
        let why = if view.of_command() {
            // (Also one of `view.mount` whose parameters found no room on the disk.)
            let back = !view.is_mounted() && daemon_lock::fuse_at(&view.mount.mountpoint).is_some();
            (!back).then(|| "how it was mounted is not known".to_owned())
        } else if !view.is_wanted(state_dir) {
            None
        } else {
            match (view.mount.params.as_deref().map(serde_json::from_str), &rt) {
                (Some(Ok(params)), Ok(rt)) => {
                    let params = without_clone(params);
                    let call =
                        control::try_call::<cm::ViewMount>(state_dir, params, Some(ATTACH_TIMEOUT));
                    match rt.block_on(call) {
                        Ok(Ok(view)) => {
                            let at = view.mountpoint;
                            log(state_dir, &format!("view is mounted again at {at}"));
                            None
                        }
                        Ok(Err(e)) => Some(e.message),
                        Err(e) => Some(format!("{e:#}")),
                    }
                }
                (_, Err(e)) => Some(e.to_string()),
                _ => Some("how it was mounted is not known".to_owned()),
            }
        };
        if let Some(why) = why {
            NotBack::left_out(view.mount, &why).log(state_dir);
        }
    }
}

/// A view of a clone with a name (`--rw --clone-name`) comes back as a view of that
/// clone: it is there, and made only once.
pub fn clone_to_open(root: &str, rw: bool, clone_name: Option<&str>) -> Option<String> {
    let (path, _) = snapshot::split_selector(root).ok().filter(|_| rw)?;
    Some(snapshot::clone_path(&path, clone_name?))
}

fn without_clone(mut params: ViewMountParams) -> ViewMountParams {
    if let MountSource::Path { opts, .. } = &mut params.source {
        let clone = clone_to_open(&params.subtree, opts.rw, opts.clone_name.as_deref());
        if let Some(clone) = clone {
            params.subtree = clone;
            (opts.rw, opts.clone_name) = (false, None);
        }
    }
    params
}

/// What a line of the reaper's log about a start has after its time and writer.
const MARK: &str = " restart: ";

/// What the line begins with that ends the tries because nobody needs them.
const OVER: &str = "none needed: ";

/// (The pid says which reaper wrote it.)
fn log(state_dir: &Path, text: &str) {
    if !state_dir.join(daemon_lock::LOCK_NAME).exists() {
        return; // not the directory the daemon left: it stays as it is
    }
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    let line = format!("{now} {}{MARK}{text}\n", std::process::id());
    daemon_lock::append_reaper_log(state_dir, &line);
}

/// The last whole line about a start. (On a full disk a line can be cut short.)
fn last_line(state_dir: &Path) -> Option<String> {
    let log = std::fs::read_to_string(state_dir.join(daemon_lock::REAPER_LOG)).ok()?;
    let mut lines = log.split_inclusive('\n');
    let last = lines.rfind(|l| l.contains(MARK) && l.ends_with('\n'))?;
    Some(last.to_owned())
}

/// Whether another process wrote about a start since `earlier` was the last line: a
/// daemon that was started and stopped again has a reaper of its own, which goes on.
/// In doubt no: then two may say how it ended, but never nobody.
fn another_wrote(state_dir: &Path, earlier: Option<&str>) -> bool {
    let Some(last) = last_line(state_dir).filter(|last| Some(last.as_str()) != earlier) else {
        return false;
    };
    let by = last
        .split_once(MARK)
        .and_then(|(head, _)| head.split_once(' '));
    by.and_then(|(_, pid)| pid.parse().ok())
        .is_some_and(|pid: u32| pid != std::process::id())
}

/// The daemon of `state_dir` serves: what a reaper said of starting it is over, also
/// once `daemon.pid`, which [`last_word`] goes by, is gone again.
///
/// Only one that was started `by_hand` ends what is said of views that did not come back.
pub fn over(state_dir: &Path, by_hand: bool) {
    if by_hand && !not_back(state_dir).is_empty() {
        log(state_dir, &format!("{OVER}{BY_HAND}"));
    } else if unfinished(state_dir).is_some() {
        log(state_dir, &format!("{OVER}a daemon serves"));
    }
}

const BY_HAND: &str = "a daemon started by hand serves";

const NOT_BACK: &str = "view not back ";

/// A line on a view that a stop on a store fault ended, and that did not come back.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct NotBack {
    place: String,
    /// [`StaleMount::key`]. `None`: no dead mount is left of it.
    key: Option<String>,
    said: String,
}

impl NotBack {
    fn of(mount: &StaleMount, said: String) -> Self {
        let place = mount.mountpoint.display().to_string();
        let key = daemon_lock::dead_key(mount);
        Self { place, key, said }
    }

    fn ephemeral(mount: &StaleMount, clone: &str) -> Self {
        let said = format!(
            "The view at {} was ephemeral: it is gone and does not come back, \
             and what was written in it is no longer there. What the node had stored of it is left \
             in {clone} of the filesystem until somebody deletes it. Unmount the dead mount",
            mount.mountpoint.display()
        );
        Self::of(mount, said)
    }

    fn left_out(mount: &StaleMount, why: &str) -> Self {
        let at = mount.mountpoint.display();
        let said = format!("The view at {at} is not mounted again: {why}. Mount it by hand");
        Self::of(mount, said)
    }

    fn log(&self, state_dir: &Path) {
        if let Ok(line) = serde_json::to_string(self) {
            log(state_dir, &format!("{NOT_BACK}{line}"));
        }
    }

    /// A dead mount is there until somebody unmounts it or mounts over it.
    fn still(&self) -> bool {
        let place = Path::new(&self.place);
        match &self.key {
            Some(key) => daemon_lock::is_on_top(place, key),
            None => daemon_lock::fuse_at(place).is_none(),
        }
    }
}

/// The last line on each view. One without a dead mount is over with the next daemon
/// started by hand: whoever started that one has mounted what he wanted.
fn not_back(state_dir: &Path) -> Vec<NotBack> {
    let log = std::fs::read_to_string(state_dir.join(daemon_lock::REAPER_LOG)).unwrap_or_default();
    let mut views: Vec<NotBack> = Vec::new();
    for said in log.lines().filter_map(|l| Some(l.split_once(MARK)?.1)) {
        if said.strip_prefix(OVER) == Some(BY_HAND) {
            views.retain(|view| view.key.is_some());
        }
        let view = said.strip_prefix(NOT_BACK).map(serde_json::from_str);
        if let Some(Ok(view)) = view {
            let view: NotBack = view;
            views.retain(|earlier| earlier.place != view.place);
            views.push(view);
        }
    }
    views.retain(NotBack::still);
    views
}

/// What to say of the views that a stop on a store fault ended and that are not back.
pub fn lost_views(state_dir: &Path) -> Vec<String> {
    not_back(state_dir)
        .into_iter()
        .map(|view| view.said)
        .collect()
}

/// The reaper's last word on starting the daemon of `state_dir` again, while none has
/// served since.
pub fn last_word(state_dir: &Path) -> Option<String> {
    let (since, said) = unfinished(state_dir)?;
    let served = std::fs::metadata(state_dir.join("daemon.pid")).and_then(|m| m.modified());
    // (The log has whole seconds, and a daemon can stop within its first one. A line that
    // is over by then says so itself: [`over`].)
    let served = served
        .ok()
        .and_then(|at| at.duration_since(std::time::UNIX_EPOCH).ok());
    let served = served.is_some_and(|served| served.as_secs() > since.as_secs());
    (!served).then_some(said)
}

/// What the log says last of starting the daemon, and when, unless that has ended.
fn unfinished(state_dir: &Path) -> Option<(Duration, String)> {
    let log = std::fs::read_to_string(state_dir.join(daemon_lock::REAPER_LOG)).ok()?;
    // (Another daemon's reaper can write between these lines, and after the last one.)
    let of_starts = log.lines().rev().filter(|l| !l.contains(NOT_BACK));
    let mut said = of_starts.filter_map(|l| l.split_once(MARK));
    let (head, last) = said.next()?;
    let at = head.split(' ').next()?;
    let since = Duration::from_secs(at.parse().ok()?);
    let over = last.contains("serves again") || last.starts_with("view ") || last.starts_with(OVER);
    if over {
        return None;
    }
    // The pause's line follows the one that says why the start before it failed.
    let before = said.next().map(|(_, l)| l).filter(|l| l.contains("failed"));
    let said = match before {
        Some(before) => format!("{before}; {last} (unix time {at})"),
        None => format!("{last} (unix time {at})"),
    };
    Some((since, said))
}

#[cfg(test)]
mod tests {
    use super::*;

    const ROOM: u64 = 1 << 40;

    #[test]
    fn a_start_needs_the_mounts_the_store_the_lock_and_space() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path();
        assert!(matches!(round(state, false, || ROOM), Round::Done(_)));
        assert_eq!(round(state, true, || ROOM), Round::Wait);
        assert_eq!(std::fs::read_dir(state).unwrap().count(), 0);
        std::fs::write(state.join(daemon_lock::LOCK_NAME), "").unwrap();
        assert_eq!(round(state, true, || ROOM), Round::Wait);
        std::fs::create_dir_all(state.join("meta.db/x")).unwrap();
        assert_eq!(round(state, true, || ROOM), Round::Start);

        // A full disk, and one that only an unfinished rebuild had filled.
        assert!(matches!(round(state, true, || 4096), Round::Full(_)));
        let left = state.join(".replica-rebuild.db");
        std::fs::create_dir(&left).unwrap();
        let free = || if left.exists() { 0 } else { ROOM };
        assert_eq!(round(state, true, free), Round::Start);

        let _other = daemon_lock::try_take_lock_in_place(state).unwrap();
        assert!(matches!(round(state, true, || ROOM), Round::Done(_)));
    }

    /// Also over several daemons that each stop soon after their start.
    #[test]
    fn the_starts_come_to_an_end() {
        let all: Vec<_> = starts_after(0).collect();
        assert_eq!(all.len(), STARTS as usize);
        assert_eq!(all[0], (1, FIRST_PAUSE));
        assert_eq!(all[9], (10, LAST_PAUSE));
        assert_eq!(starts_after(4).collect::<Vec<_>>(), all[4..]);

        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join(daemon_lock::LOCK_NAME), "").unwrap();
        let used_up = Restart {
            exe: "/nonexistent".into(),
            args: Vec::new(),
            dir: "/".into(),
            state_dir: dir.path().into(),
            starts: STARTS,
            since: Instant::now(),
            served: false,
        };
        // A daemon that stopped before it had mounted anything: not its to say.
        // (`tests/reaper.rs` has the one that gives up.)
        used_up.until_it_serves(dir.path(), &[]);
        assert_eq!(last_word(dir.path()), None);
    }

    #[test]
    fn a_repeated_mount_takes_only_the_stopped_daemons_directory() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let (ours, other) = (root.join("the state"), root.join("other"));
        for dir in [&ours, &other] {
            std::fs::create_dir_all(dir.join("meta.db/x")).unwrap();
        }
        let again = Again {
            attempt: 3,
            node: 7,
            state_dir: ours.clone(),
            places: vec![ours.clone()],
        };
        let told = OsString::from(again.to_env().unwrap());
        assert_eq!(Again::parse(&told).as_ref(), Some(&again));
        assert_eq!(Again::parse(OsStr::new("3 7 /state")), None);

        let link = root.join("link");
        std::os::unix::fs::symlink(&ours, &link).unwrap();
        assert!(again.wants(&link) && !again.wants(&other));
        assert!(!again.wants(&root.join("none")));
        again.check(Some(&ours)).unwrap();
        again.check(Some(&link)).unwrap();
        // The registry is lost, or names another one.
        let lost = again.check(Some(Path::new(""))).unwrap_err().to_string();
        assert!(lost.contains("no longer names it"), "{lost}");
        assert!(again.check(None).is_err());
        assert!(again.check(Some(&other)).is_err());
        // The disk is away.
        std::fs::remove_dir_all(ours.join("meta.db")).unwrap();
        let away = again.check(Some(&ours)).unwrap_err().to_string();
        assert!(away.contains("its store is not there"), "{away}");
        std::fs::remove_dir(&ours).unwrap();
        assert!(again.check(Some(&ours)).is_err());
        assert!(!ours.exists());
    }

    fn left(place: &Path) -> StaleMount {
        StaleMount {
            mountpoint: place.into(),
            fs_name: "x".into(),
            connection: None,
            waiting: None,
            aborted: None,
            ended: false,
            key: None,
            node: Some(1),
            clone: None,
            params: None,
        }
    }

    /// What the user has unmounted stays so. What a failed start has unmounted comes back,
    /// but not over somebody's files.
    #[test]
    fn a_view_comes_back_unless_the_user_unmounted_it_or_its_directory_is_in_use() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        std::fs::write(root.join(daemon_lock::LOCK_NAME), "").unwrap();
        let place = root.join("place");
        std::fs::create_dir(&place).unwrap();
        let mount = left(&place);
        let mut view = Wanted::new(&mount);
        assert!(!view.is_wanted(&root));
        assert!(lost_views(&root).is_empty());
        view.taken = true;
        assert!(view.is_wanted(&root));
        assert!(lost_views(&root).is_empty());
        std::fs::write(place.join("file"), "x").unwrap();
        assert!(!view.is_wanted(&root));
        assert!(!view.is_wanted(&root));
        let said = lost_views(&root);
        assert_eq!(said.len(), 1, "{said:?}");
        assert!(said[0].contains("not empty"), "{said:?}");
        // The user mounts what he wants by hand.
        over(&root, false);
        assert_eq!(lost_views(&root).len(), 1);
        over(&root, true);
        assert!(lost_views(&root).is_empty());
        let (file, gone) = (place.join("file"), root.join("gone"));
        for no_directory in [&file, &gone, Path::new("/proc"), Path::new("/dev/mqueue")] {
            let mount = left(no_directory);
            let taken = true;
            let mount = &mount;
            assert!(
                !Wanted { mount, taken }.is_wanted(&root),
                "{no_directory:?}"
            );
        }
    }

    /// The reaper of a start that failed leaves the starts to the one that tried it.
    #[test]
    fn the_reaper_of_a_failed_start_says_nothing() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join(daemon_lock::LOCK_NAME), "").unwrap();
        let mut restart = Restart {
            exe: "/bin/false".into(),
            args: Vec::new(),
            dir: "/".into(),
            state_dir: dir.path().into(),
            starts: 1,
            since: Instant::now(),
            served: false,
        };
        std::fs::write(dir.path().join("daemon.pid"), "7\n").unwrap();
        restart.ended(8);
        restart.until_it_serves(dir.path(), &[]);
        assert_eq!(last_line(dir.path()), None);
        restart.ended(7);
        restart.until_it_serves(dir.path(), &[]);
        assert!(last_line(dir.path()).is_some());
    }

    #[test]
    fn a_clone_with_a_name_is_opened_and_not_made_again() {
        let open = |root, rw, name| clone_to_open(root, rw, name);
        assert_eq!(open("/a/b@s", true, Some("c")).as_deref(), Some("/a/c"));
        assert_eq!(open("/a@s", true, Some("/x/y")).as_deref(), Some("/x/y"));
        assert_eq!(open("/a@s", false, Some("c")), None);
        assert_eq!(open("/a@s", true, None), None);
        assert_eq!(open("/a", true, Some("c")), None);
    }

    /// A reaper whose daemon has a successor with a reaper of its own leaves the last
    /// word to that one.
    #[test]
    fn only_the_last_reaper_ends_the_tries() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join(daemon_lock::LOCK_NAME), "").unwrap();
        let earlier = "5 1 restart: start 1 of the daemon follows in 30 s\n";
        daemon_lock::append_reaper_log(dir.path(), earlier);
        let wrote = || another_wrote(dir.path(), Some(earlier));
        assert!(!wrote(), "from before this reaper");
        log(dir.path(), "start 1 failed: x");
        assert!(!wrote());
        // The disk is full: another one's line, cut short.
        daemon_lock::append_reaper_log(dir.path(), "6 1 restart: start 2 of the");
        assert!(!wrote());
        daemon_lock::append_reaper_log(dir.path(), "7 1 restart: start 2 follows\n");
        assert!(wrote());
        assert!(last_word(dir.path()).unwrap().contains("start 2 follows"));
        let pid = std::fs::File::create(dir.path().join("daemon.pid")).unwrap();
        let started = |ms| pid.set_modified(std::time::UNIX_EPOCH + Duration::from_millis(ms));
        started(7900).unwrap();
        let said = last_word(dir.path());
        assert!(said.is_some(), "it stopped in the second it started in");
        started(8000).unwrap();
        assert_eq!(last_word(dir.path()), None);
        log(dir.path(), "start 3 failed: x");
        assert!(!wrote());
        std::fs::write(dir.path().join("daemon.pid"), "1").unwrap();
        over(dir.path(), true);
        std::fs::remove_file(dir.path().join("daemon.pid")).unwrap();
        assert_eq!(last_word(dir.path()), None);
        let said = std::fs::read(dir.path().join(daemon_lock::REAPER_LOG)).unwrap();
        over(dir.path(), true);
        let still = std::fs::read(dir.path().join(daemon_lock::REAPER_LOG)).unwrap();
        assert_eq!(said, still, "once");
        log(dir.path(), "start 3 failed: x");
        log(dir.path(), &format!("{OVER}its mounts were unmounted"));
        assert_eq!(last_word(dir.path()), None);
    }

    #[test]
    fn the_command_of_a_process_is_repeated_as_it_was() {
        let mut child = Command::new("sleep")
            .arg("60")
            .current_dir("/")
            .spawn()
            .unwrap();
        // (The child is this test's image until its `exec`.)
        let until = std::time::Instant::now() + Duration::from_secs(10);
        let restart = loop {
            let restart = Restart::of(child.id(), Path::new("/")).unwrap();
            if restart.args == ["60"] || std::time::Instant::now() > until {
                break restart;
            }
        };
        child.kill().unwrap();
        child.wait().unwrap();
        assert_eq!(restart.args, ["60"]);
        assert_eq!(restart.dir, Path::new("/"));
        assert!(restart.exe.is_absolute());
    }

    #[test]
    fn the_last_word_names_the_failure_and_the_next_start() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(last_word(dir.path()), None);
        log(dir.path(), "x");
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
        std::fs::write(dir.path().join(daemon_lock::LOCK_NAME), "").unwrap();
        daemon_lock::append_reaper_log(dir.path(), "1 daemon 7 is gone; no failed: x\n");
        assert_eq!(last_word(dir.path()), None);
        log(dir.path(), "start 1 of the daemon follows in 30 s");
        assert!(last_word(dir.path()).unwrap().starts_with("start 1 of"));
        log(dir.path(), "start 1 failed: no space");
        log(dir.path(), "start 2 of the daemon follows in 60 s");
        let said = last_word(dir.path()).unwrap();
        assert!(said.contains("no space") && said.contains("60 s"), "{said}");
        // Somebody else mounted it later; or this reaper did.
        let pid = std::fs::File::create(dir.path().join("daemon.pid")).unwrap();
        let later = std::time::SystemTime::now() + Duration::from_secs(5);
        pid.set_modified(later).unwrap();
        assert_eq!(last_word(dir.path()), None);
        pid.set_modified(std::time::UNIX_EPOCH).unwrap();
        assert!(last_word(dir.path()).is_some());
        log(dir.path(), "start 2: the daemon serves again");
        assert_eq!(last_word(dir.path()), None);
        log(dir.path(), "view \"/\" is mounted again at /mnt");
        assert_eq!(last_word(dir.path()), None);
    }

    /// A start that stopped on a store fault has a reaper, which writes at the same time.
    #[test]
    fn a_plan_ends_with_its_start_and_not_with_another_reapers_line() {
        let ends: [fn(&Path); 4] = [
            |state| log(state, "start 2: the daemon serves again"),
            |state| log(state, &format!("{OVER}its mounts were unmounted")),
            |state| over(state, false),
            |state| over(state, true),
        ];
        for (n, end) in ends.into_iter().enumerate() {
            let dir = tempfile::tempdir().unwrap();
            let state = dir.path();
            std::fs::write(state.join(daemon_lock::LOCK_NAME), "").unwrap();
            let gone =
                || daemon_lock::append_reaper_log(state, "1 daemon 8 is gone; /mnt: it stays\n");
            log(state, "start 1 failed: no space");
            gone();
            log(state, "start 2 of the daemon follows in 60 s");
            gone();
            let said = last_word(state).unwrap();
            assert!(said.contains("no space") && said.contains("60 s"), "{said}");
            end(state);
            assert_eq!(last_word(state), None, "{n}");
            gone();
            assert_eq!(last_word(state), None, "{n}");
        }
    }
}
