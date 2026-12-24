//! The zombie reaper drops whatever its daemon left mounted, however the
//! daemon died. A real `constellation mount` on the local file backend
//! is `kill -9`ed (which is also what the reaper's own parent dying looks
//! like: the reaper is the daemon's child); the mount must be gone, and
//! the reaper with it, within seconds, with nobody calling `umount`.
//!
//! A daemon whose parent does not reap it at once stays a zombie for a
//! while: that is gone too. And the reaper reaps only holding
//! `daemon.lock` itself: whoever holds it keeps the records and mounts.
//!
//! Needs FUSE (`/dev/fuse`, `fusermount3`), so it is `#[ignore]`d:
//!
//!   cargo test -p constellation --test reaper -- --ignored

use std::io::Write;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

/// nextest remaps binary paths when a test runs from an extracted archive
/// (`--archive-file`/`--extract-to`): it exposes the remapped path as
/// `NEXTEST_BIN_EXE_constellation` and also rewrites `CARGO_BIN_EXE_constellation`
/// in the environment, so read those at runtime instead of trusting the
/// path `env!` baked in at compile time.
fn bin() -> &'static str {
    static BIN: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    BIN.get_or_init(|| {
        std::env::var("NEXTEST_BIN_EXE_constellation")
            .or_else(|_| std::env::var("CARGO_BIN_EXE_constellation"))
            .unwrap_or_else(|_| env!("CARGO_BIN_EXE_constellation").to_string())
    })
}

/// What the reaper's log says of a mount it dropped. A daemon killed a few
/// ms after its first mount dies inside the kernel-fix probe, with a thread
/// in `D` behind the probe mount's request (even without fix 0001): the
/// reaper then takes the wedged path, which logs a count.
fn lazily_unmounted(log: &str) -> bool {
    log.contains("lazy unmount: done")
        || (log.contains("aborted mount(s) lazily unmounted")
            && !log.contains("; 0 aborted mount(s) lazily unmounted"))
}

fn wait_until(what: &str, within: Duration, mut f: impl FnMut() -> bool) {
    let t = Instant::now();
    while t.elapsed() < within {
        if f() {
            return;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    panic!("{what} did not happen within {within:?}");
}

fn mounted(mnt: &Path) -> bool {
    std::fs::read_to_string("/proc/self/mountinfo")
        .unwrap()
        .lines()
        .any(|l| l.split(' ').nth(4) == Some(mnt.to_str().unwrap()))
}

/// Pids whose command line names `needle` and `word`.
fn pids_with(word: &str, needle: &str) -> Vec<u32> {
    let mut out = Vec::new();
    for e in std::fs::read_dir("/proc").unwrap().flatten() {
        let Some(pid) = e.file_name().to_str().and_then(|n| n.parse::<u32>().ok()) else {
            continue;
        };
        let Ok(raw) = std::fs::read(format!("/proc/{pid}/cmdline")) else {
            continue;
        };
        let cmd = String::from_utf8_lossy(&raw).replace('\0', " ");
        if cmd.contains(word) && cmd.contains(needle) {
            out.push(pid);
        }
    }
    out
}

/// A daemon on the local file backend in `dir`, mounted, with its reaper
/// up: (daemon, mountpoint, state dir).
fn start_daemon(dir: &Path) -> (std::process::Child, std::path::PathBuf, std::path::PathBuf) {
    let (s3, mnt, state) = (
        format!("{}", dir.join("s3").display()),
        dir.join("mnt"),
        dir.join("state"),
    );
    std::fs::create_dir_all(&mnt).unwrap();
    std::fs::create_dir_all(&state).unwrap();
    let st = Command::new(bin())
        .args(["fs", "create", "reaper-test", "--s3", &s3])
        .status()
        .unwrap();
    assert!(st.success(), "fs create: {st}");
    let daemon = Command::new(bin())
        .args(["mount", "/"])
        .arg(&mnt)
        .args(["--s3", &s3, "--state-dir"])
        .arg(&state)
        .arg("--foreground")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    wait_until("the mount", Duration::from_secs(30), || mounted(&mnt));
    wait_until("the reaper", Duration::from_secs(10), || {
        reapers(&state).len() == 1
    });
    (daemon, mnt, state)
}

fn reapers(state: &Path) -> Vec<u32> {
    pids_with("zombie-reaper", state.to_str().unwrap())
}

fn sigkill(pid: u32) {
    // SAFETY: a signal to a process of this test.
    unsafe { libc::kill(pid as i32, libc::SIGKILL) };
}

fn is_zombie(pid: u32) -> bool {
    std::fs::read_to_string(format!("/proc/{pid}/status")).is_ok_and(|s| {
        s.lines()
            .any(|l| l.starts_with("State:") && l.contains('Z'))
    })
}

#[test]
#[ignore = "needs FUSE"]
fn a_killed_daemons_mount_and_reaper_are_gone_within_seconds() {
    let dir = tempfile::tempdir().unwrap();
    let (mut daemon, mnt, state) = start_daemon(dir.path());

    sigkill(daemon.id());
    let _ = daemon.wait();

    wait_until("the mount's removal", Duration::from_secs(20), || {
        !mounted(&mnt)
    });
    wait_until("the reaper's exit", Duration::from_secs(10), || {
        reapers(&state).is_empty()
    });
    let log = std::fs::read_to_string(state.join("reaper.log")).unwrap_or_default();
    assert!(lazily_unmounted(&log), "reaper.log: {log:?}");
}

/// A background mount's daemon holds the `daemon.lock` that the command took
/// before its fork, so `/proc/locks` names the command, which has exited. The
/// reaper once took that for a lock its daemon had let go of, and left within
/// 2 s of every such mount.
#[test]
#[ignore = "needs FUSE"]
fn a_killed_background_daemons_mount_is_gone_too() {
    let dir = tempfile::tempdir().unwrap();
    let (s3, mnt, state) = (
        dir.path().join("s3"),
        dir.path().join("mnt"),
        dir.path().join("state"),
    );
    std::fs::create_dir_all(&mnt).unwrap();
    let run = |cmd: &mut Command| {
        let st = cmd.stdout(Stdio::null()).stderr(Stdio::null()).status();
        assert!(st.unwrap().success(), "{cmd:?}");
    };
    run(Command::new(bin())
        .args(["fs", "create", "reaper-test", "--s3"])
        .arg(&s3));
    run(Command::new(bin())
        .args(["mount", "/"])
        .arg(&mnt)
        .arg("--s3")
        .arg(&s3)
        .arg("--state-dir")
        .arg(&state));
    let daemon: u32 = std::fs::read_to_string(state.join("daemon.pid"))
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    std::thread::sleep(Duration::from_secs(4));
    let stayed = reapers(&state).len();
    sigkill(daemon);
    let t = Instant::now();
    while mounted(&mnt) && t.elapsed() < Duration::from_secs(20) {
        std::thread::sleep(Duration::from_millis(100));
    }
    let left_mounted = mounted(&mnt);
    if left_mounted {
        let _ = Command::new("fusermount3").arg("-uz").arg(&mnt).status();
    }
    assert_eq!(stayed, 1, "the reaper left a living daemon");
    assert!(!left_mounted, "the dead daemon's mount stayed");
}

/// `mount` of a filesystem in `dir` at `dir/<name>`, in the background.
fn background_mount(dir: &Path, name: &str) -> Command {
    let s3 = dir.join("s3").display().to_string();
    if !dir.join("s3").exists() {
        let created = Command::new(bin())
            .args(["fs", "create", "reaper-test", "--s3", &s3])
            .status();
        assert!(created.unwrap().success());
    }
    std::fs::create_dir_all(dir.join(name)).unwrap();
    let mut mount = Command::new(bin());
    mount.args(["mount", "/"]).arg(dir.join(name));
    mount.args(["--s3", &s3, "--state-dir"]);
    mount.arg(dir.join("state"));
    mount.env("CONSTELLATION_FUSE_TRANSPORT", "dev-fuse");
    mount
}

fn daemon_pid(dir: &Path) -> u32 {
    let pid = std::fs::read_to_string(dir.join("state/daemon.pid")).unwrap();
    pid.trim().parse().unwrap()
}

/// `mount`s of one state directory that start together make one daemon, and nobody
/// gets its lock while it is upgraded.
#[test]
#[ignore = "needs FUSE"]
fn mounts_at_the_same_time_make_one_daemon_that_keeps_its_lock() {
    use std::os::fd::AsRawFd;
    use std::sync::atomic::{AtomicBool, Ordering};
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let names = ["a", "b", "c", "d", "e", "f"];
    let mut mounts = names.map(|name| background_mount(dir, name));
    let started = mounts.each_mut().map(|m| m.spawn().unwrap());
    for mut mount in started {
        assert!(mount.wait().unwrap().success());
    }
    assert!(names.iter().all(|name| mounted(&dir.join(name))));
    let state = dir.join("state").display().to_string();
    let daemons = pids_with("mount", &state);
    let pid = daemon_pid(dir);
    assert_eq!(daemons, [pid]);

    let lock = std::fs::File::open(dir.join("state/daemon.lock")).unwrap();
    let done = AtomicBool::new(false);
    let (upgraded, granted) = std::thread::scope(|s| {
        let other = s.spawn(|| {
            let mut granted = 0;
            while !done.load(Ordering::SeqCst) {
                // SAFETY: flock(2) on an open descriptor.
                let got = unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
                granted += usize::from(got == 0);
            }
            granted
        });
        let upgraded = Command::new(bin())
            .args(["daemon", "--upgrade", "--state-dir", &state])
            .status();
        done.store(true, Ordering::SeqCst);
        (upgraded.unwrap(), other.join().unwrap())
    });
    assert!(upgraded.success());
    assert_eq!((granted, daemon_pid(dir)), (0, pid));
    assert!(names.iter().all(|n| std::fs::read_dir(dir.join(n)).is_ok()));
    sigkill(pid);
    wait_until("the mounts' end", Duration::from_secs(20), || {
        !names.iter().any(|name| mounted(&dir.join(name)))
    });
}

/// The next `mount` takes a wedged daemon's state directory over and says so on
/// the terminal. (A stopped one stands in for it: no test can wedge
/// a thread in the kernel.)
#[test]
#[ignore = "needs FUSE"]
fn the_next_mount_names_a_wedged_daemon_in_the_background() {
    use std::io::BufRead;
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    assert!(background_mount(dir, "mnt").status().unwrap().success());
    let pid = daemon_pid(dir);
    // SAFETY: kill(2) of this test's daemon.
    unsafe { libc::kill(pid as libc::pid_t, libc::SIGSTOP) };
    let next = background_mount(dir, "next")
        .env("CONSTELLATION_FAULT_ASSUME_WEDGED_PID", pid.to_string())
        .stderr(Stdio::piped())
        .spawn();
    let mut next = next.unwrap();
    let named = format!("previous daemon (pid {pid}) is dead but still held");
    let (mut said, mut told) = (String::new(), false);
    for line in std::io::BufReader::new(next.stderr.take().unwrap()).lines() {
        let line = line.unwrap();
        if line.contains(&named) {
            told = true;
            sigkill(pid); // which, unlike a wedged one, still has the store
        }
        said += &line;
    }
    sigkill(pid);
    assert!(next.wait().unwrap().success() && told, "{said}");
    let now = daemon_pid(dir);
    assert_ne!(now, pid);
    assert!(mounted(&dir.join("next")));
    sigkill(now);
    wait_until("the mount's end", Duration::from_secs(20), || {
        !mounted(&dir.join("next"))
    });
}

/// A daemon in a normal exit looks dead for a moment and still has its store: the next
/// `mount` waits for it. (Fails before: it took over at its first look.)
#[test]
#[ignore = "needs FUSE"]
fn the_next_mount_waits_for_a_daemon_on_its_way_out() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    assert!(background_mount(dir, "mnt").status().unwrap().success());
    let pid = daemon_pid(dir);
    // SAFETY: kill(2) of this test's daemon.
    unsafe { libc::kill(pid as libc::pid_t, libc::SIGSTOP) };
    let next = background_mount(dir, "next")
        .env("CONSTELLATION_FAULT_ASSUME_WEDGED_PID", pid.to_string())
        .env("CONSTELLATION_CONTROL_TIMEOUT_MS", "200")
        .stderr(Stdio::piped())
        .spawn();
    std::thread::sleep(Duration::from_millis(1500));
    sigkill(pid);
    let next = next.unwrap().wait_with_output().unwrap();
    let said = String::from_utf8_lossy(&next.stderr);
    assert!(next.status.success(), "{said}");
    assert!(!said.contains("is dead but still held"), "{said}");
    let now = daemon_pid(dir);
    assert_ne!(now, pid);
    sigkill(now);
    wait_until("the mount's end", Duration::from_secs(20), || {
        !mounted(&dir.join("next"))
    });
}

#[test]
#[ignore = "needs FUSE"]
fn an_unreaped_zombie_daemon_is_gone_too() {
    let dir = tempfile::tempdir().unwrap();
    let (mut daemon, mnt, state) = start_daemon(dir.path());

    // Killed, and left a zombie: nobody waits for it until the end.
    sigkill(daemon.id());
    wait_until("the daemon's death", Duration::from_secs(10), || {
        is_zombie(daemon.id())
    });
    wait_until("the mount's removal", Duration::from_secs(20), || {
        !mounted(&mnt)
    });
    wait_until("the reaper's exit", Duration::from_secs(10), || {
        reapers(&state).is_empty()
    });
    assert!(is_zombie(daemon.id()), "the daemon was reaped meanwhile");
    let log = std::fs::read_to_string(state.join("reaper.log")).unwrap_or_default();
    assert!(lazily_unmounted(&log), "reaper.log: {log:?}");
    let _ = daemon.wait();
}

#[test]
#[ignore = "needs FUSE"]
fn the_reaper_leaves_a_state_dir_whose_lock_someone_holds_alone() {
    let dir = tempfile::tempdir().unwrap();
    let (mut daemon, mnt, state) = start_daemon(dir.path());
    let reaper = reapers(&state)[0];

    // Hold the reaper still while the daemon dies and someone else (a
    // new daemon, as far as the reaper can tell) takes daemon.lock.
    // SAFETY: signals to processes of this test.
    unsafe { libc::kill(reaper as i32, libc::SIGSTOP) };
    sigkill(daemon.id());
    let _ = daemon.wait();
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(state.join("daemon.lock"))
        .unwrap();
    // SAFETY: a plain `flock(2)` on a descriptor we own.
    assert_eq!(
        unsafe { libc::flock(std::os::fd::AsRawFd::as_raw_fd(&file), libc::LOCK_EX) },
        0
    );
    unsafe { libc::kill(reaper as i32, libc::SIGCONT) };

    wait_until("the reaper's exit", Duration::from_secs(10), || {
        reapers(&state).is_empty()
    });
    let log = std::fs::read_to_string(state.join("reaper.log")).unwrap_or_default();
    // The views' records (named by id), not a kernel probe's.
    let records = std::fs::read_dir(state.join("mounts"))
        .unwrap()
        .flatten()
        .filter(|e| e.file_name().to_string_lossy().parse::<u64>().is_ok())
        .count();
    let still_mounted = mounted(&mnt);
    let _ = Command::new("fusermount3").arg("-uz").arg(&mnt).status();
    drop(file);
    assert!(still_mounted, "the reaper unmounted under another's lock");
    assert_eq!(records, 1, "the reaper took another's records");
    assert!(!log.contains("is gone"), "reaper.log: {log:?}");
}

/// Mountpoints of the kernel-fix probe mounts (plan 42 K6) of the daemon
/// `pid`: its probe's directory is named `constellation-kernel-probe-<pid>-…`.
fn probe_mounts(pid: u32) -> Vec<String> {
    let needle = format!("constellation-kernel-probe-{pid}-");
    std::fs::read_to_string("/proc/self/mountinfo")
        .unwrap()
        .lines()
        .filter(|l| l.contains(" - fuse constellation-probe "))
        .filter_map(|l| l.split(' ').nth(4))
        .filter(|mp| mp.contains(&needle))
        .map(str::to_string)
        .collect()
}

/// The killed daemon `pid` is still there: its probe's mount, or a thread beside its
/// leader (which stays until its parent reaps it).
fn left_behind(pid: u32) -> bool {
    let tasks = std::fs::read_dir(format!("/proc/{pid}/task"));
    tasks.into_iter().flatten().count() > 1 || !probe_mounts(pid).is_empty()
}

/// A daemon on the local file backend in `dir` (a file system created
/// there), not waited for: (daemon, mountpoint, state dir).
fn spawn_daemon(dir: &Path) -> (std::process::Child, std::path::PathBuf, std::path::PathBuf) {
    spawn_mount(dir, "mnt", true)
}

/// [`spawn_daemon`] on `dir/<mountpoint>`. Not in the `foreground`, the child
/// is the command that starts the daemon.
fn spawn_mount(
    dir: &Path,
    mountpoint: &str,
    foreground: bool,
) -> (std::process::Child, std::path::PathBuf, std::path::PathBuf) {
    let (s3, mnt, state) = (
        format!("{}", dir.join("s3").display()),
        dir.join(mountpoint),
        dir.join("state"),
    );
    // (A dead mount there is the new daemon's to clear.)
    if !mounted(&mnt) {
        std::fs::create_dir_all(&mnt).unwrap();
    }
    std::fs::create_dir_all(&state).unwrap();
    if !Path::new(&s3).exists() {
        let st = Command::new(bin())
            .args(["fs", "create", "reaper-test", "--s3", &s3])
            .status()
            .unwrap();
        assert!(st.success(), "fs create: {st}");
    }
    let daemon = Command::new(bin())
        .args(["mount", "/"])
        .arg(&mnt)
        .args(["--s3", &s3, "--state-dir"])
        .arg(&state)
        .args(foreground.then_some("--foreground"))
        .env_remove("CONSTELLATION_FUSE_KERNEL_PROBE")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    (daemon, mnt, state)
}

/// `kill -9` a daemon while its probe's mount is up. The probe lives for
/// a few ms on a kernel without fix 0001 (about 2 s on one with it, where
/// its thread is in `D` meanwhile), so the daemon is stopped `delay` after
/// its view's record shows up (written right after the probe is started,
/// whose mount follows within ms):
/// nothing of the daemon's runs from then on, the mount appears if it was
/// stopped late enough (not before `fusermount3` was started), and the
/// kill follows. `Some((pid, probe mountpoints left))` if the mount was
/// there when the daemon died, `None` if it never came (the daemon is dead
/// then too, and its view's mount unmounted). `while_stopped` runs once the
/// daemon is stopped, before it is killed.
fn kill_mid_probe(
    daemon: &mut std::process::Child,
    state: &Path,
    mnt: &Path,
    delay: Duration,
    while_stopped: impl FnOnce(),
) -> Option<(u32, Vec<String>)> {
    let pid = daemon.id();
    // From the daemon's spawn on, polled tightly: it is mounting and
    // probing within 100 ms. (The view's record, a number: not the
    // probe's own, which is what is being tested.)
    let t = Instant::now();
    let view_recorded = || {
        std::fs::read_dir(state.join("mounts")).is_ok_and(|d| {
            d.flatten().any(|e| {
                // (Its first record comes before its mount.)
                e.file_name().to_string_lossy().parse::<u64>().is_ok()
                    && std::fs::read_to_string(e.path()).is_ok_and(|r| !r.ends_with("mounting\n"))
            })
        })
    };
    while !view_recorded() {
        assert!(t.elapsed() < Duration::from_secs(60), "no view record");
        std::hint::spin_loop();
    }
    let seen = Instant::now();
    while seen.elapsed() < delay {
        std::hint::spin_loop();
    }
    // SAFETY: a signal to a process of this test.
    unsafe { libc::kill(pid as i32, libc::SIGSTOP) };
    while_stopped();
    let t = Instant::now();
    while probe_mounts(pid).is_empty() && t.elapsed() < Duration::from_millis(300) {
        std::thread::sleep(Duration::from_millis(1));
    }
    sigkill(pid);
    // Not `wait()`: a daemon killed here may stay a zombie behind the probe
    // mount's request (a thread in `D`), and `waitpid` does not return for
    // it until the connection is aborted.
    wait_until("the daemon's death", Duration::from_secs(10), || {
        is_zombie(pid)
    });
    let left = probe_mounts(pid);
    if left.is_empty() {
        let _ = Command::new("fusermount3").arg("-uz").arg(mnt).status();
        reap_child(daemon);
        wait_until("the reaper's exit", Duration::from_secs(30), || {
            reapers(state).is_empty()
        });
        return None;
    }
    Some((pid, left))
}

/// Wait for a killed daemon to be gone (it may take its reaper or the next
/// daemon to release it), and reap it.
fn reap_child(child: &mut std::process::Child) {
    wait_until("the daemon's exit", Duration::from_secs(30), || {
        child.try_wait().unwrap().is_some()
    });
}

/// How long after the probe's record to stop the daemon on attempt
/// `attempt`: swept over the probe's few ms, since where in it the stop
/// lands depends on the host.
fn stop_delay(attempt: u32) -> Duration {
    Duration::from_micros(300 + 250 * u64::from(attempt % 10))
}

/// A daemon `kill -9`ed while its probe's mount is up leaves a dead FUSE
/// mount (and, on a kernel with fix 0001, a zombie held by a thread in
/// `D`) that the reaper must clear like a view's: the probe's mount is in
/// `state_dir/mounts`.
#[test]
#[ignore = "needs FUSE"]
fn a_daemon_killed_mid_probe_leaves_no_probe_mount_behind() {
    for attempt in 1..=30 {
        let dir = tempfile::tempdir().unwrap();
        let (mut daemon, mnt, state) = spawn_daemon(dir.path());
        let Some((pid, left)) =
            kill_mid_probe(&mut daemon, &state, &mnt, stop_delay(attempt), || {})
        else {
            // The probe ended before the kill: try again.
            eprintln!("attempt {attempt}: the probe was over");
            continue;
        };
        wait_until("the probe mount's removal", Duration::from_secs(30), || {
            probe_mounts(pid).is_empty()
        });
        wait_until("the reaper's exit", Duration::from_secs(10), || {
            reapers(&state).is_empty()
        });
        reap_child(&mut daemon);
        assert!(
            !state.join("mounts").join(format!("probe-{pid}")).exists(),
            "the probe's record is still there"
        );
        assert!(
            left.iter().all(|mp| !Path::new(mp).exists()),
            "the probe's directory is still there: {left:?}"
        );
        return;
    }
    panic!("never caught a probe mid-run");
}

/// The same with the reaper out of the way: the next daemon of the state
/// dir aborts and unmounts what the killed one's probe left.
#[test]
#[ignore = "needs FUSE"]
fn the_next_daemon_clears_the_probe_mount_a_killed_one_left() {
    for attempt in 1..=30 {
        let dir = tempfile::tempdir().unwrap();
        let (mut daemon, mnt, state) = spawn_daemon(dir.path());
        let caught = kill_mid_probe(&mut daemon, &state, &mnt, stop_delay(attempt), || {
            // The daemon's reaper is up (it starts before the daemon
            // mounts); out of the way, only the next daemon can act.
            wait_until("the reaper", Duration::from_secs(10), || {
                reapers(&state).len() == 1
            });
            for r in reapers(&state) {
                sigkill(r);
            }
        });
        let Some((pid, _left)) = caught else {
            eprintln!("attempt {attempt}: the probe was over");
            continue;
        };
        // Nobody acts but a new daemon.
        std::thread::sleep(Duration::from_secs(2));
        assert!(!probe_mounts(pid).is_empty(), "something else cleared it");

        let mnt2 = dir.path().join("mnt2");
        std::fs::create_dir_all(&mnt2).unwrap();
        let mut next = Command::new(bin())
            .args(["mount", "/"])
            .arg(&mnt2)
            .args(["--s3"])
            .arg(dir.path().join("s3"))
            .args(["--state-dir"])
            .arg(&state)
            .arg("--foreground")
            .env_remove("CONSTELLATION_FUSE_KERNEL_PROBE")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let cleared = std::panic::catch_unwind(|| {
            wait_until(
                "the old probe mount's removal",
                Duration::from_secs(60),
                || probe_mounts(pid).is_empty(),
            );
        });
        // Whatever happened, take the new daemon (and its reaper) down.
        sigkill(next.id());
        let _ = next.wait();
        wait_until("the reaper's exit", Duration::from_secs(30), || {
            reapers(&state).is_empty()
        });
        for mp in probe_mounts(pid) {
            let _ = Command::new("fusermount3").arg("-uz").arg(mp).status();
        }
        cleared.unwrap();
        reap_child(&mut daemon);
        assert!(
            !state.join("mounts").join(format!("probe-{pid}")).exists(),
            "the old probe's record is still there"
        );
        return;
    }
    panic!("never caught a probe mid-run");
}

/// SIGSTOP the daemon of `state` while its probe's file is open for the write
/// whose reply the probe holds, and SIGKILL it once what the kernel knows of
/// that file is out of date (1 s): the thread that writes stays in `D`, so all
/// of the dead daemon's descriptors stay open, and asking for that file's
/// attributes waits for a daemon that never answers. The daemon's pid, and
/// whether it was caught there (it is dead in any case).
fn kill_in_probes_write(state: &Path) -> (u32, bool) {
    // The kernel shows a link's target without asking the file system.
    // (One thread's files are all of them; a dead one has none.)
    let writes = |pid: u32| {
        let tasks = std::fs::read_dir(format!("/proc/{pid}/task"));
        let files = tasks.into_iter().flatten().flatten().find_map(|task| {
            let fds = std::fs::read_dir(task.path().join("fd")).ok()?.flatten();
            let files: Vec<_> = fds
                .filter_map(|fd| std::fs::read_link(fd.path()).ok())
                .collect();
            (!files.is_empty()).then_some(files)
        });
        files.is_some_and(|files| {
            files.iter().any(|to| {
                to.to_string_lossy().contains("constellation-kernel-probe-") && to.ends_with("f")
            })
        })
    };
    let t = Instant::now();
    let pid = loop {
        assert!(t.elapsed() < Duration::from_secs(60), "no probe record");
        let records = std::fs::read_dir(state.join("mounts"));
        let probe = records.into_iter().flatten().flatten().find_map(|e| {
            let name = e.file_name().into_string().ok()?;
            name.strip_prefix("probe-")?.parse::<u32>().ok()
        });
        if let Some(pid) = probe {
            break pid;
        }
    };
    let record = state.join("mounts").join(format!("probe-{pid}"));
    while !writes(pid) && record.exists() {
        std::hint::spin_loop();
    }
    // SAFETY: a signal to a process of this test.
    unsafe { libc::kill(pid as i32, libc::SIGSTOP) };
    std::thread::sleep(Duration::from_millis(1500));
    sigkill(pid);
    // (A daemon that isn't held up is gone at once, or a zombie without files.)
    std::thread::sleep(Duration::from_millis(100));
    (pid, writes(pid))
}

/// Waits until nothing is left of a killed daemon whose reaper is there: no
/// process, no probe mount, no mount in `dir`.
fn nothing_is_left_of(child: &mut std::process::Child, dir: &Path, state: &Path, pid: u32) {
    let left = |child: &mut std::process::Child| {
        let _ = child.try_wait();
        let states = task_states(pid);
        let mounts = std::fs::read_to_string("/proc/self/mountinfo").unwrap();
        let mounts = mounts.lines().filter_map(|l| l.split(' ').nth(4));
        let mounts = mounts.filter(|m| Path::new(m).starts_with(dir)).count();
        let left = (
            states,
            probe_mounts(pid).len(),
            mounts,
            reapers(state).len(),
        );
        (left != (String::new(), 0, 0, 0)).then_some(left)
    };
    let t = Instant::now();
    let left = loop {
        match left(child) {
            None => break None,
            Some(l) if t.elapsed() > Duration::from_secs(60) => break Some(l),
            Some(_) => std::thread::sleep(Duration::from_millis(100)),
        }
    };
    if left.is_some() {
        abort_connections(dir, pid);
    }
    assert!(
        left.is_none(),
        "left of the killed daemon {pid} (threads, probe mounts, mounts, reapers): {left:?}"
    );
}

/// The state letters of the threads of `pid`, sorted.
fn task_states(pid: u32) -> String {
    let tasks = std::fs::read_dir(format!("/proc/{pid}/task"));
    let mut states: Vec<char> = tasks
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|t| std::fs::read_to_string(t.path().join("stat")).ok())
        .filter_map(|s| s.rsplit_once(") ")?.1.chars().next())
        .collect();
    states.sort_unstable();
    states.into_iter().collect()
}

/// A daemon killed the moment its mount is there leaves none behind. (Fails before: the
/// mount was recorded only a few ms later, and nobody cleared one without a record.)
/// Without a reaper, the next `mount` at the same place replaces it. (Fails before: such a
/// mount can answer `ECONNREFUSED`, and only `ENOTCONN` counted as dead.)
#[test]
#[ignore = "needs FUSE"]
fn a_daemon_killed_as_it_mounts_leaves_no_mount() {
    for attempt in 0..20 {
        let dir = tempfile::tempdir().unwrap();
        let (mut mount, mnt, state) = spawn_mount(dir.path(), "mnt", false);
        // (`daemon.pid` comes too late; the reaper is told whose it is.)
        let t = Instant::now();
        let pid = loop {
            assert!(t.elapsed() < Duration::from_secs(60), "no reaper");
            let reaper = reapers(&state).first().copied();
            let args = reaper.and_then(|r| std::fs::read(format!("/proc/{r}/cmdline")).ok());
            let args = String::from_utf8(args.unwrap_or_default()).unwrap();
            let mut args = args.split('\0').skip_while(|a| *a != "--parent");
            if let Some(pid) = args.nth(1).and_then(|pid| pid.parse().ok()) {
                break pid;
            }
        };
        while !mounted(&mnt) {
            assert!(t.elapsed() < Duration::from_secs(60), "never mounted");
        }
        let by_reaper = attempt % 2 == 0;
        if !by_reaper {
            reapers(&state).into_iter().for_each(sigkill);
        }
        sigkill(pid);
        if by_reaper {
            nothing_is_left_of(&mut mount, dir.path(), &state, pid);
            let _ = mount.wait();
            continue;
        }
        let _ = mount.wait();
        let (mut next, _, _) = spawn_mount(dir.path(), "mnt", false);
        let ok = next.wait().unwrap().success() && std::fs::write(mnt.join("f"), "x").is_ok();
        if ok {
            let pid = daemon_pid(dir.path());
            sigkill(pid);
            nothing_is_left_of(&mut next, dir.path(), &state, pid);
        }
        let _ = Command::new("fusermount3").arg("-uz").arg(&mnt).status();
        assert!(ok, "attempt {attempt}: not mounted again");
    }
}

/// A daemon killed between its record and its mount: by the next start another daemon
/// has a mount of the same name there. The record goes, and that mount goes on.
#[test]
#[ignore = "needs FUSE"]
fn a_record_without_its_mount_leaves_another_daemons_alone() {
    let (one, two) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (mut other, mnt, _) = spawn_mount(one.path(), "mnt", true);
    wait_until("the other mount", Duration::from_secs(60), || mounted(&mnt));
    std::fs::write(mnt.join("f"), "kept").unwrap();
    let table = std::fs::read_to_string("/proc/self/mountinfo").unwrap();
    let at = mnt.to_str().unwrap();
    let line = table.lines().find(|l| l.split(' ').nth(4) == Some(at));
    let (_, end) = line.unwrap().split_once(" - ").unwrap();
    let name = end.split(' ').nth(1).unwrap();
    let records = two.path().join("state/mounts");
    std::fs::create_dir_all(&records).unwrap();
    let record = records.join("999");
    let write = || std::fs::write(&record, format!("{at}\n{name}\nmounting\n")).unwrap();
    let kept = || (record.exists(), std::fs::read(mnt.join("f")).ok());

    // The next start, and the reaper of a daemon that dies later.
    write();
    let (mut next, mnt2, state) = spawn_mount(two.path(), "mnt", false);
    wait_until("the mount", Duration::from_secs(60), || mounted(&mnt2));
    let by_start = kept();
    write();
    assert!(next.wait().unwrap().success());
    let pid = daemon_pid(two.path());
    sigkill(pid);
    nothing_is_left_of(&mut next, two.path(), &state, pid);
    let by_reaper = kept();
    let _ = other.kill();
    let _ = other.wait();
    wait_until("the mount's end", Duration::from_secs(30), || {
        !mounted(&mnt)
    });
    let good = (false, Some(b"kept".to_vec()));
    assert_eq!((by_start, by_reaper), (good.clone(), good));
}

/// `kill -9` of a daemon and its reaper leaves the record of a finished mount. By the
/// next start another file system's daemon has its mount there, with a file open: that
/// goes on, and a mount on top of it is refused.
#[test]
#[ignore = "needs FUSE"]
fn a_left_record_cuts_off_no_other_daemons_mount_at_its_place() {
    let (one, two) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let place = two.path().join("mnt");
    std::fs::create_dir(&place).unwrap();
    std::os::unix::fs::symlink(&place, one.path().join("mnt")).unwrap();
    let records = one.path().join("state/mounts");
    let final_record = || {
        let entries = std::fs::read_dir(&records).into_iter().flatten().flatten();
        let mut views = entries.filter(|e| !e.file_name().to_string_lossy().starts_with("probe"));
        views.any(|e| std::fs::read_to_string(e.path()).is_ok_and(|t| !t.contains("\nmounting\n")))
    };
    let (mut first, _, state) = spawn_mount(one.path(), "mnt", false);
    assert!(first.wait().unwrap().success());
    wait_until("the record", Duration::from_secs(30), final_record);
    let pid = daemon_pid(one.path());
    reapers(&state).into_iter().for_each(sigkill);
    sigkill(pid);
    wait_until("the end", Duration::from_secs(30), || {
        !Path::new(&format!("/proc/{pid}")).exists()
    });
    let gone = Command::new("fusermount3").arg("-uz").arg(&place).status();
    assert!(gone.unwrap().success() && final_record());

    let (mut other, mnt, _) = spawn_mount(two.path(), "mnt", true);
    wait_until("the other mount", Duration::from_secs(60), || mounted(&mnt));
    let mut open = std::fs::File::create(mnt.join("f")).unwrap();
    open.write_all(b"one").unwrap();

    let at_its_place = spawn_mount(one.path(), "mnt", false).0.wait().unwrap();
    let written = open.write_all(b" two").and_then(|()| open.sync_all());
    let read = std::fs::read(mnt.join("f"));
    // Elsewhere it starts.
    let (mut next, mnt2, _) = spawn_mount(one.path(), "mnt2", false);
    let elsewhere = next.wait().unwrap().success() && mounted(&mnt2);
    if elsewhere {
        let pid = daemon_pid(one.path());
        sigkill(pid);
        wait_until("the second mount's end", Duration::from_secs(60), || {
            !mounted(&mnt2)
        });
    }
    let after = std::fs::read(mnt.join("f"));
    drop(open);
    let _ = other.kill();
    let _ = other.wait();
    wait_until("the mount's end", Duration::from_secs(30), || {
        !mounted(&mnt)
    });
    assert!(written.is_ok(), "{written:?}");
    assert_eq!(read.unwrap(), b"one two");
    assert!(!at_its_place.success() && elsewhere);
    assert_eq!(after.unwrap(), b"one two");
}

/// The kernel still knows a dead mount's attributes for a while: that is no sign of life.
#[test]
#[ignore = "needs FUSE"]
fn a_dead_mount_with_attributes_in_the_cache_is_cleared() {
    for attempt in 0..5 {
        let dir = tempfile::tempdir().unwrap();
        let (mut mount, mnt, state) = spawn_mount(dir.path(), "mnt", false);
        assert!(mount.wait().unwrap().success());
        let pid = daemon_pid(dir.path());
        reapers(&state).into_iter().for_each(sigkill);
        std::fs::metadata(&mnt).unwrap();
        sigkill(pid);
        let (mut next, _, _) = spawn_mount(dir.path(), "mnt", false);
        let ok = next.wait().unwrap().success() && std::fs::write(mnt.join("f"), "x").is_ok();
        if ok {
            let pid = daemon_pid(dir.path());
            sigkill(pid);
            nothing_is_left_of(&mut next, dir.path(), &state, pid);
        }
        let _ = Command::new("fusermount3").arg("-uz").arg(&mnt).status();
        assert!(ok, "attempt {attempt}: not mounted again");
    }
}

/// Aborts every FUSE connection mounted under `dir` or by the probe of `pid`,
/// so that a failed test leaves no process waiting in the kernel.
fn abort_connections(dir: &Path, pid: u32) {
    let probe = format!("constellation-kernel-probe-{pid}-");
    for line in std::fs::read_to_string("/proc/self/mountinfo")
        .unwrap()
        .lines()
    {
        let fields: Vec<&str> = line.split(' ').collect();
        if Path::new(fields[4]).starts_with(dir) || fields[4].contains(&probe) {
            let connection = fields[2].trim_start_matches("0:");
            let abort = format!("/sys/fs/fuse/connections/{connection}/abort");
            let _ = std::fs::write(abort, "1");
            let _ = Command::new("fusermount3")
                .arg("-uz")
                .arg(fields[4])
                .status();
        }
    }
}

/// Looking at a dead daemon's open files to see whether it holds
/// `daemon.lock` must not touch one on its own dead mount: the reaper, or the
/// next daemon, would wait there for good instead of clearing it.
#[test]
#[ignore = "needs FUSE"]
fn a_dead_daemons_file_on_its_own_mount_holds_nobody_up() {
    for by_reaper in [true, false] {
        let caught = (1..=60).any(|attempt| {
            let dir = tempfile::tempdir().unwrap();
            // (The reaper looks at the files of a background mount's daemon.)
            let (mut mount, mnt, state) = spawn_mount(dir.path(), "mnt", !by_reaper);
            let (pid, caught) = kill_in_probes_write(&state);
            eprintln!("attempt {attempt}: caught in its write: {caught}");
            // (Not caught in its write, it can still be caught in its exit, with no
            // descriptor to be seen.)
            if by_reaper || !caught {
                nothing_is_left_of(&mut mount, dir.path(), &state, pid);
                let _ = mount.wait();
                return caught;
            }
            reapers(&state).into_iter().for_each(sigkill);
            let mut next = spawn_mount(dir.path(), "mnt2", true).0;
            let t = Instant::now();
            while left_behind(pid) && t.elapsed() < Duration::from_secs(60) {
                std::thread::sleep(Duration::from_millis(100));
            }
            let cleared = !left_behind(pid);
            sigkill(next.id());
            abort_connections(dir.path(), pid);
            // (It may have been in its own start-up probe.)
            abort_connections(dir.path(), next.id());
            let _ = next.wait();
            let _ = mount.wait();
            wait_until("the reaper's exit", Duration::from_secs(30), || {
                reapers(&state).is_empty()
            });
            let _ = Command::new("fusermount3").arg("-uz").arg(&mnt).status();
            assert!(cleared, "not cleared by the next mount in 60 s");
            caught
        });
        assert!(caught, "never caught a probe's write");
    }
}

fn synced(path: &Path) -> std::io::Result<()> {
    std::fs::write(path, "x")?;
    std::fs::File::open(path)?.sync_all()
}

/// Runs `mount` so that its daemon can be stopped by [`stop_on_a_store_fault`].
fn stoppable(mount: &mut Command) -> std::process::ExitStatus {
    use std::os::unix::process::CommandExt;
    // SAFETY: only signal(2): a write past the limit fails then, and does not end the
    // daemon.
    unsafe {
        mount.pre_exec(|| {
            libc::signal(libc::SIGXFSZ, libc::SIG_IGN);
            Ok(())
        });
    }
    mount.status().unwrap()
}

/// Lets the store of the daemon of `dir` take no more writes, until it stops.
fn stop_on_a_store_fault(dir: &Path, mnt: &Path) {
    stop_daemon_on_a_store_fault(daemon_pid(dir), mnt);
}

fn stop_daemon_on_a_store_fault(pid: u32, mnt: &Path) {
    let limit = libc::rlimit {
        rlim_cur: 4096,
        rlim_max: libc::RLIM_INFINITY,
    };
    let of = i32::try_from(pid).unwrap();
    // SAFETY: a valid limit, and no old one asked for.
    let limited = unsafe { libc::prlimit(of, libc::RLIMIT_FSIZE, &limit, std::ptr::null_mut()) };
    assert_eq!(limited, 0);
    wait_until("the stop", Duration::from_secs(60), || {
        let _ = synced(&mnt.join("lost"));
        !Path::new(&format!("/proc/{pid}")).exists()
    });
}

/// The node whose daemon has mounted something, from the record of that. (Not from the
/// one of its kernel probe.)
fn node_of(state: &Path) -> String {
    let records = std::fs::read_dir(state.join("mounts")).unwrap();
    let view = records
        .map(|e| e.unwrap())
        .find(|e| e.file_name().to_string_lossy().parse::<u64>().is_ok());
    let record = std::fs::read_to_string(view.expect("a view's record").path()).unwrap();
    record.lines().nth(4).unwrap().to_owned()
}

/// What a reaper tells the `mount` it repeats.
fn again(attempt: u32, node: &str, state: &Path, places: &[&Path]) -> String {
    let (state, places) = (state.display(), places.iter().map(|p| p.display()));
    let places: Vec<String> = places.map(|p| format!("{:?}", p.to_string())).collect();
    let places = places.join(",");
    format!(
        "{{\"attempt\":{attempt},\"node\":{node},\"state_dir\":\"{state}\",\"places\":[{places}]}}"
    )
}

/// `status`, of what is said to a human.
fn told(state: &Path) -> String {
    let mut status = Command::new(bin());
    status.args(["status", "/", "--state-dir"]).arg(state);
    String::from_utf8(status.output().unwrap().stderr).unwrap()
}

fn unmount(mnt: &Path, state: &Path) {
    let unmounted = Command::new("fusermount3").arg("-u").arg(mnt).status();
    assert!(unmounted.unwrap().success());
    wait_until("the daemon's end", Duration::from_secs(60), || {
        reapers(state).is_empty()
    });
}

/// The `mount` that a reaper repeats starts nothing, and makes no store, when the
/// registry is lost, or when the state directory is away, empty, or another node's.
#[test]
#[ignore = "needs FUSE"]
fn a_repeated_mount_never_makes_a_new_store() {
    let dir = tempfile::tempdir().unwrap();
    let dir = &dir.path().canonicalize().unwrap();
    let (state, mnt, registry) = (
        dir.join("state"),
        dir.join("mnt"),
        dir.join("registry.toml"),
    );
    // (Another node of the filesystem.)
    assert!(background_mount(dir, "mnt").status().unwrap().success());
    let other = node_of(&state);
    unmount(&mnt, &state);
    std::fs::rename(&state, dir.join("other")).unwrap();

    let named = |args: &[&Path]| {
        let mut mount = Command::new(bin());
        mount.args(["mount", "restart-test"]).arg(&mnt);
        mount.arg("--s3").arg(dir.join("s3")).args(args);
        mount.env("CONSTELLATION_REGISTRY", &registry);
        mount.env("XDG_DATA_HOME", dir.join("data"));
        mount
    };
    let first = named(&[Path::new("--state-dir"), &state]).status();
    assert!(first.unwrap().success());
    let node = node_of(&state);
    assert_ne!(node, other);
    unmount(&mnt, &state);

    let again = again(1, &node, &state, &[&mnt]);
    let refused = |why: &str| {
        let out = named(&[]).env("CONSTELLATION_RESTART", &again).output();
        let out = out.unwrap();
        let said = String::from_utf8_lossy(&out.stderr);
        assert!(!out.status.success() && said.contains(why), "{said}");
        assert!(!mounted(&mnt) && !dir.join("data").exists(), "{said}");
    };
    let aside = dir.join("aside");
    std::fs::rename(&registry, &aside).unwrap();
    refused("the registry no longer names it");
    assert!(!registry.exists());
    std::fs::rename(&aside, &registry).unwrap();

    std::fs::rename(&state, &aside).unwrap();
    refused("Nothing was started or created");
    assert!(!state.exists());
    std::fs::create_dir(&state).unwrap();
    refused("its store is not there");
    assert_eq!(std::fs::read_dir(&state).unwrap().count(), 0);
    std::fs::remove_dir(&state).unwrap();
    std::fs::rename(dir.join("other"), &state).unwrap();
    refused(&format!("does not hold the store of node {node}"));
    std::fs::remove_dir_all(&state).unwrap();

    // And the right one starts.
    std::fs::rename(&aside, &state).unwrap();
    let right = named(&[]).env("CONSTELLATION_RESTART", &again).status();
    assert!(right.unwrap().success());
    assert_eq!(node_of(&state), node);
    unmount(&mnt, &state);
}

/// A daemon that stops again soon after the last try is not started any more, and
/// `status` says so.
#[test]
#[ignore = "needs FUSE"]
fn the_reaper_gives_up_after_the_last_try() {
    let dir = tempfile::tempdir().unwrap();
    let dir = &dir.path().canonicalize().unwrap();
    let (state, mnt) = (dir.join("state"), dir.join("mnt"));
    assert!(background_mount(dir, "mnt").status().unwrap().success());
    let node = node_of(&state);
    unmount(&mnt, &state);
    let mut last = background_mount(dir, "mnt");
    last.env("CONSTELLATION_RESTART", again(10, &node, &state, &[&mnt]));
    assert!(stoppable(&mut last).success());
    stop_on_a_store_fault(dir, &mnt);
    wait_until("the reaper's end", Duration::from_secs(20), || {
        reapers(&state).is_empty()
    });
    let said = told(&state);
    assert!(said.contains("no more starts after 10 tries"), "{said}");
    let unmounted = Command::new("fusermount3").arg("-uz").arg(&mnt).status();
    assert!(unmounted.unwrap().success());
}

/// A daemon in the background whose store takes no more writes: its mounts stay,
/// dead, and the reaper starts it again with all its views. Not while the state
/// directory is away and an empty one is in its place: that stays empty. An ephemeral
/// view does not come back, and `status` says so and where its clone is.
#[test]
#[ignore = "needs FUSE"]
fn a_daemon_that_stopped_on_a_store_fault_is_started_again() {
    let dir = tempfile::tempdir().unwrap();
    let dir = &dir.path().canonicalize().unwrap();
    let state = dir.join("state");
    let mounts = [dir.join("mnt"), dir.join("second")];
    // (By a link, and with the slash as a shell completes it.)
    std::os::unix::fs::symlink(dir, dir.join("link")).unwrap();
    for name in ["link/mnt/", "second"] {
        assert!(stoppable(&mut background_mount(dir, name)).success());
    }
    std::fs::create_dir(mounts[0].join("d")).unwrap();
    synced(&mounts[0].join("d/old")).unwrap();
    let snapshot = Command::new(bin())
        .args(["snapshot", "create", "/d@s", "--state-dir"])
        .arg(&state)
        .status();
    assert!(snapshot.unwrap().success());
    let gone = dir.join("gone");
    std::fs::create_dir(&gone).unwrap();
    let mut ephemeral = Command::new(bin());
    ephemeral.args(["mount", "/d@s"]).arg(&gone);
    ephemeral.args(["--rw", "--ephemeral", "--s3"]);
    ephemeral.arg(dir.join("s3")).arg("--state-dir").arg(&state);
    assert!(ephemeral.status().unwrap().success());
    synced(&gone.join("new")).unwrap();
    synced(&mounts[0].join("confirmed")).unwrap();
    stop_on_a_store_fault(dir, &mounts[0]);
    let log = || std::fs::read_to_string(state.join("reaper.log")).unwrap_or_default();
    wait_until("the reaper's plan", Duration::from_secs(20), || {
        log().contains("start 1 of the daemon follows")
    });
    let status = || told(&state);
    let lost = format!("The view at {} was ephemeral", gone.display());
    let said = status();
    assert!(
        said.contains(&lost) && said.contains("start 1 of"),
        "{said}"
    );

    // The first start falls into this: 30 s after the stop.
    let aside = dir.join("aside");
    std::fs::rename(&state, &aside).unwrap();
    std::fs::create_dir(&state).unwrap();
    std::thread::sleep(Duration::from_secs(40));
    assert_eq!(std::fs::read_dir(&state).unwrap().count(), 0);
    for mnt in &mounts {
        assert!(mounted(mnt) && std::fs::read_dir(mnt).is_err());
    }
    std::fs::remove_dir(&state).unwrap();
    std::fs::rename(&aside, &state).unwrap();

    wait_until("the second start", Duration::from_secs(120), || {
        mounts.iter().all(|m| m.join("confirmed").exists())
    });
    let log = log();
    assert!(log.contains("start 2: the daemon serves again"), "{log}");
    // Its own reaper goes on with the count.
    let env = std::fs::read(format!("/proc/{}/environ", daemon_pid(dir))).unwrap();
    assert!(String::from_utf8_lossy(&env).contains("CONSTELLATION_RESTART={\"attempt\":2,"));
    synced(&mounts[1].join("after")).unwrap();
    assert!(mounted(&gone) && std::fs::read_dir(&gone).is_err());
    let said = status();
    let (_, clone) = said.split_once("is left in /").expect("the clone's path");
    let clone = mounts[0].join(clone.split(' ').next().unwrap());
    assert!(said.contains(&lost) && clone.join("new").exists(), "{said}");
    let unmounted = Command::new("fusermount3").arg("-uz").arg(&gone).status();
    assert!(unmounted.unwrap().success());
    // (Nor is another mount there the dead one.)
    assert!(background_mount(dir, "gone").status().unwrap().success());
    assert!(mounted(&gone) && !status().contains(&lost));
    let unmounted = Command::new("fusermount3").arg("-u").arg(&gone).status();
    assert!(unmounted.unwrap().success());
    assert!(!status().contains(&lost));
    // Nor when the command that is repeated had it.
    let again = again(3, &node_of(&state), &state, &[]);
    let out = ephemeral.env("CONSTELLATION_RESTART", again).output();
    let said = String::from_utf8(out.unwrap().stderr).unwrap();
    assert!(said.contains("none of the views that come back"), "{said}");
    assert!(!mounted(&gone));
    for mnt in &mounts {
        let unmounted = Command::new("fusermount3").arg("-u").arg(mnt).status();
        assert!(unmounted.unwrap().success());
    }
    wait_until("the daemon's end", Duration::from_secs(60), || {
        reapers(&state).is_empty()
    });
}

/// Runs `args`, which has to succeed.
fn run(args: &[&str], paths: &[&Path], state: &Path) {
    let mut command = Command::new(bin());
    command.args(args).args(paths).arg("--state-dir").arg(state);
    assert!(command.status().unwrap().success(), "{args:?}");
}

/// The command's own view was unmounted before the stop: it doesn't come back, and nothing
/// is started. The other one, which no command would mount, is named.
#[test]
#[ignore = "needs FUSE"]
fn what_the_user_unmounted_does_not_come_back() {
    let dir = tempfile::tempdir().unwrap();
    let dir = &dir.path().canonicalize().unwrap();
    let (state, mnt, second) = (dir.join("state"), dir.join("mnt"), dir.join("second"));
    for name in ["mnt", "second"] {
        assert!(stoppable(&mut background_mount(dir, name)).success());
    }
    let unmounted = Command::new("fusermount3").arg("-u").arg(&mnt).status();
    assert!(unmounted.unwrap().success());
    wait_until("the view's end", Duration::from_secs(30), || !mounted(&mnt));
    std::fs::write(mnt.join("below"), "x").unwrap();
    stop_on_a_store_fault(dir, &second);
    wait_until("the reaper's end", Duration::from_secs(60), || {
        reapers(&state).is_empty()
    });
    let said = told(&state);
    assert!(said.contains("none of the views is left"), "{said}");
    assert!(!mounted(&mnt) && mnt.join("below").exists());
    assert!(mounted(&second) && std::fs::read_dir(&second).is_err());
    let unmounted = Command::new("fusermount3").arg("-uz").arg(&second).status();
    assert!(unmounted.unwrap().success());
}

/// Views of clones with a name, one of the command and one of a later `mount`: both come
/// back with what was written in them, and no other clone is made.
#[test]
#[ignore = "needs FUSE"]
fn a_view_of_a_named_clone_comes_back() {
    let dir = tempfile::tempdir().unwrap();
    let dir = &dir.path().canonicalize().unwrap();
    let (state, mnt) = (dir.join("state"), dir.join("mnt"));
    assert!(background_mount(dir, "mnt").status().unwrap().success());
    std::fs::create_dir(mnt.join("d")).unwrap();
    synced(&mnt.join("d/old")).unwrap();
    run(&["snapshot", "create", "/d@s"], &[], &state);
    unmount(&mnt, &state);
    let places = [dir.join("one"), dir.join("two")];
    for place in &places {
        std::fs::create_dir(place).unwrap();
        let mut mount = Command::new(bin());
        mount.args(["mount", "/d@s"]).arg(place);
        mount
            .args(["--rw", "--clone-name"])
            .arg(place.file_name().unwrap());
        mount
            .arg("--s3")
            .arg(dir.join("s3"))
            .arg("--state-dir")
            .arg(&state);
        assert!(stoppable(&mut mount).success());
        synced(&place.join("new")).unwrap();
    }
    stop_on_a_store_fault(dir, &places[0]);
    wait_until("the start", Duration::from_secs(120), || {
        places.iter().all(|place| place.join("new").exists())
    });
    assert!(places.iter().all(|place| place.join("old").exists()));
    assert!(background_mount(dir, "mnt").status().unwrap().success());
    let mut names: Vec<_> = std::fs::read_dir(&mnt)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    assert_eq!(names, ["d", "one", "two"]);
    for place in &places {
        let unmounted = Command::new("fusermount3").arg("-u").arg(place).status();
        assert!(unmounted.unwrap().success());
    }
    unmount(&mnt, &state);
}

/// The first start mounts one view, fails with the other, and so unmounts both. That is not
/// the user's wish: the next start brings them back.
#[test]
#[ignore = "needs FUSE"]
fn a_start_that_fails_half_way_is_not_the_last_one() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let dir = &dir.path().canonicalize().unwrap();
    let (state, registry) = (dir.join("state"), dir.join("registry.toml"));
    let places = [dir.join("one"), dir.join("two")];
    let named = |args: &[&Path]| {
        let mut mount = Command::new(bin());
        mount.arg("mount").args(args);
        mount.env("CONSTELLATION_REGISTRY", &registry);
        mount.env("XDG_DATA_HOME", dir.join("data"));
        mount
    };
    let s3 = dir.join("s3");
    let created = Command::new(bin())
        .args(["fs", "create", "reaper-test", "--s3"])
        .arg(&s3)
        .status();
    assert!(created.unwrap().success());
    places.iter().for_each(|p| std::fs::create_dir(p).unwrap());
    let options = [Path::new("--s3"), &s3, Path::new("--state-dir"), &state];
    let first = [&[Path::new("half-way"), &places[0]], &options[..]].concat();
    assert!(named(&first).status().unwrap().success());
    std::fs::create_dir(places[0].join("sub")).unwrap();
    synced(&places[0].join("sub/kept")).unwrap();
    let second = named(&[Path::new("half-way:/sub"), &places[1]]).status();
    assert!(second.unwrap().success());
    for place in places.iter().rev() {
        let unmounted = Command::new("fusermount3").arg("-u").arg(place).status();
        assert!(unmounted.unwrap().success());
    }
    wait_until("the daemon's end", Duration::from_secs(60), || {
        reapers(&state).is_empty()
    });
    // (The directory below the mount, to be changed under it.)
    let below = std::fs::File::open(&places[1]).unwrap();
    let mode = |mode| below.set_permissions(std::fs::Permissions::from_mode(mode));
    assert!(stoppable(&mut named(&[Path::new("half-way")])).success());
    assert!(places.iter().all(|place| mounted(place)));
    stop_on_a_store_fault(dir, &places[0]);
    mode(0o555).unwrap();
    wait_until("the failed start", Duration::from_secs(90), || {
        told(&state).contains("start 1 failed")
    });
    let said = told(&state);
    let bare = !places.iter().any(|place| mounted(place));
    mode(0o755).unwrap();
    assert!(bare && said.contains("start 2 of"), "{said}");
    wait_until("the second start", Duration::from_secs(120), || {
        places[0].join("sub/kept").exists() && places[1].join("kept").exists()
    });
    for place in places.iter().rev() {
        let unmounted = Command::new("fusermount3").arg("-u").arg(place).status();
        assert!(unmounted.unwrap().success());
    }
    wait_until("the daemon's end", Duration::from_secs(60), || {
        reapers(&state).is_empty()
    });
}

/// The first start stops on a store fault, too, with one view mounted and the other not
/// yet. It leaves a dead mount of its own; the next start brings both views back.
#[test]
#[ignore = "needs FUSE"]
fn a_start_that_stops_on_a_store_fault_is_not_the_last_one() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let dir = &dir.path().canonicalize().unwrap();
    let state = dir.join("state");
    let (hold, helper) = (dir.join("hold"), dir.join("helper"));
    // Holds the mount of the second view up, until its daemon is gone.
    let script = format!(
        "#!/bin/sh\ncase \"$*\" in *-u*) ;; */two*) while [ -e '{}' ]; do\n\
         kill -0 $PPID || exit 1; sleep 0.1; done ;; esac\nexec fusermount3 \"$@\"\n",
        hold.display()
    );
    std::fs::write(&helper, script).unwrap();
    std::fs::set_permissions(&helper, std::fs::Permissions::from_mode(0o755)).unwrap();
    let registry = dir.join("registry.toml");
    let named = |args: &[&Path]| {
        let mut mount = Command::new(bin());
        mount.arg("mount").args(args);
        mount.env("CONSTELLATION_REGISTRY", &registry);
        mount.env("XDG_DATA_HOME", dir.join("data"));
        mount.env("FUSERMOUNT_PATH", &helper);
        mount
    };
    let s3 = dir.join("s3");
    let created = Command::new(bin())
        .args(["fs", "create", "reaper-test", "--s3"])
        .arg(&s3)
        .status();
    assert!(created.unwrap().success());
    let places = [dir.join("one"), dir.join("two")];
    places.iter().for_each(|p| std::fs::create_dir(p).unwrap());
    let options = [Path::new("--s3"), &s3, Path::new("--state-dir"), &state];
    let first = [&[Path::new("twice"), &places[0]], &options[..]].concat();
    assert!(named(&first).status().unwrap().success());
    std::fs::create_dir(places[0].join("sub")).unwrap();
    synced(&places[0].join("sub/kept")).unwrap();
    let second = named(&[Path::new("twice:/sub"), &places[1]]).status();
    assert!(second.unwrap().success());
    let unmount_both = || {
        for place in places.iter().rev() {
            let unmounted = Command::new("fusermount3").arg("-u").arg(place).status();
            assert!(unmounted.unwrap().success());
        }
        wait_until("the daemon's end", Duration::from_secs(60), || {
            reapers(&state).is_empty()
        });
    };
    unmount_both();
    assert!(stoppable(&mut named(&[Path::new("twice")])).success());
    std::fs::write(&hold, "").unwrap();
    let old = daemon_pid(dir);
    stop_on_a_store_fault(dir, &places[0]);
    wait_until("the first start's view", Duration::from_secs(90), || {
        places[0].join("sub/kept").exists()
    });
    // (No `daemon.pid` names this one yet; its reaper does.)
    let parents = reapers(&state).into_iter().filter_map(|reaper| {
        let args = std::fs::read_to_string(format!("/proc/{reaper}/cmdline")).ok()?;
        let mut args = args.split('\0').skip_while(|a| *a != "--parent");
        args.nth(1)?.parse::<u32>().ok()
    });
    let new: Vec<u32> = parents.filter(|parent| *parent != old).collect();
    assert_eq!(new.len(), 1, "{new:?}");
    stop_daemon_on_a_store_fault(new[0], &places[0]);
    std::fs::remove_file(&hold).unwrap();
    wait_until("the plan", Duration::from_secs(30), || {
        told(&state).contains("start 2 of")
    });
    assert!(mounted(&places[0]) && std::fs::read_dir(&places[0]).is_err());
    wait_until("the second start", Duration::from_secs(120), || {
        places[0].join("sub/kept").exists() && places[1].join("kept").exists()
    });
    unmount_both();
}
