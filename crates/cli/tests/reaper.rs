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
