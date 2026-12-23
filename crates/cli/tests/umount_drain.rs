//! `umount` of a daemon's last view waits for its clean-unmount drain, and
//! a `mount` issued meanwhile waits for it too instead of failing.
//!
//! A verification run on a loaded host found `umount NAME` printing
//! "unmounted" at once while the daemon only then started draining
//! thousands of write-back uploads; a `mount` right after attached to the
//! draining daemon, was refused, and waited for it with nothing to show,
//! past its caller's patience. Here the drain is held
//! (`CONSTELLATION_FAULT_HOLD_DRAIN_FILE`) for as long as the test needs,
//! with the write-back queue it has to drain kept from uploading before
//! (`CONSTELLATION_FAULT_HOLD_SYNC_FILE`):
//! `umount` must still be waiting (and saying what for), a `mount` issued
//! meanwhile must still be waiting rather than failing, and once the drain
//! is let go both finish — `umount` successfully, after the daemon's exit,
//! and the remount with every byte intact. What `umount` promised is
//! then in the backend: a fresh state dir that only has the backend to go
//! on reads it all back, with the old daemon gone (`kill -9`ed, had it
//! lingered).
//!
//! Needs FUSE (`/dev/fuse`, `fusermount3`); skipped, loudly, without it.

use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};

use constellation_platform::drain::{small_stdio_pipes, DrainedChild};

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

fn fuse_available() -> bool {
    Path::new("/dev/fuse").exists()
        && ["/usr/bin/fusermount3", "/bin/fusermount3"]
            .iter()
            .any(|p| Path::new(p).exists())
}

/// A `constellation` with its registry, config, data and runtime dirs in
/// `dir`, no P2P endpoint, the drain held while `hold` exists and the
/// sync rounds (the write-back uploads) while `hold` + `-sync` does. Its
/// stdout and stderr are read while it runs ([`DrainedChild`]), over
/// pipes of 4 KiB: what a loaded host gives every new pipe, so a parent
/// that read them only after the exit would hang on a chatty child.
fn command(dir: &Path, hold: &Path, args: &[&str]) -> DrainedChild {
    command_env(dir, hold, args, &[])
}

fn command_env(dir: &Path, hold: &Path, args: &[&str], env: &[(&str, &str)]) -> DrainedChild {
    let mut cmd = Command::new(bin());
    small_stdio_pipes(&mut cmd, 4096);
    cmd.envs(env.iter().copied());
    cmd.args(args)
        .env("CONSTELLATION_REGISTRY", dir.join("config/registry.toml"))
        .env("XDG_CONFIG_HOME", dir.join("config"))
        .env("XDG_DATA_HOME", dir.join("data"))
        .env("XDG_RUNTIME_DIR", dir.join("run"))
        .env("CONSTELLATION_P2P", "off")
        .env("CONSTELLATION_FAULT_HOLD_DRAIN_FILE", hold)
        .env("CONSTELLATION_FAULT_HOLD_SYNC_FILE", sync_hold(hold))
        .env_remove("CONSTELLATION_NO_DAEMONIZE")
        .stdin(Stdio::null());
    DrainedChild::spawn(&mut cmd).unwrap()
}

fn sync_hold(hold: &Path) -> PathBuf {
    PathBuf::from(format!("{}-sync", hold.display()))
}

fn finish(child: DrainedChild, what: &str, within: Duration) -> Output {
    let done = child.finish(within).unwrap();
    assert!(
        !done.timed_out,
        "{what} still running after {within:?}; stderr: {}",
        String::from_utf8_lossy(&done.output.stderr)
    );
    done.output
}

/// `finish` returns a child that writes far more than a pipe holds (here
/// 4 KiB): it used to poll `try_wait` and read the pipes only after the
/// exit, which a full pipe never lets come. Needs no FUSE.
#[test]
fn finish_reads_a_child_that_writes_more_than_its_pipes_hold() {
    let mut cmd = Command::new("sh");
    cmd.arg("-c")
        .arg("head -c 300000 /dev/zero; head -c 300000 /dev/zero >&2; echo done");
    small_stdio_pipes(&mut cmd, 4096);
    let out = finish(
        DrainedChild::spawn(&mut cmd).unwrap(),
        "a chatty child",
        Duration::from_secs(60),
    );
    assert!(out.status.success());
    assert_eq!(out.stdout.len(), 300_000 + "done\n".len());
    assert_eq!(out.stderr.len(), 300_000);
}

fn run(dir: &Path, hold: &Path, args: &[&str]) -> Output {
    finish(
        command(dir, hold, args),
        &format!("constellation {args:?}"),
        Duration::from_secs(180),
    )
}

fn ok(out: &Output, what: &str) {
    assert!(
        out.status.success(),
        "{what} failed: {}\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

fn p(path: &Path) -> &str {
    path.to_str().unwrap()
}

fn mounted(mnt: &Path) -> bool {
    std::fs::read_to_string("/proc/self/mountinfo")
        .unwrap()
        .lines()
        .any(|l| l.split(' ').nth(4) == Some(mnt.to_str().unwrap()))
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

fn alive(pid: u32) -> bool {
    // A zombie has exited: its files (and `daemon.lock`) are closed.
    match std::fs::read_to_string(format!("/proc/{pid}/stat")) {
        Ok(stat) => !stat
            .rsplit_once(')')
            .is_some_and(|(_, rest)| rest.trim_start().starts_with('Z')),
        Err(_) => false,
    }
}

/// Deterministic, incompressible-enough content for file `i`.
fn content(i: usize) -> Vec<u8> {
    let mut x = 0x9e37_79b9_7f4a_7c15u64 ^ (i as u64);
    (0..(96 * 1024 + i * 4099))
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x as u8
        })
        .collect()
}

const FILES: usize = 24;

fn write_files(root: &Path) {
    std::fs::create_dir_all(root.join("d")).unwrap();
    for i in 0..FILES {
        std::fs::write(root.join(format!("d/f{i}")), content(i)).unwrap();
    }
}

fn check_files(root: &Path, what: &str) {
    for i in 0..FILES {
        let got = std::fs::read(root.join(format!("d/f{i}")))
            .unwrap_or_else(|e| panic!("{what}: reading d/f{i}: {e}"));
        assert!(got == content(i), "{what}: d/f{i} differs");
    }
}

/// Unmount whatever the test left mounted (a failed assertion included).
struct Cleanup {
    hold: PathBuf,
    mounts: Vec<PathBuf>,
}

impl Drop for Cleanup {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.hold);
        let _ = std::fs::remove_file(sync_hold(&self.hold));
        for mnt in &self.mounts {
            if mounted(mnt) {
                let _ = Command::new("fusermount3").arg("-uz").arg(mnt).status();
            }
        }
    }
}

#[test]
fn umount_waits_for_the_drain_and_a_mount_meanwhile_waits_too() {
    if !fuse_available() {
        eprintln!("skipping: needs /dev/fuse and fusermount3");
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let s3 = dir.join("s3");
    let state = dir.join("state");
    let mnt = dir.join("mnt");
    let fresh_mnt = dir.join("fresh-mnt");
    let hold = dir.join("hold-drain");
    std::fs::create_dir_all(&s3).unwrap();
    std::fs::create_dir_all(&mnt).unwrap();
    std::fs::create_dir_all(&fresh_mnt).unwrap();
    let _cleanup = Cleanup {
        hold: hold.clone(),
        mounts: vec![mnt.clone(), fresh_mnt.clone()],
    };

    ok(
        &run(dir, &hold, &["fs", "create", "myfs", "--s3", p(&s3)]),
        "fs create",
    );
    ok(
        &run(
            dir,
            &hold,
            &[
                "mount",
                "myfs",
                p(&mnt),
                "--state-dir",
                p(&state),
                "--write-mode",
                "back",
            ],
        ),
        "mount",
    );
    assert!(mounted(&mnt));
    // Queued, not uploaded: the drain has it all to do.
    std::fs::write(sync_hold(&hold), b"").unwrap();
    write_files(&mnt);
    let daemon_pid: u32 = std::fs::read_to_string(state.join("daemon.pid"))
        .unwrap()
        .trim()
        .parse()
        .unwrap();

    // The drain will wait until the hold file is gone.
    std::fs::write(&hold, b"").unwrap();
    let held_marker = PathBuf::from(format!("{}.held", hold.display()));
    let umount = command(dir, &hold, &["umount", "myfs"]);
    wait_until(
        "the daemon's drain to start",
        Duration::from_secs(60),
        || held_marker.exists(),
    );
    assert!(!mounted(&mnt), "the view is detached before the drain");
    std::thread::sleep(Duration::from_secs(3));
    let mut umount = umount;
    assert!(
        umount.try_wait().unwrap().is_none(),
        "umount returned while the daemon was still draining: {:?}",
        umount.wait_with_output().unwrap()
    );

    // A mount now must wait for the drain, not fail and not attach.
    let mut remount = command(dir, &hold, &["mount", "myfs", p(&mnt)]);
    std::thread::sleep(Duration::from_secs(5));
    assert!(
        remount.try_wait().unwrap().is_none(),
        "a mount during the drain did not wait for it: {:?}",
        remount.wait_with_output().unwrap()
    );
    assert!(
        !mounted(&mnt),
        "nothing is mounted onto the draining daemon"
    );

    // Let the drain go: umount finishes, after the daemon has exited.
    std::fs::remove_file(sync_hold(&hold)).unwrap();
    std::fs::remove_file(&hold).unwrap();
    let out = finish(umount, "umount", Duration::from_secs(120));
    ok(&out, "umount");
    let mut stderr = String::from_utf8_lossy(&out.stderr).to_string();
    assert!(
        stderr.contains(&format!("{FILES} uploads")) && stderr.contains("drain complete"),
        "umount did not report the drain it waited for: {stderr}"
    );
    // What umount promised must survive the old daemon's sudden death.
    if alive(daemon_pid) {
        unsafe {
            libc::kill(daemon_pid as i32, libc::SIGKILL);
        }
        panic!("umount returned before the daemon (pid {daemon_pid}) exited");
    }

    // The remount that waited comes up, and says what it waited for.
    let out = finish(remount, "remount", Duration::from_secs(120));
    ok(&out, "remount after the drain");
    stderr = String::from_utf8_lossy(&out.stderr).to_string();
    assert!(
        stderr.contains("drain"),
        "the waiting mount said nothing about the drain: {stderr}"
    );
    assert!(mounted(&mnt));
    check_files(&mnt, "the remount");
    ok(&run(dir, &hold, &["umount", "myfs"]), "second umount");
    assert!(!mounted(&mnt));

    // Everything is in the backend: a node with nothing but the backend
    // (an ad-hoc mount on a fresh state dir) reads it all.
    ok(
        &run(
            dir,
            &hold,
            &[
                "mount",
                "/",
                p(&fresh_mnt),
                "--s3",
                p(&s3),
                "--state-dir",
                p(&dir.join("fresh-state")),
            ],
        ),
        "fresh mount",
    );
    check_files(&fresh_mnt, "a fresh node");
    // A subtree that is not mounted ends nothing (the name is not registered).
    let fresh_state = dir.join("fresh-state");
    let args = ["umount", "other:/none", "--state-dir", p(&fresh_state)];
    let refused = run(dir, &hold, &args);
    assert!(!refused.status.success(), "umount of a view there is not");
    assert!(mounted(&fresh_mnt), "umount ended another view");
    ok(
        &run(
            dir,
            &hold,
            &["umount", "/", "--state-dir", p(&dir.join("fresh-state"))],
        ),
        "umount of the fresh mount",
    );
    assert!(!mounted(&fresh_mnt));
}

/// A drain that cannot ship everything (a queued chunk lost from the
/// node's disk before it was uploaded: `CONSTELLATION_FAULT_LOSE_CHUNKS`)
/// is not a clean unmount: `umount` waits for the daemon, then fails and
/// says what was left in the state dir. It used to return success either
/// way — before the drain, or once the daemon's socket was gone.
#[test]
fn umount_fails_when_the_drain_cannot_ship_everything() {
    if !fuse_available() {
        eprintln!("skipping: needs /dev/fuse and fusermount3");
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let s3 = dir.join("s3");
    let state = dir.join("state");
    let mnt = dir.join("mnt");
    let hold = dir.join("hold-drain");
    std::fs::create_dir_all(&s3).unwrap();
    std::fs::create_dir_all(&mnt).unwrap();
    let _cleanup = Cleanup {
        hold: hold.clone(),
        mounts: vec![mnt.clone()],
    };
    let lost = content(7);
    let lost_hex = replicix_chunkfmt::ChunkHash::of(&lost).to_hex();
    let env = [("CONSTELLATION_FAULT_LOSE_CHUNKS", lost_hex.as_str())];
    let run_env = |args: &[&str]| {
        let child = command_env(dir, &hold, args, &env);
        finish(
            child,
            &format!("constellation {args:?}"),
            Duration::from_secs(180),
        )
    };
    ok(
        &run_env(&["fs", "create", "myfs", "--s3", p(&s3)]),
        "fs create",
    );
    ok(
        &run_env(&[
            "mount",
            "myfs",
            p(&mnt),
            "--state-dir",
            p(&state),
            "--write-mode",
            "back",
        ]),
        "mount",
    );
    std::fs::write(mnt.join("broken"), &lost).unwrap();
    let out = run_env(&["umount", "myfs"]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        !out.status.success(),
        "umount reported success although the drain left a chunk unshipped: {stderr}"
    );
    assert!(
        stderr.contains("without shipping everything"),
        "umount did not say what the drain left behind: {stderr}"
    );
    assert!(!mounted(&mnt));
}

/// A view still in use when it is unmounted (a file open on it) is
/// detached at once but ends only when that file is closed, and only then
/// can the daemon drain: `umount` waits for both, saying what it waits
/// for, instead of returning while the view is still being served.
#[test]
fn umount_waits_for_a_view_still_in_use() {
    if !fuse_available() {
        eprintln!("skipping: needs /dev/fuse and fusermount3");
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let s3 = dir.join("s3");
    let state = dir.join("state");
    let mnt = dir.join("mnt");
    let hold = dir.join("hold-drain");
    std::fs::create_dir_all(&s3).unwrap();
    std::fs::create_dir_all(&mnt).unwrap();
    let _cleanup = Cleanup {
        hold: hold.clone(),
        mounts: vec![mnt.clone()],
    };
    ok(
        &run(dir, &hold, &["fs", "create", "myfs", "--s3", p(&s3)]),
        "fs create",
    );
    ok(
        &run(
            dir,
            &hold,
            &[
                "mount",
                "myfs",
                p(&mnt),
                "--state-dir",
                p(&state),
                "--write-mode",
                "back",
            ],
        ),
        "mount",
    );
    write_files(&mnt);
    let open = std::fs::File::open(mnt.join("d/f0")).unwrap();
    let mut umount = command(dir, &hold, &["umount", "myfs"]);
    std::thread::sleep(Duration::from_secs(8));
    assert!(
        umount.try_wait().unwrap().is_none(),
        "umount returned while its view was still in use: {:?}",
        umount.wait_with_output().unwrap()
    );
    drop(open);
    let out = finish(umount, "umount", Duration::from_secs(120));
    ok(&out, "umount");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("still in use") && stderr.contains("drain complete"),
        "umount did not say what it waited for: {stderr}"
    );
    assert!(!mounted(&mnt));
}

/// A program goes on writing to its file after `umount`, or after the daemon's
/// SIGTERM, as root too: neither ends before the program has closed the file, and
/// all that it wrote is in the backend then.
#[test]
fn what_is_written_after_the_unmount_is_in_the_backend() {
    use std::io::Write;
    if !fuse_available() {
        eprintln!("skipping: needs /dev/fuse and fusermount3");
        return;
    }
    for by_signal in [false, true] {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let (s3, state, mnt) = (dir.join("s3"), dir.join("state"), dir.join("mnt"));
        let (fresh_mnt, hold) = (dir.join("fresh-mnt"), dir.join("hold-drain"));
        for dir in [&s3, &mnt, &fresh_mnt] {
            std::fs::create_dir_all(dir).unwrap();
        }
        let _cleanup = Cleanup {
            hold: hold.clone(),
            mounts: vec![mnt.clone(), fresh_mnt.clone()],
        };
        let create = ["fs", "create", "myfs", "--s3", p(&s3)];
        ok(&run(dir, &hold, &create), "fs create");
        let mount = ["mount", "myfs", p(&mnt), "--state-dir", p(&state)];
        ok(&run(dir, &hold, &mount), "mount");
        let pid = std::fs::read_to_string(state.join("daemon.pid")).unwrap();
        let daemon: u32 = pid.trim().parse().unwrap();

        let mut file = std::fs::File::create(mnt.join("f")).unwrap();
        file.write_all(&content(0)).unwrap();
        let mut umount = (!by_signal).then(|| command(dir, &hold, &["umount", "myfs"]));
        if by_signal {
            // SAFETY: signals the daemon this test started.
            assert_eq!(0, unsafe { libc::kill(daemon as i32, libc::SIGTERM) });
        }
        wait_until("the unmount", Duration::from_secs(60), || !mounted(&mnt));
        file.write_all(&content(1)).unwrap();
        std::thread::sleep(Duration::from_secs(5));
        if let Some(umount) = &mut umount {
            let ended = umount.try_wait().unwrap();
            assert!(ended.is_none(), "umount returned: {ended:?}");
        }
        assert!(alive(daemon), "by signal: {by_signal}: the daemon has gone");
        file.write_all(&content(2)).unwrap();
        drop(file);
        if let Some(umount) = umount {
            let out = finish(umount, "umount", Duration::from_secs(120));
            ok(&out, "umount");
            let said = String::from_utf8_lossy(&out.stdout);
            assert!(said.contains("still in use"), "{said}");
            assert!(!alive(daemon), "umount returned before the drain ended");
        }
        let exits = Duration::from_secs(120);
        wait_until("the daemon's exit", exits, || !alive(daemon));

        // A node with nothing but the backend reads it all.
        let fresh = dir.join("fresh-state");
        let (fresh_mnt_arg, fresh) = (p(&fresh_mnt), p(&fresh));
        let mount = ["mount", "/", fresh_mnt_arg, "--s3", p(&s3)];
        let mount = [&mount[..], &["--state-dir", fresh]].concat();
        ok(&run(dir, &hold, &mount), "fresh mount");
        let got = std::fs::read(fresh_mnt.join("f")).unwrap();
        let wrote = [content(0), content(1), content(2)].concat();
        assert!(got == wrote, "by signal: {by_signal}: {} bytes", got.len());
        let umount = ["umount", "/", "--state-dir", fresh];
        ok(&run(dir, &hold, &umount), "umount of the fresh mount");
    }
}

/// A view that is still in use after `umount --no-wait`, and the next one at the
/// same place, a symbolic link: the next `umount --no-wait` unmounts that one.
#[test]
fn umount_unmounts_the_view_mounted_after_one_still_in_use() {
    if !fuse_available() {
        eprintln!("skipping: needs /dev/fuse and fusermount3");
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let dir = &tmp.path().canonicalize().unwrap();
    let (s3, state, mnt) = (dir.join("s3"), dir.join("state"), dir.join("mnt"));
    let (link, hold) = (dir.join("link"), dir.join("hold-drain"));
    for dir in [&s3, &mnt] {
        std::fs::create_dir_all(dir).unwrap();
    }
    std::os::unix::fs::symlink(&mnt, &link).unwrap();
    let _cleanup = Cleanup {
        hold: hold.clone(),
        mounts: vec![mnt.clone(), mnt.clone()],
    };
    let create: &[&str] = &["fs", "create", "myfs", "--s3", p(&s3)];
    let mount: &[&str] = &["mount", "myfs", p(&link), "--state-dir", p(&state)];
    let no_wait: &[&str] = &["umount", "myfs", "--no-wait"];
    ok(&run(dir, &hold, create), "fs create");
    ok(&run(dir, &hold, mount), "mount");
    write_files(&mnt);
    let open = std::fs::File::open(mnt.join("d/f0")).unwrap();
    ok(&run(dir, &hold, no_wait), "umount --no-wait");
    assert!(!mounted(&mnt), "the first view stays mounted");
    ok(&run(dir, &hold, mount), "mount after umount --no-wait");
    assert!(mounted(&mnt));
    ok(&run(dir, &hold, no_wait), "the second umount --no-wait");
    assert!(!mounted(&mnt), "the second view stays mounted");
    let umount = command(dir, &hold, &["umount", "myfs"]);
    std::thread::sleep(Duration::from_secs(2));
    drop(open);
    ok(
        &finish(umount, "umount", Duration::from_secs(120)),
        "umount",
    );
}

/// `fusermount` refuses the unmount: `umount` says why and fails, `--no-wait` or
/// not and however often it is asked, and the view is served as before; once
/// `fusermount` works again, the next `umount` does it.
#[test]
fn umount_says_why_a_view_stays_mounted() {
    use std::os::unix::fs::PermissionsExt;
    // SAFETY: `geteuid` only reads this process's effective uid.
    if !fuse_available() || unsafe { libc::geteuid() } == 0 {
        eprintln!("skipping: needs /dev/fuse and fusermount3, and not to be root");
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let (s3, state, mnt) = (dir.join("s3"), dir.join("state"), dir.join("mnt"));
    let (tools, refuse) = (dir.join("tools"), dir.join("refuse"));
    let hold = dir.join("hold-drain");
    for dir in [&s3, &mnt, &tools] {
        std::fs::create_dir_all(dir).unwrap();
    }
    let _cleanup = Cleanup {
        hold: hold.clone(),
        mounts: vec![mnt.clone()],
    };
    let script = format!(
        "#!/bin/sh\ncase \"$1\" in -u*) if [ -e '{}' ]; then echo 'not today' >&2; exit 1; fi;; \
         esac\nPATH=/usr/bin:/bin exec fusermount3 \"$@\"\n",
        refuse.display()
    );
    for tool in ["fusermount3", "fusermount"] {
        std::fs::write(tools.join(tool), &script).unwrap();
        let mode = std::fs::Permissions::from_mode(0o755);
        std::fs::set_permissions(tools.join(tool), mode).unwrap();
    }
    let path = format!("{}:{}", tools.display(), std::env::var("PATH").unwrap());
    let fusermount = tools.join("fusermount3");
    let env = [("PATH", path.as_str()), ("FUSERMOUNT_PATH", p(&fusermount))];
    let run_env = |args: &[&str]| {
        let child = command_env(dir, &hold, args, &env);
        finish(child, &format!("{args:?}"), Duration::from_secs(180))
    };
    ok(
        &run_env(&["fs", "create", "myfs", "--s3", p(&s3)]),
        "fs create",
    );
    ok(
        &run_env(&["mount", "myfs", p(&mnt), "--state-dir", p(&state)]),
        "mount",
    );
    write_files(&mnt);

    std::fs::write(&refuse, "").unwrap();
    let no_wait: &[&str] = &["umount", "myfs", "--no-wait"];
    for args in [no_wait, &["umount", "myfs"], no_wait] {
        let out = run_env(args);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(!out.status.success(), "{args:?} succeeded: {stderr}");
        assert!(
            stderr.contains("not today") && stderr.contains("stays mounted"),
            "{args:?}: {stderr}"
        );
        assert!(mounted(&mnt), "{args:?}");
        check_files(&mnt, "after a refused unmount");
    }
    std::fs::remove_file(&refuse).unwrap();
    ok(&run_env(&["umount", "myfs"]), "umount");
    assert!(!mounted(&mnt));
}

/// `umount --no-wait` leaves the drain to the daemon; a second `umount`
/// meanwhile waits for it (and reports its outcome) rather than saying
/// nothing is mounted.
#[test]
fn a_second_umount_waits_for_a_drain_in_progress() {
    if !fuse_available() {
        eprintln!("skipping: needs /dev/fuse and fusermount3");
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let s3 = dir.join("s3");
    let state = dir.join("state");
    let mnt = dir.join("mnt");
    let hold = dir.join("hold-drain");
    std::fs::create_dir_all(&s3).unwrap();
    std::fs::create_dir_all(&mnt).unwrap();
    let _cleanup = Cleanup {
        hold: hold.clone(),
        mounts: vec![mnt.clone()],
    };
    ok(
        &run(dir, &hold, &["fs", "create", "myfs", "--s3", p(&s3)]),
        "fs create",
    );
    ok(
        &run(
            dir,
            &hold,
            &[
                "mount",
                "myfs",
                p(&mnt),
                "--state-dir",
                p(&state),
                "--write-mode",
                "back",
            ],
        ),
        "mount",
    );
    std::fs::write(sync_hold(&hold), b"").unwrap();
    write_files(&mnt);
    std::fs::write(&hold, b"").unwrap();
    let held_marker = PathBuf::from(format!("{}.held", hold.display()));
    ok(
        &run(dir, &hold, &["umount", "myfs", "--no-wait"]),
        "umount --no-wait",
    );
    assert!(!mounted(&mnt));
    wait_until(
        "the daemon's drain to start",
        Duration::from_secs(60),
        || held_marker.exists(),
    );
    let mut again = command(dir, &hold, &["umount", "myfs"]);
    std::thread::sleep(Duration::from_secs(3));
    assert!(
        again.try_wait().unwrap().is_none(),
        "a second umount did not wait for the drain: {:?}",
        again.wait_with_output().unwrap()
    );
    std::fs::remove_file(sync_hold(&hold)).unwrap();
    std::fs::remove_file(&hold).unwrap();
    let out = finish(again, "second umount", Duration::from_secs(120));
    ok(&out, "second umount");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("drain complete"),
        "the second umount did not report the drain: {stderr}"
    );
}

/// Every file below `dir` that has `chunk`'s name.
fn copies_of(dir: &Path, chunk: &str) -> Vec<PathBuf> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap().flatten() {
        let path = entry.path();
        if path.is_dir() {
            found.extend(copies_of(&path, chunk));
        } else if entry.file_name().to_string_lossy().contains(chunk) {
            found.push(path);
        }
    }
    found
}

/// The last close of a file failed: a chunk that it needs is gone, from the
/// backend too. `umount` would lose the write: it is refused, names the file and
/// leaves the mount as it was. Forced, it unmounts and says what is lost.
#[test]
fn umount_is_refused_while_a_failed_close_left_a_file() {
    if !fuse_available() {
        eprintln!("skipping: needs /dev/fuse and fusermount3");
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let [s3, state, mnt, hold] = ["s3", "state", "mnt", "hold-drain"].map(|name| dir.join(name));
    std::fs::create_dir_all(&s3).unwrap();
    std::fs::create_dir_all(&mnt).unwrap();
    let _cleanup = Cleanup {
        hold: hold.clone(),
        mounts: vec![mnt.clone()],
    };
    let mount = ["mount", "myfs", p(&mnt), "--state-dir", p(&state)];
    let create = ["fs", "create", "myfs", "--s3", p(&s3)];
    ok(&run(dir, &hold, &create), "fs create");
    ok(&run(dir, &hold, &mount), "mount");
    let data = content(7);
    std::fs::write(mnt.join("f"), &data).unwrap();
    ok(&run(dir, &hold, &["umount", "myfs"]), "first umount");

    let chunk = replicix_chunkfmt::ChunkHash::of(&data).to_hex();
    let copies = [copies_of(&s3, &chunk), copies_of(&state, &chunk)].concat();
    assert!(!copies.is_empty(), "no copy of the chunk");
    for copy in copies {
        std::fs::remove_file(copy).unwrap();
    }

    ok(&run(dir, &hold, &mount), "second mount");
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(mnt.join("f"))
        .unwrap();
    std::os::unix::fs::FileExt::write_all_at(&file, b"new", 0).unwrap();
    file.sync_all()
        .expect_err("the rest of the chunk cannot be read");
    drop(file);

    let refused = run(dir, &hold, &["umount", "myfs"]);
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(!refused.status.success(), "the write is lost: {stderr}");
    assert!(
        stderr.contains("stays mounted") && stderr.contains("/f ("),
        "umount did not say what is not saved: {stderr}"
    );
    assert!(mounted(&mnt), "unmounted all the same");
    std::fs::write(mnt.join("g"), b"still served").unwrap();

    let forced = run(dir, &hold, &["umount", "myfs", "--force"]);
    let stderr = String::from_utf8_lossy(&forced.stderr);
    assert!(
        stderr.contains("/f ("),
        "it did not say what is lost: {stderr}"
    );
    assert!(!mounted(&mnt), "a forced umount left the mount: {stderr}");
}
