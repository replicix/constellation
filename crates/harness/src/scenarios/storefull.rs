//! `store-write-fails`: the metadata store of the lease holder takes no more
//! writes (a full disk; here a file size limit on the running daemon, which
//! needs no root: a write past it fails with `EFBIG`). The holder must stop:
//! it gives no old contents and no locks, the other node writes again after
//! the usual takeover, and nothing falls into the directory below the dead
//! mount. Started again with the same state directory, it has everything.

use super::eventually;
use anyhow::{ensure, Context, Result};
use std::io::Read;
use std::os::fd::AsRawFd;
use std::path::Path;
use std::time::{Duration, Instant};

/// Room for the store's fault record and nothing that a store writes.
const FILE_LIMIT: u64 = 4_096;

fn write_synced(path: &Path, text: &str) -> Result<()> {
    std::fs::write(path, text)?;
    std::fs::File::open(path)?.sync_all()?;
    Ok(())
}

fn limit_file_size(pid: u32, bytes: u64) -> Result<()> {
    let limit = libc::rlimit {
        rlim_cur: bytes,
        rlim_max: libc::RLIM_INFINITY,
    };
    // SAFETY: a valid limit, and no old one asked for.
    let done = unsafe {
        libc::prlimit(
            pid as libc::pid_t,
            libc::RLIMIT_FSIZE,
            &limit,
            std::ptr::null_mut(),
        )
    };
    ensure!(done == 0, "prlimit: {}", std::io::Error::last_os_error());
    Ok(())
}

pub(super) fn store_write_fails(_seed: u64) -> Result<()> {
    // The daemons inherit it: a write past the limit fails instead of ending
    // the process.
    // SAFETY: ignoring a signal nothing here handles.
    unsafe { libc::signal(libc::SIGXFSZ, libc::SIG_IGN) };
    let (_env, _root, mut clients, _counters) =
        super::m11::cluster("store-write-fails", &["holder", "other"], &[], 0)?;
    let (on_holder, on_other) = (clients[0].mnt.clone(), clients[1].mnt.clone());
    for i in 0..50 {
        write_synced(&on_holder.join(format!("f{i}")), "confirmed")?;
    }
    write_synced(&on_holder.join("shared"), "old")?;
    eventually("the other node sees it", Duration::from_secs(30), || {
        ensure!(std::fs::read_to_string(on_other.join("shared"))? == "old");
        Ok(())
    })?;
    let mut open = std::fs::File::open(on_holder.join("shared"))?;
    ensure!(std::fs::read_to_string(on_holder.join("shared"))? == "old");

    limit_file_size(clients[0].pid().context("mounted")?, FILE_LIMIT)?;
    let started = Instant::now();
    eventually("the other node writes", Duration::from_secs(60), || {
        write_synced(&on_other.join("shared"), "new")
    })?;
    eprintln!("  the other node wrote after {:?}", started.elapsed());
    let status = clients[0].wait_exit(Duration::from_secs(60))?;
    eprintln!("  the holder ended after {:?}: {status}", started.elapsed());

    // Longer than its reaper needs to unmount what a dead daemon leaves.
    let watch = Instant::now();
    while watch.elapsed() < Duration::from_secs(10) {
        let read = std::fs::read_to_string(on_holder.join("shared"));
        ensure!(read.is_err(), "the stopped node reads {read:?}");
        let listed = std::fs::read_dir(&on_holder).map(Iterator::count);
        ensure!(listed.is_err(), "the stopped node lists {listed:?} names");
        let made = std::fs::write(on_holder.join("lost"), "x");
        ensure!(made.is_err(), "a write went below the dead mount");
        let read = open.read(&mut [0; 8]);
        ensure!(read.is_err(), "an open descriptor reads {read:?}");
        // SAFETY: a descriptor this function holds.
        let locked = unsafe { libc::flock(open.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        ensure!(locked != 0, "the stopped node gives a lock");
        std::thread::sleep(Duration::from_millis(200));
    }
    drop(open);
    let told = clients[0].status_cli()?;
    let told = String::from_utf8_lossy(&told.stderr).into_owned();
    ensure!(
        told.contains("writing the store") && told.contains("Delete nothing"),
        "`status` does not say what to do: {told}"
    );

    clients[0].mount()?;
    eventually("the holder is back", Duration::from_secs(60), || {
        let read = std::fs::read_to_string(on_holder.join("shared"))?;
        ensure!(read == "new", "the restarted node reads {read:?}");
        Ok(())
    })?;
    for i in 0..50 {
        for dir in [&on_holder, &on_other] {
            let read = std::fs::read_to_string(dir.join(format!("f{i}")))?;
            ensure!(read == "confirmed", "f{i} reads {read:?}");
        }
    }
    write_synced(&on_holder.join("shared"), "again")?;
    eventually("both agree", Duration::from_secs(30), || {
        ensure!(std::fs::read_to_string(on_other.join("shared"))? == "again");
        Ok(())
    })?;
    for c in &mut clients {
        c.unmount()?;
    }
    Ok(())
}
