//! `staging-writeback-lost`: the state dir's disk fails while the kernel
//! writes staged bytes back. The kernel then drops its pages, and a read of
//! the staging file gives back what the disk held before, or zeros, with no
//! error. The node must notice by itself: `EIO`, nothing of it uploaded.
//!
//! A real device fails here: a loop file under a device-mapper table that is
//! swapped for one that fails every write (`dm-flakey`). ext4, xfs and btrfs
//! drop the pages in ways of their own, so each is a cell. Needs root, or
//! `sudo -n`.

use super::{eventually, setup, ts};
use crate::client::Client;
use crate::s3env::BUCKET;
use anyhow::{ensure, Context, Result};
use std::io::{BufRead, BufReader, Write};
use std::os::fd::{AsRawFd, IntoRawFd};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::time::Duration;

const FILE_SYSTEMS: [&str; 3] = ["ext4", "xfs", "btrfs"];

/// The root shell's program: makes the device, then does what it is told,
/// one word a line, answering `ok` or `failed`. It removes what it made
/// whenever it ends, also when the harness was killed (its input closes).
const SHELL: &str = r#"
name=$1 fs=$2 dir=$3 uid=$4
loop=
cleanup() {
  umount "$dir/mnt" 2>/dev/null || { fuser -vm "$dir/mnt" >&2; umount -l "$dir/mnt"; }
  # In use still: the kernel removes it, and the loop device, at the last close.
  dmsetup remove "$name" 2>/dev/null || dmsetup remove --deferred "$name"
  [ -n "$loop" ] && losetup -d "$loop"
  rm -f "$dir/image"
}
trap cleanup EXIT
trap 'exit 1' TERM INT HUP
swap() {
  dmsetup suspend --noflush --nolockfs "$name" && dmsetup load "$name" --table "$1" &&
    dmsetup resume "$name"
}
exec 3>&1 1>&2
truncate -s 1G "$dir/image" && loop=$(losetup -f --show "$dir/image") &&
  size=$(blockdev --getsz "$loop") &&
  good="0 $size linear $loop 0" &&
  bad="0 $size flakey $loop 0 0 1 1 error_writes" &&
  dmsetup create "$name" --table "$good" &&
  case $fs in ext4) mkfs.ext4 -q "/dev/mapper/$name" ;; *) "mkfs.$fs" -q -f "/dev/mapper/$name" ;; esac &&
  mkdir -p "$dir/mnt" && mount "/dev/mapper/$name" "$dir/mnt" && chown "$uid" "$dir/mnt" &&
  echo ok >&3 || exit 1
while read -r table; do
  case $table in good) swap "$good" ;; bad) swap "$bad" ;; *) false ;; esac &&
    echo ok >&3 || echo failed >&3
done
"#;

/// A mounted file system whose device can be made to fail every write.
///
/// The shell is started before the test opens a file: a process forked later
/// closes its copy of the descriptor as it `exec`s, and that `close`
/// publishes the file.
struct FailingDisk {
    shell: Child,
    input: Option<ChildStdin>,
    answers: BufReader<ChildStdout>,
    mnt: PathBuf,
}

impl FailingDisk {
    fn create(dir: &Path, fs: &str) -> Result<Self> {
        std::fs::create_dir_all(dir)?;
        // SAFETY: getuid(2) cannot fail.
        let uid = unsafe { libc::getuid() };
        let name = format!("stagesync-{}-{fs}", std::process::id());
        let mut shell = Command::new("sudo")
            .args(["-n", "sh", "-c", SHELL, "sh", &name, fs])
            .arg(dir)
            .arg(uid.to_string())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .context("starting the device's root shell")?;
        let input = shell.stdin.take();
        let answers = BufReader::new(shell.stdout.take().context("piped")?);
        let mut disk = Self {
            shell,
            input,
            answers,
            mnt: dir.join("mnt"),
        };
        disk.answer()
            .with_context(|| format!("making a {fs} device (needs root)"))?;
        Ok(disk)
    }

    fn answer(&mut self) -> Result<()> {
        let mut line = String::new();
        self.answers.read_line(&mut line)?;
        ensure!(line == "ok\n", "the device shell answered {line:?}");
        Ok(())
    }

    fn set(&mut self, table: &str) -> Result<()> {
        let input = self.input.as_mut().context("the shell ended")?;
        writeln!(input, "{table}")?;
        self.answer()
    }
}

impl Drop for FailingDisk {
    fn drop(&mut self) {
        // End of input: the shell removes the device and ends.
        drop(self.input.take());
        let _ = self.shell.wait();
    }
}

/// `sync_file_range` of all of `file`, waiting: the kernel's dirty pages of
/// a file on the mount reach the node (`WRITE`), with no `fsync`.
fn deliver(file: &std::fs::File) -> Result<()> {
    let flags = libc::SYNC_FILE_RANGE_WAIT_BEFORE
        | libc::SYNC_FILE_RANGE_WRITE
        | libc::SYNC_FILE_RANGE_WAIT_AFTER;
    // SAFETY: a plain system call on a descriptor `file` keeps open.
    let r = unsafe { libc::sync_file_range(file.as_raw_fd(), 0, 0, flags) };
    ensure!(
        r == 0,
        "sync_file_range: {}",
        std::io::Error::last_os_error()
    );
    Ok(())
}

/// Drop `file`'s clean pages; dirty ones are sent to the disk first,
/// without waiting for them.
fn evict(file: &std::fs::File) {
    // SAFETY: as in `deliver`.
    unsafe { libc::posix_fadvise(file.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
}

/// Write a byte of a page through a shared mapping, then `msync` it. (The
/// page is in memory still: reading a lost one would be a `SIGBUS`.)
fn write_mapped(file: &std::fs::File, at: usize) -> std::io::Result<()> {
    const PAGE: usize = 4096;
    let prot = libc::PROT_READ | libc::PROT_WRITE;
    // SAFETY: a new mapping of one page inside the file, which `file` keeps
    // open; used below only, and unmapped before the return.
    unsafe {
        let page = libc::mmap(
            std::ptr::null_mut(),
            PAGE,
            prot,
            libc::MAP_SHARED,
            file.as_raw_fd(),
            at as libc::off_t,
        );
        if page == libc::MAP_FAILED {
            return Err(std::io::Error::other("mmap failed"));
        }
        page.cast::<u8>().write_volatile(b'M');
        let result = match libc::msync(page, PAGE, libc::MS_SYNC) {
            0 => Ok(()),
            _ => Err(std::io::Error::last_os_error()),
        };
        libc::munmap(page, PAGE);
        result
    }
}

fn is_eio<T: std::fmt::Debug>(what: &str, result: std::io::Result<T>) -> Result<()> {
    match result {
        Err(e) if e.raw_os_error() == Some(libc::EIO) => Ok(()),
        other => anyhow::bail!("{what}: {:?}, want EIO", other.map(|_| "success")),
    }
}

fn staging_file(c: &Client) -> Result<std::fs::File> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(c.state_dir().join("staging"))? {
        found.push(entry?.path());
    }
    ensure!(found.len() == 1, "one staging file expected: {found:?}");
    Ok(std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&found[0])?)
}

fn cell(fs: &str, root: &Path, endpoint: &str) -> Result<()> {
    const NAME: &str = "staging-writeback-lost";
    const LEN: usize = 512 * 1024;
    let mut disk = FailingDisk::create(&root.join(format!("disk-{fs}")), fs)?;
    let backend = format!("s3://{BUCKET}/{NAME}-{fs}-{}", ts());
    let mut c = Client::new(&disk.mnt, "writer", endpoint, &backend)?;
    c.fs_create()?;
    c.mount()?;
    let path = c.mnt.join("f");
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(&path)?;
    let committed = vec![b'G'; LEN];
    file.write_all_at(&committed, 0)?;
    file.sync_all()?;

    // Older bytes of the session, on the disk; then the ones it loses.
    file.write_all_at(&vec![b'A'; LEN], 0)?;
    deliver(&file)?;
    let staging = staging_file(&c)?;
    staging.sync_data()?;
    file.write_all_at(&vec![b'B'; LEN], 0)?;
    deliver(&file)?;
    disk.set("bad")?;
    for _ in 0..2 {
        evict(&staging);
        std::thread::sleep(Duration::from_millis(400));
    }
    disk.set("good")?;
    let mut held = vec![0u8; LEN];
    staging.read_exact_at(&mut held, 0)?;
    ensure!(
        held == vec![b'A'; LEN],
        "setup: the disk did not lose the staged bytes"
    );
    drop(staging);

    is_eio("msync", write_mapped(&file, LEN / 2))?;
    evict(&file);
    is_eio("read", file.read_at(&mut [0; 4096], 0))?;
    is_eio("fsync", file.sync_all())?;
    is_eio("a second fsync", file.sync_all())?;
    // SAFETY: the descriptor is this function's own, closed once.
    let closed = match unsafe { libc::close(file.into_raw_fd()) } {
        0 => Ok(()),
        _ => Err(std::io::Error::last_os_error()),
    };
    is_eio("close", closed)?;
    let cache = c.control_status()?["cache"].clone();
    ensure!(
        cache["staging_damaged_files"] == 1
            && cache["staging_warning"].is_string()
            && cache["staging_damaged_latest"][0]
                .as_str()
                .is_some_and(|name| name.starts_with("/f (inode ")),
        "status does not say so: {cache}"
    );
    eventually(
        "the last committed content",
        Duration::from_secs(10),
        || {
            ensure!(std::fs::read(&path)? == committed, "other bytes");
            Ok(())
        },
    )?;
    // The disk works again, and so does the file system.
    std::fs::write(c.mnt.join("after"), b"after")?;
    c.unmount()?;

    let mut reader = Client::new(root, &format!("reader-{fs}"), endpoint, &backend)?;
    reader.mount()?;
    ensure!(
        std::fs::read(reader.mnt.join("f"))? == committed,
        "another node reads bytes nobody committed"
    );
    ensure!(std::fs::read(reader.mnt.join("after"))? == b"after");
    reader.unmount()
}

pub fn staging_writeback_lost(_seed: u64) -> Result<()> {
    let (env, root) = setup("staging-writeback-lost")?;
    // Each has its own way to lose the pages: one's failure hides no other's.
    let mut failed = Vec::new();
    for fs in FILE_SYSTEMS {
        eprintln!("    staging-writeback-lost: {fs}");
        if let Err(error) = cell(fs, root.path(), &env.direct_endpoint) {
            failed.push(format!("{fs}: {error:#}"));
        }
    }
    ensure!(failed.is_empty(), "{}", failed.join("; "));
    Ok(())
}
