//! Copying sparse files out of a snapshot with the usual tools.
//!
//! The same steps make the same files on a mount and in a local directory:
//! dense, with a hole, truncated longer (through the open file, by path, by
//! another node), shorter, and shorter then longer. A snapshot is taken and
//! the live files are then changed. Every tool copies every file out of
//! three views of the snapshot, one at a time: the `.constellation/snapshot` directory, a
//! mount of the snapshot, and a clone of it. Each copy must have the local
//! file's size and bytes.
//!
//! The tools differ in how they look for holes: plain `cp` and `tar` read
//! (or `copy_file_range`) everything, `--sparse=always`, `-S` look for zeros
//! in what they read, and `bsdtar` and the `seek` walk here believe
//! `SEEK_DATA` and `SEEK_HOLE`. A tool that is not installed is reported and
//! skipped; `seek` always runs.

use super::{eventually, setup, ts};
use crate::client::Client;
use crate::s3env::BUCKET;
use anyhow::{ensure, Context, Result};
use std::fs::File;
use std::os::fd::AsRawFd;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::Duration;

/// A file system's default chunk size: a hole is a chunk that is not there.
const CHUNK: u64 = 4 << 20;

const FILES: [&str; 8] = [
    "dense",
    "small",
    "hole",
    "grown-open",
    "grown-path",
    "grown-peer",
    "shrunk",
    "shrunk-grown",
];

/// `(name, program, script)`: the snapshot's directory is the working
/// directory, `$1` an empty one and `$2` the file.
const TOOLS: [(&str, &str, &str); 10] = [
    ("cp", "cp", r#"cp "$2" "$1""#),
    (
        "cp --sparse=always",
        "cp",
        r#"cp --sparse=always "$2" "$1""#,
    ),
    (
        "cp --reflink=never",
        "cp",
        r#"cp --reflink=never "$2" "$1""#,
    ),
    ("tar", "tar", r#"tar -cf - "$2" | tar -xf - -C "$1""#),
    ("tar -S", "tar", r#"tar -S -cf - "$2" | tar -xf - -C "$1""#),
    (
        "tar -S --hole-detection=seek",
        "tar",
        r#"tar -S --hole-detection=seek -cf - "$2" | tar -xf - -C "$1""#,
    ),
    (
        "bsdtar",
        "bsdtar",
        r#"bsdtar -cf - "$2" | tar -xf - -C "$1""#,
    ),
    ("rsync", "rsync", r#"rsync -a "$2" "$1/""#),
    ("rsync -S", "rsync", r#"rsync -aS "$2" "$1/""#),
    (
        "dd",
        "dd",
        r#"dd if="$2" of="$1/$2" bs=1M conv=sparse status=none && truncate -r "$2" "$1/$2""#,
    ),
];

fn data(seed: u64, len: u64) -> Vec<u8> {
    (0..len)
        .map(|i| ((i ^ (i >> 8) ^ seed.wrapping_mul(31)) % 255) as u8 + 1)
        .collect()
}

/// The files, but for `grown-peer`'s last step ([`grow_peer`]).
fn make(dir: &Path, seed: u64) -> Result<()> {
    let base = 2 * CHUNK + 100;
    for (i, name) in FILES.iter().enumerate() {
        let len = if *name == "small" { 1000 } else { base };
        std::fs::write(dir.join(name), data(seed + i as u64, len))?;
    }
    let open = |name: &str| File::options().write(true).open(dir.join(name));
    open("hole")?.write_all_at(&data(seed, 5000), 5 * CHUNK + 7)?;
    let grown = open("grown-open")?;
    grown.write_all_at(b"again", 10)?;
    grown.set_len(6 * CHUNK)?;
    drop(grown);
    open("grown-path")?.set_len(6 * CHUNK + 3)?;
    open("shrunk")?.set_len(CHUNK / 2 + 1)?;
    open("shrunk-grown")?.set_len(CHUNK / 2 + 1)?;
    open("shrunk-grown")?.set_len(6 * CHUNK)?;
    Ok(())
}

fn grow_peer(dir: &Path) -> Result<()> {
    let path = dir.join("grown-peer");
    let c = std::ffi::CString::new(path.as_os_str().as_encoded_bytes())?;
    // SAFETY: a NUL-terminated path that outlives the call.
    let done = unsafe { libc::truncate(c.as_ptr(), (6 * CHUNK) as i64) };
    ensure!(done == 0, "truncate: {}", std::io::Error::last_os_error());
    Ok(())
}

/// A copy that reads only what `SEEK_DATA` and `SEEK_HOLE` say is there.
fn seek_copy(from: &Path, to: &Path) -> Result<()> {
    let (from, to) = (File::open(from)?, File::create(to)?);
    let len = from.metadata()?.len();
    let seek = |at: u64, whence| -> Result<Option<u64>> {
        // SAFETY: a descriptor this function owns; no pointer is passed.
        let got = unsafe { libc::lseek(from.as_raw_fd(), at as i64, whence) };
        if got >= 0 {
            return Ok(Some(got as u64));
        }
        let error = std::io::Error::last_os_error();
        if error.raw_os_error() == Some(libc::ENXIO) {
            return Ok(None);
        }
        Err(error).context("lseek")
    };
    let mut at = 0;
    while let Some(start) = seek(at, libc::SEEK_DATA)? {
        let end = seek(start, libc::SEEK_HOLE)?.context("data without an end")?;
        ensure!(end > start, "data at {start} ends at {end}");
        let mut buf = vec![0; (end - start) as usize];
        from.read_exact_at(&mut buf, start)?;
        to.write_all_at(&buf, start)?;
        at = end;
    }
    to.set_len(len)?;
    Ok(())
}

/// What is wrong with the copy `got` of `want`.
fn differs(want: &Path, got: &Path) -> Result<Option<String>> {
    let Ok(copy) = std::fs::read(got) else {
        return Ok(Some("missing".to_owned()));
    };
    let want = std::fs::read(want)?;
    if copy == want {
        return Ok(None);
    }
    let wrong = copy.iter().zip(&want).filter(|(a, b)| a != b).count();
    let zeros = if copy.iter().all(|b| *b == 0) {
        ", all zeros"
    } else {
        ""
    };
    Ok(Some(format!(
        "{} of {} bytes, {wrong} of them wrong{zeros}",
        copy.len(),
        want.len()
    )))
}

pub(super) fn snapsparse(seed: u64) -> Result<()> {
    let (env, root) = setup("snapshot-sparse")?;
    let _proxy = env.s3_proxy()?;
    let backend = format!("s3://{BUCKET}/snapshot-sparse-{}", ts());
    let mut source = Client::new(root.path(), "source", &env.endpoint, &backend)?;
    source.fs_create()?;
    source.mount()?;
    let mut peer = Client::new(root.path(), "peer", &env.endpoint, &backend)?;
    peer.mount()?;

    let local = root.path().join("local");
    std::fs::create_dir(&local)?;
    make(&local, seed)?;
    grow_peer(&local)?;
    let live = source.mnt.join("project");
    std::fs::create_dir(&live)?;
    make(&live, seed)?;
    let theirs = peer.mnt.join("project");
    let same_size = |dir: &Path, name: &str| -> Result<()> {
        let (got, want) = (dir.join(name), local.join(name));
        let (got, want) = (got.metadata()?.len(), want.metadata()?.len());
        ensure!(got == want, "{name}: {got} bytes, not {want}");
        Ok(())
    };
    eventually("the peer sees the files", Duration::from_secs(30), || {
        for name in FILES.iter().filter(|name| **name != "grown-peer") {
            same_size(&theirs, name)?;
        }
        ensure!(theirs.join("grown-peer").metadata()?.len() == 2 * CHUNK + 100);
        Ok(())
    })?;
    grow_peer(&theirs)?;
    eventually(
        "the source sees the growth",
        Duration::from_secs(30),
        || same_size(&live, "grown-peer"),
    )?;
    let mut failed = Vec::new();
    for name in FILES {
        if let Some(how) = differs(&local.join(name), &live.join(name))? {
            failed.push(format!("read       live       {name}: {how}"));
        }
    }

    // The peer may hold the lease a snapshot needs until it leaves.
    peer.unmount()?;
    eventually("the snapshot", Duration::from_secs(60), || {
        source.snapshot_create("/project@sparse")
    })?;
    source.clone_snapshot("/project@sparse", "/clone")?;
    // The live files become others: nothing below may show them.
    for (i, name) in FILES.iter().enumerate() {
        let file = File::options().write(true).open(live.join(name))?;
        match i % 3 {
            0 => file.set_len(1)?,
            1 => file.set_len(9 * CHUNK)?,
            _ => {
                file.set_len(0)?;
                file.write_all_at(b"other content", 3 * CHUNK)?;
            }
        }
    }
    let mut frozen = Client::new(root.path(), "frozen", &env.endpoint, &backend)?;
    eventually("the snapshot mounts", Duration::from_secs(30), || {
        frozen.mount_view(Some("/project@sparse"), &[])
    })?;

    let views = [
        ("directory", live.join(".constellation/snapshot/sparse")),
        ("mount", frozen.mnt.clone()),
        ("clone", source.mnt.join("clone")),
    ];
    let mut tools = 0;
    for (view, from) in &views {
        for (tool, program, script) in TOOLS {
            let present = Command::new("sh")
                .args(["-c", "command -v \"$0\"", program])
                .stdout(Stdio::null())
                .status()?;
            if !present.success() {
                println!("  {tool}: not installed, skipped");
                continue;
            }
            tools += 1;
            copies(&mut failed, &local, from, tool, view, |name, to| {
                // (A copy that hangs is a failure of this run.)
                let out = Command::new("timeout")
                    .args(["120", "bash", "-o", "pipefail", "-c", script])
                    .arg("copy")
                    .arg(to)
                    .arg(name)
                    .env("LC_ALL", "C")
                    .current_dir(from)
                    .output()?;
                let said = String::from_utf8_lossy(&out.stderr);
                ensure!(out.status.success(), "{}", said.trim());
                Ok(())
            })?;
        }
        copies(&mut failed, &local, from, "seek", view, |name, to| {
            seek_copy(&from.join(name), &to.join(name))
        })?;
    }
    ensure!(tools >= 6, "only {tools} copies by a tool ran");
    frozen.unmount()?;
    source.unmount()?;
    ensure!(
        failed.is_empty(),
        "copies that differ from the source:\n{}",
        failed.join("\n")
    );
    Ok(())
}

/// Copies every file with `copy(name, into)`, each on its own, so that an
/// error about one file does not hide a silent fault in another; prints one
/// line for the tool and notes every copy that is not right.
fn copies(
    failed: &mut Vec<String>,
    local: &Path,
    from: &Path,
    tool: &str,
    view: &str,
    copy: impl Fn(&str, &Path) -> Result<()>,
) -> Result<()> {
    let to = tempfile::tempdir()?;
    let (mut refused, mut silent) = (Vec::new(), Vec::new());
    for name in FILES {
        ensure!(from.join(name).exists(), "{name} is not in {view}");
        let said = copy(name, to.path());
        let how = differs(&local.join(name), &to.path().join(name))?;
        let (list, said) = match (&said, &how) {
            (Ok(()), None) => continue,
            (Ok(()), Some(_)) => (&mut silent, "SILENTLY WRONG".to_owned()),
            (Err(error), _) => (&mut refused, format!("error: {error:#}")),
        };
        list.push(name);
        let how = how.unwrap_or_else(|| "the copy is right".to_owned());
        failed.push(format!("{tool:<29} {view:<9} {name}: {how}; {said}"));
    }
    println!(
        "  {tool:<29} {view:<9} {} right, errors {refused:?}, silently wrong {silent:?}",
        FILES.len() - refused.len() - silent.len()
    );
    Ok(())
}
