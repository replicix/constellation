//! A new file for the only copy of something, away from constellation: it is
//! made as `FILE.unfinished` and takes its name when all of it is synced and read
//! back, so that `FILE` never names a part of it.

use std::fs::File;
use std::io::{Read, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};

const UNFINISHED: &str = "unfinished";

/// `to` with its folder resolved, or why nothing may be made there. `state_dir`:
/// a node's folder, which goes with the node.
fn check_target(to: &Path, state_dir: &Path) -> anyhow::Result<PathBuf> {
    let Some(name) = to.file_name() else {
        anyhow::bail!("{} names no new file", to.display());
    };
    let parent = match to.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    };
    let parent = (parent.canonicalize())
        .map_err(|e| anyhow::anyhow!("the folder of {} can't be opened: {e}", to.display()))?;
    let to = parent.join(name);
    if to.symlink_metadata().is_ok() {
        anyhow::bail!("{} exists already", to.display());
    }
    if to.starts_with(state_dir.canonicalize()?) {
        anyhow::bail!("the file to write must be outside the node's state directory");
    }
    Ok(to)
}

/// Why a file in `folder` would not outlive this node's store, if so.
fn check_place(folder: &Path) -> anyhow::Result<()> {
    let mounts = constellation_platform::native().mounts.list()?;
    let covering = mounts
        .iter()
        .filter(|mount| folder.starts_with(&mount.mountpoint))
        // (The last of the deepest ones is the one seen.)
        .max_by_key(|mount| mount.mountpoint.as_os_str().len());
    let in_a_pod = std::env::var_os("KUBERNETES_SERVICE_HOST").is_some();
    let fstype = covering.map(|mount| mount.fstype.as_str());
    match unfit(fstype, answers_as_ours(folder), in_a_pod) {
        None => Ok(()),
        Some(why) => anyhow::bail!("no file is made in {}: {why}", folder.display()),
    }
}

/// Ours show the type `fuse` with no subtype, but for the CSI driver's
/// (`fuse.constellation`): told apart by the attribute that only they have.
/// Where one can't ask for it, every FUSE mount counts as ours.
fn unfit(fstype: Option<&str>, answers: Option<bool>, in_a_pod: bool) -> Option<&'static str> {
    const TWO_CALLS: &str =
        "a file in a pod goes with the pod. Write the archive to a file outside \
                             of it with `--to - > FILE`, and give its `sha256sum` with `--saved` \
                             instead of `--to`";
    if in_a_pod {
        return Some(TWO_CALLS);
    }
    let Some(fstype) = fstype else {
        return Some("its file system can't be told");
    };
    let ours = fstype.contains("constellation");
    match fstype {
        _ if ours || (fstype.contains("fuse") && answers != Some(false)) => {
            Some("it is on a constellation mount: choose another disk")
        }
        "tmpfs" | "ramfs" | "devtmpfs" => {
            Some("it is in memory, and gone after a restart: choose a disk")
        }
        "overlay" | "aufs" => Some("it goes with its container: choose a disk"),
        _ => None,
    }
}

/// Whether the folder `dir` has the attribute that counts what is below it.
/// `None`: this system can't be asked.
fn answers_as_ours(dir: &Path) -> Option<bool> {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::ffi::OsStrExt;
        let path = std::ffi::CString::new(dir.as_os_str().as_bytes()).ok()?;
        let name = std::ffi::CString::new(constellation_vfs::policy::RCOUNT_XATTR).ok()?;
        // SAFETY: both are NUL-terminated strings, and with a length of 0
        // nothing is written.
        let length =
            unsafe { libc::getxattr(path.as_ptr(), name.as_ptr(), std::ptr::null_mut(), 0) };
        if length >= 0 {
            return Some(true);
        }
        let error = std::io::Error::last_os_error();
        // (Any other error says nothing of whose it is.)
        let without = [libc::ENODATA, libc::ENOTSUP].map(Some);
        without.contains(&error.raw_os_error()).then_some(false)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = dir;
        None
    }
}

/// The checksum of a file as the disk has it, as far as the system lets one
/// ask for that.
fn read_back(path: &Path) -> std::io::Result<blake3::Hash> {
    let mut file = File::open(path)?;
    #[cfg(target_os = "linux")]
    {
        use std::os::fd::AsRawFd;
        // SAFETY: the descriptor is open for the length of the call, which
        // only drops the cached pages of the file.
        unsafe { libc::posix_fadvise(file.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
    }
    let mut hash = blake3::Hasher::new();
    let mut block = vec![0; 1 << 20];
    loop {
        match file.read(&mut block)? {
            0 => return Ok(hash.finalize()),
            n => hash.update(&block[..n]),
        };
    }
}

/// Give `from` the name `to`, which must not exist.
fn rename_new(from: &Path, to: &Path) -> std::io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::ffi::OsStrExt;
        let c = |path: &Path| std::ffi::CString::new(path.as_os_str().as_bytes());
        let (from, to) = (c(from)?, c(to)?);
        // SAFETY: both are NUL-terminated strings that live over the call.
        let done = unsafe {
            libc::renameat2(
                libc::AT_FDCWD,
                from.as_ptr(),
                libc::AT_FDCWD,
                to.as_ptr(),
                libc::RENAME_NOREPLACE,
            )
        };
        if done != 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(())
    }
    #[cfg(not(target_os = "linux"))]
    {
        if to.symlink_metadata().is_ok() {
            return Err(std::io::ErrorKind::AlreadyExists.into());
        }
        std::fs::rename(from, to)
    }
}

/// The file while it is written. Dropped before [`Self::finish`], it goes.
pub struct NewFile {
    file: File,
    hash: blake3::Hasher,
    unfinished: PathBuf,
    to: PathBuf,
}

impl NewFile {
    /// Refused where `to` exists or lies in `state_dir`, on constellation, or where
    /// it does not last.
    pub fn create(to: &Path, state_dir: &Path) -> anyhow::Result<NewFile> {
        let to = check_target(to, state_dir)?;
        check_place(to.parent().unwrap_or(Path::new("/")))?;
        NewFile::begin(to)
    }

    /// [`Self::create`] also in memory, where the tests have their files.
    #[cfg(test)]
    pub(crate) fn create_anywhere(to: &Path, state_dir: &Path) -> anyhow::Result<NewFile> {
        NewFile::begin(check_target(to, state_dir)?)
    }

    fn begin(to: PathBuf) -> anyhow::Result<NewFile> {
        let mut unfinished = to.as_os_str().to_owned();
        unfinished.push(".");
        unfinished.push(UNFINISHED);
        let unfinished = PathBuf::from(unfinished);
        let file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&unfinished)
            .map_err(|e| match e.kind() {
                std::io::ErrorKind::AlreadyExists => anyhow::anyhow!(
                    "{} is from an interrupted run: delete it and start again",
                    unfinished.display()
                ),
                _ => anyhow::anyhow!("creating {}: {e}", unfinished.display()),
            })?;
        Ok(NewFile {
            file,
            hash: blake3::Hasher::new(),
            unfinished,
            to,
        })
    }

    pub fn write(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        self.file.write_all(bytes)?;
        self.hash.update(bytes);
        Ok(())
    }

    /// The disk is full from now on.
    #[cfg(test)]
    pub(crate) fn full_for_tests(mut self) -> NewFile {
        self.file = (std::fs::OpenOptions::new().write(true))
            .open("/dev/full")
            .unwrap();
        self
    }

    /// Sync the file, read it back, and give it its name for good.
    pub fn finish(self) -> anyhow::Result<PathBuf> {
        self.file.sync_all()?;
        if read_back(&self.unfinished)? != self.hash.finalize() {
            anyhow::bail!(
                "{} does not read back as it was written",
                self.unfinished.display()
            );
        }
        rename_new(&self.unfinished, &self.to)
            .map_err(|e| anyhow::anyhow!("naming {}: {e}", self.to.display()))?;
        let folder = self.to.parent().unwrap_or(Path::new("."));
        let synced = File::open(folder).and_then(|folder| folder.sync_all());
        synced.map_err(|e| {
            anyhow::anyhow!(
                "{} is whole, but its folder can't be synced, so its name can be gone after a \
                 power cut: {e}",
                self.to.display()
            )
        })?;
        Ok(self.to.clone())
    }
}

impl Drop for NewFile {
    fn drop(&mut self) {
        match std::fs::remove_file(&self.unfinished) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                tracing::warn!(%error, path = %self.unfinished.display(), "a part of a file stays")
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_file_is_made_only_where_it_lasts() {
        for (fstype, answers, in_a_pod, why) in [
            (
                Some("fuse.constellation"),
                Some(false),
                false,
                Some("constellation"),
            ),
            (Some("fuse"), Some(true), false, Some("constellation")),
            (Some("fuse"), None, false, Some("constellation")),
            (Some("fuse.sshfs"), Some(false), false, None),
            (Some("ext4"), None, false, None),
            (Some("ext4"), None, true, Some("--saved")),
            (Some("tmpfs"), Some(false), false, Some("in memory")),
            (Some("overlay"), Some(false), false, Some("container")),
            (None, Some(false), false, Some("can't be told")),
        ] {
            let said = unfit(fstype, answers, in_a_pod);
            assert_eq!(
                said.is_some(),
                why.is_some(),
                "{fstype:?} {in_a_pod}: {said:?}"
            );
            let said = said.unwrap_or_default();
            assert!(said.contains(why.unwrap_or_default()), "{fstype:?}: {said}");
        }
    }

    #[test]
    fn a_file_has_its_name_only_when_it_is_whole() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state");
        std::fs::create_dir(&state).unwrap();
        let to = dir.path().join("saved");
        let refused = |to: &Path| {
            NewFile::create_anywhere(to, &state)
                .err()
                .unwrap()
                .to_string()
        };

        let mut file = NewFile::create_anywhere(&to, &state).unwrap();
        file.write(b"part").unwrap();
        assert!(!to.exists());
        // Another run at the same time, or one that was killed.
        assert!(refused(&to).contains("interrupted run"));
        drop(file);
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);

        let mut file = NewFile::create_anywhere(&to, &state).unwrap();
        file.write(b"wh").unwrap();
        file.write(b"ole").unwrap();
        file.finish().unwrap();
        assert_eq!(std::fs::read(&to).unwrap(), b"whole");
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 2);
        assert!(refused(&to).contains("exists already"));
        assert!(refused(&state.join("f")).contains("outside"));

        // A file that is made meanwhile is not replaced.
        let other = dir.path().join("other");
        let mut file = NewFile::create_anywhere(&other, &state).unwrap();
        file.write(b"mine").unwrap();
        std::fs::write(&other, b"theirs").unwrap();
        assert!(file.finish().is_err());
        assert_eq!(std::fs::read(&other).unwrap(), b"theirs");
    }

    #[test]
    fn a_file_that_does_not_read_back_gets_no_name() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state");
        std::fs::create_dir(&state).unwrap();
        let to = dir.path().join("saved");
        let mut file = NewFile::create_anywhere(&to, &state).unwrap();
        file.write(b"whole").unwrap();
        std::fs::write(&file.unfinished, b"whale").unwrap();
        let error = file.finish().unwrap_err().to_string();
        assert!(error.contains("read back"), "{error}");
        assert!(!to.exists());
    }
}
