//! Which entry of the mount table is a session's own mount.
//!
//! A mountpoint does not say it: once the mount is detached (an unprivileged
//! unmount leaves the session serving the files still open), or its parent is
//! renamed, another filesystem can be mounted there. So the mount is identified
//! once, right after it was made, and the identity crosses handovers with the
//! session; where it is now is looked up whenever it matters.
//!
//! The kernel gives a mount id and a device out again as soon as they are free,
//! which is not before the session ends. So nobody looks a mount up once its
//! session has ended ([`Unmounting::ended`]): it counts as gone. A moment is
//! left between the end in the kernel and in the session, whose last requests
//! may still run; the unique id that Linux has since 6.8 closes it.

use constellation_platform::{MountEntry, MountTable, UnmountMode};
use constellation_types::Rdev;
use serde::{Deserialize, Serialize};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

/// Who made a session's mount, and so who unmounts it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MountOwner {
    /// This process, or the one that handed the session over.
    Us(OwnMount),
    /// The sender of a [`crate::MountSource::PreopenedFd`], possibly in another
    /// mount namespace: the session is ended, not unmounted.
    Other,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OwnMount {
    /// Where it was made.
    mountpoint: PathBuf,
    /// Its id and device, while the session lives. `None` where the host
    /// numbers no mounts: it is then whatever is at `mountpoint`.
    key: Option<(u64, Rdev)>,
    /// [`MountTable::unique_id`].
    unique_id: Option<u64>,
    /// Made without a helper, and so unmounted.
    unaided: bool,
}

/// Where it is now.
#[derive(Debug, Clone, PartialEq, Eq)]
enum MountState {
    Mounted(PathBuf),
    /// Mounted, with another mount on top of it.
    Covered(PathBuf),
    Gone,
}

fn key(entry: &MountEntry) -> Option<(u64, Rdev)> {
    entry.id.zip(entry.device)
}

impl OwnMount {
    /// The FUSE mount just made at `mountpoint`, a path without symbolic links.
    /// On Linux it is an error not to find it: what cannot be told from other
    /// mounts could never be unmounted safely. It is unmounted again then,
    /// unless another file system is on top of it already.
    pub(crate) fn made(
        mounts: &dyn MountTable,
        mountpoint: &Path,
        unaided: bool,
    ) -> io::Result<OwnMount> {
        let mut own = OwnMount {
            mountpoint: mountpoint.into(),
            key: None,
            unique_id: None,
            unaided,
        };
        let table = mounts.list();
        let top = match &table {
            Ok(table) => table.iter().rev().find(|m| m.mountpoint == mountpoint),
            Err(_) => None,
        };
        let covered = top.is_some_and(|m| !m.fstype.starts_with("fuse"));
        own.key = top.filter(|_| !covered).and_then(key);
        if own.key.is_none() && cfg!(target_os = "linux") {
            let undone = match covered {
                true => Err(io::Error::other("another file system is mounted over it")),
                false => own.unmount_at(mounts, mountpoint, true),
            };
            let why = match table {
                Ok(_) => "it is not in the mount table".to_string(),
                Err(error) => error.to_string(),
            };
            let left = undone.map_or_else(|e| format!("; it is left there: {e}"), |()| "".into());
            return Err(io::Error::other(format!(
                "looking up the mount just made at {}: {why}{left}",
                mountpoint.display()
            )));
        }
        own.unique_id = mounts.unique_id(mountpoint);
        Ok(own)
    }

    /// Where it was made: its path without symbolic links.
    pub fn mountpoint(&self) -> &Path {
        &self.mountpoint
    }

    /// Its FUSE connection's number, which another can get once the session has ended.
    pub fn fuse_connection(&self) -> Option<u32> {
        let (_, device) = self.key?;
        (device.major == 0).then_some(device.minor)
    }

    /// By `table`, just read from `mounts`.
    fn state(&self, mounts: &dyn MountTable, table: &[MountEntry]) -> io::Result<MountState> {
        // (Asked after the table was read: if it is there now, its id and
        // device were its own then.)
        if let Some(id) = self.unique_id {
            if !mounts.exists(id)? {
                return Ok(MountState::Gone);
            }
        }
        let own = |m: &&MountEntry| match self.key {
            None => m.mountpoint == self.mountpoint,
            own => key(m) == own,
        };
        let Some(entry) = table.iter().rev().find(own) else {
            return Ok(MountState::Gone);
        };
        let place = entry.mountpoint.clone();
        Ok(match table.iter().rev().find(|m| m.mountpoint == place) {
            Some(top) if own(&top) => MountState::Mounted(place),
            _ => MountState::Covered(place),
        })
    }

    fn unmount_at(&self, mounts: &dyn MountTable, place: &Path, lazy: bool) -> io::Result<()> {
        match (self.unaided, lazy) {
            (true, _) => mounts.unmount_unaided(place, lazy),
            (false, true) => mounts.unmount(place, UnmountMode::Lazy),
            (false, false) => mounts.unmount(place, UnmountMode::Normal),
        }
    }

    /// Unmount it wherever it is now, and nothing else. No failure if it is
    /// gone already.
    ///
    /// The kernel unmounts by path only, so its place is looked up immediately
    /// before, and whether it is gone immediately after. What is left: another
    /// file system mounted over that place between the look and the unmount
    /// goes instead of ours (without root or `CAP_SYS_ADMIN` that can only be a
    /// FUSE mount of the same user: `fusermount3` refuses any other). The look
    /// after it tells, as an error, and ours is still served. Nothing tells if
    /// ours was unmounted by somebody else in that same moment.
    fn unmount(&self, mounts: &dyn MountTable, lazy: bool) -> io::Result<()> {
        match self.state(mounts, &mounts.list()?)? {
            MountState::Gone => Ok(()),
            MountState::Mounted(place) => {
                self.unmount_at(mounts, &place, lazy)?;
                match self.state(mounts, &mounts.list()?)? {
                    MountState::Gone => Ok(()),
                    _ => Err(io::Error::other(format!(
                        "what was unmounted at {} was mounted over it a moment before; it is \
                         still mounted itself",
                        place.display()
                    ))),
                }
            }
            MountState::Covered(place) => Err(io::Error::other(format!(
                "another filesystem is mounted over it at {}",
                place.display()
            ))),
        }
    }
}

/// What everybody who may unmount a session's own mount shares.
#[derive(Default)]
pub(crate) struct Unmounting {
    /// One at a time: a second one could hit what was mounted there since the
    /// first.
    one: Mutex<()>,
    ended: AtomicBool,
}

impl Unmounting {
    /// The session has ended, and with it the mount's id and device.
    pub(crate) fn ended(&self) {
        self.ended.store(true, Ordering::SeqCst);
    }

    pub(crate) fn has_ended(&self) -> bool {
        self.ended.load(Ordering::SeqCst)
    }

    /// Whether `own` is mounted, by `table`, just read from `mounts`. (If that
    /// cannot be told, it is: it is not unmounted for sure.)
    pub(crate) fn is_mounted(
        &self,
        own: &OwnMount,
        mounts: &dyn MountTable,
        table: &[MountEntry],
    ) -> bool {
        // (Asked after the look: if it lives still, id and device were its own.)
        let state = own.state(mounts, table);
        !self.has_ended() && !matches!(state, Ok(MountState::Gone))
    }

    /// Unmount `own`; nothing if its session has ended.
    pub(crate) fn unmount(
        &self,
        own: &OwnMount,
        mounts: &dyn MountTable,
        lazy: bool,
    ) -> io::Result<()> {
        // (Poisoned: the lock guards no data.)
        let _one = self.one.lock().unwrap_or_else(|e| e.into_inner());
        if self.has_ended() {
            return Ok(());
        }
        own.unmount(mounts, lazy)
    }

    /// The session's own unmount, when it goes. An aborted connection ends the
    /// session, too, but not the mount: that answers `ENOTCONN` until it is
    /// unmounted. After the end only the unique id still tells which it is.
    fn clean_up(&self, own: &OwnMount, mounts: &dyn MountTable) -> io::Result<()> {
        let _one = self.one.lock().unwrap_or_else(|e| e.into_inner());
        if !self.has_ended() || own.unique_id.is_some() {
            return own.unmount(mounts, true);
        }
        match own.state(mounts, &mounts.list()?)? {
            MountState::Gone => Ok(()),
            _ => Err(io::Error::other(
                "this kernel, older than 6.8, does not tell it from a new mount",
            )),
        }
    }
}

/// A session's mount, unmounted with it unless it was handed over: also when
/// the session never started, or its thread panicked. (Off Linux fuser does
/// that for the mounts it makes.)
pub(crate) struct Mount {
    pub(crate) owner: MountOwner,
    pub(crate) unmounting: Arc<Unmounting>,
}

impl Mount {
    pub(crate) fn new(owner: MountOwner) -> Mount {
        Mount {
            owner,
            unmounting: Arc::default(),
        }
    }

    /// Whoever serves the connection from now on unmounts it.
    pub(crate) fn hand_over(&mut self) {
        self.owner = MountOwner::Other;
    }
}

impl Drop for Mount {
    fn drop(&mut self) {
        let MountOwner::Us(own) = &self.owner else {
            return;
        };
        if !cfg!(target_os = "linux") {
            return;
        }
        let mounts = &*constellation_platform::native().mounts;
        if let Err(error) = self.unmounting.clean_up(own, mounts) {
            let place = own.mountpoint.display();
            let command = if own.unaided {
                "umount -l"
            } else {
                "fusermount3 -uz"
            };
            tracing::warn!(
                "a session ended and may have left its mount behind at {place} ({error}); if that \
                 answers \"Transport endpoint is not connected\", clear it with `{command} {place}`"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(mountpoint: &str, id: u64, minor: u32) -> MountEntry {
        MountEntry {
            mountpoint: mountpoint.into(),
            fstype: "fuse".into(),
            source: "fs".into(),
            device: Some(Rdev::new(0, minor)),
            id: Some(id),
        }
    }

    struct Table {
        list: std::sync::Mutex<Vec<MountEntry>>,
        refuses: bool,
        /// Mounted by another program just before our unmount.
        meanwhile: Option<MountEntry>,
        /// Of the mounts that are there, where the host has them.
        unique_ids: Option<Vec<u64>>,
        /// An unmount takes so long.
        takes: std::time::Duration,
        /// Unmounted without a helper.
        unaided: std::sync::atomic::AtomicBool,
    }

    impl MountTable for Table {
        fn list(&self) -> io::Result<Vec<MountEntry>> {
            Ok(self.list.lock().unwrap().clone())
        }
        fn unmount(&self, path: &Path, _: UnmountMode) -> io::Result<()> {
            if self.refuses {
                return Err(io::Error::other("busy"));
            }
            std::thread::sleep(self.takes);
            let mut list = self.list.lock().unwrap();
            list.extend(self.meanwhile.clone());
            let top = list.iter().rposition(|m| m.mountpoint == path);
            let top = top.ok_or(io::ErrorKind::InvalidInput)?;
            list.remove(top);
            Ok(())
        }
        fn unmount_unaided(&self, path: &Path, _: bool) -> io::Result<()> {
            self.unaided.store(true, Ordering::SeqCst);
            self.unmount(path, UnmountMode::Lazy)
        }
        fn unique_id(&self, _: &Path) -> Option<u64> {
            self.unique_ids.as_ref()?.last().copied()
        }
        fn exists(&self, id: u64) -> io::Result<bool> {
            Ok(self.unique_ids.as_ref().unwrap().contains(&id))
        }
        fn fuse_waiting(&self, _: u32) -> io::Result<u64> {
            Ok(0)
        }
        fn abort_fuse(&self, _: u32) -> io::Result<()> {
            Ok(())
        }
    }

    fn table(list: &[MountEntry], refuses: bool) -> Table {
        let list = std::sync::Mutex::new(list.to_vec());
        Table {
            list,
            refuses,
            meanwhile: None,
            unique_ids: None,
            takes: Default::default(),
            unaided: Default::default(),
        }
    }

    /// Another program's mount got our id and our device: they were free, as
    /// ours is gone.
    #[test]
    fn a_mount_with_our_reused_numbers_is_not_ours() {
        let ours = entry("/m", 7, 40);
        let list = std::slice::from_ref(&ours);
        // By the end of the session.
        let mut mounts = table(list, false);
        let own = OwnMount::made(&mounts, Path::new("/m"), false).unwrap();
        let unmounting = Unmounting::default();
        assert!(unmounting.is_mounted(&own, &mounts, list));
        unmounting.ended();
        assert!(!unmounting.is_mounted(&own, &mounts, list));
        unmounting.unmount(&own, &mounts, true).unwrap();
        assert_eq!(mounts.list().unwrap(), list);
        // By the unique id, before the session knows of its end.
        mounts.unique_ids = Some(vec![100]);
        let own = OwnMount::made(&mounts, Path::new("/m"), false).unwrap();
        let unmounting = Unmounting::default();
        assert!(unmounting.is_mounted(&own, &mounts, list));
        mounts.unique_ids = Some(vec![101]);
        assert!(!unmounting.is_mounted(&own, &mounts, list));
        unmounting.unmount(&own, &mounts, true).unwrap();
        assert_eq!(mounts.list().unwrap(), list);
    }

    /// The connection was aborted: the mount is there still, dead. Without a
    /// unique id it could as well be another one with its numbers.
    #[test]
    fn a_dead_mount_is_cleaned_up_only_by_its_unique_id() {
        let ours = entry("/m", 7, 40);
        for (unique_ids, cleaned) in [(Some(vec![100]), true), (None, false)] {
            let mut mounts = table(std::slice::from_ref(&ours), false);
            mounts.unique_ids = unique_ids;
            let own = OwnMount::made(&mounts, Path::new("/m"), false).unwrap();
            let unmounting = Unmounting::default();
            unmounting.ended();
            assert_eq!(unmounting.clean_up(&own, &mounts).is_ok(), cleaned);
            assert_eq!(mounts.list().unwrap().is_empty(), cleaned);
            mounts.list.lock().unwrap().clear();
            mounts.unique_ids = mounts.unique_ids.map(|_| vec![]);
            unmounting.clean_up(&own, &mounts).expect("nothing is left");
        }
    }

    /// The connection is aborted while an unmount runs: the session's clean-up
    /// does not unmount what is below.
    #[test]
    fn a_clean_up_waits_for_an_unmount_that_runs() {
        let (below, ours) = (entry("/m", 6, 39), entry("/m", 7, 40));
        let mut mounts = table(&[below.clone(), ours], false);
        mounts.unique_ids = Some(vec![100]);
        mounts.takes = std::time::Duration::from_millis(500);
        let own = OwnMount::made(&mounts, Path::new("/m"), false).unwrap();
        let unmounting = Unmounting::default();
        std::thread::scope(|scope| {
            let unmount = scope.spawn(|| unmounting.unmount(&own, &mounts, true));
            std::thread::sleep(mounts.takes / 2);
            unmounting.ended();
            unmounting.clean_up(&own, &mounts).unwrap();
            unmount.join().unwrap().unwrap();
        });
        assert_eq!(mounts.list().unwrap(), [below]);
    }

    /// It is unmounted the way it was made.
    #[test]
    fn a_mount_made_without_a_helper_is_unmounted_without() {
        for unaided in [false, true] {
            let mounts = table(&[entry("/m", 7, 40)], false);
            let own = OwnMount::made(&mounts, Path::new("/m"), unaided).unwrap();
            own.unmount(&mounts, true).unwrap();
            assert_eq!(mounts.unaided.load(Ordering::SeqCst), unaided);
            assert_eq!(mounts.list().unwrap(), []);
        }
    }

    #[test]
    fn only_the_own_mount_is_unmounted() {
        let (ours, other) = (entry("/m", 7, 40), entry("/m", 8, 41));
        // (Its number again, for another mount.)
        let (id_again, device_again) = (entry("/m", 7, 42), entry("/m", 9, 40));
        // (Below what is at the place already.)
        let made = table(&[other.clone(), ours.clone()], false);
        let own = OwnMount::made(&made, Path::new("/m"), false).unwrap();
        let moved = entry("/elsewhere", 7, 40);

        let busy = Err("busy".to_string());
        let over = Err("another filesystem is mounted over it at /m".to_string());
        let cases = [
            (vec![ours.clone()], false, Ok(()), vec![]),
            (vec![ours.clone()], true, busy, vec![ours.clone()]),
            (vec![moved.clone()], false, Ok(()), vec![]),
            (
                vec![moved, other.clone()],
                false,
                Ok(()),
                vec![other.clone()],
            ),
            (vec![], true, Ok(()), vec![]),
            (vec![other.clone()], false, Ok(()), vec![other.clone()]),
            (vec![id_again.clone()], false, Ok(()), vec![id_again]),
            (
                vec![device_again.clone()],
                false,
                Ok(()),
                vec![device_again],
            ),
            (
                vec![ours.clone(), other.clone()],
                false,
                over,
                vec![ours.clone(), other],
            ),
        ];
        for (list, refuses, answer, left) in cases {
            let mounts = table(&list, refuses);
            let got = own.unmount(&mounts, true);
            assert_eq!(got.map_err(|e| e.to_string()), answer, "{list:?}");
            assert_eq!(mounts.list().unwrap(), left, "{list:?}");
        }
    }

    /// The one moment that the kernel leaves open is told.
    #[test]
    fn an_unmount_that_hit_another_mount_is_an_error() {
        let (ours, other) = (entry("/m", 7, 40), entry("/m", 8, 41));
        let mut mounts = table(std::slice::from_ref(&ours), false);
        let own = OwnMount::made(&mounts, Path::new("/m"), false).unwrap();
        mounts.meanwhile = Some(other);
        let error = own.unmount(&mounts, true).unwrap_err();
        assert!(
            error.to_string().contains("still mounted itself"),
            "{error}"
        );
        assert_eq!(mounts.list().unwrap(), [ours]);
    }

    /// A mount that the table does not show, or only under another one, is not
    /// known by its place instead. What is on top is unmounted if it can be
    /// ours.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_mount_that_is_not_found_is_an_error() {
        let ext4 = MountEntry {
            fstype: "ext4".into(),
            ..entry("/m", 8, 41)
        };
        let unnumbered = MountEntry {
            id: None,
            ..entry("/m", 7, 40)
        };
        let lists = [
            (vec![entry("/m/below", 7, 40)], true),
            (vec![entry("/m", 7, 40), ext4], true),
            (vec![unnumbered], false),
        ];
        for (list, left) in lists {
            let mounts = table(&list, false);
            let made = OwnMount::made(&mounts, Path::new("/m"), false);
            let error = made.expect_err("known").to_string();
            assert_eq!(error.contains("it is left there"), left, "{error}");
            let left = if left { list } else { vec![] };
            assert_eq!(mounts.list().unwrap(), left);
        }
    }
}
