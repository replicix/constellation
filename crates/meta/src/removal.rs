//! Removing a whole store folder.
//!
//! A store that has lost a file is refused at open, so no part of one that is
//! being removed may ever be found under its name: it is renamed aside first.

use std::io;
use std::path::{Path, PathBuf};

/// Added to a store's name while it is removed. No store has such a name.
const SUFFIX: &str = ".deleting";

fn aside(store: &Path) -> PathBuf {
    let mut name = store.as_os_str().to_owned();
    name.push(SUFFIX);
    name.into()
}

/// Deletes what a removal of `store` that was killed left. Only for the
/// process that may remove `store`.
///
/// # Errors
/// When it can't be deleted.
pub fn delete_removed_store(store: &Path) -> io::Result<()> {
    match std::fs::remove_dir_all(aside(store)) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

/// Removes the store folder `store`, which may be missing: renamed aside,
/// the rename made durable, then deleted. What makes the store superfluous
/// must be durable already.
///
/// # Errors
/// When it can't be renamed or deleted.
pub fn remove_store(store: &Path) -> io::Result<()> {
    delete_removed_store(store)?;
    match std::fs::rename(store, aside(store)) {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    }
    if let Some(parent) = store.parent().filter(|p| !p.as_os_str().is_empty()) {
        std::fs::File::open(parent)?.sync_all()?;
    }
    delete_removed_store(store)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    /// A removal that stops in the middle leaves nothing under the store's
    /// name, and the next one finishes it.
    #[test]
    fn a_removal_that_stops_in_the_middle_leaves_no_part_of_the_store() {
        let dir = tempfile::tempdir().unwrap();
        let store = dir.path().join("meta.db");
        std::fs::create_dir_all(store.join("stuck")).unwrap();
        std::fs::write(store.join("version"), "v").unwrap();
        std::fs::write(store.join("stuck/file"), "f").unwrap();
        let mode = |m| std::fs::Permissions::from_mode(m);
        std::fs::set_permissions(store.join("stuck"), mode(0o555)).unwrap();

        remove_store(&store).expect_err("the folder cannot be emptied");
        assert!(!store.exists(), "a part of the store is under its name");

        std::fs::set_permissions(aside(&store).join("stuck"), mode(0o755)).unwrap();
        delete_removed_store(&store).unwrap();
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
        remove_store(&store).unwrap();
    }
}
