// CONSTELLATION PATCH (CONSTELLATION-PATCH.md, change 16): a database that
// has lost a file is refused, before anything in its folder is changed.

use crate::file::{KEYSPACES_FOLDER, LSM_CURRENT_VERSION_MARKER, VERSION_MARKER};
use lsm_tree::{AbstractTree, AnyTree, Guard, SeqNo};
use std::path::{Path, PathBuf};

/// The bytes of a whole version marker.
const MARKER_BYTES: u64 = 4;

/// What a refusal before anything is written says.
const UNTOUCHED: &str = "Nothing was changed";

pub(crate) fn refuse(folder: &Path, missing: &str, touched: &str) -> crate::Error {
    let text = format!(
        "the store {} has lost its file {missing}: it is damaged or was copied only in part, and \
         opening it would drop data. {touched}",
        folder.display()
    );
    log::error!("{text}");
    crate::Error::Damaged(text)
}

/// Whether a tree's current version file is there: it is replaced by a
/// rename, so it is never empty.
fn has_current(path: &Path) -> std::io::Result<bool> {
    match std::fs::metadata(path) {
        Ok(m) => Ok(m.len() > 0),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e),
    }
}

/// The ids of the keyspace folders.
fn keyspace_folders(folder: &Path) -> crate::Result<Vec<u64>> {
    let keyspaces = folder.join(KEYSPACES_FOLDER);
    if !keyspaces.try_exists()? {
        return Ok(Vec::new());
    }
    let mut ids = Vec::new();
    for entry in std::fs::read_dir(keyspaces)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            ids.extend(
                entry
                    .file_name()
                    .to_str()
                    .and_then(|n| n.parse::<u64>().ok()),
            );
        }
    }
    Ok(ids)
}

fn is_blank(path: &Path) -> std::io::Result<bool> {
    use std::io::Read;

    let mut file = std::fs::File::open(path)?;
    let mut bytes = vec![0; 1 << 16];
    loop {
        let n = file.read(&mut bytes)?;
        if n == 0 {
            return Ok(true);
        }
        if bytes.iter().take(n).any(|b| *b != 0) {
            return Ok(false);
        }
    }
}

/// The journal files in `folder`.
fn journals(folder: &Path) -> crate::Result<Vec<PathBuf>> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(folder)? {
        let path = entry?.path();
        if path.extension().is_some_and(|e| e == "jnl") {
            found.push(path);
        }
    }
    Ok(found)
}

/// Whether a journal of `folder` was ever written to or rotated: a first
/// creation leaves only a blank `0.jnl`.
fn used_journal(folder: &Path) -> crate::Result<bool> {
    for journal in journals(folder)? {
        if journal.file_name().is_none_or(|n| n != "0.jnl") || !is_blank(&journal)? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Whether `folder` holds no database yet: nothing, or what a first creation
/// that was killed left. The version marker is durable before the first tree
/// is made, so without it, whole, there is no tree and no journal record.
/// Changes nothing.
pub(crate) fn is_new(folder: &Path) -> crate::Result<bool> {
    if !folder.try_exists()? {
        return Ok(true);
    }
    let marker = folder.join(VERSION_MARKER);
    let whole = match std::fs::metadata(&marker) {
        Ok(m) => m.len() >= MARKER_BYTES && !is_blank(&marker)?,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => false,
        Err(e) => return Err(e.into()),
    };
    if whole {
        return Ok(false);
    }
    if !keyspace_folders(folder)?.is_empty() || used_journal(folder)? {
        return Err(refuse(folder, VERSION_MARKER, UNTOUCHED));
    }
    Ok(true)
}

/// Removes what a killed first creation left. The caller holds the lock.
pub(crate) fn clear_half_made(folder: &Path) -> crate::Result<()> {
    // Another process may have made the database meanwhile.
    if !is_new(folder)? {
        return Err(crate::Error::Locked);
    }
    for journal in journals(folder)? {
        std::fs::remove_file(journal)?;
    }
    match std::fs::remove_file(folder.join(VERSION_MARKER)) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e.into()),
    }
}

/// The registry itself: keyspaces are made, and records written, only once it
/// is. Without it, opening would start an empty one and delete every
/// keyspace folder as unnamed, so this runs before it is opened.
pub(crate) fn check_registry(folder: &Path) -> crate::Result<()> {
    let tree = Path::new(KEYSPACES_FOLDER).join("0");
    let registry = tree.join(LSM_CURRENT_VERSION_MARKER);
    let tables = tree.join("tables");
    if has_current(&folder.join(&registry))? {
        // Made before the current version file; opening would make it anew.
        if !folder.join(&tables).try_exists()? {
            return Err(refuse(folder, &tables.display().to_string(), UNTOUCHED));
        }
        return Ok(());
    }
    let tables = folder.join(tables);
    let has_tables = tables.try_exists()? && std::fs::read_dir(tables)?.next().is_some();
    if has_tables || keyspace_folders(folder)?.iter().any(|id| *id != 0) || used_journal(folder)? {
        return Err(refuse(folder, &registry.display().to_string(), UNTOUCHED));
    }
    Ok(())
}

/// Every registered keyspace has its current version file: it is durable, and
/// its folder's entry with it, before the keyspace is registered, and a
/// removal unregisters it first. (A folder with no name is a creation or a
/// removal that was killed.)
pub(crate) fn check_keyspaces(folder: &Path, registry: &AnyTree) -> crate::Result<()> {
    for entry in registry.prefix(b"n", SeqNo::MAX, None) {
        let (key, _) = entry.into_inner()?;
        let Some(id) = key.get(1..).and_then(|k| k.try_into().ok()) else {
            continue;
        };
        let id = u64::from_be_bytes(id);
        let current = Path::new(KEYSPACES_FOLDER)
            .join(id.to_string())
            .join(LSM_CURRENT_VERSION_MARKER);
        if !has_current(&folder.join(&current))? {
            return Err(refuse(folder, &current.display().to_string(), UNTOUCHED));
        }
    }
    Ok(())
}
