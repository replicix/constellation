//! VFS core: inode/dentry model, chunking (fixed-size, blake3 plaintext
//! identity), manifests with spill, LRU chunk cache accounting and its
//! in-memory tier of verified chunk contents.
//!
//! See docs/explanation/DESIGN.md §3 (data plane), §6 (consistency), §7 (caching).

pub mod cache;
pub mod error;
pub mod manifest;
pub mod memcache;
pub mod tree;
pub mod types;

pub use error::CoreError;
pub use manifest::{ChunkInfo, Manifest};
pub use tree::{Tree, TreeEntry};
pub use types::{FileAttr, Ino, InodeKind};

/// Default chunk size for the data plane (DESIGN.md §3); per-FS setting.
pub const DEFAULT_CHUNK_SIZE: u32 = 4 * 1024 * 1024;

/// Manifest spill threshold: chunk lists longer than this move to a
/// content-addressed manifest blob (DESIGN.md §3).
pub const INLINE_CHUNKS_MAX: usize = 8;

/// What a person has to know wherever `constellation repair drop-held` is named as the way out.
pub const DROP_HELD_FIRST: &str =
    "it gives up the content that needs the lost chunk (a conflict copy keeps the rest) and tries \
     later changes that build on it again, which can fail. Without --confirm it only lists them: \
     read the list, and copy the folders of these files before you confirm. (Gone for good also \
     means that nobody starts that node with its old data folder afterwards)";

/// Validate a per-filesystem chunk size (power of two, 1–64 MiB).
pub fn validate_chunk_size(size: u32) -> Result<(), CoreError> {
    const MIN: u32 = 1024 * 1024;
    const MAX: u32 = 64 * 1024 * 1024;
    if !(MIN..=MAX).contains(&size) || !size.is_power_of_two() {
        return Err(CoreError::InvalidChunkSize(size));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chunk_size_bounds() {
        assert!(validate_chunk_size(DEFAULT_CHUNK_SIZE).is_ok());
        assert!(validate_chunk_size(1024 * 1024).is_ok());
        assert!(validate_chunk_size(64 * 1024 * 1024).is_ok());
        assert!(validate_chunk_size(512 * 1024).is_err());
        assert!(validate_chunk_size(128 * 1024 * 1024).is_err());
        assert!(validate_chunk_size(3 * 1024 * 1024).is_err());
        assert!(validate_chunk_size(0).is_err());
    }
}
