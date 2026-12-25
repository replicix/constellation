//! What the engine tells a frontend: [`FrontendEvents`] (plan 31 §6.5).
//!
//! Today's one event is a cache invalidation: another node's write (or a
//! lock grant) made something the frontend's kernel may have cached
//! stale — a name, an inode's attributes, a file's pages. The engine's
//! delivery machinery (`constellation_engine::kernel_inval`, whose module
//! doc is the design note for this contract, with the zombie-daemon
//! incident behind it) calls [`FrontendEvents::invalidate`] from one
//! dedicated notifier thread, never from an op, never while holding an
//! engine lock, holds a notification back while an op on the same inode
//! is in flight, and drops one older than the attribute TTL — telling the
//! frontend so ([`FrontendEvents::undelivered`], plan 42): a dropped data
//! invalidation leaves pages, which have no TTL, stale until the next
//! open that drops them.

use crate::name::NameBuf;
use crate::types::Ino;

/// One thing a frontend's cache must forget, in the view's inode numbering.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Invalidation {
    /// A name in a directory (created, removed, renamed).
    Entry { parent: Ino, name: NameBuf },
    /// An inode's attributes only.
    Attr { ino: Ino },
    /// An inode's attributes and its cached pages: all of them
    /// (`range: None`), or `(offset, len)`.
    Data { ino: Ino, range: Option<(u64, u64)> },
    /// A name removed, and the inode it named (not produced yet).
    Deleted {
        parent: Ino,
        name: NameBuf,
        ino: Ino,
    },
    /// I/O on the inode is fenced (not produced yet).
    Fenced { ino: Ino },
    /// The view is closing (not produced yet).
    ViewClosing,
}

/// What a [`FrontendEvents::launder`] reached.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Laundered {
    /// Nothing of the inode can be dirty in the kernel (only for
    /// [`LaunderPurpose::Release`]): nothing was written.
    Clean,
    /// A whole-file invalidation was delivered: every dirty page was written
    /// back through the daemon (and answered) and every page dropped.
    Delivered,
    /// Not delivered: the pages may still be dirty, or refused bytes may be
    /// left in clean ones.
    NotDelivered,
}

/// Why a [`FrontendEvents::launder`] is asked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LaunderPurpose {
    /// A lock grant is released: only "no dirty page" is needed.
    Release,
    /// Quarantine clearing: refused bytes may sit in clean pages, so only a
    /// delivered whole-file invalidation answers.
    Clear,
}

/// The frontend's side of the engine's events.
pub trait FrontendEvents: Send + Sync + 'static {
    /// Deliver `batch` to the frontend's cache. Called from the engine's
    /// notifier thread, never while the engine holds a lock: a frontend's
    /// delivery mechanism (a `write(2)` on `/dev/fuse`, a WinFsp notify
    /// call, an Android `ContentResolver` call) may itself block on
    /// kernel state that an op in flight holds, so nothing that could be
    /// waiting on this call may ever be waited on by it. Failures (the
    /// usual one: nothing was cached) are the frontend's to ignore.
    fn invalidate(&self, batch: &[Invalidation]);

    /// Plan 42 §5.1.3 (S2): `batch` was **not** delivered and never will
    /// be — the engine dropped it (held back past its bound for a request
    /// in flight on the inode). Entries and attributes the frontend's
    /// kernel cached before the change have expired by then; pages have
    /// no lifetime, so a frontend that keeps a file's pages across opens
    /// must stop treating that file's pages as current. Called from the
    /// same notifier thread as [`Self::invalidate`]. The default ignores
    /// it (a frontend that keeps nothing across opens).
    fn undelivered(&self, batch: &[Invalidation]) {
        let _ = batch;
    }

    /// Any file may have changed, and the engine cannot say which (its replica
    /// was replaced as a whole): as [`Self::undelivered`] for every file. The
    /// files that are open get a notification each besides.
    fn suspect_all(&self) {}

    /// Write back and drop every page of `ino` (the kernel's dirty pages of
    /// a shared writable mapping are written back through the daemon as
    /// page writebacks, which the engine stamps with the lock grant held).
    /// Called from the engine's notifier thread, like [`Self::invalidate`], and
    /// for lock grants (ADR-116) from up to 16 other threads at the same time.
    /// The default is the fail-closed answer, [`Laundered::NotDelivered`]: no
    /// cluster lock is given in such a view. A frontend that keeps no pages
    /// answers [`Laundered::Delivered`].
    fn launder(&self, ino: Ino, purpose: LaunderPurpose) -> Laundered {
        let _ = (ino, purpose);
        Laundered::NotDelivered
    }
}
