//! `constellation-frontend-fuse`: the Linux FUSE frontend (FreeBSD-ready:
//! fuser has a pure-Rust FreeBSD mount), plan 31 §4.
//!
//! A thin adapter over `constellation-vfs`: [`FuseFs`] implements
//! `fuser::Filesystem` by decoding each callback into an `OpCtx` and a
//! `Vfs` call, and completes each op's responder — a newtype around the
//! fuser reply ([`reply`]) — as that reply. All filesystem policy is the
//! view's, beneath the trait; this crate holds the FUSE protocol: flag
//! decoding, the attribute and errno encodings ([`reply_code`]), the
//! `FUSE_INIT` negotiation, the kernel's cache notifications
//! ([`FuseNotifySink`]), the dispatcher sizing ([`threads`]), FUSE
//! passthrough ([`passthrough`], plan 38 Z3b), the kernel's lookup counts
//! ([`refs`], plan 40 R2), the mount itself
//! ([`mount`]) and what a session reports about its transport
//! ([`stats`]). It is the only crate that depends on
//! `fuser`.

mod adapter;
mod attrwatch;
mod dentries;
mod fault;
pub mod kernel_fixes;
mod notify;
mod own_mount;
pub mod pagecache;
pub mod passthrough;
pub mod plus_stats;
pub mod refs;
mod repair;
mod reply;
mod session;
pub mod stats;
pub mod threads;
pub mod workarounds;

pub use adapter::KernelLink;
pub use adapter::{FuseFs, KernelTuning, ReaddirPlus};
pub use constellation_vfs::FrontendCaps;
pub use dentries::KernelEntries;
pub use fuser::{NegotiatedInit, Transport};
pub use notify::FuseNotifySink;
pub use own_mount::{MountOwner, OwnMount};
pub use pagecache::{KeepCache, PageCacheCounts, PageCacheTable};
pub use passthrough::{
    has_cap_sys_admin, InodeHandoff, PassthroughHandoff, PassthroughPolicy, PassthroughState,
    PassthroughStatus, PassthroughWish, PASSTHROUGH_ENV, RDWR_RELEASE_WAIT,
};
pub use plus_stats::{NameOnly, PlusCounters, PlusCounts};
pub use refs::{KernelRefs, RefsHandoff};
pub use reply::reply_code;
pub use session::{
    mount, mount_source, DetachError, FuseHandoff, FuseSession, HandoverCapable, MountOptions,
    MountSource, SessionControl, SessionExit, SessionHandoff, TransportConfig, TransportPolicy,
    UringZeroCopy, CLUSTER_LOCKS_URING_QUEUE_DEPTH, DEFAULT_URING_QUEUE_DEPTH, READDIRPLUS_ENV,
    TRANSPORT_ENV, URING_QUEUE_DEPTH_ENV, URING_ZERO_COPY_ENV,
};
pub use stats::{
    FallbackReason, LockWaitCounter, RingHealthStats, SessionStats, TransportFallback,
};
pub use workarounds::{DirAttrTtl, Switch, Workarounds};

/// Whether this build can serve FUSE-over-io_uring at all (the `io-uring`
/// feature, on Linux): what `constellation daemon --fuse-transports`
/// reports, so a test lane can tell a build that cannot reach the ring
/// from a host that refuses it.
pub const URING_BUILT: bool = cfg!(all(feature = "io-uring", target_os = "linux"));

/// The capabilities this frontend declares: [`FrontendCaps::linux_fuse`]
/// (`cluster_locks`: the mount forwards POSIX/`flock` locks to the view),
/// and [`FrontendCaps::reports_forget`]: every session tells the view when
/// the kernel lets go of an inode — its last `FORGET`, the adapter counting
/// the kernel's lookups ([`refs`]).
pub fn caps(cluster_locks: bool) -> FrontendCaps {
    FrontendCaps {
        reports_forget: true,
        ..FrontendCaps::linux_fuse(cluster_locks)
    }
}
