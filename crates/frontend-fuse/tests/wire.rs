//! The FUSE adapter, end to end without a kernel (plan 31 §8, C6).
//!
//! `fuser` builds its `Request` and `Reply*` types only from bytes read off
//! a `/dev/fuse` descriptor, so an adapter's callbacks cannot be called
//! directly from a test. `fuser::Session::from_fd` accepts *any*
//! descriptor, though, and the kernel's side of the protocol is a
//! sequence of `read`/`write` calls of whole messages — which a
//! `SOCK_DGRAM` socket pair carries just as well. [`Kernel`] is that
//! other end: it writes real FUSE requests (`fuse_in_header` + the op's
//! body, Linux layouts) and parses real replies, so what these tests
//! exercise is the whole adapter: fuser's decoding, [`FuseFs`]'s
//! translation into `constellation_vfs` calls, the responder newtypes, and
//! fuser's encoding — against a [`MockVfs`] that records what it was
//! asked and answers as scripted.
//!
//! What this covers: flag/mode/whence/lock-type/rename-flag/xattr-flag
//! decoding as the `Vfs` sees it, the attribute/entry/statfs/dirent/lock
//! encodings, the size-probe protocol of xattrs, the errno of every
//! `Code`, `FUSE_INIT`'s negotiation, and the responder completion paths
//! (inline on the fuser worker, deferred from another thread with the
//! event loop free meanwhile, dropped and answered `EIO`, a contended
//! `F_SETLKW` end to end).
//!
//! What it cannot: anything the kernel's VFS does above the daemon
//! (permission checks, path walks, page cache, when the kernel decides to
//! send `FUSE_INTERRUPT`) and the real `/dev/fuse` and mount
//! plumbing, which the harness scenarios and pjdfstest cover.

#![cfg(target_os = "linux")]

use constellation_frontend_fuse::{FuseFs, FuseNotifySink, KernelTuning};
use constellation_types::{Code, Rdev};
use constellation_vfs::mock::{Args, MockVfs, Script};
use constellation_vfs::types::mode as modebits;
use constellation_vfs::{
    Attr, CopyFlags, DirEntry, Durability, Entry, FallocateMode, Fh, FileKind, FrontendCaps,
    FrontendEvents, Ino, Invalidation, LockKind, LockOwner, LockRange, LockSpec, LockStatus,
    OpKind, OpenFlags, OpenOwner, Opened, ReadData, RenameFlags, SeekWhence, SetXattrFlags, StatFs,
    TimeSet, Vfs, XattrNameBuf, ROOT_INO,
};
use std::os::fd::OwnedFd;
use std::os::unix::net::UnixDatagram;
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::Duration;

// ------------------------------------------------------------ the protocol

mod op {
    pub const LOOKUP: u32 = 1;
    pub const FORGET: u32 = 2;
    pub const GETATTR: u32 = 3;
    pub const SETATTR: u32 = 4;
    pub const READLINK: u32 = 5;
    pub const SYMLINK: u32 = 6;
    pub const MKNOD: u32 = 8;
    pub const MKDIR: u32 = 9;
    pub const UNLINK: u32 = 10;
    pub const RMDIR: u32 = 11;
    pub const RENAME: u32 = 12;
    pub const LINK: u32 = 13;
    pub const OPEN: u32 = 14;
    pub const READ: u32 = 15;
    pub const WRITE: u32 = 16;
    pub const STATFS: u32 = 17;
    pub const RELEASE: u32 = 18;
    pub const FSYNC: u32 = 20;
    pub const FSYNCDIR: u32 = 30;
    pub const INTERRUPT: u32 = 36;
    pub const SETXATTR: u32 = 21;
    pub const GETXATTR: u32 = 22;
    pub const LISTXATTR: u32 = 23;
    pub const REMOVEXATTR: u32 = 24;
    pub const FLUSH: u32 = 25;
    pub const INIT: u32 = 26;
    pub const OPENDIR: u32 = 27;
    pub const READDIR: u32 = 28;
    pub const RELEASEDIR: u32 = 29;
    pub const GETLK: u32 = 31;
    pub const SETLK: u32 = 32;
    pub const SETLKW: u32 = 33;
    pub const CREATE: u32 = 35;
    pub const DESTROY: u32 = 38;
    pub const BATCH_FORGET: u32 = 42;
    pub const FALLOCATE: u32 = 43;
    pub const RENAME2: u32 = 45;
    pub const LSEEK: u32 = 46;
    pub const COPY_FILE_RANGE: u32 = 47;
    pub const COPY_FILE_RANGE_64: u32 = 53;
}

/// Request bodies, built field by field in the kernel's little-endian
/// layouts.
#[derive(Default)]
struct Body(Vec<u8>);

impl Body {
    fn new() -> Self {
        Self::default()
    }
    fn u32(mut self, v: u32) -> Self {
        self.0.extend_from_slice(&v.to_le_bytes());
        self
    }
    fn i32(self, v: i32) -> Self {
        self.u32(v as u32)
    }
    fn u64(mut self, v: u64) -> Self {
        self.0.extend_from_slice(&v.to_le_bytes());
        self
    }
    fn i64(self, v: i64) -> Self {
        self.u64(v as u64)
    }
    fn bytes(mut self, b: &[u8]) -> Self {
        self.0.extend_from_slice(b);
        self
    }
    fn cstr(self, s: &str) -> Self {
        self.bytes(s.as_bytes()).bytes(&[0])
    }
}

/// One reply off the wire.
#[derive(Debug)]
struct Reply {
    unique: u64,
    /// The `error` field: 0, or the negated errno.
    error: i32,
    body: Vec<u8>,
}

impl Reply {
    fn ok(&self) -> &[u8] {
        assert_eq!(self.error, 0, "the reply is an error: {}", self.errno());
        &self.body
    }
    fn errno(&self) -> i32 {
        -self.error
    }
    fn u32_at(&self, at: usize) -> u32 {
        u32::from_le_bytes(self.body[at..at + 4].try_into().unwrap())
    }
    fn u64_at(&self, at: usize) -> u64 {
        u64::from_le_bytes(self.body[at..at + 8].try_into().unwrap())
    }
}

/// `fuse_attr` (Linux layout, 88 bytes) decoded.
#[derive(Debug, PartialEq, Eq)]
struct WireAttr {
    ino: u64,
    size: u64,
    blocks: u64,
    atime: i64,
    mtime: i64,
    ctime: i64,
    atimensec: u32,
    mode: u32,
    nlink: u32,
    uid: u32,
    gid: u32,
    rdev: u32,
    blksize: u32,
}

fn wire_attr(b: &[u8]) -> WireAttr {
    let u32_at = |o: usize| u32::from_le_bytes(b[o..o + 4].try_into().unwrap());
    let u64_at = |o: usize| u64::from_le_bytes(b[o..o + 8].try_into().unwrap());
    WireAttr {
        ino: u64_at(0),
        size: u64_at(8),
        blocks: u64_at(16),
        atime: u64_at(24) as i64,
        mtime: u64_at(32) as i64,
        ctime: u64_at(40) as i64,
        atimensec: u32_at(48),
        mode: u32_at(60),
        nlink: u32_at(64),
        uid: u32_at(68),
        gid: u32_at(72),
        rdev: u32_at(76),
        blksize: u32_at(80),
    }
}

/// The kernel's end of the socket pair.
struct Kernel {
    sock: UnixDatagram,
    next_unique: u64,
    session: Option<JoinHandle<std::io::Result<()>>>,
    init: Reply,
    uid: u32,
    gid: u32,
    pid: u32,
}

const KERNEL_INIT_FLAGS: u32 = (1 << 1) | (1 << 10) | (1 << 18); // POSIX_LOCKS | FLOCK_LOCKS | PARALLEL_DIROPS

impl Kernel {
    fn start<V: Vfs>(vfs: Arc<V>, caps: FrontendCaps, workers: usize) -> Kernel {
        let fs = FuseFs::new(vfs, caps, KernelTuning::for_workers(workers));
        Kernel::start_fs(fs, KERNEL_INIT_FLAGS, 0)
    }

    /// A session over `fs`, whose kernel offers `flags`/`flags2` at
    /// `FUSE_INIT` (`flags2` needs `FUSE_INIT_EXT` in `flags`).
    fn start_fs<V: Vfs>(fs: FuseFs<V>, flags: u32, flags2: u32) -> Kernel {
        Kernel::start_fs_notifying(fs, flags, flags2).0
    }

    /// [`Self::start_fs`], and the session's notifier: what it writes
    /// arrives here as a message with unique 0 and the notification code
    /// in the error field.
    fn start_fs_notifying<V: Vfs>(
        fs: FuseFs<V>,
        flags: u32,
        flags2: u32,
    ) -> (Kernel, fuser::Notifier) {
        let pair = UnixDatagram::pair().expect("socketpair");
        Kernel::start_fs_notifying_on(fs, flags, flags2, pair)
    }

    /// [`Self::start_fs_notifying`] over a socket pair the test made
    /// (`(kernel, daemon)`), say with a daemon side it tuned.
    fn start_fs_notifying_on<V: Vfs>(
        fs: FuseFs<V>,
        flags: u32,
        flags2: u32,
        (kernel, daemon): (UnixDatagram, UnixDatagram),
    ) -> (Kernel, fuser::Notifier) {
        kernel
            .set_read_timeout(Some(Duration::from_secs(20)))
            .unwrap();
        let mut k = Kernel {
            sock: kernel,
            next_unique: 1,
            session: None,
            init: Reply {
                unique: 0,
                error: 0,
                body: Vec::new(),
            },
            uid: 1000,
            gid: 100,
            pid: 4242,
        };
        // FUSE_INIT is written first: `Session::from_fd` handshakes before
        // it returns.
        let body = Body::new()
            .u32(7)
            .u32(36)
            .u32(1 << 17)
            .u32(flags)
            .u32(flags2)
            .bytes(&[0u8; 44]);
        let init_unique = k.send(op::INIT, 0, &body.0);
        let mut config = fuser::Config::default();
        config.acl = fuser::SessionACL::All;
        config.n_threads = Some(1);
        // Thread `DYING_PID` has a fatal signal pending; no other has.
        let fs = fs.with_fatal_signal_probe(|pid| pid == DYING_PID);
        let session =
            fuser::Session::from_fd(fs, OwnedFd::from(daemon), fuser::SessionACL::All, config)
                .expect("the FUSE handshake");
        k.init = k.recv();
        assert_eq!(k.init.unique, init_unique);
        let notifier = session.notifier();
        k.session = Some(std::thread::spawn(move || session.run()));
        (k, notifier)
    }

    /// A request as (uid, gid, pid) of this kernel's caller; returns its
    /// unique.
    fn send(&mut self, opcode: u32, nodeid: u64, body: &[u8]) -> u64 {
        self.send_as(opcode, nodeid, (self.uid, self.gid, self.pid), body)
    }

    fn send_as(&mut self, opcode: u32, nodeid: u64, who: (u32, u32, u32), body: &[u8]) -> u64 {
        let unique = self.next_unique;
        self.next_unique += 1;
        let mut msg = Vec::with_capacity(40 + body.len());
        msg.extend_from_slice(&((40 + body.len()) as u32).to_le_bytes());
        msg.extend_from_slice(&opcode.to_le_bytes());
        msg.extend_from_slice(&unique.to_le_bytes());
        msg.extend_from_slice(&nodeid.to_le_bytes());
        msg.extend_from_slice(&who.0.to_le_bytes());
        msg.extend_from_slice(&who.1.to_le_bytes());
        msg.extend_from_slice(&who.2.to_le_bytes());
        msg.extend_from_slice(&0u32.to_le_bytes());
        msg.extend_from_slice(body);
        self.sock.send(&msg).expect("send a request");
        unique
    }

    fn recv(&mut self) -> Reply {
        let mut buf = vec![0u8; 1 << 20];
        let n = self.sock.recv(&mut buf).expect("a reply within 20 s");
        assert!(n >= 16, "a reply shorter than its header");
        let len = u32::from_le_bytes(buf[0..4].try_into().unwrap()) as usize;
        assert_eq!(len, n, "the reply's length field");
        Reply {
            error: i32::from_le_bytes(buf[4..8].try_into().unwrap()),
            unique: u64::from_le_bytes(buf[8..16].try_into().unwrap()),
            body: buf[16..n].to_vec(),
        }
    }

    /// Whether a reply arrives within `within`.
    fn recv_within(&mut self, within: Duration) -> Option<Reply> {
        self.sock.set_read_timeout(Some(within)).unwrap();
        let mut buf = vec![0u8; 1 << 20];
        let got = self.sock.recv(&mut buf);
        self.sock
            .set_read_timeout(Some(Duration::from_secs(20)))
            .unwrap();
        let n = got.ok()?;
        Some(Reply {
            error: i32::from_le_bytes(buf[4..8].try_into().unwrap()),
            unique: u64::from_le_bytes(buf[8..16].try_into().unwrap()),
            body: buf[16..n].to_vec(),
        })
    }

    /// One request and its reply (the next reply must be this request's).
    fn call(&mut self, opcode: u32, nodeid: u64, body: &Body) -> Reply {
        let unique = self.send(opcode, nodeid, &body.0);
        let reply = self.recv();
        assert_eq!(reply.unique, unique, "a reply for another request");
        reply
    }

    /// `DESTROY`: the session ends cleanly.
    fn finish(mut self) {
        let unique = self.send(op::DESTROY, 0, &[]);
        let reply = self.recv();
        assert_eq!(reply.unique, unique);
        assert_eq!(reply.error, 0);
        let session = self.session.take().unwrap();
        session
            .join()
            .expect("the session thread")
            .expect("the session ends without error");
    }
}

// ------------------------------------------------------------------ setup

fn attr(ino: Ino, kind: FileKind) -> Attr {
    Attr {
        ino,
        kind,
        size: 1000,
        blocks: 2,
        mode: 0o644,
        nlink: 3,
        uid: 7,
        gid: 8,
        rdev: Rdev::new(4, 5),
        atime_ns: 1_500_000_123,
        mtime_ns: 2_500_000_456,
        ctime_ns: 3_500_000_789,
        blksize: 4096,
        ttl: Duration::from_secs(3),
    }
}

fn entry(ino: Ino, kind: FileKind) -> Entry {
    Entry {
        attr: attr(ino, kind),
        generation: 9,
    }
}

fn started(caps: FrontendCaps) -> (Kernel, MockVfs) {
    let mock = MockVfs::new();
    let kernel = Kernel::start(Arc::new(mock.clone()), caps, 1);
    (kernel, mock)
}

fn plain() -> (Kernel, MockVfs) {
    started(FrontendCaps::linux_fuse(false))
}

const RW: i32 = libc::O_RDWR;

// ------------------------------------------------------------------ tests

#[test]
fn init_negotiates_the_kernels_queue_and_the_lock_capabilities() {
    for (cluster, workers) in [(true, 4), (false, 4), (true, 1)] {
        let mock = MockVfs::new();
        let kernel = Kernel::start(
            Arc::new(mock.clone()),
            FrontendCaps::linux_fuse(cluster),
            workers,
        );
        let flags = kernel.init.u32_at(12);
        let locks = (1 << 1) | (1 << 10);
        assert_eq!(kernel.init.u32_at(0), 7, "major");
        if cluster {
            assert_eq!(
                flags & locks,
                locks,
                "cluster locks ask for POSIX and flock locks"
            );
        } else {
            assert_eq!(flags & locks, 0, "local locks stay in the kernel");
        }
        let tuning = KernelTuning::for_workers(workers);
        assert_eq!(
            kernel.init.body[16..18],
            tuning.max_background.to_le_bytes()
        );
        assert_eq!(
            kernel.init.body[18..20],
            tuning.congestion_threshold.to_le_bytes()
        );
        assert_eq!(
            flags & (1 << 18) != 0,
            workers > 1,
            "parallel directory operations follow the worker count"
        );
        kernel.finish();
    }
}

#[test]
fn lookup_translates_the_call_and_encodes_the_entry() {
    let (mut k, mock) = plain();
    mock.always_lookup(Script::ok(entry(42, FileKind::CharDev)));
    let r = k.call(op::LOOKUP, 5, &Body::new().cstr("name"));
    let body = r.ok();
    assert_eq!(body.len(), 128, "fuse_entry_out");
    assert_eq!(r.u64_at(0), 42, "nodeid is the inode");
    assert_eq!(r.u64_at(8), 9, "generation");
    assert_eq!(r.u64_at(16), 3, "entry_valid is the attr ttl in seconds");
    assert_eq!(r.u64_at(24), 3, "attr_valid");
    let a = wire_attr(&body[40..]);
    assert_eq!(
        a,
        WireAttr {
            ino: 42,
            size: 1000,
            blocks: 2,
            atime: 1,
            mtime: 2,
            ctime: 3,
            atimensec: 500_000_123,
            mode: modebits::S_IFCHR | 0o644,
            nlink: 3,
            uid: 7,
            gid: 8,
            rdev: (4 << 8) | 5,
            blksize: 4096,
        }
    );
    // What the Vfs was asked, by whom, on which thread.
    let call = mock.last_call().unwrap();
    assert_eq!(
        call.args,
        Args::Lookup {
            parent: 5,
            name: "name".into()
        }
    );
    assert_eq!(
        (call.caller.uid, call.caller.gid, call.caller.pid),
        (1000, 100, Some(4242))
    );
    assert_eq!(
        call.thread.name.as_deref(),
        Some("fuser-0"),
        "inline, on the fuser worker"
    );
    k.finish();
}

/// `FUSE_NOTIFY_INVAL_INODE`, `FUSE_NOTIFY_INVAL_ENTRY`.
const NOTIFY_INVAL_INODE: i32 = 2;
const NOTIFY_INVAL_ENTRY: i32 = 3;

/// An entry invalidation off the wire: its parent and name.
fn inval_entry(n: &Reply) -> (u64, String) {
    assert_eq!((n.unique, n.error), (0, NOTIFY_INVAL_ENTRY), "{n:?}");
    let len = n.u32_at(8) as usize;
    (
        n.u64_at(0),
        String::from_utf8(n.body[16..16 + len].to_vec()).unwrap(),
    )
}

/// Nothing arrives on the kernel's side within `quiet`; what does is
/// named, so that a failure says which invalidation it was.
fn assert_quiet(k: &mut Kernel, quiet: Duration, what: &str) {
    if let Some(r) = k.recv_within(quiet) {
        let inval = (r.error == NOTIFY_INVAL_ENTRY).then(|| inval_entry(&r));
        panic!(
            "{what}: unique={} error={} written all the same: {inval:?}",
            r.unique, r.error
        );
    }
}

/// `FUSE_NOTIFY_INVAL_ENTRY` takes the parent directory's `i_rwsem` in the
/// kernel, cached name or not, and a daemon `kill -9`ed while one waits
/// for it never exits (`fuse-inval-storm`): so the sink writes one only
/// for a name the kernel was handed by a reply and may still hold — never
/// for one it never saw, and not after that reply's TTL — while
/// attribute invalidations, which take no sleeping lock, always go out.
#[test]
fn entry_invalidations_are_written_only_for_names_the_kernel_may_hold() {
    let mock = MockVfs::new();
    mock.always_lookup(Script::ok(entry(42, FileKind::File)));
    let mut short = entry(43, FileKind::Dir);
    short.attr.ttl = Duration::from_millis(100);
    mock.always_mkdir(Script::ok(short));
    mock.always_rename(Script::ok(constellation_vfs::Renamed::default()));
    let fs = FuseFs::new(
        Arc::new(mock.clone()),
        FrontendCaps::linux_fuse(false),
        KernelTuning::for_workers(1),
    );
    let entries = fs.kernel_entries().clone();
    let (mut k, notifier) = Kernel::start_fs_notifying(fs, KERNEL_INIT_FLAGS, 0);
    let sink = FuseNotifySink::new(notifier, entries);
    let entry_inval = |parent: Ino, name: &str| Invalidation::Entry {
        parent,
        name: name.into(),
    };
    let quiet = Duration::from_millis(300);

    // Another node's name, never looked up here: nothing to drop.
    sink.invalidate(&[entry_inval(5, "elsewhere")]);
    assert!(k.recv_within(quiet).is_none(), "nothing was written");

    // A name a lookup handed out (3 s TTL), in the same directory.
    k.call(op::LOOKUP, 5, &Body::new().cstr("seen")).ok();
    sink.invalidate(&[entry_inval(5, "elsewhere"), entry_inval(5, "seen")]);
    assert_eq!(inval_entry(&k.recv()), (5, "seen".into()));
    assert!(k.recv_within(quiet).is_none());

    // Attributes always go out.
    sink.invalidate(&[Invalidation::Attr { ino: 42 }]);
    let n = k.recv();
    assert_eq!((n.unique, n.error), (0, NOTIFY_INVAL_INODE));

    // A local rename moves the kernel's dentry, and its validity, to the
    // new name.
    k.call(
        op::RENAME,
        5,
        &Body::new().u64(6).cstr("seen").cstr("moved"),
    )
    .ok();
    sink.invalidate(&[entry_inval(6, "moved")]);
    assert_eq!(inval_entry(&k.recv()), (6, "moved".into()));

    // A name handed out with a short TTL is written for until it expires.
    k.call(
        op::MKDIR,
        5,
        &Body::new().u32(0o755).u32(0o22).cstr("brief"),
    )
    .ok();
    sink.invalidate(&[entry_inval(5, "brief")]);
    assert_eq!(inval_entry(&k.recv()), (5, "brief".into()));
    std::thread::sleep(Duration::from_millis(400));
    sink.invalidate(&[entry_inval(5, "brief")]);
    assert_quiet(&mut k, quiet, "expired: nothing to drop");

    // A failed lookup hands out nothing.
    mock.always_lookup(Script::fail(Code::NotFound));
    assert_eq!(
        k.call(op::LOOKUP, 5, &Body::new().cstr("gone")).errno(),
        libc::ENOENT
    );
    sink.invalidate(&[entry_inval(5, "gone")]);
    assert_quiet(&mut k, quiet, "a failed lookup hands out nothing");
    k.finish();
}

/// A request that fails hands the kernel nothing, so it stops counting as
/// "in flight" before its error reaches the kernel — not after: with the
/// reply written first, an invalidation decided the moment the caller has
/// its error still found the name in flight and was written (the last
/// step of the test above failed 3 runs in 200, 41 in 200 under load).
#[test]
fn a_failed_request_leaves_no_name_for_an_invalidation_to_drop() {
    let mock = MockVfs::new();
    mock.always_lookup(Script::fail(Code::NotFound));
    mock.always_mkdir(Script::fail(Code::Exists));
    mock.always_rename(Script::fail(Code::NotFound));
    let fs = FuseFs::new(
        Arc::new(mock.clone()),
        FrontendCaps::linux_fuse(false),
        KernelTuning::for_workers(1),
    );
    let entries = fs.kernel_entries().clone();
    let (mut k, notifier) = Kernel::start_fs_notifying(fs, KERNEL_INIT_FLAGS, 0);
    let sink = FuseNotifySink::new(notifier, entries);
    let entry_inval = |parent: Ino, name: &str| Invalidation::Entry {
        parent,
        name: name.into(),
    };
    for i in 0..300 {
        let (a, b) = (format!("a{i}"), format!("b{i}"));
        assert_eq!(
            k.call(op::LOOKUP, 5, &Body::new().cstr(&a)).errno(),
            libc::ENOENT
        );
        sink.invalidate(&[entry_inval(5, &a)]);
        assert_eq!(
            k.call(op::MKDIR, 5, &Body::new().u32(0o755).u32(0o22).cstr(&b))
                .errno(),
            libc::EEXIST
        );
        sink.invalidate(&[entry_inval(5, &b)]);
        assert_eq!(
            k.call(op::RENAME, 5, &Body::new().u64(6).cstr(&a).cstr(&b))
                .errno(),
            libc::ENOENT
        );
        sink.invalidate(&[entry_inval(5, &a), entry_inval(6, &b)]);
    }
    assert_quiet(&mut k, Duration::from_millis(300), "no name was handed out");
    k.finish();
}

#[test]
fn a_request_from_the_kernel_itself_has_no_pid() {
    let (mut k, mock) = plain();
    mock.always_getattr(Script::ok(attr(1, FileKind::Dir)));
    let unique = k.send_as(
        op::GETATTR,
        1,
        (0, 0, 0),
        &Body::new().u32(0).u32(0).u64(0).0,
    );
    let r = k.recv();
    assert_eq!(r.unique, unique);
    let call = mock.last_call().unwrap();
    assert_eq!((call.caller.uid, call.caller.pid), (0, None));
    k.finish();
}

#[test]
fn getattr_passes_the_handle_only_when_the_kernel_sent_one() {
    let (mut k, mock) = plain();
    mock.always_getattr(Script::ok(attr(7, FileKind::File)));
    let r = k.call(op::GETATTR, 7, &Body::new().u32(1).u32(0).u64(55));
    assert_eq!(r.ok().len(), 104, "fuse_attr_out");
    assert_eq!(r.u64_at(0), 3, "attr_valid");
    assert_eq!(wire_attr(&r.body[16..]).mode, modebits::S_IFREG | 0o644);
    assert_eq!(
        mock.last_call().unwrap().args,
        Args::Getattr {
            ino: 7,
            fh: Some(Fh(55))
        }
    );
    k.call(op::GETATTR, 7, &Body::new().u32(0).u32(0).u64(55))
        .ok();
    assert_eq!(
        mock.last_call().unwrap().args,
        Args::Getattr { ino: 7, fh: None }
    );
    k.finish();
}

#[test]
fn setattr_decodes_the_valid_bits_and_the_times() {
    let (mut k, mock) = plain();
    mock.always_setattr(Script::ok(attr(7, FileKind::File)));
    const MODE: u32 = 1;
    const UID: u32 = 2;
    const GID: u32 = 4;
    const SIZE: u32 = 8;
    const ATIME: u32 = 16;
    const MTIME: u32 = 32;
    const FH: u32 = 64;
    const ATIME_NOW: u32 = 128;
    let setattr = |valid: u32| {
        Body::new()
            .u32(valid)
            .u32(0)
            .u64(11) // fh
            .u64(4096) // size
            .u64(0) // lock_owner
            .i64(1_000) // atime
            .i64(2_000) // mtime
            .i64(0) // ctime
            .u32(111) // atimensec
            .u32(222) // mtimensec
            .u32(0)
            .u32(0o640) // mode
            .u32(0)
            .u32(501) // uid
            .u32(502) // gid
            .u32(0)
    };
    k.call(
        op::SETATTR,
        7,
        &setattr(MODE | UID | GID | SIZE | ATIME | MTIME | FH),
    )
    .ok();
    let Args::Setattr { ino, fh, set } = mock.last_call().unwrap().args else {
        panic!("not a setattr");
    };
    assert_eq!((ino, fh), (7, Some(Fh(11))));
    assert_eq!(set.mode, Some(0o640));
    assert_eq!(
        (set.uid, set.gid, set.size),
        (Some(501), Some(502), Some(4096))
    );
    assert_eq!(set.atime, Some(TimeSet::At(1_000_000_000_111)));
    assert_eq!(set.mtime, Some(TimeSet::At(2_000_000_000_222)));
    // Nothing valid, nothing set; "now" is the engine's clock.
    k.call(op::SETATTR, 7, &setattr(0)).ok();
    let Args::Setattr { fh, set, .. } = mock.last_call().unwrap().args else {
        panic!()
    };
    assert_eq!(fh, None);
    assert_eq!(
        (set.mode, set.uid, set.gid, set.size, set.atime, set.mtime),
        (None, None, None, None, None, None)
    );
    // The kernel sets FATTR_ATIME_NOW together with FATTR_ATIME (utimensat's
    // UTIME_NOW).
    k.call(op::SETATTR, 7, &setattr(ATIME | ATIME_NOW | MTIME))
        .ok();
    let Args::Setattr { set, .. } = mock.last_call().unwrap().args else {
        panic!()
    };
    assert_eq!(set.atime, Some(TimeSet::Now));
    assert_eq!(set.mtime, Some(TimeSet::At(2_000_000_000_222)));
    k.finish();
}

#[test]
fn the_namespace_ops_carry_their_names_and_modes() {
    let (mut k, mock) = plain();
    mock.always_mknod(Script::ok(entry(20, FileKind::Fifo)));
    mock.always_mkdir(Script::ok(entry(21, FileKind::Dir)));
    mock.always_symlink(Script::ok(entry(22, FileKind::Symlink)));
    mock.always_link(Script::ok(entry(23, FileKind::File)));
    mock.always_unlink(Script::ok(()));
    mock.always_rmdir(Script::ok(()));
    mock.always_readlink(Script::ok(b"target/path".to_vec()));
    // mknod: the kernel's 32-bit rdev becomes the portable pair.
    let dev = (8u32 << 8) | 1;
    k.call(
        op::MKNOD,
        1,
        &Body::new()
            .u32(modebits::S_IFBLK | 0o660)
            .u32(dev)
            .u32(0o22)
            .u32(0)
            .cstr("sda1"),
    )
    .ok();
    assert_eq!(
        mock.last_call().unwrap().args,
        Args::Mknod {
            parent: 1,
            name: "sda1".into(),
            mode: modebits::S_IFBLK | 0o660,
            rdev: Rdev::new(8, 1)
        }
    );
    k.call(op::MKDIR, 1, &Body::new().u32(0o755).u32(0o22).cstr("d"))
        .ok();
    assert_eq!(
        mock.last_call().unwrap().args,
        Args::Mkdir {
            parent: 1,
            name: "d".into(),
            mode: 0o755
        }
    );
    k.call(op::SYMLINK, 1, &Body::new().cstr("ln").cstr("some/where"))
        .ok();
    assert_eq!(
        mock.last_call().unwrap().args,
        Args::Symlink {
            parent: 1,
            name: "ln".into(),
            target: b"some/where".to_vec()
        }
    );
    k.call(op::LINK, 3, &Body::new().u64(30).cstr("hard")).ok();
    assert_eq!(
        mock.last_call().unwrap().args,
        Args::Link {
            ino: 30,
            new_parent: 3,
            new_name: "hard".into()
        }
    );
    k.call(op::UNLINK, 1, &Body::new().cstr("gone")).ok();
    assert_eq!(
        mock.last_call().unwrap().args,
        Args::Unlink {
            parent: 1,
            name: "gone".into()
        }
    );
    k.call(op::RMDIR, 1, &Body::new().cstr("dir")).ok();
    assert_eq!(
        mock.last_call().unwrap().args,
        Args::Rmdir {
            parent: 1,
            name: "dir".into()
        }
    );
    let r = k.call(op::READLINK, 22, &Body::new());
    assert_eq!(r.ok(), b"target/path");
    // A name that is not UTF-8 reaches the Vfs as the bytes it is.
    k.call(op::UNLINK, 1, &Body::new().bytes(b"caf\xe9").bytes(&[0]))
        .ok();
    let Args::Unlink { name, .. } = mock.last_call().unwrap().args else {
        panic!()
    };
    assert_eq!(name.as_bytes(), b"caf\xe9");
    k.finish();
}

#[test]
fn rename_carries_its_flags_decoded() {
    let (mut k, mock) = plain();
    mock.always_rename(Script::ok(constellation_vfs::Renamed::default()));
    k.call(op::RENAME, 1, &Body::new().u64(2).cstr("a").cstr("b"))
        .ok();
    assert_eq!(
        mock.last_call().unwrap().args,
        Args::Rename {
            parent: 1,
            name: "a".into(),
            new_parent: 2,
            new_name: "b".into(),
            flags: RenameFlags::empty()
        }
    );
    for (raw, want) in [
        (libc::RENAME_NOREPLACE, RenameFlags::NOREPLACE),
        (libc::RENAME_EXCHANGE, RenameFlags::EXCHANGE),
        (
            libc::RENAME_NOREPLACE | libc::RENAME_WHITEOUT,
            RenameFlags::NOREPLACE | RenameFlags::WHITEOUT,
        ),
        (1 << 20, RenameFlags::UNSUPPORTED),
    ] {
        k.call(
            op::RENAME2,
            1,
            &Body::new().u64(2).u32(raw).u32(0).cstr("a").cstr("b"),
        )
        .ok();
        let Args::Rename {
            flags, new_parent, ..
        } = mock.last_call().unwrap().args
        else {
            panic!()
        };
        assert_eq!((flags, new_parent), (want, 2), "raw {raw:#x}");
    }
    k.finish();
}

#[test]
fn open_and_create_decode_the_flag_word() {
    let (mut k, mock) = plain();
    mock.always_open(Script::ok(Opened::new(Fh(77))));
    mock.always_create(Script::ok((entry(50, FileKind::File), Opened::new(Fh(78)))));
    let r = k.call(
        op::OPEN,
        50,
        &Body::new()
            .i32(libc::O_WRONLY | libc::O_APPEND | libc::O_SYNC)
            .u32(0),
    );
    assert_eq!(r.ok().len(), 16, "fuse_open_out");
    assert_eq!(r.u64_at(0), 77, "the handle");
    assert_eq!(r.u32_at(8), 0, "no fopen flags");
    let Args::Open { ino, flags, owner } = mock.last_call().unwrap().args else {
        panic!()
    };
    assert_eq!((ino, owner), (50, OpenOwner::NONE));
    assert_eq!(
        flags,
        OpenFlags::WRITE | OpenFlags::APPEND | OpenFlags::SYNC
    );
    k.call(op::OPEN, 50, &Body::new().i32(libc::O_RDONLY).u32(0))
        .ok();
    let Args::Open { flags, .. } = mock.last_call().unwrap().args else {
        panic!()
    };
    assert_eq!(flags, OpenFlags::READ);
    k.call(op::OPEN, 50, &Body::new().i32(RW | libc::O_TRUNC).u32(0))
        .ok();
    let Args::Open { flags, .. } = mock.last_call().unwrap().args else {
        panic!()
    };
    assert_eq!(flags, OpenFlags::READ | OpenFlags::WRITE | OpenFlags::TRUNC);
    // create: an entry and an open in one reply.
    let r = k.call(
        op::CREATE,
        1,
        &Body::new()
            .i32(RW | libc::O_CREAT | libc::O_EXCL)
            .u32(0o100_644)
            .u32(0o22)
            .u32(0)
            .cstr("new"),
    );
    assert_eq!(r.ok().len(), 128 + 16, "fuse_entry_out + fuse_open_out");
    assert_eq!(r.u64_at(0), 50);
    assert_eq!(r.u64_at(128), 78, "the handle follows the entry");
    assert_eq!(
        mock.last_call().unwrap().args,
        Args::Create {
            parent: 1,
            name: "new".into(),
            mode: 0o100_644,
            flags: OpenFlags::READ | OpenFlags::WRITE | OpenFlags::CREATE | OpenFlags::EXCL,
            owner: OpenOwner::NONE,
        }
    );
    k.finish();
}

#[test]
fn read_write_flush_release_and_fsync_translate() {
    let (mut k, mock) = plain();
    mock.always_read(Script::ok(ReadData::from_vec(b"hello".to_vec())));
    mock.always_write(Script::ok(5));
    mock.always_flush(Script::ok(()));
    mock.always_release(Script::ok(()));
    mock.always_fsync(Script::ok(()));
    let r = k.call(
        op::READ,
        9,
        &Body::new()
            .u64(3)
            .u64(4096)
            .u32(64)
            .u32(0)
            .u64(0)
            .i32(RW)
            .u32(0),
    );
    assert_eq!(r.ok(), b"hello");
    assert_eq!(
        mock.last_call().unwrap().args,
        Args::Read {
            ino: 9,
            fh: Fh(3),
            off: 4096,
            len: 64
        }
    );
    let r = k.call(
        op::WRITE,
        9,
        &Body::new()
            .u64(3)
            .u64(10)
            .u32(5)
            .u32(0)
            .u64(0)
            .i32(libc::O_WRONLY | libc::O_SYNC)
            .u32(0)
            .bytes(b"world"),
    );
    assert_eq!(r.ok().len(), 8, "fuse_write_out");
    assert_eq!(r.u32_at(0), 5);
    assert_eq!(
        mock.last_call().unwrap().args,
        Args::Write {
            ino: 9,
            fh: Fh(3),
            off: 10,
            data: b"world".to_vec(),
            flags: OpenFlags::WRITE | OpenFlags::SYNC
        }
    );
    k.call(op::FLUSH, 9, &Body::new().u64(3).u32(0).u32(0).u64(0xABCD))
        .ok();
    assert_eq!(
        mock.last_call().unwrap().args,
        Args::Flush {
            ino: 9,
            fh: Fh(3),
            owner: LockOwner(0xABCD)
        }
    );
    // The lock owner reaches release only for the flock-unlock flavour.
    k.call(op::RELEASE, 9, &Body::new().u64(3).i32(RW).u32(0).u64(0xEE))
        .ok();
    assert_eq!(
        mock.last_call().unwrap().args,
        Args::Release {
            ino: 9,
            fh: Fh(3),
            flags: OpenFlags::READ | OpenFlags::WRITE,
            owner: None
        }
    );
    k.call(
        op::RELEASE,
        9,
        &Body::new().u64(3).i32(RW).u32(1 << 1).u64(0xEE),
    )
    .ok();
    let Args::Release { owner, .. } = mock.last_call().unwrap().args else {
        panic!()
    };
    assert_eq!(owner, Some(LockOwner(0xEE)));
    for datasync in [0u32, 1] {
        k.call(op::FSYNC, 9, &Body::new().u64(3).u32(datasync).u32(0))
            .ok();
        assert_eq!(
            mock.last_call().unwrap().args,
            Args::Fsync {
                ino: 9,
                fh: Fh(3),
                level: Durability::Configured
            },
            "fsync(2) and fdatasync(2) both ask for what the view is configured for"
        );
    }
    k.finish();
}

/// `fuse_copy_file_range_in`: `fh_in, off_in, nodeid_out, fh_out, off_out,
/// len, flags` (the source's inode is the header's).
fn copy_body(
    fh_in: u64,
    off_in: u64,
    out: u64,
    fh_out: u64,
    off_out: u64,
    len: u64,
    flags: u64,
) -> Body {
    Body::new()
        .u64(fh_in)
        .u64(off_in)
        .u64(out)
        .u64(fh_out)
        .u64(off_out)
        .u64(len)
        .u64(flags)
}

/// `FUSE_COPY_FILE_RANGE` reaches the view as `copy_file_range` (before,
/// fuser's default answered `ENOSYS`, and the kernel copied with a splice
/// that reads the source through its page cache from then on — the
/// engine's `view::copy` module doc). Its answer is a write's.
#[test]
fn copy_file_range_reaches_the_view_and_answers_the_bytes_copied() {
    let (mut k, mock) = plain();
    mock.on_copy_file_range(Script::ok(4096));
    let r = k.call(
        op::COPY_FILE_RANGE,
        9,
        &copy_body(3, 100, 12, 4, 200, 5000, 0),
    );
    assert_eq!(r.ok().len(), 8, "fuse_write_out");
    assert_eq!(r.u32_at(0), 4096);
    assert_eq!(
        mock.last_call().unwrap().args,
        Args::CopyFileRange {
            ino_in: 9,
            fh_in: Fh(3),
            off_in: 100,
            ino_out: 12,
            fh_out: Fh(4),
            off_out: 200,
            len: 5000,
            flags: CopyFlags::empty(),
        }
    );
    // A flag (Linux defines none) reaches the view to refuse.
    mock.on_copy_file_range(Script::Reply(Err(Code::Invalid.into())));
    let r = k.call(op::COPY_FILE_RANGE, 9, &copy_body(3, 0, 12, 4, 0, 1, 1));
    assert_eq!(r.errno(), libc::EINVAL);
    let Args::CopyFileRange { flags, .. } = mock.last_call().unwrap().args else {
        panic!()
    };
    assert_eq!(flags, CopyFlags::UNSUPPORTED);
    // Never the two codes that would make the kernel splice-copy instead.
    for (code, errno) in [
        (Code::NotSupported, libc::EIO),
        (Code::CrossDevice, libc::EIO),
        (Code::NoSpace, libc::ENOSPC),
        (Code::BadFd, libc::EBADF),
        (Code::NotImplemented, libc::ENOSYS),
    ] {
        mock.on_copy_file_range(Script::Reply(Err(code.into())));
        let r = k.call(op::COPY_FILE_RANGE, 9, &copy_body(3, 0, 12, 4, 0, 1, 0));
        assert_eq!(r.errno(), errno, "{code:?}");
    }
    // A count that would not fit the reply is a short one, never wrapped.
    mock.on_copy_file_range(Script::ok(u64::MAX));
    let r = k.call(
        op::COPY_FILE_RANGE,
        9,
        &copy_body(3, 0, 12, 4, 0, u64::MAX, 0),
    );
    assert_eq!(r.u32_at(0), !0xfff_u32, "4 GiB less a page");
    // The 64-bit flavour is not decoded: ENOSYS, after which the kernel
    // sends the op above for good.
    let r = k.call(op::COPY_FILE_RANGE_64, 9, &copy_body(3, 0, 12, 4, 0, 1, 0));
    assert_eq!(r.errno(), libc::ENOSYS);
    k.finish();
}

fn dirent(ino: u64, next: u64, kind: FileKind, name: &str) -> DirEntry {
    DirEntry {
        ino,
        next,
        kind,
        name: name.into(),
        entry: None,
    }
}

/// The dirents in a `READDIR` reply: (ino, off, type, name).
fn parse_dirents(mut b: &[u8]) -> Vec<(u64, u64, u32, String)> {
    let mut out = Vec::new();
    while b.len() >= 24 {
        let ino = u64::from_le_bytes(b[0..8].try_into().unwrap());
        let off = u64::from_le_bytes(b[8..16].try_into().unwrap());
        let namelen = u32::from_le_bytes(b[16..20].try_into().unwrap()) as usize;
        let typ = u32::from_le_bytes(b[20..24].try_into().unwrap());
        let name = String::from_utf8_lossy(&b[24..24 + namelen]).into_owned();
        out.push((ino, off, typ, name));
        b = &b[(24 + namelen).next_multiple_of(8)..];
    }
    out
}

#[test]
fn readdir_encodes_dirents_into_the_kernels_buffer_and_stops_when_it_is_full() {
    let (mut k, mock) = plain();
    let entries: Vec<DirEntry> = std::iter::once(dirent(1, 1, FileKind::Dir, "."))
        .chain([dirent(1, 2, FileKind::Dir, "..")])
        .chain((0..20).map(|i| dirent(100 + i, 3 + i, FileKind::File, &format!("file-{i:02}"))))
        .collect();
    mock.always_readdir(Script::ok(entries));
    // A big buffer: everything.
    let readdir = |off: u64, size: u32| {
        Body::new()
            .u64(4)
            .u64(off)
            .u32(size)
            .u32(0)
            .u64(0)
            .i32(0)
            .u32(0)
    };
    let r = k.call(op::READDIR, 1, &readdir(0, 8192));
    let all = parse_dirents(r.ok());
    assert_eq!(all.len(), 22);
    assert_eq!(all[0], (1, 1, 4, ".".to_string()), "DT_DIR");
    assert_eq!(
        all[2],
        (100, 3, 8, "file-00".to_string()),
        "DT_REG, the resume cookie"
    );
    assert_eq!(
        mock.last_call().unwrap().args,
        Args::Readdir {
            ino: 1,
            fh: Fh(4),
            cookie: 0,
            plus: false
        }
    );
    // A small one: the sink says "full" and the reply stops early, at a
    // whole dirent.
    let r = k.call(op::READDIR, 1, &readdir(0, 128));
    let some = parse_dirents(r.ok());
    assert!(
        !some.is_empty() && some.len() < 22,
        "{} entries in 128 bytes",
        some.len()
    );
    assert!(r.body.len() <= 128);
    assert_eq!(some[..], all[..some.len()], "a prefix of the listing");
    // The cookie is passed through to resume from.
    k.call(op::READDIR, 1, &readdir(17, 8192)).ok();
    assert_eq!(
        mock.last_call().unwrap().args,
        Args::Readdir {
            ino: 1,
            fh: Fh(4),
            cookie: 17,
            plus: false
        }
    );
    k.finish();
}

#[test]
fn statfs_encodes_every_field() {
    let (mut k, mock) = plain();
    mock.always_statfs(Script::ok(StatFs {
        blocks: 1000,
        bfree: 600,
        bavail: 500,
        files: 77,
        ffree: 66,
        bsize: 4096,
        namelen: 255,
        frsize: 4096,
    }));
    let r = k.call(op::STATFS, 1, &Body::new());
    assert_eq!(r.ok().len(), 80);
    let want = [1000u64, 600, 500, 77, 66];
    for (i, w) in want.iter().enumerate() {
        assert_eq!(r.u64_at(i * 8), *w, "field {i}");
    }
    assert_eq!(
        (r.u32_at(40), r.u32_at(44), r.u32_at(48)),
        (4096, 255, 4096)
    );
    k.finish();
}

#[test]
fn xattrs_decode_their_flags_and_follow_the_size_probe_protocol() {
    let (mut k, mock) = plain();
    mock.always_setxattr(Script::ok(()));
    mock.always_getxattr(Script::ok(b"blue".to_vec()));
    mock.always_listxattr(Script::ok(vec![
        XattrNameBuf::from("user.a"),
        XattrNameBuf::from("user.bb"),
    ]));
    mock.always_removexattr(Script::ok(()));
    for (raw, want) in [
        (0, SetXattrFlags::empty()),
        (libc::XATTR_CREATE, SetXattrFlags::CREATE),
        (libc::XATTR_REPLACE, SetXattrFlags::REPLACE),
        (
            libc::XATTR_CREATE | libc::XATTR_REPLACE,
            SetXattrFlags::CREATE | SetXattrFlags::REPLACE,
        ),
        (8, SetXattrFlags::UNSUPPORTED),
    ] {
        k.call(
            op::SETXATTR,
            4,
            &Body::new().u32(3).i32(raw).cstr("user.color").bytes(b"red"),
        )
        .ok();
        assert_eq!(
            mock.last_call().unwrap().args,
            Args::Setxattr {
                ino: 4,
                name: "user.color".into(),
                value: b"red".to_vec(),
                flags: want
            },
            "raw {raw}"
        );
    }
    // getxattr: size 0 probes the length, too small is ERANGE, else data.
    let get = |size: u32| Body::new().u32(size).u32(0).cstr("user.color");
    let r = k.call(op::GETXATTR, 4, &get(0));
    assert_eq!(
        (r.ok().len(), r.u32_at(0)),
        (8, 4),
        "fuse_getxattr_out with the size"
    );
    assert_eq!(k.call(op::GETXATTR, 4, &get(3)).errno(), libc::ERANGE);
    assert_eq!(k.call(op::GETXATTR, 4, &get(4)).ok(), b"blue");
    assert_eq!(k.call(op::GETXATTR, 4, &get(100)).ok(), b"blue");
    assert_eq!(
        mock.last_call().unwrap().args,
        Args::Getxattr {
            ino: 4,
            name: "user.color".into()
        }
    );
    // listxattr: NUL-terminated names, the same probe.
    let list = |size: u32| Body::new().u32(size).u32(0);
    let r = k.call(op::LISTXATTR, 4, &list(0));
    assert_eq!(r.u32_at(0), 15, "6 + 1 + 7 + 1 bytes");
    assert_eq!(k.call(op::LISTXATTR, 4, &list(10)).errno(), libc::ERANGE);
    assert_eq!(
        k.call(op::LISTXATTR, 4, &list(64)).ok(),
        b"user.a\0user.bb\0"
    );
    k.call(op::REMOVEXATTR, 4, &Body::new().cstr("user.color"))
        .ok();
    assert_eq!(
        mock.last_call().unwrap().args,
        Args::Removexattr {
            ino: 4,
            name: "user.color".into()
        }
    );
    k.finish();
}

#[test]
fn fallocate_and_lseek_decode_their_modes_and_refuse_what_the_kernel_never_sends() {
    let (mut k, mock) = plain();
    mock.always_fallocate(Script::ok(()));
    mock.always_seek(Script::ok(4096));
    for (raw, want) in [
        (0, FallocateMode::empty()),
        (libc::FALLOC_FL_KEEP_SIZE, FallocateMode::KEEP_SIZE),
        (
            libc::FALLOC_FL_PUNCH_HOLE | libc::FALLOC_FL_KEEP_SIZE,
            FallocateMode::PUNCH_HOLE | FallocateMode::KEEP_SIZE,
        ),
        (libc::FALLOC_FL_ZERO_RANGE, FallocateMode::ZERO_RANGE),
        (libc::FALLOC_FL_COLLAPSE_RANGE, FallocateMode::UNSUPPORTED),
    ] {
        k.call(
            op::FALLOCATE,
            6,
            &Body::new().u64(2).u64(100).u64(200).i32(raw).u32(0),
        )
        .ok();
        assert_eq!(
            mock.last_call().unwrap().args,
            Args::Fallocate {
                ino: 6,
                fh: Fh(2),
                off: 100,
                len: 200,
                mode: want
            },
            "raw {raw:#x}"
        );
    }
    let r = k.call(
        op::LSEEK,
        6,
        &Body::new().u64(2).i64(10).i32(libc::SEEK_DATA).u32(0),
    );
    assert_eq!((r.ok().len(), r.u64_at(0)), (8, 4096));
    assert_eq!(
        mock.last_call().unwrap().args,
        Args::Seek {
            ino: 6,
            fh: Fh(2),
            off: 10,
            whence: SeekWhence::Data
        }
    );
    k.call(
        op::LSEEK,
        6,
        &Body::new().u64(2).i64(0).i32(libc::SEEK_HOLE).u32(0),
    )
    .ok();
    assert_eq!(
        mock.last_call().unwrap().args,
        Args::Seek {
            ino: 6,
            fh: Fh(2),
            off: 0,
            whence: SeekWhence::Hole
        }
    );
    // Refused by the adapter, never asked of the Vfs.
    let calls = mock.calls().len();
    let r = k.call(
        op::LSEEK,
        6,
        &Body::new().u64(2).i64(-1).i32(libc::SEEK_DATA).u32(0),
    );
    assert_eq!(r.errno(), libc::ENXIO, "a negative offset");
    let r = k.call(op::LSEEK, 6, &Body::new().u64(2).i64(0).i32(99).u32(0));
    assert_eq!(r.errno(), libc::EINVAL, "a whence past SEEK_MAX");
    assert_eq!(mock.calls().len(), calls, "neither reached the Vfs");
    k.finish();
}

#[test]
fn locks_decode_their_types_and_the_blocking_flavour() {
    let (mut k, mock) = started(FrontendCaps::linux_fuse(true));
    mock.always_lock_acquire(Script::ok(()));
    mock.always_lock_release(Script::ok(()));
    let lk = |owner: u64, start: u64, end: u64, typ: i32, pid: u32| {
        Body::new()
            .u64(8)
            .u64(owner)
            .u64(start)
            .u64(end)
            .i32(typ)
            .u32(pid)
            .u32(0)
            .u32(0)
    };
    // F_SETLK / F_SETLKW read and write locks.
    for (opcode, typ, sleep, kind) in [
        (op::SETLK, libc::F_RDLCK, false, LockKind::Read),
        (op::SETLK, libc::F_WRLCK, false, LockKind::Write),
        (op::SETLKW, libc::F_WRLCK, true, LockKind::Write),
        (op::SETLKW, libc::F_RDLCK, true, LockKind::Read),
    ] {
        k.call(opcode, 12, &lk(0x11, 100, 199, typ, 3131)).ok();
        assert_eq!(
            mock.last_call().unwrap().args,
            Args::LockAcquire {
                ino: 12,
                fh: Fh(8),
                lock: LockSpec {
                    owner: LockOwner(0x11),
                    range: LockRange {
                        start: 100,
                        end: 199
                    },
                    kind,
                    pid: 3131
                },
                sleep
            }
        );
    }
    // F_UNLCK is a release, whichever opcode carried it.
    for opcode in [op::SETLK, op::SETLKW] {
        k.call(opcode, 12, &lk(0x11, 100, 199, libc::F_UNLCK, 3131))
            .ok();
        assert_eq!(
            mock.last_call().unwrap().args,
            Args::LockRelease {
                ino: 12,
                fh: Fh(8),
                owner: LockOwner(0x11),
                range: LockRange {
                    start: 100,
                    end: 199
                }
            }
        );
    }
    // A type the kernel never sends is EINVAL and never reaches the Vfs.
    let calls = mock.calls().len();
    assert_eq!(
        k.call(op::SETLK, 12, &lk(1, 0, 1, 7, 1)).errno(),
        libc::EINVAL
    );
    assert_eq!(mock.calls().len(), calls);
    k.finish();
}

#[test]
fn getlk_encodes_a_conflict_and_the_lack_of_one() {
    let (mut k, mock) = started(FrontendCaps::linux_fuse(true));
    mock.on_lock_test(Script::ok(LockStatus::Locked {
        range: LockRange { start: 10, end: 20 },
        kind: LockKind::Write,
        pid: 999,
    }));
    mock.on_lock_test(Script::ok(LockStatus::Locked {
        range: LockRange { start: 0, end: 5 },
        kind: LockKind::Read,
        pid: 0,
    }));
    mock.on_lock_test(Script::ok(LockStatus::Unlocked));
    let lk = |typ: i32| {
        Body::new()
            .u64(8)
            .u64(0x22)
            .u64(0)
            .u64(100)
            .i32(typ)
            .u32(55)
            .u32(0)
            .u32(0)
    };
    let r = k.call(op::GETLK, 12, &lk(libc::F_WRLCK));
    assert_eq!(
        (
            r.ok().len(),
            r.u64_at(0),
            r.u64_at(8),
            r.u32_at(16) as i32,
            r.u32_at(20)
        ),
        (24, 10, 20, libc::F_WRLCK, 999)
    );
    // A write test asks about any lock; a read test about write locks only.
    let Args::LockTest { lock, .. } = mock.last_call().unwrap().args else {
        panic!()
    };
    assert_eq!(
        (lock.kind, lock.owner, lock.pid),
        (LockKind::Write, LockOwner(0x22), 55)
    );
    let r = k.call(op::GETLK, 12, &lk(libc::F_RDLCK));
    assert_eq!(
        (r.u64_at(0), r.u64_at(8), r.u32_at(16) as i32, r.u32_at(20)),
        (0, 5, libc::F_RDLCK, 0)
    );
    let Args::LockTest { lock, .. } = mock.last_call().unwrap().args else {
        panic!()
    };
    assert_eq!(lock.kind, LockKind::Read);
    let r = k.call(op::GETLK, 12, &lk(libc::F_WRLCK));
    assert_eq!(
        (r.u64_at(0), r.u64_at(8), r.u32_at(16) as i32, r.u32_at(20)),
        (0, 0, libc::F_UNLCK, 0)
    );
    k.finish();
}

#[test]
fn every_code_reaches_the_kernel_as_its_linux_errno() {
    let (mut k, mock) = plain();
    for &code in Code::ALL {
        mock.always_getattr(Script::fail(code));
        mock.always_unlink(Script::fail(code));
        mock.always_open(Script::fail(code));
        let r = k.call(op::GETATTR, 1, &Body::new().u32(0).u32(0).u64(0));
        assert_eq!(r.error, -code.to_linux_errno(), "getattr {code:?}");
        assert!(r.body.is_empty());
        assert_eq!(
            k.call(op::UNLINK, 1, &Body::new().cstr("x")).errno(),
            code.to_linux_errno(),
            "unlink {code:?}"
        );
        assert_eq!(
            k.call(op::OPEN, 1, &Body::new().i32(0).u32(0)).errno(),
            code.to_linux_errno(),
            "open {code:?}"
        );
    }
    // Spot checks against the libc names, so the table itself is checked
    // from outside.
    for (code, errno) in [
        (Code::NotFound, libc::ENOENT),
        (Code::Exists, libc::EEXIST),
        (Code::NotEmpty, libc::ENOTEMPTY),
        (Code::Stale, libc::ESTALE),
        (Code::NoData, libc::ENODATA),
        (Code::CrossDevice, libc::EXDEV),
        (Code::NotImplemented, libc::ENOSYS),
        (Code::Intr, libc::EINTR),
    ] {
        mock.always_getattr(Script::fail(code));
        assert_eq!(
            k.call(op::GETATTR, 1, &Body::new().u32(0).u32(0).u64(0))
                .errno(),
            errno
        );
    }
    k.finish();
}

#[test]
fn a_reply_completed_from_another_thread_does_not_hold_up_the_event_loop() {
    let (mut k, mock) = plain();
    mock.on_lookup(Script::Defer {
        after: Duration::from_millis(300),
        result: Ok(entry(70, FileKind::File)),
    });
    mock.always_getattr(Script::ok(attr(1, FileKind::Dir)));
    let slow = k.send(op::LOOKUP, 1, &Body::new().cstr("slow").0);
    let fast = k.send(op::GETATTR, 1, &Body::new().u32(0).u32(0).u64(0).0);
    // The later request is answered first: the loop was free.
    let first = k.recv();
    assert_eq!(first.unique, fast);
    assert_eq!(first.ok().len(), 104);
    let second = k.recv();
    assert_eq!(second.unique, slow);
    assert_eq!(second.u64_at(0), 70);
    assert!(mock.wait_for_completions(2, Duration::from_secs(5)));
    let done = mock.completions();
    let lookup = done.iter().find(|c| c.op == OpKind::Lookup).unwrap();
    let getattr = done.iter().find(|c| c.op == OpKind::Getattr).unwrap();
    assert_eq!(
        getattr.thread.name.as_deref(),
        Some("fuser-0"),
        "inline on the worker"
    );
    assert_eq!(
        lookup.thread.name.as_deref(),
        Some("mock-deferred"),
        "deferred, elsewhere"
    );
    k.finish();
}

#[test]
fn a_responder_dropped_without_completing_is_answered_eio() {
    let (mut k, mock) = plain();
    mock.on_lookup(Script::Drop);
    mock.on_read(Script::Drop);
    let r = k.call(op::LOOKUP, 1, &Body::new().cstr("lost"));
    assert_eq!(
        r.errno(),
        libc::EIO,
        "fuser's reply answers EIO from its Drop"
    );
    assert!(mock.completions().is_empty(), "nothing completed it");
    let r = k.call(
        op::READ,
        9,
        &Body::new().u64(3).u64(0).u32(8).u32(0).u64(0).i32(0).u32(0),
    );
    assert_eq!(r.errno(), libc::EIO);
    // And the session carries on.
    mock.always_getattr(Script::ok(attr(1, FileKind::Dir)));
    k.call(op::GETATTR, 1, &Body::new().u32(0).u32(0).u64(0))
        .ok();
    k.finish();
}

#[test]
fn a_contended_setlkw_is_answered_from_the_view_s_wait_thread_once_released() {
    let mock = MockVfs::reference(FrontendCaps::linux_fuse(true));
    let mut k = Kernel::start(Arc::new(mock.clone()), FrontendCaps::linux_fuse(true), 1);
    // A file, through the adapter.
    let r = k.call(
        op::CREATE,
        ROOT_INO,
        &Body::new()
            .i32(RW | libc::O_CREAT)
            .u32(0o100_644)
            .u32(0)
            .u32(0)
            .cstr("locked"),
    );
    let ino = r.u64_at(0);
    let fh = r.u64_at(128);
    let lk = |owner: u64, typ: i32| {
        Body::new()
            .u64(fh)
            .u64(owner)
            .u64(0)
            .u64(i64::MAX as u64)
            .i32(typ)
            .u32(owner as u32)
            .u32(0)
            .u32(0)
    };
    k.call(op::SETLK, ino, &lk(1, libc::F_WRLCK)).ok();
    assert_eq!(
        k.call(op::SETLK, ino, &lk(2, libc::F_WRLCK)).errno(),
        libc::EAGAIN,
        "F_SETLK does not wait"
    );
    // F_SETLKW parks the request, not the worker.
    let waiter = k.send(op::SETLKW, ino, &lk(2, libc::F_WRLCK).0);
    assert!(
        k.recv_within(Duration::from_millis(200)).is_none(),
        "no answer while the lock is held"
    );
    // The event loop is free meanwhile: a getattr is answered.
    let r = k.call(op::GETATTR, ino, &Body::new().u32(0).u32(0).u64(0));
    assert_eq!(r.ok().len(), 104);
    // Release: the unlock is answered inline, the waiter from its thread.
    let unlock = k.send(op::SETLK, ino, &lk(1, libc::F_UNLCK).0);
    let mut got = [k.recv(), k.recv()];
    got.sort_by_key(|r| r.unique);
    assert_eq!(got[0].unique, waiter);
    assert_eq!(got[1].unique, unlock);
    assert_eq!((got[0].error, got[1].error), (0, 0));
    let wait_done = mock
        .completions()
        .into_iter()
        .rev()
        .find(|c| c.op == OpKind::LockAcquire)
        .unwrap();
    assert_eq!(wait_done.thread.name.as_deref(), Some("ref-lock-wait"));
    k.finish();
}

/// A blocked `F_SETLKW` ends with `EINTR` when the kernel interrupts it,
/// for any signal (a handled `SIGALRM` included: POSIX's lock wait is
/// interruptible, unlike `fsync`'s killable one); the interrupt itself is
/// not answered, and the lock stays with its holder.
#[test]
fn an_interrupt_ends_a_blocked_setlkw_with_eintr() {
    let mock = MockVfs::reference(FrontendCaps::linux_fuse(true));
    let mut k = Kernel::start(Arc::new(mock.clone()), FrontendCaps::linux_fuse(true), 1);
    let r = k.call(
        op::CREATE,
        ROOT_INO,
        &Body::new()
            .i32(RW | libc::O_CREAT)
            .u32(0o100_644)
            .u32(0)
            .u32(0)
            .cstr("locked"),
    );
    let ino = r.u64_at(0);
    let fh = r.u64_at(128);
    let lk = |owner: u64, typ: i32| {
        Body::new()
            .u64(fh)
            .u64(owner)
            .u64(0)
            .u64(i64::MAX as u64)
            .i32(typ)
            .u32(owner as u32)
            .u32(0)
            .u32(0)
    };
    k.call(op::SETLK, ino, &lk(1, libc::F_WRLCK)).ok();
    // A living caller (not the test's dying pid): a handled signal. 4242
    // may be a real thread on this host, but `Kernel::start` installs the
    // stand-in probe for both the fatal and the pending signal check, so
    // its real `/proc` state is never read (and this session is
    // `/dev/fuse`, where only the kernel's interrupt cancels a lock wait).
    let waiter = k.send_as(op::SETLKW, ino, (1000, 100, 4242), &lk(2, libc::F_WRLCK).0);
    assert!(
        k.recv_within(Duration::from_millis(200)).is_none(),
        "no answer while the lock is held"
    );
    k.send(op::INTERRUPT, 0, &Body::new().u64(waiter).0);
    let r = k.recv();
    assert_eq!(r.unique, waiter, "the interrupt itself is not answered");
    assert_eq!(r.errno(), libc::EINTR);
    assert_eq!(
        k.call(op::SETLK, ino, &lk(3, libc::F_WRLCK)).errno(),
        libc::EAGAIN,
        "the holder keeps its lock"
    );
    // Over `/dev/fuse` a caller's signal state alone never ends the wait
    // (another of its threads may take a process-directed signal): even a
    // dying caller's waits for the kernel's interrupt.
    let dying = k.send_as(
        op::SETLKW,
        ino,
        (1000, 100, DYING_PID),
        &lk(4, libc::F_WRLCK).0,
    );
    assert!(
        k.recv_within(Duration::from_millis(500)).is_none(),
        "no interrupt, no answer"
    );
    k.send(op::INTERRUPT, 0, &Body::new().u64(dying).0);
    let r = k.recv();
    assert_eq!(r.unique, dying);
    assert_eq!(r.errno(), libc::EINTR);
    k.finish();
}

/// Plan 43 F-b: on a mount whose locks are the cluster's, a non-blocking
/// `F_SETLK` that has to wait for an owner's grace is answered from the
/// view's thread like a blocking one, not on the worker (the worker, and
/// over a ring the offload thread, serve other requests meanwhile), and a
/// signal ends it with `EINTR`. On a mount without cluster locks the
/// request is answered inline and an interrupt names nothing.
#[test]
fn a_nonblocking_setlk_in_a_grace_is_deferred_and_interruptible_on_a_cluster_lock_mount() {
    let lk = |fh: u64, owner: u64, typ: i32| {
        Body::new()
            .u64(fh)
            .u64(owner)
            .u64(0)
            .u64(i64::MAX as u64)
            .i32(typ)
            .u32(owner as u32)
            .u32(0)
            .u32(0)
    };
    for cluster in [true, false] {
        let mock = MockVfs::reference(FrontendCaps::linux_fuse(cluster));
        let mut k = Kernel::start(Arc::new(mock.clone()), FrontendCaps::linux_fuse(cluster), 1);
        let r = k.call(
            op::CREATE,
            ROOT_INO,
            &Body::new()
                .i32(RW | libc::O_CREAT)
                .u32(0o100_644)
                .u32(0)
                .u32(0)
                .cstr("graced"),
        );
        let (ino, fh) = (r.u64_at(0), r.u64_at(128));
        mock.lock_grace(Some(Duration::from_secs(10)));
        let waiter = k.send_as(
            op::SETLK,
            ino,
            (1000, 100, 4242),
            &lk(fh, 2, libc::F_WRLCK).0,
        );
        assert!(
            k.recv_within(Duration::from_millis(300)).is_none(),
            "waits for the grace"
        );
        // The worker is free meanwhile.
        k.call(op::GETATTR, ino, &Body::new().u32(0).u32(0).u64(0))
            .ok();
        k.send(op::INTERRUPT, 0, &Body::new().u64(waiter).0);
        if cluster {
            let r = k.recv();
            assert_eq!(r.unique, waiter, "the interrupt itself is not answered");
            assert_eq!(r.errno(), libc::EINTR);
            let done = mock
                .completions()
                .into_iter()
                .rev()
                .find(|c| c.op == OpKind::LockAcquire)
                .unwrap();
            assert_eq!(done.thread.name.as_deref(), Some("mock-lock-grace"));
        } else {
            // Not registered as interruptible: the signal changes nothing,
            // as before.
            assert!(
                k.recv_within(Duration::from_millis(300)).is_none(),
                "an interrupt names nothing here"
            );
            mock.lock_grace(None);
        }
        // A short grace ends in the grant, on the same terms.
        if cluster {
            mock.lock_grace(Some(Duration::from_millis(300)));
            let waiter = k.send_as(
                op::SETLK,
                ino,
                (1000, 100, 4242),
                &lk(fh, 3, libc::F_WRLCK).0,
            );
            let r = k.recv();
            assert_eq!(r.unique, waiter);
            assert_eq!(r.errno(), 0, "granted once the grace is over");
        }
        k.finish();
    }
}

#[test]
fn forget_needs_no_reply_and_unknown_opcodes_are_refused_not_fatal() {
    let (mut k, mock) = plain();
    mock.always_getattr(Script::ok(attr(1, FileKind::Dir)));
    // FORGET has no reply: the next reply belongs to the next request.
    k.send(op::FORGET, 5, &Body::new().u64(1).0);
    let r = k.call(op::GETATTR, 1, &Body::new().u32(0).u32(0).u64(0));
    r.ok();
    // OPENDIR of a view that keeps no stream (the trait's default)
    // answers handle 0.
    let r = k.call(op::OPENDIR, 1, &Body::new().i32(0).u32(0));
    assert_eq!(r.error, 0);
    // An opcode nobody implements: ENOSYS, and the session lives.
    let unique = k.send(9999, 1, &[]);
    let r = k.recv();
    assert_eq!(r.unique, unique);
    assert_eq!(r.errno(), libc::ENOSYS);
    k.call(op::GETATTR, 1, &Body::new().u32(0).u32(0).u64(0))
        .ok();
    k.finish();
}

// ------------------------------------------- the kernel's lookup counts

/// `FUSE_FORGET` of `n` lookups of `ino` (no reply).
fn forget(k: &mut Kernel, ino: u64, n: u64) {
    k.send(op::FORGET, ino, &Body::new().u64(n).0);
}

/// `FUSE_BATCH_FORGET` (`fuse_batch_forget_in`, then one `fuse_forget_one`
/// per node; no reply).
fn batch_forget(k: &mut Kernel, nodes: &[(u64, u64)]) {
    let mut body = Body::new().u32(nodes.len() as u32).u32(0);
    for &(ino, n) in nodes {
        body = body.u64(ino).u64(n);
    }
    k.send(op::BATCH_FORGET, 0, &body.0);
}

/// A request answered after every forget sent before it: one worker
/// serves the socket in order.
fn barrier(k: &mut Kernel) {
    k.call(op::GETATTR, ROOT_INO, &Body::new().u32(0).u32(0).u64(0))
        .ok();
}

/// A session over `mock` whose lookup counts the test can read.
fn counting(mock: &MockVfs) -> (Kernel, Arc<constellation_frontend_fuse::KernelRefs>) {
    let fs = FuseFs::new(
        Arc::new(mock.clone()),
        constellation_frontend_fuse::caps(false),
        KernelTuning::for_workers(1),
    );
    let refs = fs.kernel_refs().clone();
    (Kernel::start_fs(fs, KERNEL_INIT_FLAGS, 0), refs)
}

/// Plan 40 R2: a `FORGET` reaches the view only when it gives back the
/// kernel's last lookup of the inode (or is the root's). On the previous
/// main the first partial `FORGET` already did.
#[test]
fn only_the_last_forget_of_an_inode_reaches_the_view() {
    let mock = MockVfs::new();
    mock.always_getattr(Script::ok(attr(ROOT_INO, FileKind::Dir)));
    mock.always_lookup(Script::ok(entry(42, FileKind::File)));
    let (mut k, refs) = counting(&mock);
    k.call(op::LOOKUP, ROOT_INO, &Body::new().cstr("a")).ok();
    k.call(op::LOOKUP, ROOT_INO, &Body::new().cstr("b")).ok();
    assert_eq!(refs.count(42), 2, "each entry reply is a lookup");
    forget(&mut k, 42, 1);
    barrier(&mut k);
    assert_eq!(mock.forgets(), Vec::<Ino>::new(), "a partial forget");
    assert_eq!(refs.count(42), 1);
    forget(&mut k, 42, 1);
    barrier(&mut k);
    assert_eq!(mock.forgets(), vec![42], "the last lookup given back");
    assert!(refs.is_empty());
    // A node id never counted is a lost count: kept from the view (a
    // bounded leak), unless it is the root, whose reference comes from the
    // mount.
    forget(&mut k, 77, 3);
    barrier(&mut k);
    assert_eq!(mock.forgets(), vec![42], "an unknown inode is kept");
    forget(&mut k, ROOT_INO, 1);
    barrier(&mut k);
    assert_eq!(mock.forgets(), vec![42, ROOT_INO]);
    assert_eq!(refs.forgets_unknown(), 2);
    // More given back than was counted: lookups were missed, the kernel
    // may hold more, the view is not told.
    k.call(op::LOOKUP, ROOT_INO, &Body::new().cstr("a")).ok();
    forget(&mut k, 42, 2);
    barrier(&mut k);
    assert_eq!(mock.forgets(), vec![42, ROOT_INO]);
    assert_eq!(refs.forgets_underflow(), 1);
    assert!(refs.is_empty());
    // An error reply hands the kernel no node id, and counts nothing.
    mock.always_lookup(Script::fail(Code::NotFound));
    let r = k.call(op::LOOKUP, ROOT_INO, &Body::new().cstr("c"));
    assert_eq!(r.errno(), libc::ENOENT);
    assert!(refs.is_empty());
    k.finish();
}

/// `FUSE_BATCH_FORGET` (opcode 42: what the kernel sends with more than
/// one forget queued) follows the same rule node by node, and every reply
/// that hands out a node id counts: `MKNOD`, `MKDIR`, `SYMLINK`, `LINK`,
/// `CREATE`, `LOOKUP`.
#[test]
fn a_batch_forget_gives_back_each_nodes_lookups() {
    let mock = MockVfs::new();
    mock.always_getattr(Script::ok(attr(ROOT_INO, FileKind::Dir)));
    mock.always_mknod(Script::ok(entry(20, FileKind::Fifo)));
    mock.always_mkdir(Script::ok(entry(21, FileKind::Dir)));
    mock.always_symlink(Script::ok(entry(22, FileKind::Symlink)));
    mock.always_link(Script::ok(entry(23, FileKind::File)));
    mock.always_create(Script::ok((entry(50, FileKind::File), Opened::new(Fh(78)))));
    mock.always_lookup(Script::ok(entry(20, FileKind::Fifo)));
    let (mut k, refs) = counting(&mock);
    k.call(
        op::MKNOD,
        ROOT_INO,
        &Body::new()
            .u32(modebits::S_IFIFO | 0o644)
            .u32(0)
            .u32(0)
            .u32(0)
            .cstr("p"),
    )
    .ok();
    k.call(
        op::MKDIR,
        ROOT_INO,
        &Body::new().u32(0o755).u32(0).cstr("d"),
    )
    .ok();
    k.call(op::SYMLINK, ROOT_INO, &Body::new().cstr("l").cstr("t"))
        .ok();
    k.call(op::LINK, ROOT_INO, &Body::new().u64(23).cstr("h"))
        .ok();
    k.call(
        op::CREATE,
        ROOT_INO,
        &Body::new()
            .i32(RW | libc::O_CREAT)
            .u32(0o100_644)
            .u32(0)
            .u32(0)
            .cstr("f"),
    )
    .ok();
    k.call(op::LOOKUP, ROOT_INO, &Body::new().cstr("p")).ok();
    for (ino, n) in [(20, 2), (21, 1), (22, 1), (23, 1), (50, 1)] {
        assert_eq!(refs.count(ino), n, "inode {ino}");
    }
    batch_forget(
        &mut k,
        &[(20, 1), (21, 1), (22, 1), (23, 1), (50, 1), (99, 2)],
    );
    barrier(&mut k);
    // 99 was never counted: kept from the view.
    assert_eq!(mock.forgets(), vec![21, 22, 23, 50]);
    assert_eq!(refs.count(20), 1, "the fifo is still looked up once");
    assert_eq!(
        (
            refs.forgets_final(),
            refs.forgets_partial(),
            refs.forgets_unknown()
        ),
        (4, 1, 1)
    );
    batch_forget(&mut k, &[(20, 1)]);
    barrier(&mut k);
    assert_eq!(mock.forgets(), vec![21, 22, 23, 50, 20]);
    assert!(refs.is_empty());
    k.finish();
}

/// The race plan 40 §4.4 closes, as the kernel produces it, against the
/// reference filesystem (which, like the engine's view, keeps an inode its
/// kernel unlinked for the kernel's references until `forget`).
///
/// The kernel holds inode Y under the name `m` (and an `O_PATH`
/// descriptor of it) and X under `n`; another node renames `m` over `n`.
/// The kernel revalidates `n`: its `LOOKUP` answers Y, not the dentry's
/// X, so the kernel queues `FORGET(Y, 1)` for that answer
/// (`fuse_dentry_revalidate`) and looks `n` up afresh. Then `rm n`
/// removes Y's last name. The queued `FORGET` is read only now (another
/// worker: the kernel dequeues forgets beside other requests). Y is
/// still the kernel's, through `m`'s dentry and the descriptor: its
/// `fstat` must answer `nlink` 0, as on a local filesystem. On the
/// previous main the late `FORGET` reached the view, which let the orphan
/// go: `ESTALE`/`ENOENT`.
#[test]
fn a_late_partial_forget_leaves_the_orphan_the_kernel_still_references() {
    use constellation_vfs::{Blocking, Caller, Name, OpCtx};
    let mock = MockVfs::reference(constellation_frontend_fuse::caps(false));
    let (mut k, refs) = counting(&mock);
    let node = |k: &mut Kernel, name: &str| {
        k.call(
            op::MKNOD,
            ROOT_INO,
            &Body::new()
                .u32(modebits::S_IFREG | 0o644)
                .u32(0)
                .u32(0)
                .u32(0)
                .cstr(name),
        )
        .u64_at(0)
    };
    let x = node(&mut k, "n");
    let y = node(&mut k, "m");
    // Another node (a second view of the same filesystem) renames m over n.
    let elsewhere = mock.view_of("/", false).unwrap();
    let caller = Caller::new(0, 0, None);
    Blocking::run(|r| {
        elsewhere.rename(
            &OpCtx::new(OpKind::Rename, &caller),
            ROOT_INO,
            Name::new("m"),
            ROOT_INO,
            Name::new("n"),
            RenameFlags::empty(),
            r,
        )
    })
    .unwrap();
    // The revalidation of n, and the fresh lookup that follows it.
    let lookup_n = |k: &mut Kernel| {
        k.call(op::LOOKUP, ROOT_INO, &Body::new().cstr("n"))
            .u64_at(0)
    };
    assert_eq!(lookup_n(&mut k), y, "n now names Y, not X ({x})");
    assert_eq!(lookup_n(&mut k), y);
    // rm n: the last name of Y.
    k.call(op::UNLINK, ROOT_INO, &Body::new().cstr("n")).ok();
    // The revalidation's FORGET, read after the unlink.
    forget(&mut k, y, 1);
    let r = k.call(op::GETATTR, y, &Body::new().u32(0).u32(0).u64(0));
    assert_eq!(
        r.error,
        0,
        "fstat of the descriptor answered errno {}: the orphan was reaped on a partial forget",
        r.errno()
    );
    let a = wire_attr(&r.body[16..]);
    assert_eq!((a.ino, a.nlink), (y, 0));
    assert_eq!(refs.count(y), 2);
    assert_eq!(refs.forgets_partial(), 1);
    // The kernel evicts Y (the descriptor closed, m's dentry dropped): its
    // last FORGET gives back both lookups, and the orphan goes.
    forget(&mut k, y, 2);
    let r = k.call(op::GETATTR, y, &Body::new().u32(0).u32(0).u64(0));
    assert!(
        [libc::ENOENT, libc::ESTALE].contains(&r.errno()),
        "after the last forget: errno {}",
        r.errno()
    );
    assert_eq!(refs.count(y), 0);
    k.finish();
}

/// Plan 39 §3.6: `fsyncdir` is the view's `fsync` barrier on the directory
/// (before, fuser's default answered `ENOSYS` and the kernel stopped
/// asking).
#[test]
fn fsyncdir_is_the_fsync_barrier_on_the_directory() {
    let (mut k, mock) = plain();
    mock.always_fsync(Script::ok(()));
    for datasync in [0u32, 1] {
        let r = k.call(op::FSYNCDIR, 5, &Body::new().u64(0).u32(datasync).u32(0));
        assert_eq!(r.error, 0);
        assert_eq!(
            mock.last_call().unwrap().args,
            Args::Fsync {
                ino: 5,
                fh: Fh(0),
                level: Durability::Configured
            }
        );
    }
    k.finish();
}

/// Plan 40 §4.9: `OPENDIR` hands the view's stream id to the kernel, with
/// no open flags (no `FOPEN_CACHE_DIR`), and `READDIR`, `FSYNCDIR` and
/// `RELEASEDIR` carry it back; every opened stream is released once.
#[test]
fn opendir_hands_the_views_stream_id_and_the_kernel_brings_it_back() {
    let (mut k, mock) = plain();
    let stream = Fh((1 << 62) | 9);
    mock.on_opendir(Script::ok(stream));
    mock.always_readdir(Script::ok(Vec::new()));
    mock.always_fsync(Script::ok(()));
    let r = k.call(op::OPENDIR, 5, &Body::new().i32(0).u32(0));
    let out = r.ok();
    assert_eq!(out.len(), 16, "fuse_open_out");
    assert_eq!(r.u64_at(0), stream.0, "the view's stream id");
    assert_eq!(r.u32_at(8), 0, "no open flags: the kernel caches nothing");
    // The kernel's READDIR (fh first), FSYNCDIR and RELEASEDIR.
    k.call(
        op::READDIR,
        5,
        &Body::new()
            .u64(stream.0)
            .u64(0)
            .u32(4096)
            .u32(0)
            .u64(0)
            .i32(0)
            .u32(0),
    )
    .ok();
    assert_eq!(
        mock.last_call().unwrap().args,
        Args::Readdir {
            ino: 5,
            fh: stream,
            cookie: 0,
            plus: false
        }
    );
    k.call(op::FSYNCDIR, 5, &Body::new().u64(stream.0).u32(0).u32(0))
        .ok();
    assert_eq!(
        mock.last_call().unwrap().args,
        Args::Fsync {
            ino: 5,
            fh: stream,
            level: Durability::Configured
        }
    );
    k.call(
        op::RELEASEDIR,
        5,
        &Body::new().u64(stream.0).u32(0).u32(0).u64(0),
    )
    .ok();
    assert_eq!(
        mock.last_call().unwrap().args,
        Args::Releasedir { ino: 5, fh: stream }
    );
    assert_eq!(
        mock.dir_streams(),
        vec![
            constellation_vfs::mock::DirStream::Opened { ino: 5, fh: stream },
            constellation_vfs::mock::DirStream::Released { ino: 5, fh: stream },
        ]
    );
    k.finish();
}

/// A caller thread the test's fatal-signal probe reports dying.
const DYING_PID: u32 = 6666;

/// Plan 39 §3.3: `FUSE_INTERRUPT` reaches the adapter (vendored fuser's
/// `interrupt` patch) and is never answered. It cancels the `fsync` it
/// names only when the caller is dying (killable, not interruptible) —
/// here one it overtook, the race the adapter remembers early interrupts
/// for. A living caller's interrupt (a handled signal) cancels nothing,
/// and neither does an interrupt for another request.
#[test]
fn an_interrupt_cancels_a_dying_callers_fsync_and_is_not_answered() {
    let (mut k, mock) = plain();
    mock.always_fsync(Script::With(std::sync::Arc::new(|call| {
        if call.cancelled {
            Err(constellation_vfs::VfsError::new(Code::Intr))
        } else {
            Ok(())
        }
    })));
    // The interrupt takes one unique; the fsync it names takes the next.
    let named = k.next_unique + 1;
    k.send(op::INTERRUPT, 0, &Body::new().u64(named).0);
    let fsync = k.send_as(
        op::FSYNC,
        9,
        (1000, 100, DYING_PID),
        &Body::new().u64(3).u32(0).u32(0).0,
    );
    assert_eq!(fsync, named);
    let r = k.recv();
    assert_eq!(r.unique, fsync, "the interrupt itself is not answered");
    assert_eq!(r.errno(), libc::EINTR);
    assert!(mock.last_call().unwrap().cancelled);
    // The same race for a caller that lives: it keeps its fsync.
    let named = k.next_unique + 1;
    k.send(op::INTERRUPT, 0, &Body::new().u64(named).0);
    let r = k.call(op::FSYNC, 9, &Body::new().u64(3).u32(0).u32(0));
    assert_eq!(r.unique, named);
    assert_eq!(r.error, 0);
    assert!(!mock.last_call().unwrap().cancelled);
    // An interrupt naming a request that never comes cancels nothing.
    k.send(op::INTERRUPT, 0, &Body::new().u64(1_000_000).0);
    let r = k.call(op::FSYNC, 9, &Body::new().u64(3).u32(0).u32(0));
    assert_eq!(r.error, 0);
    assert!(!mock.last_call().unwrap().cancelled);
    k.finish();
}

/// Plan 39 §3.3: an `O_SYNC`/`O_DSYNC` write waits like an `fsync`, so it
/// honours its dying caller's interrupt the same way; a plain write never
/// registers, and a living caller's interrupt cancels nothing.
#[test]
fn an_o_sync_write_is_killable_like_an_fsync() {
    let (mut k, mock) = plain();
    mock.always_write(Script::ok(5));
    let write = |flags: i32| {
        Body::new()
            .u64(3)
            .u64(0)
            .u32(5)
            .u32(0)
            .u64(0)
            .i32(flags)
            .u32(0)
            .bytes(b"hello")
            .0
    };
    for (flags, pid, cancelled) in [
        (libc::O_WRONLY | libc::O_SYNC, DYING_PID, true),
        (libc::O_WRONLY | libc::O_DSYNC, DYING_PID, true),
        (libc::O_WRONLY | libc::O_SYNC, 4242, false),
        (libc::O_WRONLY, DYING_PID, false),
    ] {
        let named = k.next_unique + 1;
        k.send(op::INTERRUPT, 0, &Body::new().u64(named).0);
        let unique = k.send_as(op::WRITE, 9, (1000, 100, pid), &write(flags));
        assert_eq!(unique, named);
        let r = k.recv();
        assert_eq!(r.unique, unique);
        assert_eq!(r.error, 0);
        assert_eq!(
            mock.last_call().unwrap().cancelled,
            cancelled,
            "flags {flags:#o} from {pid}"
        );
    }
    k.finish();
}

// ------------------------------------------------------- passthrough (Z3b)

/// The backing-id ioctls, faked: a socket pair standing in for
/// `/dev/fuse` has none. Records every registration and close.
#[derive(Default)]
struct FakeBacking {
    opened: std::sync::Mutex<Vec<u32>>,
    closed: std::sync::Mutex<Vec<u32>>,
    fail: std::sync::atomic::AtomicBool,
}

/// A foreign trait on a local type (an `Arc` is not one).
struct FakeOps(Arc<FakeBacking>);

impl constellation_frontend_fuse::passthrough::BackingOps for FakeOps {
    fn open(
        &self,
        _dev: Option<std::os::fd::BorrowedFd<'_>>,
        _fd: std::os::fd::BorrowedFd<'_>,
    ) -> std::io::Result<u32> {
        if self.0.fail.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(std::io::Error::from_raw_os_error(libc::EPERM));
        }
        let mut opened = self.0.opened.lock().unwrap();
        let id = 40 + opened.len() as u32;
        opened.push(id);
        Ok(id)
    }

    fn close(&self, _dev: Option<std::os::fd::BorrowedFd<'_>>, id: u32) -> std::io::Result<()> {
        self.0.closed.lock().unwrap().push(id);
        Ok(())
    }
}

const FUSE_INIT_EXT: u32 = 1 << 30;
/// `FUSE_PASSTHROUGH` is bit 37: bit 5 of `flags2`.
const FLAGS2_PASSTHROUGH: u32 = 1 << (37 - 32);
const FOPEN_DIRECT_IO: u32 = 1 << 0;
const FOPEN_PASSTHROUGH: u32 = 1 << 7;

fn passthrough_kernel(offer: bool) -> (Kernel, MockVfs, Arc<FakeBacking>) {
    let mock = MockVfs::new();
    let fake = Arc::new(FakeBacking::default());
    let fs = FuseFs::new(
        Arc::new(mock.clone()),
        FrontendCaps::linux_fuse(false),
        KernelTuning::for_workers(1),
    )
    .with_passthrough_ops(Box::new(FakeOps(fake.clone())));
    let flags2 = if offer { FLAGS2_PASSTHROUGH } else { 0 };
    let k = Kernel::start_fs(fs, KERNEL_INIT_FLAGS | FUSE_INIT_EXT, flags2);
    (k, mock, fake)
}

fn backing(byte: u8) -> constellation_vfs::PassthroughChunk {
    constellation_vfs::PassthroughChunk {
        fd: Arc::new(std::fs::File::open("/dev/null").unwrap()),
        len: 1,
        hash: [byte; 32],
    }
}

fn opened_with(fh: u64, b: Option<constellation_vfs::PassthroughChunk>) -> Opened {
    Opened {
        cache: None,
        fh: Fh(fh),
        backing: b,
        zero_copy: false,
    }
}

/// `fuse_open_out`: `(fh, open_flags, backing_id)`.
fn open_out(r: &Reply) -> (u64, u32, u32) {
    assert_eq!(r.ok().len(), 16, "fuse_open_out");
    (r.u64_at(0), r.u32_at(8), r.u32_at(12))
}

#[test]
fn passthrough_is_negotiated_only_when_the_kernel_offers_it() {
    // Offered: `FUSE_PASSTHROUGH` agreed and `max_stack_depth` 1 — what
    // turns it on in the kernel (`fuse_init_out.max_stack_depth`, offset
    // 36; `flags2` at 32).
    let (k, mock, _) = passthrough_kernel(true);
    assert_ne!(k.init.u32_at(32) & FLAGS2_PASSTHROUGH, 0, "agreed");
    assert_eq!(k.init.u32_at(36), 1, "max_stack_depth");
    let _ = mock;
    k.finish();
    // Not offered: neither, and no backing is ever registered.
    let (mut k, mock, fake) = passthrough_kernel(false);
    assert_eq!(k.init.u32_at(32) & FLAGS2_PASSTHROUGH, 0);
    assert_eq!(k.init.u32_at(36), 0, "max_stack_depth stays 0");
    mock.always_open(Script::ok(opened_with(9, Some(backing(1)))));
    let r = k.call(op::OPEN, 9, &Body::new().i32(libc::O_RDONLY).u32(0));
    assert_eq!(open_out(&r), (9, 0, 0), "the backing is ignored");
    assert!(fake.opened.lock().unwrap().is_empty());
    k.finish();
}

#[test]
fn an_opened_backing_becomes_a_passthrough_reply_and_is_closed_once() {
    let (mut k, mock, fake) = passthrough_kernel(true);
    mock.always_release(Script::ok(()));
    mock.always_open(Script::ok(opened_with(9, Some(backing(1)))));
    let ro = Body::new().i32(libc::O_RDONLY).u32(0);
    let r = k.call(op::OPEN, 9, &ro);
    assert_eq!(
        open_out(&r),
        (9, FOPEN_PASSTHROUGH, 40),
        "passthrough on id 40"
    );
    // A second open of the same chunk reuses the id: the kernel refuses a
    // different backing for an inode already in passthrough mode.
    let r = k.call(op::OPEN, 9, &ro);
    assert_eq!(open_out(&r), (9, FOPEN_PASSTHROUGH, 40));
    assert_eq!(*fake.opened.lock().unwrap(), vec![40], "registered once");
    // A write-only open of it: same backing, served by the daemon.
    mock.always_open(Script::ok(opened_with(9, None)));
    let r = k.call(op::OPEN, 9, &Body::new().i32(libc::O_WRONLY).u32(0));
    assert_eq!(open_out(&r), (9, FOPEN_PASSTHROUGH | FOPEN_DIRECT_IO, 40));
    // A read-write open the view refuses itself (a frozen view's EROFS,
    // ENOENT, EACCES): the view's errno, not ETXTBSY (review 38-z3b
    // must-fix 2).
    for code in [Code::ReadOnly, Code::NotFound, Code::Access] {
        mock.always_open(Script::fail(code));
        let r = k.call(op::OPEN, 9, &Body::new().i32(RW).u32(0));
        assert_eq!(r.errno(), code.to_linux_errno(), "{code:?}");
    }
    // A read-write open the view accepts: ETXTBSY, and the view's handle
    // is released again at once.
    mock.always_open(Script::ok(opened_with(9, None)));
    let releases = mock.calls_of(OpKind::Release).len();
    let r = k.call(op::OPEN, 9, &Body::new().i32(RW).u32(0));
    assert_eq!(r.errno(), libc::ETXTBSY);
    assert_eq!(mock.calls_of(OpKind::Release).len(), releases + 1);
    assert!(fake.closed.lock().unwrap().is_empty(), "the backing stays");
    // Three releases close the id exactly once, at the last.
    let release = Body::new().u64(9).i32(libc::O_RDONLY).u32(0).u64(0);
    for left in [2, 1] {
        k.call(op::RELEASE, 9, &release).ok();
        assert!(fake.closed.lock().unwrap().is_empty(), "{left} still open");
    }
    k.call(op::RELEASE, 9, &release).ok();
    assert_eq!(*fake.closed.lock().unwrap(), vec![40]);
    // The view saw every release (its pins go there): the three, and the
    // refused open's.
    assert_eq!(mock.calls_of(OpKind::Release).len(), 4);
    // Nothing open: the read-write open goes through now.
    mock.always_open(Script::ok(opened_with(9, None)));
    let r = k.call(op::OPEN, 9, &Body::new().i32(RW).u32(0));
    assert_eq!(open_out(&r), (9, 0, 0));
    k.finish();
}

/// The kernel sends `RELEASE` after `close` returned, so a read-write open
/// can arrive first, even at the only dispatch thread: it waits, and is
/// answered by the release. A handle that stays open still refuses it,
/// after the bound.
#[test]
fn a_read_write_open_waits_for_a_release_still_in_flight() {
    let (mut k, mock, fake) = passthrough_kernel(true);
    mock.always_release(Script::ok(()));
    let ro = Body::new().i32(libc::O_RDONLY).u32(0);
    let rw = Body::new().i32(RW).u32(0);
    let release = Body::new().u64(9).i32(libc::O_RDONLY).u32(0).u64(0);
    for many in [1usize, 64] {
        mock.always_open(Script::ok(opened_with(9, Some(backing(1)))));
        k.call(op::OPEN, 9, &ro).ok();
        mock.always_open(Script::ok(opened_with(9, None)));
        let mut opens: Vec<u64> = (0..many).map(|_| k.send(op::OPEN, 9, &rw.0)).collect();
        assert!(
            k.recv_within(Duration::from_millis(20)).is_none(),
            "answered before the release"
        );
        opens.push(k.send(op::RELEASE, 9, &release.0));
        let mut handles = 0;
        for _ in 0..opens.len() {
            let r = k.recv();
            assert_eq!(r.error, 0, "{many} opens");
            if !r.ok().is_empty() {
                assert_eq!(open_out(&r), (9, 0, 0));
                handles += 1;
            }
        }
        assert_eq!(handles, many);
        for _ in 0..many {
            k.call(op::RELEASE, 9, &release).ok();
        }
    }
    assert_eq!(*fake.closed.lock().unwrap(), *fake.opened.lock().unwrap());
    mock.always_open(Script::ok(opened_with(9, Some(backing(1)))));
    k.call(op::OPEN, 9, &ro).ok();
    mock.always_open(Script::ok(opened_with(9, None)));
    for _ in 0..2 {
        let asked = std::time::Instant::now();
        let r = k.call(op::OPEN, 9, &rw);
        assert_eq!(r.errno(), libc::ETXTBSY);
        assert!(asked.elapsed() >= constellation_frontend_fuse::RDWR_RELEASE_WAIT);
    }
    k.call(op::RELEASE, 9, &release).ok();
    k.finish();
}

#[test]
fn an_ordinary_handle_or_a_failed_registration_falls_back_to_a_plain_open() {
    let (mut k, mock, fake) = passthrough_kernel(true);
    mock.always_release(Script::ok(()));
    // An ordinary handle open on the inode: the kernel would refuse a
    // passthrough open (ETXTBSY, EIO to the opener), so it is plain.
    mock.always_open(Script::ok(opened_with(5, None)));
    k.call(op::OPEN, 5, &Body::new().i32(RW).u32(0)).ok();
    mock.always_open(Script::ok(opened_with(5, Some(backing(1)))));
    let r = k.call(op::OPEN, 5, &Body::new().i32(libc::O_RDONLY).u32(0));
    assert_eq!(open_out(&r), (5, 0, 0));
    assert!(fake.opened.lock().unwrap().is_empty());
    // The registration fails (EPERM: no CAP_SYS_ADMIN where it counts):
    // plain, and nothing to close.
    fake.fail.store(true, std::sync::atomic::Ordering::SeqCst);
    mock.always_open(Script::ok(opened_with(6, Some(backing(2)))));
    let r = k.call(op::OPEN, 6, &Body::new().i32(libc::O_RDONLY).u32(0));
    assert_eq!(open_out(&r), (6, 0, 0));
    k.call(op::RELEASE, 6, &Body::new().u64(6).i32(0).u32(0).u64(0))
        .ok();
    assert!(fake.closed.lock().unwrap().is_empty());
    k.finish();
}

/// Plan 39's handle bookkeeping and this chunk's backing ids, together:
/// every passthrough open is the view's own handle, an `fsync` on one
/// reaches the view with that handle (the kernel sends it to the daemon
/// even in passthrough mode), every release — the refused read-write
/// open's included — hands the view back the handle it was opened with,
/// and the backing id is closed exactly once, at the inode's last
/// passthrough release.
#[test]
fn a_passthrough_handle_fsyncs_and_releases_its_own_handle_and_the_id_once() {
    let (mut k, mock, fake) = passthrough_kernel(true);
    mock.always_release(Script::ok(()));
    mock.always_fsync(Script::ok(()));
    mock.on_open(Script::ok(opened_with(11, Some(backing(3)))));
    mock.on_open(Script::ok(opened_with(12, Some(backing(3)))));
    mock.on_open(Script::ok(opened_with(13, None)));
    let ro = Body::new().i32(libc::O_RDONLY).u32(0);
    let r = k.call(op::OPEN, 7, &ro);
    assert_eq!(open_out(&r), (11, FOPEN_PASSTHROUGH, 40));
    let r = k.call(op::OPEN, 7, &ro);
    assert_eq!(open_out(&r), (12, FOPEN_PASSTHROUGH, 40));
    // A read-write open the view accepted with handle 13: ETXTBSY, and
    // handle 13 goes back to the view.
    let r = k.call(op::OPEN, 7, &Body::new().i32(RW).u32(0));
    assert_eq!(r.errno(), libc::ETXTBSY);
    assert_eq!(
        mock.last_call().unwrap().args,
        Args::Release {
            ino: 7,
            fh: Fh(13),
            flags: OpenFlags::READ | OpenFlags::WRITE,
            owner: None,
        }
    );
    // fsync and fdatasync on the first handle: the view's barrier on it.
    for datasync in [0u32, 1] {
        let r = k.call(op::FSYNC, 7, &Body::new().u64(11).u32(datasync).u32(0));
        assert_eq!(r.error, 0);
        assert_eq!(
            mock.last_call().unwrap().args,
            Args::Fsync {
                ino: 7,
                fh: Fh(11),
                level: Durability::Configured
            }
        );
    }
    assert!(
        fake.closed.lock().unwrap().is_empty(),
        "fsync closes nothing"
    );
    let release = |fh: u64| Body::new().u64(fh).i32(libc::O_RDONLY).u32(0).u64(0);
    k.call(op::RELEASE, 7, &release(11)).ok();
    assert!(
        fake.closed.lock().unwrap().is_empty(),
        "handle 12 still open"
    );
    k.call(op::RELEASE, 7, &release(12)).ok();
    assert_eq!(*fake.closed.lock().unwrap(), vec![40], "closed once");
    // Each handle went back to the view once, with its own number.
    let released: Vec<Fh> = mock
        .calls_of(OpKind::Release)
        .into_iter()
        .map(|c| match c.args {
            Args::Release { fh, .. } => fh,
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(released, vec![Fh(13), Fh(11), Fh(12)]);
    assert_eq!(*fake.opened.lock().unwrap(), vec![40], "registered once");
    // The inode left passthrough mode: the next open registers anew.
    mock.on_open(Script::ok(opened_with(14, Some(backing(3)))));
    let r = k.call(op::OPEN, 7, &ro);
    assert_eq!(open_out(&r), (14, FOPEN_PASSTHROUGH, 41));
    k.call(op::RELEASE, 7, &release(14)).ok();
    assert_eq!(*fake.closed.lock().unwrap(), vec![40, 41]);
    k.finish();
}

// ------------------------------------------- plan 42: keep-cache (W1)

/// `FOPEN_KEEP_CACHE` in `fuse_open_out.open_flags`.
const FOPEN_KEEP_CACHE: u32 = 1 << 1;

fn stamped(fh: u64, stamp: u128) -> Opened {
    let mut o = Opened::new(Fh(fh));
    o.cache = Some(constellation_vfs::CacheStamp(stamp));
    o
}

/// A session whose notifications are written through a sink linked to
/// its page-cache table, as a mounted session's are.
fn keep_cache_kernel() -> (Kernel, MockVfs, FuseNotifySink) {
    kernel_with(Default::default())
}

fn kernel_with(w: constellation_frontend_fuse::Workarounds) -> (Kernel, MockVfs, FuseNotifySink) {
    let mock = MockVfs::new();
    let fs = FuseFs::new(
        Arc::new(mock.clone()),
        FrontendCaps::linux_fuse(false),
        KernelTuning::for_workers(1),
    )
    .with_workarounds(w);
    let link = fs.kernel_link();
    let (k, notifier) = Kernel::start_fs_notifying(fs, KERNEL_INIT_FLAGS, 0);
    let sink = FuseNotifySink::linked(notifier, &link);
    mock.always_release(Script::ok(()));
    mock.always_flush(Script::ok(()));
    (k, mock, sink)
}

fn open_flags_of(k: &mut Kernel, ino: u64) -> u32 {
    let r = k.call(op::OPEN, ino, &Body::new().i32(libc::O_RDONLY).u32(0));
    open_out(&r).1
}

/// A close: the `FLUSH` that carries the handle, then its `RELEASE`.
fn release(k: &mut Kernel, ino: u64, fh: u64) {
    k.call(op::FLUSH, ino, &Body::new().u64(fh).u32(0).u32(0).u64(0))
        .ok();
    release_unused(k, ino, fh);
}

/// A `RELEASE` with no request before it carrying the handle: what the
/// kernel sends when it fails an open after the reply.
fn release_unused(k: &mut Kernel, ino: u64, fh: u64) {
    k.call(op::RELEASE, ino, &Body::new().u64(fh).i32(0).u32(0).u64(0))
        .ok();
}

/// Plan 42 §5.1: an `OPEN` reply carries `FOPEN_KEEP_CACHE` exactly when
/// the table says the pages are current — after a drop at the same stamp
/// whose handle the kernel has used (its drop complete), with no mark
/// since.
#[test]
fn an_open_keeps_the_pages_exactly_when_they_are_known_current() {
    let (mut k, mock, sink) = keep_cache_kernel();
    mock.on_open(Script::ok(stamped(8, 5)));
    mock.always_open(Script::ok(stamped(9, 5)));
    assert_eq!(open_flags_of(&mut k, 50) & FOPEN_KEEP_CACHE, 0, "no entry");
    assert_eq!(
        open_flags_of(&mut k, 50) & FOPEN_KEEP_CACHE,
        0,
        "the first open's drop may still be ahead"
    );
    release(&mut k, 50, 8);
    release(&mut k, 50, 9);
    assert_ne!(open_flags_of(&mut k, 50) & FOPEN_KEEP_CACHE, 0, "current");
    release(&mut k, 50, 9);
    // A handle released with no request ever carrying it: the kernel may
    // have failed that open after the reply, without its drop.
    mock.always_open(Script::ok(stamped(9, 7)));
    assert_eq!(open_flags_of(&mut k, 50) & FOPEN_KEEP_CACHE, 0);
    release_unused(&mut k, 50, 9);
    assert_eq!(
        open_flags_of(&mut k, 50) & FOPEN_KEEP_CACHE,
        0,
        "the unused handle's drop is as good as lost"
    );
    release(&mut k, 50, 9);
    assert_ne!(open_flags_of(&mut k, 50) & FOPEN_KEEP_CACHE, 0);
    // Another stamp: the content changed.
    mock.always_open(Script::ok(stamped(9, 6)));
    assert_eq!(open_flags_of(&mut k, 50) & FOPEN_KEEP_CACHE, 0);
    release(&mut k, 50, 9);
    assert_ne!(open_flags_of(&mut k, 50) & FOPEN_KEEP_CACHE, 0);
    // No stamp: drop.
    mock.always_open(Script::ok(Opened::new(Fh(9))));
    assert_eq!(open_flags_of(&mut k, 50) & FOPEN_KEEP_CACHE, 0);
    release(&mut k, 50, 9);
    mock.always_open(Script::ok(stamped(9, 6)));
    assert_eq!(
        open_flags_of(&mut k, 50) & FOPEN_KEEP_CACHE,
        0,
        "the last drop recorded no stamp"
    );
    release(&mut k, 50, 9);
    assert_ne!(open_flags_of(&mut k, 50) & FOPEN_KEEP_CACHE, 0);
    drop(sink);
    k.finish();
}

/// S1: a data invalidation the sink writes marks the inode before the
/// notification reaches the kernel; the next open drops. S2: one the
/// engine dropped does too. S3: a failed write does too.
#[test]
fn notifications_undelivered_ones_and_failed_writes_mark_the_pages() {
    let (mut k, mock, sink) = keep_cache_kernel();
    mock.always_open(Script::ok(stamped(9, 5)));
    let current = |k: &mut Kernel| {
        open_flags_of(k, 50);
        release(k, 50, 9);
    };
    current(&mut k);
    assert_ne!(open_flags_of(&mut k, 50) & FOPEN_KEEP_CACHE, 0);
    release(&mut k, 50, 9);
    // S1.
    sink.invalidate(&[Invalidation::Data {
        ino: 50,
        range: None,
    }]);
    let n = k.recv();
    assert_eq!((n.unique, n.error), (0, NOTIFY_INVAL_INODE));
    assert_eq!(open_flags_of(&mut k, 50) & FOPEN_KEEP_CACHE, 0, "S1");
    release(&mut k, 50, 9);
    assert_ne!(open_flags_of(&mut k, 50) & FOPEN_KEEP_CACHE, 0);
    release(&mut k, 50, 9);
    // An attribute-only one marks nothing.
    sink.invalidate(&[Invalidation::Attr { ino: 50 }]);
    k.recv();
    assert_ne!(open_flags_of(&mut k, 50) & FOPEN_KEEP_CACHE, 0);
    release(&mut k, 50, 9);
    // S2.
    sink.undelivered(&[Invalidation::Data {
        ino: 50,
        range: None,
    }]);
    assert_eq!(open_flags_of(&mut k, 50) & FOPEN_KEEP_CACHE, 0, "S2");
    release(&mut k, 50, 9);
    assert_ne!(open_flags_of(&mut k, 50) & FOPEN_KEEP_CACHE, 0);
    release(&mut k, 50, 9);
    // S2 for every file at once.
    sink.suspect_all();
    assert_eq!(open_flags_of(&mut k, 50) & FOPEN_KEEP_CACHE, 0, "all");
    release(&mut k, 50, 9);
    // S3: an error, then a short count.
    for script in [Script::fail(Code::Io), Script::ok(2)] {
        current(&mut k);
        mock.always_write(script);
        let r = k.call(
            op::WRITE,
            50,
            &Body::new()
                .u64(9)
                .u64(0)
                .u32(5)
                .u32(0)
                .u64(0)
                .i32(RW)
                .u32(0)
                .bytes(b"bytes"),
        );
        let _ = r;
        assert_eq!(open_flags_of(&mut k, 50) & FOPEN_KEEP_CACHE, 0, "S3");
        release(&mut k, 50, 9);
    }
    k.finish();
}

/// A request and its reply, and the notifications written before it.
fn call_noticed(k: &mut Kernel, opcode: u32, nodeid: u64, body: &Body) -> (Vec<Reply>, Reply) {
    let unique = k.send(opcode, nodeid, &body.0);
    let mut notices = Vec::new();
    loop {
        let r = k.recv();
        if r.unique == unique {
            return (notices, r);
        }
        assert_eq!(r.unique, 0, "a reply for another request");
        notices.push(r);
    }
}

/// A truncating create never keeps; a passthrough answer never keeps.
#[test]
fn a_truncating_create_drops() {
    let (mut k, mock, _sink) = keep_cache_kernel();
    mock.always_create(Script::ok((entry(50, FileKind::File), stamped(9, 5))));
    mock.always_open(Script::ok(stamped(9, 5)));
    open_flags_of(&mut k, 50);
    release(&mut k, 50, 9);
    let (_, r) = call_noticed(
        &mut k,
        op::CREATE,
        1,
        &Body::new()
            .i32(libc::O_RDWR | libc::O_CREAT | libc::O_TRUNC)
            .u32(0o644)
            .u32(0o22)
            .u32(0)
            .cstr("f"),
    );
    let open_flags = r.u32_at(128 + 8);
    assert_eq!(open_flags & FOPEN_KEEP_CACHE, 0, "O_TRUNC");
    release(&mut k, 50, 9);
    let (_, r) = call_noticed(
        &mut k,
        op::CREATE,
        1,
        &Body::new()
            .i32(libc::O_RDWR | libc::O_CREAT)
            .u32(0o644)
            .u32(0o22)
            .u32(0)
            .cstr("f"),
    );
    assert_ne!(
        r.u32_at(128 + 8) & FOPEN_KEEP_CACHE,
        0,
        "an existing file, current"
    );
    k.finish();
}

// ------------------------------------------- plan 42: write repair (W2)

fn page() -> u64 {
    // SAFETY: sysconf has no preconditions.
    unsafe { libc::sysconf(libc::_SC_PAGESIZE) as u64 }
}

fn read_req(k: &mut Kernel, ino: u64, fh: u64, off: u64, size: u32) -> Reply {
    k.call(
        op::READ,
        ino,
        &Body::new()
            .u64(fh)
            .u64(off)
            .u32(size)
            .u32(0)
            .u64(0)
            .i32(RW)
            .u32(0),
    )
}

fn write_send(k: &mut Kernel, ino: u64, fh: u64, off: u64, data: &[u8], write_flags: u32) -> u64 {
    k.send(
        op::WRITE,
        ino,
        &Body::new()
            .u64(fh)
            .u64(off)
            .u32(data.len() as u32)
            .u32(write_flags)
            .u64(0)
            .i32(RW)
            .u32(0)
            .bytes(data)
            .0,
    )
}

/// `fuse_notify_inval_inode_out`: `(ino, offset, len)`.
fn inval_inode(n: &Reply) -> (u64, i64, i64) {
    assert_eq!((n.unique, n.error), (0, NOTIFY_INVAL_INODE));
    (n.u64_at(0), n.u64_at(8) as i64, n.u64_at(16) as i64)
}

/// Plan 42 §5.2.5, deterministically: an `OPEN` reply arms the inode (it
/// drops the pages), a `READ` of page 3 after it is recorded, and a
/// `WRITE` covering pages 3–4 is answered only after a
/// `NOTIFY_INVAL_INODE` for page 3 — and nothing for page 4, which no
/// read fetched.
#[test]
fn a_write_after_a_known_drop_is_answered_after_the_pages_reads_fetched_are_dropped() {
    let (mut k, mock, _sink) = keep_cache_kernel();
    let p = page();
    mock.always_open(Script::ok(stamped(9, 5)));
    mock.always_read(Script::ok(ReadData::from_vec(vec![0; p as usize])));
    mock.always_write(Script::ok((2 * p) as u32));
    open_flags_of(&mut k, 50);
    read_req(&mut k, 50, 9, 3 * p, p as u32).ok();
    let unique = write_send(&mut k, 50, 9, 3 * p, &vec![7; 2 * p as usize], 0);
    let n = k.recv();
    assert_eq!(
        inval_inode(&n),
        (50, (3 * p) as i64, p as i64),
        "page 3 only"
    );
    let r = k.recv();
    assert_eq!(r.unique, unique, "then the write's reply");
    assert_eq!(r.u32_at(0), (2 * p) as u32);
    assert!(
        k.recv_within(Duration::from_millis(300)).is_none(),
        "nothing for page 4"
    );
    // The claim cleared the records and the arm: the next write of page
    // 3 repairs nothing.
    let unique = write_send(&mut k, 50, 9, 3 * p, &vec![8; 2 * p as usize], 0);
    assert_eq!(k.recv().unique, unique, "answered at once");
    k.finish();
}

/// A read with no drop known since the last claim is ambiguous: the
/// write is answered at once and the next open drops the pages (S5); a
/// page writeback `WRITE` (`FUSE_WRITE_CACHE`) is never claimed.
#[test]
fn an_ambiguous_read_marks_and_writeback_claims_nothing() {
    let (mut k, mock, _sink) = keep_cache_kernel();
    let p = page();
    mock.always_open(Script::ok(stamped(9, 5)));
    mock.always_read(Script::ok(ReadData::from_vec(vec![0; p as usize])));
    mock.always_write(Script::ok(p as u32));
    let r = k.call(op::OPEN, 50, &Body::new().i32(RW).u32(0));
    let _ = open_out(&r);
    read_req(&mut k, 50, 9, 0, p as u32).ok(); // completes the open's drop
    let unique = write_send(&mut k, 50, 9, 0, &vec![1; p as usize], 0);
    // Armed (the open's drop) and read: repaired.
    assert_eq!(inval_inode(&k.recv()).1, 0);
    assert_eq!(k.recv().unique, unique);
    // Now no drop is known: a read is Plain, its hit only marks.
    read_req(&mut k, 50, 9, 0, p as u32).ok();
    let unique = write_send(&mut k, 50, 9, 0, &vec![2; p as usize], 0);
    assert_eq!(k.recv().unique, unique, "answered at once, no repair");
    // Writeback: not claimed, even with a read recorded and an arm.
    read_req(&mut k, 50, 9, 0, p as u32).ok();
    let unique = write_send(&mut k, 50, 9, 0, &vec![3; p as usize], 1);
    assert_eq!(k.recv().unique, unique);
    release(&mut k, 50, 9);
    assert_eq!(
        open_flags_of(&mut k, 50) & FOPEN_KEEP_CACHE,
        0,
        "the ambiguous hit marked the pages"
    );
    k.finish();
}

// ------------------------------------------- plan 42: directories (W3)

/// Plan 42 §5.3.1 (W3b): every namespace reply is preceded by an
/// attribute-only `NOTIFY_INVAL_INODE` (offset -1) for exactly the
/// directories it changed and the inodes a rename moved; none for a
/// `lookup` and none on an error.
#[test]
fn namespace_replies_are_preceded_by_their_directories_attribute_notices() {
    // Forced on: every operation notices (bounded mode's `auto` only
    // where a reply may be in flight, the tests below).
    let (mut k, mock, _sink) = kernel_with(constellation_frontend_fuse::Workarounds {
        dir_change_notify: constellation_frontend_fuse::Switch::On,
        ..Default::default()
    });
    mock.always_lookup(Script::ok(entry(60, FileKind::File)));
    mock.always_mkdir(Script::ok(entry(61, FileKind::Dir)));
    mock.always_mknod(Script::ok(entry(62, FileKind::Fifo)));
    mock.always_symlink(Script::ok(entry(63, FileKind::Symlink)));
    mock.always_link(Script::ok(entry(60, FileKind::File)));
    mock.always_unlink(Script::ok(()));
    mock.always_rmdir(Script::ok(()));
    mock.always_create(Script::ok((entry(64, FileKind::File), stamped(9, 1))));
    let attr_only = |notices: &[Reply]| -> Vec<u64> {
        notices
            .iter()
            .map(|n| {
                let (ino, off, len) = inval_inode(n);
                assert_eq!((off, len), (-1, 0), "attribute-only");
                ino
            })
            .collect()
    };
    let (n, r) = call_noticed(&mut k, op::LOOKUP, 5, &Body::new().cstr("f"));
    r.ok();
    assert!(n.is_empty(), "a lookup changes nothing");
    let (n, r) = call_noticed(
        &mut k,
        op::MKDIR,
        5,
        &Body::new().u32(0o755).u32(0o22).cstr("d"),
    );
    r.ok();
    assert_eq!(attr_only(&n), vec![5]);
    let (n, r) = call_noticed(
        &mut k,
        op::MKNOD,
        5,
        &Body::new().u32(0o010_644).u32(0).u32(0o22).u32(0).cstr("p"),
    );
    r.ok();
    assert_eq!(attr_only(&n), vec![5]);
    let (n, r) = call_noticed(&mut k, op::SYMLINK, 5, &Body::new().cstr("l").cstr("t"));
    r.ok();
    assert_eq!(attr_only(&n), vec![5]);
    // `FUSE_LINK`: the node id is the new parent, the body the inode.
    let (n, r) = call_noticed(&mut k, op::LINK, 7, &Body::new().u64(60).cstr("h"));
    r.ok();
    assert_eq!(attr_only(&n), vec![7], "link: the new parent");
    let (n, r) = call_noticed(&mut k, op::UNLINK, 5, &Body::new().cstr("f"));
    r.ok();
    assert_eq!(attr_only(&n), vec![5]);
    let (n, r) = call_noticed(&mut k, op::RMDIR, 5, &Body::new().cstr("d"));
    r.ok();
    assert_eq!(attr_only(&n), vec![5]);
    let (n, r) = call_noticed(
        &mut k,
        op::CREATE,
        5,
        &Body::new()
            .i32(RW | libc::O_CREAT)
            .u32(0o644)
            .u32(0o22)
            .u32(0)
            .cstr("c"),
    );
    r.ok();
    assert_eq!(attr_only(&n), vec![5]);
    // A rename: both parents (once if equal) and the moved inode(s).
    mock.always_rename(Script::ok(constellation_vfs::Renamed {
        moved: Some(60),
        exchanged: None,
    }));
    let (n, r) = call_noticed(
        &mut k,
        op::RENAME,
        5,
        &Body::new().u64(6).cstr("f").cstr("g"),
    );
    r.ok();
    assert_eq!(attr_only(&n), vec![5, 6, 60]);
    mock.always_rename(Script::ok(constellation_vfs::Renamed {
        moved: Some(60),
        exchanged: Some(61),
    }));
    let (n, r) = call_noticed(
        &mut k,
        op::RENAME2,
        5,
        &Body::new()
            .u64(5)
            .u32(libc::RENAME_EXCHANGE)
            .u32(0)
            .cstr("f")
            .cstr("g"),
    );
    r.ok();
    assert_eq!(attr_only(&n), vec![5, 60, 61], "the same parent once");
    // An error: nothing.
    mock.always_mkdir(Script::fail(Code::Exists));
    let (n, r) = call_noticed(
        &mut k,
        op::MKDIR,
        5,
        &Body::new().u32(0o755).u32(0o22).cstr("d"),
    );
    assert_eq!(r.errno(), libc::EEXIST);
    assert!(n.is_empty(), "nothing changed");
    k.finish();
}

/// A request as `pid`, and the notifications written before its reply.
fn call_noticed_as(
    k: &mut Kernel,
    pid: u32,
    opcode: u32,
    nodeid: u64,
    body: &Body,
) -> (Vec<Reply>, Reply) {
    let unique = k.send_as(opcode, nodeid, (1000, 100, pid), &body.0);
    collect_until(k, unique)
}

fn collect_until(k: &mut Kernel, unique: u64) -> (Vec<Reply>, Reply) {
    let mut notices = Vec::new();
    loop {
        let r = k.recv();
        if r.unique == unique {
            return (notices, r);
        }
        assert_eq!(r.unique, 0, "a reply for another request");
        notices.push(r);
    }
}

fn noticed_inodes(notices: &[Reply]) -> Vec<u64> {
    notices
        .iter()
        .map(|n| {
            let (ino, off, len) = inval_inode(n);
            assert_eq!((off, len), (-1, 0), "attribute-only");
            ino
        })
        .collect()
}

/// A task that exists (the attribute watch asks whether a mark's task still
/// does): a sleeping child, whose pid the requests carry.
struct Task(std::process::Child);

impl Task {
    fn spawn() -> Self {
        Self(
            std::process::Command::new("sleep")
                .arg("120")
                .spawn()
                .expect("spawn a task"),
        )
    }

    fn pid(&self) -> u32 {
        self.0.id()
    }

    /// The task exits (and is reaped: its id is gone).
    fn exit(mut self) {
        self.0.kill().expect("kill the task");
        self.0.wait().expect("reap the task");
    }
}

impl Drop for Task {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

const GETATTR_BODY: fn() -> Body = || Body::new().u32(0).u32(0).u64(0);
const MKDIR_BODY: fn() -> Body = || Body::new().u32(0o755).u32(0o22).cstr("d");

/// Plan 42 F21: in bounded mode `auto` writes W3b's notice for an inode
/// only where an attribute reply for it may still be on its way: one
/// answered to a task that has sent nothing since.
#[test]
fn bounded_mode_notices_only_where_a_reply_may_still_be_on_its_way() {
    let (mut k, mock, _sink) = keep_cache_kernel();
    mock.always_mkdir(Script::ok(entry(61, FileKind::Dir)));
    mock.always_getattr(Script::ok(attr(5, FileKind::Dir)));
    mock.always_lookup(Script::ok(entry(60, FileKind::File)));
    let (reader_task, writer_task) = (Task::spawn(), Task::spawn());
    let (reader, writer) = (reader_task.pid(), writer_task.pid());
    // Nothing in flight: no notice.
    let (n, r) = call_noticed_as(&mut k, writer, op::MKDIR, 5, &MKDIR_BODY());
    r.ok();
    assert!(
        n.is_empty(),
        "nothing was in flight: {:?}",
        noticed_inodes(&n)
    );
    // Another task's stat of the directory is answered, not yet followed
    // by a request of its task: its install may be pending.
    let (n, r) = call_noticed_as(&mut k, reader, op::GETATTR, 5, &GETATTR_BODY());
    r.ok();
    assert!(n.is_empty());
    let (n, r) = call_noticed_as(&mut k, writer, op::MKDIR, 5, &MKDIR_BODY());
    r.ok();
    assert_eq!(noticed_inodes(&n), vec![5]);
    // The notice rejects every earlier reply: discharged.
    let (n, r) = call_noticed_as(&mut k, writer, op::MKDIR, 5, &MKDIR_BODY());
    r.ok();
    assert!(n.is_empty(), "discharged by the notice");
    // The reader's next request installs its reply first.
    call_noticed_as(&mut k, reader, op::GETATTR, 5, &GETATTR_BODY())
        .1
        .ok();
    call_noticed_as(&mut k, reader, op::LOOKUP, 5, &Body::new().cstr("f"))
        .1
        .ok();
    let (n, r) = call_noticed_as(&mut k, writer, op::MKDIR, 5, &MKDIR_BODY());
    r.ok();
    assert!(n.is_empty(), "the task sent a request since");
    // The task that made the change installed its own reply before it
    // sent the change.
    call_noticed_as(&mut k, writer, op::GETATTR, 5, &GETATTR_BODY())
        .1
        .ok();
    let (n, r) = call_noticed_as(&mut k, writer, op::MKDIR, 5, &MKDIR_BODY());
    r.ok();
    assert!(n.is_empty(), "the writer's own request clears its mark");
    // A stat of another inode says nothing about this directory.
    mock.always_getattr(Script::ok(attr(9, FileKind::File)));
    call_noticed_as(&mut k, reader, op::GETATTR, 9, &GETATTR_BODY())
        .1
        .ok();
    let (n, r) = call_noticed_as(&mut k, writer, op::MKDIR, 5, &MKDIR_BODY());
    r.ok();
    assert!(n.is_empty(), "another inode");
    k.finish();
}

/// Plan 42 F21: a request being served when the change happens writes the
/// notice itself, before its reply.
#[test]
fn a_reply_generated_across_a_change_is_preceded_by_its_notice() {
    let (mut k, mock, _sink) = keep_cache_kernel();
    mock.always_mkdir(Script::ok(entry(61, FileKind::Dir)));
    mock.always_getattr(Script::Defer {
        after: Duration::from_millis(300),
        result: Ok(attr(5, FileKind::Dir)),
    });
    let (reader, writer) = (Task::spawn(), Task::spawn());
    let held = k.send_as(op::GETATTR, 5, (1000, 100, reader.pid()), &GETATTR_BODY().0);
    // The change completes while the attribute reply is still being made.
    let (n, r) = call_noticed_as(&mut k, writer.pid(), op::MKDIR, 5, &MKDIR_BODY());
    r.ok();
    assert!(n.is_empty(), "the change saw no reply yet: nothing marked");
    let (n, r) = collect_until(&mut k, held);
    r.ok();
    assert_eq!(noticed_inodes(&n), vec![5], "written by the late reply");
    k.finish();
}

/// Plan 42 F21 (review F2): a reply the kernel installs more than a second
/// after the daemon wrote it (a ring thread behind a slow handler, a task a
/// throttled cgroup kept off its CPU) is still covered: a mark is dropped
/// by evidence the reply was consumed, never by the clock. (Failed when
/// marks expired a second after the reply was generated.)
#[test]
fn a_reply_stays_covered_however_late_its_task_installs_it() {
    let (mut k, mock, _sink) = keep_cache_kernel();
    mock.always_mkdir(Script::ok(entry(61, FileKind::Dir)));
    mock.always_getattr(Script::ok(attr(5, FileKind::Dir)));
    let (reader, writer) = (Task::spawn(), Task::spawn());
    call_noticed_as(&mut k, reader.pid(), op::GETATTR, 5, &GETATTR_BODY())
        .1
        .ok();
    std::thread::sleep(Duration::from_millis(1300));
    let (n, r) = call_noticed_as(&mut k, writer.pid(), op::MKDIR, 5, &MKDIR_BODY());
    r.ok();
    assert_eq!(noticed_inodes(&n), vec![5], "the reader has sent nothing");
    k.finish();
}

/// Plan 42 F21: a task that exited installs nothing, so its mark is no
/// reason for a notice.
#[test]
fn an_exited_tasks_mark_is_not_noticed() {
    let (mut k, mock, _sink) = keep_cache_kernel();
    mock.always_mkdir(Script::ok(entry(61, FileKind::Dir)));
    mock.always_getattr(Script::ok(attr(5, FileKind::Dir)));
    let (reader, other, writer) = (Task::spawn(), Task::spawn(), Task::spawn());
    call_noticed_as(&mut k, reader.pid(), op::GETATTR, 5, &GETATTR_BODY())
        .1
        .ok();
    reader.exit();
    let (n, r) = call_noticed_as(&mut k, writer.pid(), op::MKDIR, 5, &MKDIR_BODY());
    r.ok();
    assert!(n.is_empty(), "the task is gone: {:?}", noticed_inodes(&n));
    // The same with one that is still there next to it.
    let (gone, _) = (Task::spawn(), ());
    call_noticed_as(&mut k, gone.pid(), op::GETATTR, 5, &GETATTR_BODY())
        .1
        .ok();
    call_noticed_as(&mut k, other.pid(), op::GETATTR, 5, &GETATTR_BODY())
        .1
        .ok();
    gone.exit();
    let (n, r) = call_noticed_as(&mut k, writer.pid(), op::MKDIR, 5, &MKDIR_BODY());
    r.ok();
    assert_eq!(noticed_inodes(&n), vec![5], "the other task is alive");
    k.finish();
}

/// Plan 42 F21: a request of a task outside the mount's pid namespace
/// carries pid 0: nothing clears its reply, so its inode is noticed once
/// by the next change, however much later, and then no more.
#[test]
fn a_reply_to_a_task_without_a_pid_is_noticed_once_by_the_next_change() {
    let (mut k, mock, _sink) = keep_cache_kernel();
    mock.always_mkdir(Script::ok(entry(61, FileKind::Dir)));
    mock.always_getattr(Script::ok(attr(5, FileKind::Dir)));
    let writer = Task::spawn();
    for _ in 0..3 {
        call_noticed_as(&mut k, 0, op::GETATTR, 5, &GETATTR_BODY())
            .1
            .ok();
    }
    std::thread::sleep(Duration::from_millis(300));
    let (n, r) = call_noticed_as(&mut k, writer.pid(), op::MKDIR, 5, &MKDIR_BODY());
    r.ok();
    assert_eq!(noticed_inodes(&n), vec![5]);
    let (n, r) = call_noticed_as(&mut k, writer.pid(), op::MKDIR, 5, &MKDIR_BODY());
    r.ok();
    assert!(n.is_empty(), "the notice discharged the replies");
    k.finish();
}

/// Plan 42 F21: a reply the change did not overlap writes none.
#[test]
fn a_reply_generated_before_the_change_began_is_not_noticed_twice() {
    let (mut k, mock, _sink) = keep_cache_kernel();
    mock.always_mkdir(Script::ok(entry(61, FileKind::Dir)));
    mock.always_getattr(Script::ok(attr(5, FileKind::Dir)));
    let (reader, writer) = (Task::spawn(), Task::spawn());
    call_noticed_as(&mut k, writer.pid(), op::MKDIR, 5, &MKDIR_BODY())
        .1
        .ok();
    let (n, r) = call_noticed_as(&mut k, reader.pid(), op::GETATTR, 5, &GETATTR_BODY());
    r.ok();
    assert!(
        n.is_empty(),
        "the change was over before the request arrived"
    );
    k.finish();
}

/// Plan 42 F21: `on` notices every operation, `off` none.
#[test]
fn the_switch_overrides_the_narrowed_trigger() {
    for (setting, expect) in [
        (constellation_frontend_fuse::Switch::On, vec![5]),
        (constellation_frontend_fuse::Switch::Off, vec![]),
    ] {
        let (mut k, mock, _sink) = kernel_with(constellation_frontend_fuse::Workarounds {
            dir_change_notify: setting,
            ..Default::default()
        });
        mock.always_mkdir(Script::ok(entry(61, FileKind::Dir)));
        let (n, r) = call_noticed(&mut k, op::MKDIR, 5, &MKDIR_BODY());
        r.ok();
        assert_eq!(noticed_inodes(&n), expect);
        k.finish();
    }
}

/// `fuse_entry_out`: `(entry_valid, attr_valid)` seconds.
fn entry_valid(r: &Reply) -> (u64, u64) {
    (r.u64_at(16), r.u64_at(24))
}

/// Plan 42 §5.3.2 (W3a): with `zero`, a directory's entry carries
/// attribute validity 0 and keeps its entry validity, a file's both; a
/// directory's `GETATTR` reply validity is 0. With `entry`, the view's
/// TTL for both.
#[test]
fn a_directorys_attributes_get_no_kernel_lifetime_under_zero() {
    for (ttl, dir_attr) in [
        (constellation_frontend_fuse::DirAttrTtl::Zero, 0),
        (constellation_frontend_fuse::DirAttrTtl::Entry, 3),
    ] {
        let mock = MockVfs::new();
        let fs = FuseFs::new(
            Arc::new(mock.clone()),
            FrontendCaps::linux_fuse(false),
            KernelTuning::for_workers(1),
        )
        .with_workarounds(constellation_frontend_fuse::Workarounds {
            dir_attr_ttl: ttl,
            ..Default::default()
        });
        let mut k = Kernel::start_fs(fs, KERNEL_INIT_FLAGS, 0);
        mock.always_lookup(Script::ok(entry(61, FileKind::Dir)));
        let r = k.call(op::LOOKUP, 5, &Body::new().cstr("d"));
        assert_eq!(entry_valid(&r), (3, dir_attr), "{ttl:?}: a directory");
        mock.always_lookup(Script::ok(entry(60, FileKind::File)));
        let r = k.call(op::LOOKUP, 5, &Body::new().cstr("f"));
        assert_eq!(entry_valid(&r), (3, 3), "{ttl:?}: a file");
        mock.always_getattr(Script::ok(attr(61, FileKind::Dir)));
        let r = k.call(op::GETATTR, 61, &Body::new().u32(0).u32(0).u64(0));
        assert_eq!(r.u64_at(0), dir_attr, "{ttl:?}: attr_valid");
        k.finish();
    }
}

// ------------------------------------------------- plan 40: READDIRPLUS

const READDIRPLUS: u32 = 44;
/// `FUSE_DO_READDIRPLUS` and `FUSE_READDIRPLUS_AUTO`: bits 13 and 14.
const DO_READDIRPLUS: u32 = 1 << 13;
const READDIRPLUS_AUTO: u32 = 1 << 14;
const PLUS_FLAGS: u32 = KERNEL_INIT_FLAGS | DO_READDIRPLUS | READDIRPLUS_AUTO;

/// `fuse_read_in` of a `READDIR`/`READDIRPLUS`: the stream `Fh(4)`, the
/// cookie, the size of the kernel's buffer.
fn plus_body(off: u64, size: u32) -> Body {
    Body::new()
        .u64(4)
        .u64(off)
        .u32(size)
        .u32(0)
        .u64(0)
        .i32(0)
        .u32(0)
}

/// An entry with attributes (what a lookup of `name` answers).
fn plus_dirent(ino: u64, next: u64, kind: FileKind, name: &str) -> DirEntry {
    DirEntry {
        entry: Some(entry(ino, kind)),
        ..dirent(ino, next, kind, name)
    }
}

/// One `fuse_direntplus` of a `READDIRPLUS` reply.
#[derive(Debug)]
struct PlusRec {
    nodeid: u64,
    generation: u64,
    entry_valid: u64,
    attr_valid: u64,
    /// `None` for a name-only record (node id 0, zeroed attributes).
    attr: Option<WireAttr>,
    d_ino: u64,
    off: u64,
    typ: u32,
    name: String,
}

/// The records of a `READDIRPLUS` reply: a `fuse_entry_out` (128 bytes)
/// and a `fuse_dirent`, padded to 8, each.
fn parse_plus(mut b: &[u8]) -> Vec<PlusRec> {
    let u64_at = |b: &[u8], o: usize| u64::from_le_bytes(b[o..o + 8].try_into().unwrap());
    let u32_at = |b: &[u8], o: usize| u32::from_le_bytes(b[o..o + 4].try_into().unwrap());
    let mut out = Vec::new();
    while b.len() >= 152 {
        let nodeid = u64_at(b, 0);
        let (d, namelen) = (&b[128..], u32_at(b, 128 + 16) as usize);
        out.push(PlusRec {
            nodeid,
            generation: u64_at(b, 8),
            entry_valid: u64_at(b, 16),
            attr_valid: u64_at(b, 24),
            attr: (nodeid != 0).then(|| wire_attr(&b[40..128])),
            d_ino: u64_at(d, 0),
            off: u64_at(d, 8),
            typ: u32_at(d, 20),
            name: String::from_utf8_lossy(&d[24..24 + namelen]).into_owned(),
        });
        b = &b[128 + (24 + namelen).next_multiple_of(8)..];
    }
    assert!(b.is_empty(), "{} bytes of a torn record", b.len());
    out
}

/// What a session built for `READDIRPLUS` tests shares with the test.
struct PlusSession {
    k: Kernel,
    mock: MockVfs,
    refs: Arc<constellation_frontend_fuse::KernelRefs>,
    sink: FuseNotifySink,
    /// The connection's plus counters (what `node.status` reports).
    plus: Arc<constellation_frontend_fuse::PlusCounters>,
}

fn plus_session_with(
    knob: constellation_frontend_fuse::ReaddirPlus,
    w: constellation_frontend_fuse::Workarounds,
    flags: u32,
) -> PlusSession {
    plus_session_on(knob, w, flags, UnixDatagram::pair().expect("socketpair"))
}

/// [`plus_session_with`] over the socket pair `pair` (`(kernel, daemon)`).
fn plus_session_on(
    knob: constellation_frontend_fuse::ReaddirPlus,
    w: constellation_frontend_fuse::Workarounds,
    flags: u32,
    pair: (UnixDatagram, UnixDatagram),
) -> PlusSession {
    let mock = MockVfs::new();
    let fs = FuseFs::new(
        Arc::new(mock.clone()),
        constellation_frontend_fuse::caps(false),
        KernelTuning {
            readdirplus: knob,
            ..KernelTuning::for_workers(1)
        },
    )
    .with_workarounds(w);
    let refs = fs.kernel_refs().clone();
    let plus = fs.plus_counters().clone();
    let link = fs.kernel_link();
    let (k, notifier) = Kernel::start_fs_notifying_on(fs, flags, 0, pair);
    let sink = FuseNotifySink::linked(notifier, &link);
    mock.always_release(Script::ok(()));
    mock.always_flush(Script::ok(()));
    PlusSession {
        k,
        mock,
        refs,
        sink,
        plus,
    }
}

fn plus_session() -> PlusSession {
    plus_session_with(
        constellation_frontend_fuse::ReaddirPlus::Auto,
        Default::default(),
        PLUS_FLAGS,
    )
}

/// Plan 40 §4.1: `FUSE_INIT` asks for `FUSE_DO_READDIRPLUS` (with
/// `FUSE_READDIRPLUS_AUTO` under `auto`) when the knob says so and the
/// kernel offers it; a kernel that does not offer it leaves the mount on
/// plain `READDIR`, and still mounts.
#[test]
fn init_negotiates_readdirplus_per_knob() {
    use constellation_frontend_fuse::ReaddirPlus::{Always, Auto, Off};
    for (knob, offered, expect) in [
        (Auto, PLUS_FLAGS, DO_READDIRPLUS | READDIRPLUS_AUTO),
        (Always, PLUS_FLAGS, DO_READDIRPLUS),
        (Off, PLUS_FLAGS, 0),
        // A kernel that offers neither: plain, whatever the knob.
        (Auto, KERNEL_INIT_FLAGS, 0),
        (Always, KERNEL_INIT_FLAGS, 0),
        // Both bits go together: one without the other is not auto.
        (Auto, KERNEL_INIT_FLAGS | DO_READDIRPLUS, 0),
    ] {
        let s = plus_session_with(knob, Default::default(), offered);
        assert_eq!(
            s.k.init.u32_at(12) & (DO_READDIRPLUS | READDIRPLUS_AUTO),
            expect,
            "{knob} against a kernel offering {offered:#x}"
        );
        s.k.finish();
    }
}

/// `READDIRPLUS` records: node ids, `d_ino`, types, timeouts, the
/// name-only ones (`.`, `..`, a name the view could not vouch for) with
/// node id 0 and their real `d_ino`, a directory's attribute validity 0
/// with its entry validity kept (`dir_zero`), and a buffer-full stop at a
/// whole record. Only entries with a node id are references.
#[test]
fn readdirplus_encodes_entries_and_name_only_records() {
    let w = constellation_frontend_fuse::Workarounds {
        dir_attr_ttl: constellation_frontend_fuse::DirAttrTtl::Zero,
        ..Default::default()
    };
    let PlusSession {
        mut k, mock, refs, ..
    } = plus_session_with(
        constellation_frontend_fuse::ReaddirPlus::Auto,
        w,
        PLUS_FLAGS,
    );
    mock.always_readdir(Script::ok(vec![
        dirent(1, 1, FileKind::Dir, "."),
        dirent(1, 2, FileKind::Dir, ".."),
        plus_dirent(20, 3, FileKind::Dir, "sub"),
        plus_dirent(21, 4, FileKind::File, "a"),
        dirent(22, 5, FileKind::File, "b"),
        plus_dirent(23, 6, FileKind::File, "cc"),
    ]));
    let r = k.call(READDIRPLUS, 1, &plus_body(0, 8192));
    let recs = parse_plus(r.ok());
    assert_eq!(recs.len(), 6);
    for (rec, (d_ino, typ, name)) in recs.iter().zip([(1, 4, "."), (1, 4, "..")]) {
        assert_eq!((rec.nodeid, rec.d_ino, rec.typ), (0, d_ino, typ), "{rec:?}");
        assert_eq!(rec.name, name);
        assert!(rec.attr.is_none());
        assert_eq!((rec.entry_valid, rec.attr_valid), (0, 0), "{rec:?}");
    }
    let sub = &recs[2];
    assert_eq!((sub.nodeid, sub.d_ino, sub.typ, sub.off), (20, 20, 4, 3));
    assert_eq!(sub.generation, 9);
    assert_eq!(
        (sub.entry_valid, sub.attr_valid),
        (3, 0),
        "a directory: the entry keeps its TTL, the attributes get none"
    );
    let a = &recs[3];
    assert_eq!((a.nodeid, a.d_ino, a.typ, a.off), (21, 21, 8, 4));
    assert_eq!((a.entry_valid, a.attr_valid), (3, 3), "a file: both");
    let attr = a.attr.as_ref().unwrap();
    assert_eq!(
        (attr.ino, attr.size, attr.mode, attr.nlink, attr.mtime),
        (21, 1000, modebits::S_IFREG | 0o644, 3, 2)
    );
    assert_eq!(
        recs[2].attr.as_ref().unwrap().mode,
        modebits::S_IFDIR | 0o644
    );
    let b = &recs[4];
    assert_eq!(
        (b.nodeid, b.d_ino, b.typ, b.off, b.name.as_str()),
        (0, 22, 8, 5, "b")
    );
    assert!(b.attr.is_none());
    assert_eq!((recs[5].nodeid, recs[5].name.as_str()), (23, "cc"));
    assert_eq!(
        mock.last_call().unwrap().args,
        Args::Readdir {
            ino: 1,
            fh: Fh(4),
            cookie: 0,
            plus: true
        }
    );
    // One reference per entry with a node id: not `.`, `..`, nor `b`.
    assert_eq!(refs.len(), 3);
    for ino in [20, 21, 23] {
        assert_eq!(refs.count(ino), 1, "{ino}");
    }
    assert_eq!(refs.count(22), 0);

    // The buffer is full at a whole record, whichever way it falls: each
    // of these records here takes 152 + the name rounded up to 8 = 160
    // bytes. Only what the buffer took is a reference.
    for (size, taken, linked) in [(480, 3, vec![20]), (479, 2, vec![]), (640, 4, vec![20, 21])] {
        let before = refs.len();
        let r = k.call(READDIRPLUS, 1, &plus_body(0, size));
        let recs = parse_plus(r.ok());
        assert_eq!(recs.len(), taken, "{size} bytes");
        assert!(r.body.len() <= size as usize);
        let nodes: Vec<u64> = recs.iter().map(|r| r.nodeid).filter(|n| *n != 0).collect();
        assert_eq!(nodes, linked, "{size} bytes");
        assert_eq!(refs.len(), before, "(the same inodes, counted again)");
    }
    assert_eq!(refs.count(20), 3, "once per page that took it");
    assert_eq!(refs.count(21), 2);
    assert_eq!(refs.count(23), 1, "never taken after the first page");
    k.finish();
}

/// Plan 40 §4.11: the connection counts the pages it answered, the
/// entries it handed with attributes, and the name-only ones by why — from
/// what the kernel's buffer took, and only for a page that succeeded.
#[test]
fn readdirplus_counts_pages_entries_and_name_only_by_reason() {
    let PlusSession {
        mut k, mock, plus, ..
    } = plus_session();
    // (pages, attr entries, [knob_off, dots, view, watch_full, held]).
    let counts = || {
        let c = plus.counts();
        assert_eq!(
            c.name_only.iter().map(|(w, _)| *w).collect::<Vec<_>>(),
            ["knob_off", "dots", "view", "watch_full", "held"]
        );
        let by: Vec<u64> = c.name_only.iter().map(|(_, n)| *n).collect();
        assert_eq!(by.iter().sum::<u64>(), c.name_only_total());
        (c.pages, c.entries, by)
    };
    assert_eq!(counts(), (0, 0, vec![0; 5]));
    mock.always_readdir(Script::ok(vec![
        dirent(1, 1, FileKind::Dir, "."),
        // A view that hands the dots with attributes: still name-only.
        plus_dirent(1, 2, FileKind::Dir, ".."),
        plus_dirent(20, 3, FileKind::Dir, "sub"),
        plus_dirent(21, 4, FileKind::File, "a"),
        dirent(22, 5, FileKind::File, "b"),
        plus_dirent(23, 6, FileKind::File, "cc"),
    ]));
    parse_plus(k.call(READDIRPLUS, 1, &plus_body(0, 8192)).ok());
    assert_eq!(counts(), (1, 3, vec![0, 2, 1, 0, 0]));
    // A buffer that takes three records (160 bytes each): `.`, `..`, `sub`.
    parse_plus(k.call(READDIRPLUS, 1, &plus_body(0, 480)).ok());
    assert_eq!(
        counts(),
        (2, 4, vec![0, 4, 1, 0, 0]),
        "what the buffer took"
    );
    // Two records: the entries it refused are counted as nothing.
    parse_plus(k.call(READDIRPLUS, 1, &plus_body(0, 479)).ok());
    assert_eq!(counts(), (3, 4, vec![0, 6, 1, 0, 0]));
    // A page that fails after it offered its entries counts nothing.
    mock.abandon_readdir(true);
    let r = k.call(READDIRPLUS, 1, &plus_body(0, 8192));
    assert_eq!(r.errno(), libc::EIO);
    mock.abandon_readdir(false);
    assert_eq!(counts(), (3, 4, vec![0, 6, 1, 0, 0]));
    // A plain READDIR is not a plus page.
    k.call(op::READDIR, 1, &plus_body(0, 8192)).ok();
    assert_eq!(counts(), (3, 4, vec![0, 6, 1, 0, 0]));
    k.finish();
}

/// A name whose dentry the kernel holds from a lookup still well within
/// its TTL, leading to the inode the page lists, goes out name-only (the
/// `held` reason) and takes no reference: `git status` lists every
/// directory right after it looked up every name, and each entry only
/// repeated that lookup. A name the kernel was not handed, one that leads
/// to another inode now, and one an entry notification dropped are
/// handed with attributes.
#[test]
fn readdirplus_hands_a_name_the_kernel_holds_name_only() {
    let PlusSession {
        mut k,
        mock,
        refs,
        sink,
        plus,
    } = plus_session();
    mock.readdir_asks_holds(true);
    mock.always_lookup(Script::ok(entry(21, FileKind::File)));
    k.call(op::LOOKUP, 5, &Body::new().cstr("a")).ok();
    assert_eq!(refs.count(21), 1);
    let held = || {
        plus.counts()
            .name_only
            .iter()
            .find(|(w, _)| *w == "held")
            .map(|(_, n)| *n)
            .unwrap()
    };
    let page = |k: &mut Kernel| -> Vec<(String, u64)> {
        parse_plus(k.call(READDIRPLUS, 5, &plus_body(0, 8192)).ok())
            .into_iter()
            .map(|r| (r.name, r.nodeid))
            .collect()
    };
    let named = |v: &[(&str, u64)]| -> Vec<(String, u64)> {
        v.iter().map(|(n, i)| (n.to_string(), *i)).collect()
    };
    mock.always_readdir(Script::ok(vec![
        dirent(5, 1, FileKind::Dir, "."),
        plus_dirent(21, 2, FileKind::File, "a"),
        plus_dirent(23, 3, FileKind::File, "cc"),
    ]));
    assert_eq!(page(&mut k), named(&[(".", 0), ("a", 0), ("cc", 23)]));
    assert_eq!((refs.count(21), refs.count(23), held()), (1, 1, 1));
    // Listed again: a plus entry makes nothing held, so `cc` is handed
    // again (the kernel-race rows hold such a page in every round).
    assert_eq!(page(&mut k), named(&[(".", 0), ("a", 0), ("cc", 23)]));
    assert_eq!((refs.count(21), refs.count(23), held()), (1, 2, 2));
    // The kernel is told to drop `a`: handed again.
    sink.invalidate(&[Invalidation::Entry {
        parent: 5,
        name: "a".into(),
    }]);
    assert_eq!(inval_entry(&k.recv()), (5, "a".into()));
    assert_eq!(page(&mut k), named(&[(".", 0), ("a", 21), ("cc", 23)]));
    assert_eq!((refs.count(21), held()), (2, 2));
    // Looked up again, but the name leads to another inode now.
    k.call(op::LOOKUP, 5, &Body::new().cstr("a")).ok();
    mock.always_readdir(Script::ok(vec![plus_dirent(22, 2, FileKind::File, "a")]));
    assert_eq!(page(&mut k), named(&[("a", 22)]));
    assert_eq!((refs.count(21), refs.count(22), held()), (3, 1, 2));
    k.finish();
}

/// `FUSE_NOTIFY_DELETE`.
const NOTIFY_DELETE: i32 = 6;

/// A delete notification off the wire: its parent, child and name.
fn inval_delete(n: &Reply) -> (u64, u64, String) {
    assert_eq!((n.unique, n.error), (0, NOTIFY_DELETE), "{n:?}");
    let len = n.u32_at(16) as usize;
    (
        n.u64_at(0),
        n.u64_at(8),
        String::from_utf8(n.body[24..24 + len].to_vec()).unwrap(),
    )
}

/// A delete notification forgets a held name as an entry notification
/// does: the kernel drops the dentry of the name, so a page that lists it
/// (leading to the same inode, as through a link) hands it with
/// attributes, while the other name of that inode stays held. (The engine
/// produces no `Deleted` yet; this is the adapter's side of it.)
#[test]
fn readdirplus_hands_a_name_the_kernel_was_told_was_deleted() {
    let PlusSession {
        mut k,
        mock,
        refs,
        sink,
        plus,
    } = plus_session();
    mock.readdir_asks_holds(true);
    mock.always_lookup(Script::ok(entry(21, FileKind::File)));
    k.call(op::LOOKUP, 5, &Body::new().cstr("a")).ok();
    k.call(op::LOOKUP, 5, &Body::new().cstr("b")).ok();
    assert_eq!(refs.count(21), 2);
    let held = || {
        plus.counts()
            .name_only
            .iter()
            .find(|(w, _)| *w == "held")
            .map(|(_, n)| *n)
            .unwrap()
    };
    let page = |k: &mut Kernel| -> Vec<(String, u64)> {
        parse_plus(k.call(READDIRPLUS, 5, &plus_body(0, 8192)).ok())
            .into_iter()
            .map(|r| (r.name, r.nodeid))
            .collect()
    };
    let named = |v: &[(&str, u64)]| -> Vec<(String, u64)> {
        v.iter().map(|(n, i)| (n.to_string(), *i)).collect()
    };
    mock.always_readdir(Script::ok(vec![
        dirent(5, 1, FileKind::Dir, "."),
        plus_dirent(21, 2, FileKind::File, "a"),
        plus_dirent(21, 3, FileKind::File, "b"),
    ]));
    // Both names are held: name-only (`b` is `a`'s hard link).
    assert_eq!(page(&mut k), named(&[(".", 0), ("a", 0), ("b", 0)]));
    assert_eq!((refs.count(21), held()), (2, 2));
    // `a` is deleted under the kernel (a remote unlink): the notice is
    // written, and the page hands `a` again, while `b` stays held.
    sink.invalidate(&[Invalidation::Deleted {
        parent: 5,
        name: "a".into(),
        ino: 21,
    }]);
    assert_eq!(inval_delete(&k.recv()), (5, 21, "a".into()));
    assert_eq!(page(&mut k), named(&[(".", 0), ("a", 21), ("b", 0)]));
    assert_eq!((refs.count(21), held()), (3, 3));
    k.finish();
}

/// Plan 40 §4.7: accounting is on success only, before the bytes go. A
/// page whose responder is dropped after entries were offered (fuser
/// answers `EIO`) takes no reference and records no name; a good one takes
/// exactly one per entry with a node id, and a `FORGET` read right after
/// the reply — by another thread than the one that wrote it — is the
/// `Last`, never an `Unknown`.
#[test]
fn readdirplus_counts_only_on_success() {
    let PlusSession {
        mut k,
        mock,
        refs,
        sink,
        ..
    } = plus_session();
    mock.always_getattr(Script::ok(attr(ROOT_INO, FileKind::Dir)));
    let entry_inval = |name: &str| Invalidation::Entry {
        parent: 5,
        name: name.into(),
    };
    let quiet = Duration::from_millis(300);
    mock.always_readdir(Script::ok(vec![
        dirent(5, 1, FileKind::Dir, "."),
        plus_dirent(30, 2, FileKind::File, "p"),
        plus_dirent(31, 3, FileKind::File, "q"),
    ]));
    // A page that fails after it offered its entries.
    mock.abandon_readdir(true);
    let r = k.call(READDIRPLUS, 5, &plus_body(0, 8192));
    assert_eq!(r.errno(), libc::EIO);
    assert!(refs.is_empty(), "nothing is a reference");
    sink.invalidate(&[entry_inval("p"), entry_inval("q")]);
    assert_quiet(&mut k, quiet, "no name was handed out");
    mock.abandon_readdir(false);

    // A page that succeeds.
    k.call(READDIRPLUS, 5, &plus_body(0, 8192)).ok();
    assert_eq!((refs.count(30), refs.count(31), refs.len()), (1, 1, 2));
    sink.invalidate(&[entry_inval("p")]);
    assert_eq!(inval_entry(&k.recv()), (5, "p".into()));

    // Answered from another thread, with the kernel's FORGET read
    // straight after the reply by the worker: always counted by then.
    mock.always_readdir(Script::Defer {
        after: Duration::ZERO,
        result: Ok(vec![plus_dirent(40, 1, FileKind::File, "d")]),
    });
    for i in 1..=300usize {
        k.call(READDIRPLUS, 5, &plus_body(0, 8192)).ok();
        forget(&mut k, 40, 1);
        if i % 50 == 0 {
            barrier(&mut k);
            assert_eq!(mock.forgets().len(), i, "every FORGET was the last");
            assert_eq!(refs.forgets_unknown(), 0, "after {i} pages");
        }
    }
    assert_eq!(refs.forgets_underflow(), 0);
    assert_eq!(refs.count(40), 0);
    k.finish();
}

/// K5: the kernel links a whole reply and asks again from the cookie of
/// the last entry it emitted, so entries come back; every send is one
/// lookup, balanced by `FORGET`s.
#[test]
fn readdirplus_references_balance_the_kernels_forgets() {
    let PlusSession {
        mut k, mock, refs, ..
    } = plus_session();
    mock.always_getattr(Script::ok(attr(ROOT_INO, FileKind::Dir)));
    let all: Vec<DirEntry> = (1..=8u64)
        .map(|i| plus_dirent(100 + i, i, FileKind::File, &format!("f{i}")))
        .collect();
    mock.always_readdir(Script::With(Arc::new(move |call| {
        let Args::Readdir { cookie, .. } = &call.args else {
            unreachable!()
        };
        Ok(all.iter().filter(|e| e.next > *cookie).cloned().collect())
    })));
    // 800 bytes hold five records. The first page links 101-105; the
    // kernel's buffer took three, so it asks again from cookie 3.
    let first = parse_plus(k.call(READDIRPLUS, 1, &plus_body(0, 800)).ok());
    assert_eq!(first.len(), 5);
    let second = parse_plus(k.call(READDIRPLUS, 1, &plus_body(3, 800)).ok());
    assert_eq!(second.first().map(|r| r.nodeid), Some(104));
    let given: Vec<u64> = first.iter().chain(&second).map(|r| r.nodeid).collect();
    assert_eq!(given.len(), 10);
    assert_eq!(refs.count(104), 2, "sent twice");
    assert_eq!(refs.count(105), 2);
    assert_eq!(refs.count(101), 1);
    // The kernel gives back what it took: a batch for the lot.
    let mut totals: Vec<(u64, u64)> = Vec::new();
    for ino in 101..=108u64 {
        let n = given.iter().filter(|g| **g == ino).count() as u64;
        totals.push((ino, n));
    }
    // One at a time first: a partial forget keeps the inode.
    forget(&mut k, 104, 1);
    barrier(&mut k);
    assert_eq!(refs.count(104), 1);
    assert!(mock.forgets().is_empty(), "partial");
    totals[3].1 -= 1;
    batch_forget(&mut k, &totals);
    barrier(&mut k);
    assert!(refs.is_empty(), "back to the baseline");
    let mut forgets = mock.forgets();
    forgets.sort_unstable();
    assert_eq!(forgets, (101..=108).collect::<Vec<u64>>(), "each, once");
    assert_eq!(refs.forgets_unknown(), 0);
    assert_eq!(refs.forgets_underflow(), 0);
    k.finish();
}

/// K4: an entry the kernel fails to link is force-forgotten with
/// `nlookup = 1` while it may hold the same inode through a `LOOKUP`: a
/// partial forget, which must not reach the view.
#[test]
fn a_force_forget_of_a_plus_entry_is_partial() {
    let PlusSession {
        mut k, mock, refs, ..
    } = plus_session();
    mock.always_getattr(Script::ok(attr(ROOT_INO, FileKind::Dir)));
    mock.always_lookup(Script::ok(entry(50, FileKind::File)));
    mock.always_readdir(Script::ok(vec![plus_dirent(50, 1, FileKind::File, "x")]));
    k.call(op::LOOKUP, ROOT_INO, &Body::new().cstr("x")).ok();
    k.call(READDIRPLUS, ROOT_INO, &plus_body(0, 4096)).ok();
    assert_eq!(refs.count(50), 2, "a lookup and a plus entry");
    forget(&mut k, 50, 1);
    barrier(&mut k);
    assert_eq!(refs.forgets_partial(), 1);
    assert!(mock.forgets().is_empty(), "the kernel still holds it");
    forget(&mut k, 50, 1);
    barrier(&mut k);
    assert_eq!(mock.forgets(), vec![50]);
    assert!(refs.is_empty());
    k.finish();
}

/// `KernelEntries` coverage per name (`dentries`): a name handed out with
/// a node id may be invalidated, until its TTL and slack have passed; a
/// name listed name-only installed nothing, a foreign name of the same
/// directory was never handed out, and an entry with a zero TTL is never
/// a valid dentry.
#[test]
fn entry_invalidations_cover_names_handed_by_readdirplus() {
    let PlusSession {
        mut k, mock, sink, ..
    } = plus_session();
    let entry_inval = |name: &str| Invalidation::Entry {
        parent: 5,
        name: name.into(),
    };
    let quiet = Duration::from_millis(300);
    let mut zero = plus_dirent(32, 4, FileKind::File, "z");
    zero.entry.as_mut().unwrap().attr.ttl = Duration::ZERO;
    mock.always_readdir(Script::ok(vec![
        plus_dirent(30, 1, FileKind::File, "p"),
        dirent(31, 2, FileKind::File, "n"),
        dirent(5, 3, FileKind::Dir, ".."),
        zero,
    ]));
    k.call(READDIRPLUS, 5, &plus_body(0, 8192)).ok();
    sink.invalidate(&[
        entry_inval("foreign"),
        entry_inval("n"),
        entry_inval(".."),
        entry_inval("z"),
    ]);
    assert_quiet(
        &mut k,
        quiet,
        "name-only, foreign and zero-TTL names hold nothing",
    );
    sink.invalidate(&[entry_inval("foreign"), entry_inval("p")]);
    assert_eq!(inval_entry(&k.recv()), (5, "p".into()));
    assert!(k.recv_within(quiet).is_none());

    // Written for a listed name the moment the reply is out: what the
    // engine releases after it answered a page it held back.
    mock.always_readdir(Script::Defer {
        after: Duration::ZERO,
        result: Ok(vec![plus_dirent(33, 1, FileKind::File, "late")]),
    });
    for _ in 0..100 {
        k.call(READDIRPLUS, 5, &plus_body(0, 8192)).ok();
        sink.invalidate(&[entry_inval("late")]);
        assert_eq!(inval_entry(&k.recv()), (5, "late".into()));
    }
    k.finish();
}

/// Plan 42 F21 on a plus page: every entry is marked for the task that
/// listed, and a namespace change of any of them after the page was
/// written finds its mark; one that happened while the page was being
/// made is noticed before the entry is written. (A per-entry
/// `replying` would keep only the last entry's mark.)
#[test]
fn a_plus_entry_gets_the_w3b_notice_when_its_inode_changed_meanwhile() {
    let PlusSession {
        mut k, mock, sink, ..
    } = plus_session();
    mock.always_rename(Script::ok(constellation_vfs::Renamed::default()));
    let rename_moving = |k: &mut Kernel, pid: u32, ino: u64| {
        mock.always_rename(Script::ok(constellation_vfs::Renamed {
            moved: Some(ino),
            exchanged: None,
        }));
        let (n, r) = call_noticed_as(
            k,
            pid,
            op::RENAME,
            5,
            &Body::new().u64(6).cstr("f").cstr("g"),
        );
        r.ok();
        noticed_inodes(&n)
    };
    mock.always_getattr(Script::ok(attr(9, FileKind::File)));
    mock.always_readdir(Script::Defer {
        after: Duration::from_millis(400),
        result: Ok(vec![
            plus_dirent(60, 1, FileKind::File, "x"),
            plus_dirent(61, 2, FileKind::File, "y"),
            plus_dirent(62, 3, FileKind::File, "z"),
        ]),
    });
    let (lister, writer) = (Task::spawn(), Task::spawn());
    let held = k.send_as(
        READDIRPLUS,
        5,
        (1000, 100, lister.pid()),
        &plus_body(0, 4096).0,
    );
    std::thread::sleep(Duration::from_millis(100));
    // Another task renames x while the page is being made: no reply of it
    // was marked yet, so nothing is written for the rename ...
    assert_eq!(rename_moving(&mut k, writer.pid(), 60), Vec::<u64>::new());
    // ... and the page writes the notice itself, for x only.
    let (n, r) = collect_until(&mut k, held);
    assert_eq!(noticed_inodes(&n), vec![60]);
    assert_eq!(parse_plus(r.ok()).len(), 3);
    // The page is written, the lister has sent nothing since: a change of
    // any of its entries is noticed, once each.
    assert_eq!(rename_moving(&mut k, writer.pid(), 61), vec![61]);
    assert_eq!(rename_moving(&mut k, writer.pid(), 61), Vec::<u64>::new());
    assert_eq!(rename_moving(&mut k, writer.pid(), 62), vec![62]);
    assert_eq!(rename_moving(&mut k, writer.pid(), 62), Vec::<u64>::new());
    // The lister's next request installed the rest of the page.
    let (n, r) = call_noticed_as(&mut k, lister.pid(), op::GETATTR, 9, &GETATTR_BODY());
    r.ok();
    assert!(n.is_empty());
    assert_eq!(rename_moving(&mut k, writer.pid(), 62), Vec::<u64>::new());
    drop(sink);
    k.finish();
}

/// Q2: a lister outside the mount's pid namespace marks one inode at a
/// time and the table holds `MARKS_MAX` (32 768) of them. Past that the
/// entries go name-only — no attributes, no reference — and no notice is
/// written for them (one per entry would be a storm, and each would
/// make the kernel reject the attributes of the page).
#[test]
fn a_pid0_listing_past_the_watch_bound_degrades_to_name_only() {
    let PlusSession {
        mut k,
        mock,
        refs,
        sink,
        plus,
        ..
    } = plus_session();
    const TOTAL: u64 = 36_000;
    const FIRST: u64 = 100_000;
    mock.always_readdir(Script::With(Arc::new(|call| {
        let Args::Readdir { cookie, .. } = &call.args else {
            unreachable!()
        };
        Ok((*cookie + 1..=TOTAL.min(*cookie + 1000))
            .map(|i| plus_dirent(FIRST + i, i, FileKind::File, &format!("f{i:05}")))
            .collect())
    })));
    let mut cookie = 0;
    let mut seen: Vec<PlusRec> = Vec::new();
    loop {
        let unique = k.send_as(
            READDIRPLUS,
            1,
            (1000, 100, 0),
            &plus_body(cookie, 100_000).0,
        );
        let (notices, r) = collect_until(&mut k, unique);
        assert!(notices.is_empty(), "no notice per entry");
        let recs = parse_plus(r.ok());
        let Some(last) = recs.last() else { break };
        cookie = last.off;
        seen.extend(recs);
    }
    assert_eq!(seen.len() as u64, TOTAL);
    let linked = seen.iter().filter(|r| r.nodeid != 0).count();
    assert!(
        (32_000..=33_000).contains(&linked),
        "{linked} entries had attributes"
    );
    // The bound is crossed once, for good: nothing is linked after it.
    let first_bare = seen.iter().position(|r| r.nodeid == 0).unwrap();
    assert!(seen[first_bare..].iter().all(|r| r.nodeid == 0));
    for r in &seen[first_bare..] {
        assert_eq!(r.d_ino, FIRST + r.off, "the name still has its inode");
        assert!(r.attr.is_none());
        assert_eq!(refs.count(r.d_ino), 0, "no reference for {r:?}");
    }
    assert_eq!(refs.len(), linked);
    // Counted: the ones with attributes, and the rest as `watch_full`.
    let c = plus.counts();
    assert_eq!(c.entries, linked as u64);
    assert_eq!(
        c.name_only
            .iter()
            .find(|(w, _)| *w == "watch_full")
            .unwrap()
            .1,
        TOTAL - linked as u64
    );
    assert_eq!(c.name_only_total(), TOTAL - linked as u64);
    drop(sink);
    k.finish();
}

/// Plan 42 §5.2.1 (A3): a plus entry of a regular file with a size other
/// than the one last handed to the kernel makes the kernel drop the
/// file's pages when it installs the entry, as a `LOOKUP` reply does: the
/// next write of the file, if a read fetched its pages meanwhile, is
/// answered after a repair, not before.
#[test]
fn a_plus_file_entry_with_a_new_size_arms_a3() {
    let PlusSession {
        mut k, mock, sink, ..
    } = plus_session();
    let p = page();
    mock.always_open(Script::ok(stamped(9, 5)));
    mock.always_read(Script::ok(ReadData::from_vec(vec![0; p as usize])));
    mock.always_write(Script::ok(p as u32));
    let r = k.call(op::OPEN, 50, &Body::new().i32(RW).u32(0));
    let _ = open_out(&r);
    read_req(&mut k, 50, 9, 0, p as u32).ok();
    // The open's drop, claimed by a repaired write.
    let unique = write_send(&mut k, 50, 9, 0, &vec![1; p as usize], 0);
    assert_eq!(inval_inode(&k.recv()).1, 0);
    assert_eq!(k.recv().unique, unique);
    // Nothing armed now.
    read_req(&mut k, 50, 9, 0, p as u32).ok();
    let unique = write_send(&mut k, 50, 9, 0, &vec![2; p as usize], 0);
    assert_eq!(k.recv().unique, unique, "answered at once");
    // A listing hands the kernel the file with a size it has not seen.
    mock.always_readdir(Script::ok(vec![plus_dirent(50, 1, FileKind::File, "f")]));
    k.call(READDIRPLUS, 5, &plus_body(0, 4096)).ok();
    read_req(&mut k, 50, 9, 0, p as u32).ok();
    let unique = write_send(&mut k, 50, 9, 0, &vec![3; p as usize], 0);
    assert_eq!(
        inval_inode(&k.recv()).1,
        0,
        "armed by the listing: the pages are repaired"
    );
    assert_eq!(k.recv().unique, unique);
    // The size the kernel has been handed (the writes extended the file to
    // a page) again drops nothing.
    let mut same = plus_dirent(50, 1, FileKind::File, "f");
    same.entry.as_mut().unwrap().attr.size = p;
    mock.always_readdir(Script::ok(vec![same]));
    k.call(READDIRPLUS, 5, &plus_body(0, 4096)).ok();
    read_req(&mut k, 50, 9, 0, p as u32).ok();
    let unique = write_send(&mut k, 50, 9, 0, &vec![4; p as usize], 0);
    assert_eq!(k.recv().unique, unique, "the same size arms nothing");
    drop(sink);
    k.finish();
}

/// K3: a kernel that negotiated plus under an earlier image keeps asking
/// after a resume whose knob is `off`, and an error would reach `getdents`
/// (no `ENOSYS` fallback). It is served, every entry name-only: nothing
/// is linked, so nothing is counted, and the view is not asked for
/// attributes.
#[test]
fn a_resumed_session_serves_readdirplus_with_the_knob_off() {
    let PlusSession {
        mut k,
        mock,
        refs,
        plus,
        ..
    } = plus_session_with(
        constellation_frontend_fuse::ReaddirPlus::Off,
        Default::default(),
        PLUS_FLAGS,
    );
    assert_eq!(k.init.u32_at(12) & DO_READDIRPLUS, 0, "not asked for");
    mock.always_readdir(Script::ok(vec![
        dirent(1, 1, FileKind::Dir, "."),
        plus_dirent(70, 2, FileKind::File, "a"),
        plus_dirent(71, 3, FileKind::Dir, "b"),
    ]));
    let recs = parse_plus(k.call(READDIRPLUS, 1, &plus_body(0, 4096)).ok());
    assert_eq!(recs.len(), 3);
    for r in &recs {
        assert_eq!(r.nodeid, 0, "{r:?}");
        assert!(r.attr.is_none());
    }
    assert_eq!(
        recs.iter().map(|r| r.d_ino).collect::<Vec<_>>(),
        vec![1, 70, 71]
    );
    assert!(refs.is_empty());
    // Every entry of the page is name-only for the knob, the dot too.
    let c = plus.counts();
    assert_eq!((c.pages, c.entries, c.name_only_total()), (1, 0, 3));
    assert_eq!(c.name_only[0], ("knob_off", 3));
    assert!(matches!(
        mock.last_call().unwrap().args,
        Args::Readdir { plus: false, .. }
    ));
    k.finish();
}

/// The P7 review's rule on the adapter's side: an entry the reply buffer
/// does not take is not a reference and not a mark — the kernel never
/// sees it, so it would be an inode held for good and a notice for
/// nothing.
#[test]
fn an_entry_the_buffer_refused_is_neither_counted_nor_marked() {
    let PlusSession {
        mut k,
        mock,
        refs,
        sink,
        ..
    } = plus_session();
    mock.always_readdir(Script::ok(vec![
        plus_dirent(60, 1, FileKind::File, "x"),
        plus_dirent(61, 2, FileKind::File, "y"),
    ]));
    let (lister, writer) = (Task::spawn(), Task::spawn());
    // Room for one record (160 bytes).
    let unique = k.send_as(
        READDIRPLUS,
        5,
        (1000, 100, lister.pid()),
        &plus_body(0, 200).0,
    );
    let (n, r) = collect_until(&mut k, unique);
    assert!(n.is_empty());
    assert_eq!(parse_plus(r.ok()).len(), 1);
    assert_eq!((refs.count(60), refs.count(61)), (1, 0));
    let mut moving = |ino: u64| {
        mock.always_rename(Script::ok(constellation_vfs::Renamed {
            moved: Some(ino),
            exchanged: None,
        }));
        let (n, r) = call_noticed_as(
            &mut k,
            writer.pid(),
            op::RENAME,
            5,
            &Body::new().u64(6).cstr("f").cstr("g"),
        );
        r.ok();
        noticed_inodes(&n)
    };
    assert_eq!(moving(61), Vec::<u64>::new(), "y was never sent");
    assert_eq!(moving(60), vec![60], "x was");
    drop(sink);
    k.finish();
}

/// K4: the kernel skips a plus page's `.` and `..` without taking a lookup
/// and never forgets them, so they go name-only even when a view hands
/// them with attributes: a count for one would hold its inode for good.
#[test]
fn dot_entries_of_a_plus_page_are_name_only() {
    let PlusSession {
        mut k, mock, refs, ..
    } = plus_session();
    mock.always_readdir(Script::ok(vec![
        plus_dirent(5, 1, FileKind::Dir, "."),
        plus_dirent(80, 2, FileKind::Dir, ".."),
        plus_dirent(81, 3, FileKind::File, "f"),
    ]));
    let recs = parse_plus(k.call(READDIRPLUS, 5, &plus_body(0, 4096)).ok());
    assert_eq!(
        recs.iter()
            .map(|r| (r.nodeid, r.d_ino, r.name.as_str()))
            .collect::<Vec<_>>(),
        vec![(0, 5, "."), (0, 80, ".."), (81, 81, "f")]
    );
    assert!(recs[..2].iter().all(|r| r.attr.is_none()));
    assert_eq!(
        (refs.count(5), refs.count(80), refs.count(81), refs.len()),
        (0, 0, 1, 1)
    );
    k.finish();
}

/// `setsockopt(SOL_SOCKET, opt, v)` on `s`.
fn set_sockopt(s: &UnixDatagram, opt: libc::c_int, v: libc::c_int) {
    use std::os::fd::AsRawFd;
    // SAFETY: a valid descriptor and an `int` option of the right size.
    let rc = unsafe {
        libc::setsockopt(
            s.as_raw_fd(),
            libc::SOL_SOCKET,
            opt,
            (&v as *const libc::c_int).cast(),
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        )
    };
    assert_eq!(rc, 0, "{}", std::io::Error::last_os_error());
}

/// `s`'s send buffer size (`SO_SNDBUF`, as the kernel set it).
fn sndbuf(s: &UnixDatagram) -> usize {
    use std::os::fd::AsRawFd;
    let mut v: libc::c_int = 0;
    let mut len = std::mem::size_of::<libc::c_int>() as libc::socklen_t;
    // SAFETY: a valid descriptor, `v` and `len` describe an `int`.
    let rc = unsafe {
        libc::getsockopt(
            s.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_SNDBUF,
            (&mut v as *mut libc::c_int).cast(),
            &mut len,
        )
    };
    assert_eq!(rc, 0, "{}", std::io::Error::last_os_error());
    v as usize
}

/// The bytes `s` has sent that its peer has not read yet (`SIOCOUTQ`: a
/// Unix socket's `sk_wmem_alloc`, what its send buffer is full of).
fn unread(s: &UnixDatagram) -> usize {
    use std::os::fd::AsRawFd;
    let mut v: libc::c_int = 0;
    // SAFETY: a valid descriptor; `SIOCOUTQ` writes an `int`.
    let rc = unsafe { libc::ioctl(s.as_raw_fd(), libc::TIOCOUTQ, &mut v) };
    assert_eq!(rc, 0, "{}", std::io::Error::last_os_error());
    v as usize
}

/// Plan 40 §4.4/§4.7: the kernel may forget a plus entry's lookup as soon
/// as it has read the page, on another worker, before the thread that
/// wrote the page runs again; counted after the write, a partial forget
/// then finds the count one short and reaps an inode the kernel still
/// holds (and a whole one is `Unknown`, kept for good). So the page's
/// references are taken, and its names recorded for the entry
/// invalidations, before its bytes are written. Shown with the write held
/// open: the daemon's send buffer is filled with replies the test does
/// not read, so the page's write blocks inside the reply, and while it
/// does the reference is counted and an invalidation of the name is
/// written (it waits behind the page) instead of being skipped as one for
/// a name the kernel cannot hold. Deterministic: a write after the
/// accounting is held until the test reads, whatever the scheduling.
#[test]
fn a_plus_pages_references_and_names_are_recorded_before_its_bytes_go() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
    let (kernel_side, daemon_side) = UnixDatagram::pair().expect("socketpair");
    // The smallest send buffer the kernel allows (it doubles the value
    // and floors it): a few unread replies fill it.
    set_sockopt(&daemon_side, libc::SO_SNDBUF, 1);
    let probe = daemon_side.try_clone().unwrap();
    let PlusSession {
        mut k,
        mock,
        refs,
        sink,
        ..
    } = plus_session_on(
        constellation_frontend_fuse::ReaddirPlus::Auto,
        Default::default(),
        PLUS_FLAGS,
        (kernel_side, daemon_side),
    );
    mock.always_getattr(Script::ok(attr(ROOT_INO, FileKind::Dir)));
    let (go, gate) = std::sync::mpsc::channel::<()>();
    let gate = std::sync::Mutex::new(gate);
    mock.always_readdir(Script::DeferWith {
        after: Duration::ZERO,
        f: Arc::new(move |_| {
            let _ = gate.lock().unwrap().recv();
            Ok(vec![plus_dirent(40, 1, FileKind::File, "d")])
        }),
    });
    let page = k.send(READDIRPLUS, 5, &plus_body(0, 4096).0);
    // Replies nobody reads, until the daemon's next write blocks.
    let full = sndbuf(&probe);
    let mut pending = vec![page];
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while unread(&probe) < full {
        assert!(
            std::time::Instant::now() < deadline,
            "the send buffer never filled ({} of {full})",
            unread(&probe)
        );
        pending.push(k.send(op::GETATTR, ROOT_INO, &GETATTR_BODY().0));
        std::thread::sleep(Duration::from_millis(2));
    }
    // The page is made and answered now; its write cannot complete.
    go.send(()).unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while refs.count(40) == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "no reference while the page's write is held: counted after the bytes"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(unread(&probe) >= full, "nothing was read meanwhile");
    // An invalidation of the name blocks behind the page; one that finds
    // the name not recorded returns at once, and is tried again.
    let stop = Arc::new(AtomicBool::new(false));
    let tries = Arc::new(AtomicUsize::new(0));
    let inval = std::thread::spawn({
        let (stop, tries) = (stop.clone(), tries.clone());
        move || {
            while !stop.load(SeqCst) {
                sink.invalidate(&[Invalidation::Entry {
                    parent: 5,
                    name: "d".into(),
                }]);
                tries.fetch_add(1, SeqCst);
            }
            sink
        }
    });
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    let mut last = tries.load(SeqCst);
    loop {
        std::thread::sleep(Duration::from_millis(300));
        let now = tries.load(SeqCst);
        if now == last {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "{now} invalidations of the name skipped while its page was held: \
             recorded after the bytes"
        );
        last = now;
    }
    // Let everything go.
    stop.store(true, SeqCst);
    let mut answer = None;
    while !pending.is_empty() {
        let r = k.recv();
        if r.unique == 0 {
            continue; // the invalidation
        }
        let at = pending.iter().position(|u| *u == r.unique).unwrap();
        pending.swap_remove(at);
        if r.unique == page {
            answer = Some(r);
        }
    }
    let sink = inval.join().unwrap();
    while let Some(r) = k.recv_within(Duration::from_millis(200)) {
        assert_eq!(r.unique, 0, "only the invalidation is left");
    }
    let recs = parse_plus(answer.unwrap().ok());
    assert_eq!(recs.iter().map(|r| r.nodeid).collect::<Vec<_>>(), vec![40]);
    // The kernel's forget of it is the last lookup, never an unknown one.
    forget(&mut k, 40, 1);
    barrier(&mut k);
    assert_eq!(mock.forgets(), vec![40]);
    assert_eq!((refs.forgets_unknown(), refs.count(40)), (0, 0));
    drop(sink);
    k.finish();
}
