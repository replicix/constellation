//! The filesystem manager, one operation at a time, against a private
//! registry, private host dirs and local-directory backends: no process
//! environment is read or changed (`Manager::at`, [`TestDirs`]).

use super::*;
use crate::e2e_pin::{self, PinTarget};
use crate::registry::{FsOverrides, MountEntry};
use constellation_control::proto::types::{UnlockCredentials, UnshippedReport};
use constellation_control::proto::{ErrorKind, Secret};
use constellation_fs_core::types::ROOT_INO;
use constellation_meta::MetaStore;
use constellation_store_s3::{ChunkStore, FsMeta};
use object_store::ObjectStoreExt;
use replicix_objcas::PreflightCheck;
use std::path::Path;
use std::sync::Mutex;
use zeroize::Zeroizing;

/// Host dirs under one temp dir.
struct TestDirs(PathBuf);

impl constellation_platform::Dirs for TestDirs {
    fn config_dir(&self) -> std::io::Result<PathBuf> {
        Ok(self.0.join("config"))
    }
    fn data_dir(&self) -> std::io::Result<PathBuf> {
        Ok(self.0.join("data"))
    }
    fn runtime_dir(&self) -> std::io::Result<PathBuf> {
        Ok(self.0.join("run"))
    }
}

struct Fixture {
    manager: Manager,
    rt: tokio::runtime::Runtime,
    // Last: the store and what writes to it end before the folder goes.
    dir: tempfile::TempDir,
}

/// [`TestDirs`] whose data dir cannot be located (no `HOME`, say).
struct NoDataDir(PathBuf);

impl constellation_platform::Dirs for NoDataDir {
    fn config_dir(&self) -> std::io::Result<PathBuf> {
        Ok(self.0.join("config"))
    }
    fn data_dir(&self) -> std::io::Result<PathBuf> {
        Err(std::io::Error::new(std::io::ErrorKind::NotFound, "no HOME"))
    }
    fn runtime_dir(&self) -> std::io::Result<PathBuf> {
        Ok(self.0.join("run"))
    }
}

impl Fixture {
    fn new() -> Fixture {
        Fixture::with_dirs(|root| Arc::new(TestDirs(root)))
    }

    fn with_dirs(dirs: impl FnOnce(PathBuf) -> Arc<dyn constellation_platform::Dirs>) -> Fixture {
        let dir = tempfile::tempdir().unwrap();
        let host = HostServices {
            dirs: dirs(dir.path().to_path_buf()),
            ..HostServices::native()
        };
        let manager = Manager::at(dir.path().join("config/registry.toml"), host)
            .with_meta_wait(Duration::from_secs(2));
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        Fixture { dir, manager, rt }
    }

    /// A local backend URL (an existing, empty directory).
    fn backend(&self, name: &str) -> String {
        let path = self.dir.path().join("s3").join(name);
        std::fs::create_dir_all(&path).unwrap();
        path.display().to_string()
    }

    fn meta_json(&self, url: &str) -> PathBuf {
        Path::new(url).join("meta.json")
    }

    fn create(&self, req: CreateRequest, hooks: &mut Hooks) -> Result<Created, ControlError> {
        self.rt.block_on(self.manager.create(req, hooks))
    }

    fn named(&self, name: &str, url: &str, existing: Existing) -> CreateRequest {
        CreateRequest {
            name: Some(name.to_string()),
            ..CreateRequest::new(url, existing)
        }
    }

    fn pin(&self, key: &str) -> Option<e2e_pin::E2ePin> {
        e2e_pin::pinned(&self.manager.pins().unwrap(), key).unwrap()
    }

    fn passwd(&self, name: &str, old: &str, new: &str) -> Result<PasswdOutcome, ControlError> {
        let url = self.manager.entry(name).unwrap().unwrap().s3;
        let req = PasswdRequest {
            pin: PinTarget::named(name, &url),
            url,
            credentials: None,
        };
        let (old, new) = (old.to_string(), new.to_string());
        let mut secrets = move || Ok((Zeroizing::new(old.clone()), Zeroizing::new(new.clone())));
        self.rt.block_on(self.manager.passwd(req, &mut secrets))
    }

    fn export(
        &self,
        name: &str,
        force: bool,
        daemons: &dyn Daemons,
    ) -> Result<Vec<ExportNote>, ControlError> {
        let notes = Mutex::new(Vec::new());
        let mut note = |n| notes.lock().unwrap().push(n);
        self.rt
            .block_on(self.manager.export(name, force, daemons, &mut note))?;
        Ok(notes.into_inner().unwrap())
    }

    /// A registered filesystem whose state dir exists (a daemon log in
    /// it) but holds no replica.
    fn registered(&self, name: &str) -> PathBuf {
        let url = self.backend(name);
        self.create(
            self.named(name, &url, Existing::Refuse),
            &mut Hooks::default(),
        )
        .unwrap();
        let dir = self.manager.entry(name).unwrap().unwrap().state_dir;
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("daemon.log"), b"x").unwrap();
        dir
    }
}

/// What a create asked for, and the passphrase it is given.
#[derive(Default)]
struct Hooks {
    passphrase: Option<String>,
    asked: usize,
    preflights: usize,
}

impl Hooks {
    fn with(passphrase: &str) -> Hooks {
        Hooks {
            passphrase: Some(passphrase.to_string()),
            ..Hooks::default()
        }
    }
}

impl CreateHooks for Hooks {
    fn preflight(&mut self, checks: &[PreflightCheck]) {
        assert!(!checks.is_empty());
        self.preflights += 1;
    }
    fn passphrase(&mut self) -> Result<Zeroizing<String>, ControlError> {
        self.asked += 1;
        self.passphrase
            .clone()
            .map(Zeroizing::new)
            .ok_or_else(|| ControlError::invalid("aborted at the prompt"))
    }
}

fn read_meta(path: &Path) -> FsMeta {
    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
}

#[test]
fn create_registers_pins_and_keeps_the_gossip_secret_of_an_e2e_filesystem_private() {
    let f = Fixture::new();
    let plain = f.backend("plain");
    let mut hooks = Hooks::default();
    let created = f
        .create(f.named("plain", &plain, Existing::Refuse), &mut hooks)
        .unwrap();
    assert!(created.created && !created.raced);
    assert_eq!((hooks.preflights, hooks.asked), (1, 0));
    assert!(read_meta(&f.meta_json(&plain)).gossip_secret.is_some());
    let entry = f.manager.entry("plain").unwrap().unwrap();
    assert_eq!(entry.s3, plain);
    // The default state dir is the manager's host's.
    assert_eq!(entry.state_dir, f.dir.path().join("data/plain"));
    assert!(!f.pin("plain").unwrap().e2e);

    let secret = f.backend("secret");
    let mut hooks = Hooks::with("pw");
    let req = CreateRequest {
        e2e: true,
        ..f.named("secret", &secret, Existing::Refuse)
    };
    let created = f.create(req, &mut hooks).unwrap();
    assert_eq!(hooks.asked, 1);
    let meta = read_meta(&f.meta_json(&secret));
    assert!(meta.e2e && meta.keyring.is_some());
    assert_eq!(
        meta.gossip_secret, None,
        "an E2E gossip secret in meta.json"
    );
    assert_eq!(meta.uuid, created.meta.uuid);
    meta.unlock("pw").unwrap();
    let pin = f.pin("secret").unwrap();
    assert!(pin.e2e && pin.master_fingerprint.is_none());
}

#[test]
fn an_aborted_or_empty_passphrase_writes_nothing() {
    let f = Fixture::new();
    let url = f.backend("e2e");
    for passphrase in [None, Some("")] {
        let mut hooks = Hooks {
            passphrase: passphrase.map(str::to_string),
            ..Hooks::default()
        };
        let req = CreateRequest {
            e2e: true,
            ..f.named("e2e", &url, Existing::Compare)
        };
        let e = f.create(req, &mut hooks).unwrap_err();
        assert_eq!(e.kind, ErrorKind::Invalid, "{e:?}");
        assert!(
            !f.meta_json(&url).exists(),
            "{passphrase:?} left a meta.json"
        );
        assert!(f.manager.entry("e2e").unwrap().is_none());
    }
}

#[test]
fn an_existing_filesystem_is_refused_compared_or_accepted() {
    let f = Fixture::new();
    let url = f.backend("fs");
    let first = f
        .create(f.named("fs", &url, Existing::Refuse), &mut Hooks::default())
        .unwrap();

    // `fs create`: refused before any preflight or prompt.
    let mut hooks = Hooks::with("pw");
    let e = f
        .create(f.named("fs", &url, Existing::Refuse), &mut hooks)
        .unwrap_err();
    assert_eq!(e.code, Some(Code::Exists));
    assert!(e.message.contains("already exists"), "{}", e.message);
    assert_eq!((hooks.preflights, hooks.asked), (0, 0));

    // `fs.create`: the same parameters answer the same uuid ...
    let again = f
        .create(f.named("fs", &url, Existing::Compare), &mut hooks)
        .unwrap();
    assert!(!again.created);
    assert_eq!(again.meta.uuid, first.meta.uuid);
    // ... other ones name what is there.
    let req = CreateRequest {
        chunk_size: Some(2 * 1024 * 1024),
        e2e: true,
        ..f.named("fs", &url, Existing::Compare)
    };
    let e = f.create(req.clone(), &mut hooks).unwrap_err();
    assert_eq!(e.code, Some(Code::Exists));
    let details = e.details.unwrap().0;
    let existing = &details["existing"];
    assert!(existing.get("chunk_size").is_some() && existing.get("e2e").is_some());
    assert_eq!((hooks.preflights, hooks.asked), (0, 0));

    // `serve --create`: whatever is there.
    let accepted = f
        .create(
            CreateRequest {
                existing: Existing::Accept,
                ..req
            },
            &mut hooks,
        )
        .unwrap();
    assert_eq!(accepted.meta.uuid, first.meta.uuid);
}

#[test]
fn a_name_is_repointed_only_while_its_state_dir_is_not_in_use() {
    let f = Fixture::new();
    let (a, b, c) = (f.backend("a"), f.backend("b"), f.backend("c"));
    f.create(f.named("fs", &a, Existing::Refuse), &mut Hooks::default())
        .unwrap();
    // Never mounted: the test suites' fixed names are reused this way.
    f.create(f.named("fs", &b, Existing::Refuse), &mut Hooks::default())
        .unwrap();
    let entry = f.manager.entry("fs").unwrap().unwrap();
    assert_eq!(entry.s3, b);

    // A replica in its state dir: refused, before anything is made at
    // the new URL.
    std::fs::create_dir_all(entry.state_dir.join("meta.db")).unwrap();
    for existing in [Existing::Refuse, Existing::Compare] {
        let e = f
            .create(f.named("fs", &c, existing), &mut Hooks::default())
            .unwrap_err();
        assert_eq!(e.code, Some(Code::Exists), "{e:?}");
        assert!(e.message.contains("is in use"), "{}", e.message);
        assert_eq!(e.details.unwrap().0["s3"], serde_json::json!(b));
        assert!(!f.meta_json(&c).exists());
        assert_eq!(f.manager.entry("fs").unwrap().unwrap().s3, b);
    }
    // A daemon still starting (its lock held, no replica yet): `mount
    // --s3` refuses too.
    std::fs::remove_dir_all(entry.state_dir.join("meta.db")).unwrap();
    let lock =
        replicix_platform_lite::open_lock_file(&entry.state_dir.join("daemon.lock")).unwrap();
    let held = constellation_platform::native()
        .file_lock
        .try_lock(lock)
        .unwrap()
        .unwrap();
    let mut reg = f.manager.registry_locked().unwrap();
    let e = f
        .manager
        .save_mount(&mut reg, "fs", Some(&c), None, FsOverrides::default())
        .unwrap_err();
    assert!(e.message.contains("is in use"), "{}", e.message);
    drop(held);
    let secret = Some("s3://made-up:pw@bucket");
    let e = f
        .manager
        .save_mount(&mut reg, "fs", secret, None, FsOverrides::default())
        .unwrap_err();
    assert!(e.message.contains("no bucket name"), "{}", e.message);
    let entry = f
        .manager
        .save_mount(&mut reg, "fs", Some(&c), None, FsOverrides::default())
        .unwrap();
    assert_eq!(entry.s3, c);
}

/// A name that comes into use while a create of it elsewhere is under way
/// (here, during the passphrase prompt) makes nothing at the new URL. It
/// used to: the second check ran after the conditional PUT, which left an
/// unregistered filesystem there that a retry called "already exists".
#[test]
fn a_name_that_comes_into_use_during_a_create_makes_nothing() {
    struct Mounted(PathBuf);
    impl CreateHooks for Mounted {
        fn passphrase(&mut self) -> Result<Zeroizing<String>, ControlError> {
            std::fs::create_dir_all(self.0.join("meta.db")).unwrap();
            Ok(Zeroizing::new("pw".into()))
        }
    }
    let f = Fixture::new();
    let (a, b) = (f.backend("a"), f.backend("b"));
    f.create(f.named("fs", &a, Existing::Refuse), &mut Hooks::default())
        .unwrap();
    let state_dir = f.manager.entry("fs").unwrap().unwrap().state_dir;
    let req = CreateRequest {
        e2e: true,
        ..f.named("fs", &b, Existing::Refuse)
    };
    let e =
        f.rt.block_on(f.manager.create(req, &mut Mounted(state_dir)))
            .unwrap_err();
    assert_eq!(e.code, Some(Code::Exists), "{e:?}");
    assert!(!f.meta_json(&b).exists(), "made at the new URL");
    assert_eq!(f.manager.entry("fs").unwrap().unwrap().s3, a);
}

#[test]
fn a_name_is_one_path_component() {
    let f = Fixture::new();
    let url = f.backend("x");
    for name in ["", ".", "..", "a/b", "../x", "a:b", "a\nb"] {
        let e = f
            .create(f.named(name, &url, Existing::Refuse), &mut Hooks::default())
            .unwrap_err();
        assert_eq!(e.kind, ErrorKind::Invalid, "{name:?}: {e:?}");
        assert!(!f.meta_json(&url).exists(), "{name:?}");
        let doc = format!(
            "name = {name:?}\ns3 = {url:?}\nstate_dir = \"\"\nread_only_member = false\n\
             web_ui = 0\nmounts = []\n"
        );
        assert_eq!(
            f.manager.import(&doc, None).unwrap_err().kind,
            ErrorKind::Invalid,
            "{name:?}"
        );
        let mut reg = f.manager.registry_locked().unwrap();
        let e = f
            .manager
            .save_mount(&mut reg, name, Some(&url), None, FsOverrides::default())
            .unwrap_err();
        assert_eq!(e.kind, ErrorKind::Invalid, "{name:?}");
    }
    assert!(f.manager.list().unwrap().is_empty());
}

#[test]
fn a_document_exported_on_one_host_imports_on_another() {
    let f = Fixture::new();
    let url = f.backend("fs");
    f.create(f.named("fs", &url, Existing::Refuse), &mut Hooks::default())
        .unwrap();
    let mut reg = f.manager.registry_locked().unwrap();
    f.manager
        .save_mount(
            &mut reg,
            "fs",
            None,
            None,
            FsOverrides {
                cache_size: Some("2G".into()),
                mount: Some(MountEntry {
                    subtree: "/data".into(),
                    mountpoint: "/mnt/data".into(),
                    fs_name: "fs".into(),
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .unwrap();
    drop(reg);
    let doc = f.manager.export_document("fs").unwrap();
    assert_eq!(
        f.manager.export_document("nope").unwrap_err().kind,
        ErrorKind::NotFound
    );

    let other = Fixture::new();
    let (name, entry) = other.manager.import(&doc, Some("copy".into())).unwrap();
    assert_eq!(name, "copy");
    assert_eq!(entry.s3, url);
    assert_eq!(entry.cache_size, "2G");
    assert_eq!(entry.mounts.len(), 1);
    // The state dir is the importing host's, never the document's.
    assert_eq!(entry.state_dir, other.dir.path().join("data/copy"));
    // Again: the same row. Another URL under that name: refused.
    other.manager.import(&doc, Some("copy".into())).unwrap();
    let elsewhere = doc.replace(&url, "/elsewhere");
    let e = other
        .manager
        .import(&elsewhere, Some("copy".into()))
        .unwrap_err();
    assert_eq!(e.code, Some(Code::Exists));
    assert_eq!(other.manager.entry("copy").unwrap().unwrap().s3, url);
}

/// An E2E filesystem in memory (a local directory cannot take
/// `meta.json`'s conditional update), pinned as `fs create` pins it.
fn in_memory_e2e(f: &Fixture, passphrase: &str, pin: &PinTarget) -> ChunkStore {
    let store = ChunkStore::new(Arc::new(object_store::memory::InMemory::new()));
    let mut meta = FsMeta::new(1024 * 1024, "raw");
    meta.e2e = true;
    meta.gossip_secret = None;
    meta.keyring = Some(replicix_chunkfmt::create_keyring_block(passphrase).unwrap());
    f.rt.block_on(store.create_fs(&meta)).unwrap();
    e2e_pin::record_with(f.manager.pins(), pin, &meta, None);
    store
}

impl Fixture {
    fn passwd_in(
        &self,
        store: &ChunkStore,
        pin: &PinTarget,
        old: &str,
        new: &str,
    ) -> Result<PasswdOutcome, ControlError> {
        let (old, new) = (old.to_string(), new.to_string());
        let mut secrets = move || Ok((Zeroizing::new(old.clone()), Zeroizing::new(new.clone())));
        self.rt
            .block_on(self.manager.passwd_in(store, pin, &mut secrets))
    }
}

#[test]
fn passwd_rewraps_the_master_and_refuses_a_spliced_keyring() {
    let f = Fixture::new();
    let pin = PinTarget::named("fs", "mem://fs");
    let store = in_memory_e2e(&f, "one", &pin);
    let meta = || f.rt.block_on(store.load_fs()).unwrap();
    let wrong = f.passwd_in(&store, &pin, "nope", "two").unwrap_err();
    assert!(
        wrong.message.contains("changing E2E passphrase"),
        "{wrong:?}"
    );
    assert_eq!(
        f.passwd_in(&store, &pin, "one", "").unwrap_err().kind,
        ErrorKind::Invalid
    );
    let outcome = f.passwd_in(&store, &pin, "one", "two").unwrap();
    assert!(outcome.warning.is_none(), "{outcome:?}");
    meta().unlock("two").unwrap();
    assert!(meta().unlock("one").is_err());
    // The first unlock pinned the master key.
    assert!(f.pin("fs").unwrap().master_fingerprint.is_some());

    // Another filesystem's keyring under the same passphrase, spliced
    // into this one's meta.json: refused before anything is rewrapped
    // (it used to be rewrapped and its master pinned).
    let other = in_memory_e2e(&f, "two", &PinTarget::named("other", "mem://other"));
    let mut spliced = meta();
    spliced.keyring = f.rt.block_on(other.load_fs()).unwrap().keyring;
    let path = object_store::path::Path::from("meta.json");
    f.rt.block_on(
        store
            .inner()
            .put(&path, serde_json::to_vec_pretty(&spliced).unwrap().into()),
    )
    .unwrap();
    let e = f.passwd_in(&store, &pin, "two", "three").unwrap_err();
    assert!(
        e.message.contains("other than the one this machine pinned"),
        "{e:?}"
    );
    meta().unlock("two").unwrap();
    assert!(meta().unlock("three").is_err());

    // Plaintext: nothing to change (on a local directory, by URL).
    let plain = f.backend("plain");
    f.create(
        f.named("plain", &plain, Existing::Refuse),
        &mut Hooks::default(),
    )
    .unwrap();
    let e = f.passwd("plain", "a", "b").unwrap_err();
    assert_eq!(e.message, "filesystem is not in E2E mode");
}

/// The keyring rewrapped is the keyring checked: one swapped into
/// `meta.json` after the check (here, while the passphrases are asked
/// for) is not rewrapped. It was: the change re-read `meta.json` and
/// rewrapped whatever block it found there.
#[test]
fn passwd_rewraps_only_the_keyring_it_checked() {
    let f = Fixture::new();
    let pin = PinTarget::named("fs", "mem://fs");
    let store = in_memory_e2e(&f, "pw", &pin);
    let other = in_memory_e2e(&f, "pw", &PinTarget::named("other", "mem://other"));
    let mut spliced = f.rt.block_on(store.load_fs()).unwrap();
    spliced.keyring = f.rt.block_on(other.load_fs()).unwrap().keyring;
    let spliced = serde_json::to_vec_pretty(&spliced).unwrap();
    let inner = store.inner().clone();
    let mut secrets = move || {
        futures::executor::block_on(inner.put(
            &object_store::path::Path::from("meta.json"),
            spliced.clone().into(),
        ))
        .unwrap();
        Ok((Zeroizing::new("pw".into()), Zeroizing::new("pw2".into())))
    };
    let e =
        f.rt.block_on(f.manager.passwd_in(&store, &pin, &mut secrets))
            .unwrap_err();
    assert_eq!(e.kind, ErrorKind::Unavailable, "{e:?}");
    let now = f.rt.block_on(store.load_fs()).unwrap();
    now.unlock("pw").unwrap();
    assert!(
        now.unlock("pw2").is_err(),
        "the swapped keyring was rewrapped"
    );
}

/// The passphrase is changed, and `meta.json` can't be read back: that is no
/// failure, and the user is told to keep both. Fails before: a plain error,
/// with the old passphrase dead.
#[test]
fn passwd_that_cannot_be_read_back_is_not_a_failure() {
    use constellation_store_s3::faulty::{Calls, Fault, FaultyStore, OpKind};
    let f = Fixture::new();
    let pin = PinTarget::named("fs", "mem://fs");
    let made = in_memory_e2e(&f, "one", &pin);
    let meta = f.rt.block_on(made.load_fs()).unwrap();
    let faulty = FaultyStore::new();
    let store = ChunkStore::new(faulty.clone());
    f.rt.block_on(store.create_fs(&meta)).unwrap();
    faulty.clear();
    // (Read before the change, by the change, and after it.)
    faulty.script(OpKind::Get, "meta.json", Calls::From(3), Fault::Status(403));
    let warning = f.passwd_in(&store, &pin, "one", "two").unwrap().warning;
    faulty.clear();
    let warning = warning.expect("not said");
    assert!(warning.contains("keep both"), "{warning}");
    let now = f.rt.block_on(store.load_fs()).unwrap();
    assert!(now.unlock("two").is_ok() && now.unlock("one").is_err());
}

#[test]
fn doctor_reports_each_step() {
    let f = Fixture::new();
    let url = f.backend("fs");
    let report = f.rt.block_on(f.manager.doctor(&url, None)).unwrap();
    assert!(report.usable(), "{report:?}");
    match &report.filesystem {
        Some(FsState::Missing(_)) => {}
        other => panic!("{other:?}"),
    }
    let created = f
        .create(
            CreateRequest::new(&url, Existing::Refuse),
            &mut Hooks::default(),
        )
        .unwrap();
    let report = f.rt.block_on(f.manager.doctor(&url, None)).unwrap();
    match &report.filesystem {
        Some(FsState::Present { uuid, .. }) => assert_eq!(*uuid, created.meta.uuid.to_string()),
        other => panic!("{other:?}"),
    }
    assert_eq!(report.gc_pointer, Some(Ok(())));
    assert!(report.cas.unwrap().unwrap().probes.len() > 1);
}

/// `dir`'s `daemon.lock`, if it is free.
fn daemon_lock(dir: &Path) -> Option<replicix_platform_lite::LockGuard> {
    let file = replicix_platform_lite::open_lock_file(&dir.join("daemon.lock")).unwrap();
    let host = constellation_platform::native();
    host.file_lock.try_lock(file).unwrap()
}

/// A daemon the export talks to, scripted.
struct FakeDaemons {
    answers: bool,
    leave: Mutex<Option<Result<Result<String, ControlError>, ControlError>>>,
    left: Mutex<Vec<bool>>,
    unshipped: Result<UnshippedReport, ControlError>,
    /// How often it is asked before it has read what `unshipped` calls not yet judged.
    behind_for: Mutex<u32>,
}

impl FakeDaemons {
    fn new(answers: bool, leave: Result<Result<String, ControlError>, ControlError>) -> Self {
        FakeDaemons {
            answers,
            leave: Mutex::new(Some(leave)),
            left: Mutex::new(Vec::new()),
            unshipped: Ok(UnshippedReport::default()),
            behind_for: Mutex::new(u32::MAX),
        }
    }
}

impl Daemons for FakeDaemons {
    fn answers<'a>(&'a self, _: &'a Path) -> futures::future::BoxFuture<'a, bool> {
        Box::pin(async move { self.answers })
    }
    fn unshipped<'a>(
        &'a self,
        _: &'a Path,
    ) -> futures::future::BoxFuture<'a, Result<UnshippedReport, ControlError>> {
        let mut left = self.behind_for.lock().unwrap();
        let mut held = self.unshipped.clone();
        if let (0, Ok(held)) = (*left, &mut held) {
            held.not_yet_judged = 0;
        }
        *left = left.saturating_sub(1);
        Box::pin(async move { held })
    }
    fn leave<'a>(
        &'a self,
        _: &'a Path,
        force: bool,
    ) -> futures::future::BoxFuture<'a, Result<Result<String, ControlError>, ControlError>> {
        self.left.lock().unwrap().push(force);
        let answer = self.leave.lock().unwrap().take().expect("one leave");
        Box::pin(async move { answer })
    }
    fn lock(&self, dir: &Path) -> Result<Option<Box<dyn Send>>, ControlError> {
        Ok(daemon_lock(dir).map(|guard| Box::new(guard) as Box<dyn Send>))
    }
}

/// No daemon answers, and one starts right then: it has the lock, its store is closed
/// and holds nothing yet.
struct StartsNow {
    daemon: Mutex<Option<replicix_platform_lite::LockGuard>>,
}

impl Daemons for StartsNow {
    fn answers<'a>(&'a self, dir: &'a Path) -> futures::future::BoxFuture<'a, bool> {
        *self.daemon.lock().unwrap() = Some(daemon_lock(dir).expect("free"));
        Box::pin(async { false })
    }
    fn unshipped<'a>(
        &'a self,
        _: &'a Path,
    ) -> futures::future::BoxFuture<'a, Result<UnshippedReport, ControlError>> {
        Box::pin(async { Err(ControlError::unavailable("no socket")) })
    }
    fn leave<'a>(
        &'a self,
        _: &'a Path,
        _: bool,
    ) -> futures::future::BoxFuture<'a, Result<Result<String, ControlError>, ControlError>> {
        Box::pin(async { Err(ControlError::unavailable("no socket")) })
    }
    fn lock(&self, dir: &Path) -> Result<Option<Box<dyn Send>>, ControlError> {
        Ok(daemon_lock(dir).map(|guard| Box::new(guard) as Box<dyn Send>))
    }
}

/// (Fails before: with `--force` the store of a daemon starting up was deleted.)
#[test]
fn export_keeps_the_store_of_a_daemon_that_starts_meanwhile() {
    for force in [false, true] {
        let f = Fixture::new();
        let dir = f.registered("fs");
        drop(constellation_meta::Meta::open(dir.join("meta.db")).unwrap());
        let starts = StartsNow {
            daemon: Mutex::new(None),
        };
        let e = f.export("fs", force, &starts).unwrap_err();
        assert!(e.message.contains("is held by a live process"), "{e:?}");
        kept(&f, &dir, "fs");
        drop(starts);
        f.export("fs", force, &gone()).unwrap();
        assert!(!dir.exists());
    }
}

/// A daemon that refused to leave, or doesn't exit, has its directory still.
#[test]
fn export_keeps_the_store_of_a_daemon_that_goes_on() {
    let f = Fixture::new();
    let dir = f.registered("fs");
    drop(constellation_meta::Meta::open(dir.join("meta.db")).unwrap());
    let held = daemon_lock(&dir).expect("free");
    let answers = [
        Ok(Err(ControlError::failed("busy"))),
        Err(ControlError::unavailable("no socket")),
    ];
    for answer in answers {
        let e = f.export("fs", true, &FakeDaemons::new(true, answer));
        let e = e.unwrap_err();
        assert!(e.message.contains("is held by a live process"), "{e:?}");
        kept(&f, &dir, "fs");
    }
    // One that left is waited for.
    let exits = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(500));
        drop(held);
    });
    let leaving = FakeDaemons::new(true, Ok(Ok("left".into())));
    f.export("fs", true, &leaving).unwrap();
    assert!(!dir.exists());
    exits.join().unwrap();
}

/// What can't be deleted leaves the lock's file there too, so that no daemon starts on
/// half a directory unseen; the next export does the rest.
#[cfg(unix)]
#[test]
fn export_removes_the_lock_last() {
    use std::os::unix::fs::PermissionsExt;
    let f = Fixture::new();
    let dir = f.registered("fs");
    let stuck = dir.join("stuck");
    std::fs::create_dir(&stuck).unwrap();
    std::fs::write(stuck.join("f"), "").unwrap();
    let mode = |mode| std::fs::set_permissions(&stuck, PermissionsExt::from_mode(mode)).unwrap();
    mode(0o555);
    let e = f.export("fs", false, &gone()).unwrap_err();
    mode(0o755);
    assert!(e.message.contains("removing"), "{e:?}");
    assert!(dir.join("daemon.lock").exists() && f.manager.entry("fs").unwrap().is_some());
    f.export("fs", false, &gone()).unwrap();
    assert!(!dir.exists());
}

#[test]
fn export_of_a_never_mounted_name_drops_the_row_and_the_dir() {
    let f = Fixture::new();
    let dir = f.registered("fs");
    let daemons = FakeDaemons::new(false, Ok(Ok(String::new())));
    assert_eq!(f.export("fs", false, &daemons).unwrap(), vec![]);
    assert!(
        daemons.left.lock().unwrap().is_empty(),
        "left without a node id"
    );
    assert!(!dir.exists());
    assert!(f.manager.entry("fs").unwrap().is_none());
    let e = f.export("fs", false, &daemons).unwrap_err();
    assert_eq!(e.kind, ErrorKind::NotFound);
}

#[test]
fn export_leaves_through_a_live_daemon_and_stops_at_its_refusal() {
    let f = Fixture::new();
    let dir = f.registered("fs");
    let refusing = FakeDaemons::new(true, Ok(Err(ControlError::failed("busy"))));
    let e = f.export("fs", false, &refusing).unwrap_err();
    assert_eq!(e.message, "leave failed: busy");
    assert!(dir.exists() && f.manager.entry("fs").unwrap().is_some());

    // Forced, but it goes on: its open store is not deleted under it.
    let open = constellation_meta::Meta::open(dir.join("meta.db")).unwrap();
    let refusing = FakeDaemons::new(true, Ok(Err(ControlError::failed("busy"))));
    let e = f.export("fs", true, &refusing).unwrap_err();
    assert!(e.message.contains("another process using it"), "{e:?}");
    assert!(dir.join("meta.db").exists() && f.manager.entry("fs").unwrap().is_some());
    drop(open);
    std::fs::remove_dir_all(dir.join("meta.db")).unwrap();

    let refusing = FakeDaemons::new(true, Ok(Err(ControlError::failed("busy"))));
    let notes = f.export("fs", true, &refusing).unwrap();
    assert_eq!(notes, vec![ExportNote::LeaveRefused("busy".into())]);
    assert_eq!(*refusing.left.lock().unwrap(), vec![true]);
    assert!(!dir.exists() && f.manager.entry("fs").unwrap().is_none());

    let dir = f.registered("fs2");
    let leaving = FakeDaemons::new(true, Ok(Ok("left".into())));
    assert_eq!(
        f.export("fs2", false, &leaving).unwrap(),
        vec![ExportNote::Left("left".into())]
    );
    assert!(!dir.exists());
}

#[test]
fn export_does_not_retire_a_starting_daemon() {
    let f = Fixture::new();
    let dir = f.registered("fs");
    // A node id on record, and a daemon that holds the lock but answers
    // nothing.
    let meta = constellation_meta::Meta::open(dir.join("meta.db")).unwrap();
    meta.kv_set_durable("node_id", "42").unwrap();
    drop(meta);
    let held = daemon_lock(&dir).expect("free");
    let unreachable = FakeDaemons::new(false, Err(ControlError::unavailable("no socket")));
    for force in [false, true] {
        let e = f.export("fs", force, &unreachable).unwrap_err();
        assert!(e.message.contains("is held by a live process"), "{e:?}");
    }
    assert!(dir.join("meta.db").exists());
    assert!(f.manager.entry("fs").unwrap().is_some());
    drop(held);
}

#[test]
fn export_never_deletes_a_dir_that_holds_another_names() {
    let f = Fixture::new();
    let inner = f.registered("inner");
    // A row written before names were checked: `mount ..` made the data
    // dir's parent a state dir.
    let path = f.manager.registry_path().unwrap();
    let mut text = std::fs::read_to_string(&path).unwrap();
    text.push_str(&format!(
        "\n[outer]\ns3 = \"/nowhere\"\nstate_dir = {:?}\nread_only_member = false\nweb_ui = 0\n\
         mounts = []\n",
        f.dir.path().join("data/..").display().to_string()
    ));
    std::fs::write(&path, text).unwrap();
    let daemons = FakeDaemons::new(false, Ok(Ok(String::new())));
    let e = f.export("outer", false, &daemons).unwrap_err();
    assert_eq!(e.kind, ErrorKind::Denied);
    assert!(e.message.contains("refusing to delete it"), "{e:?}");
    assert!(inner.exists() && path.exists());
    assert!(f.manager.entry("outer").unwrap().is_some());
}

/// The runtime dir, another name's cache dir, and a host dir that cannot
/// be located also stop the deletion (they did not).
#[test]
fn export_never_deletes_the_runtime_dir_or_a_cache_dir_and_needs_the_host_dirs() {
    let f = Fixture::new();
    let outer = f.registered("outer");
    let daemons = || FakeDaemons::new(false, Ok(Ok(String::new())));
    // The name's state dir is the runtime dir.
    let path = f.manager.registry_path().unwrap();
    let rows = std::fs::read_to_string(&path).unwrap();
    let run = f.dir.path().join("run");
    std::fs::create_dir_all(&run).unwrap();
    let stored = format!("state_dir = {:?}", outer.display().to_string());
    let moved = format!("state_dir = {:?}", run.display().to_string());
    std::fs::write(&path, rows.replace(&stored, &moved)).unwrap();
    let e = f.export("outer", false, &daemons()).unwrap_err();
    assert!(e.message.contains("holds the runtime dir"), "{e:?}");
    assert!(run.exists());
    std::fs::write(&path, &rows).unwrap();

    // Another name's cache dir inside it.
    let inner = f.backend("inner");
    f.create(
        f.named("inner", &inner, Existing::Refuse),
        &mut Hooks::default(),
    )
    .unwrap();
    let mut reg = f.manager.registry_locked().unwrap();
    f.manager
        .save_mount(
            &mut reg,
            "inner",
            None,
            None,
            FsOverrides {
                cache_dir: Some(outer.join("cache-of-inner").display().to_string()),
                ..Default::default()
            },
        )
        .unwrap();
    drop(reg);
    let e = f.export("outer", false, &daemons()).unwrap_err();
    assert!(e.message.contains("the cache dir of inner"), "{e:?}");
    assert!(outer.exists());

    // A host whose data dir cannot be located deletes nothing.
    let g = Fixture::with_dirs(|root| Arc::new(NoDataDir(root)));
    let url = g.backend("fs");
    let mut reg = g.manager.registry_locked().unwrap();
    let state_dir = g.dir.path().join("state");
    g.manager
        .save_mount(
            &mut reg,
            "fs",
            Some(&url),
            Some(&state_dir),
            FsOverrides::default(),
        )
        .unwrap();
    drop(reg);
    std::fs::create_dir_all(&state_dir).unwrap();
    let e = g.export("fs", false, &daemons()).unwrap_err();
    assert!(e.message.contains("cannot locate the data dir"), "{e:?}");
    assert!(state_dir.exists());
}

#[test]
fn list_and_resolve_read_the_managers_registry() {
    let f = Fixture::new();
    let url = f.backend("fs");
    f.create(f.named("fs", &url, Existing::Refuse), &mut Hooks::default())
        .unwrap();
    let names: Vec<_> = f
        .manager
        .list()
        .unwrap()
        .into_iter()
        .map(|(n, _)| n)
        .collect();
    assert_eq!(names, vec!["fs".to_string()]);
    match f.manager.resolve("fs:/data").unwrap() {
        crate::target::Target::Named { name, path, entry } => {
            assert_eq!((name.as_str(), path.as_deref()), ("fs", Some("/data")));
            assert_eq!(entry.s3, url);
        }
        other => panic!("{other:?}"),
    }
    assert!(matches!(
        f.manager.resolve("other").unwrap(),
        crate::target::Target::Raw(_)
    ));
}

#[test]
fn an_unlock_carries_a_pair_or_a_passphrase_and_never_an_empty_one() {
    let secret = |s: &str| Some(Secret::new(s));
    let half = UnlockCredentials {
        access_key_id: secret("id"),
        ..Default::default()
    };
    assert!(credentials::validate(&half)
        .unwrap_err()
        .message
        .contains("go together"));
    assert!(credentials::validate(&UnlockCredentials::default()).is_err());
    let empty = UnlockCredentials {
        e2e_passphrase: secret(""),
        ..Default::default()
    };
    assert_eq!(
        credentials::validate(&empty).unwrap_err().kind,
        ErrorKind::Invalid
    );
    let full = UnlockCredentials {
        access_key_id: secret("id"),
        secret_access_key: secret("key"),
        e2e_passphrase: secret("pw"),
        ..Default::default()
    };
    assert!(credentials::validate(&full).unwrap());
    let store = constellation_platform::EphemeralSecretStore::new();
    store.replace(&credentials::entries(&full)).unwrap();
    assert_eq!(
        credentials::passphrase(&store).unwrap().unwrap().as_str(),
        "pw"
    );
    let source = CredentialSource::Static(store);
    assert!(credentials::signs(&source));
    // A passphrase alone signs with the environment's chain.
    let passphrase_only = constellation_platform::EphemeralSecretStore::new();
    passphrase_only
        .replace(&credentials::entries(&UnlockCredentials {
            e2e_passphrase: secret("pw"),
            ..Default::default()
        }))
        .unwrap();
    assert!(!credentials::signs(&CredentialSource::Static(
        passphrase_only
    )));
    assert!(credentials::signs(&CredentialSource::AwsDefaultChain));
    assert_eq!(
        credentials::source_passphrase(&source)
            .unwrap()
            .unwrap()
            .as_str(),
        "pw"
    );
}

/// A store with a change of its own that is not in the bucket, claimed by
/// `node_id` if given.
fn unshipped_store(dir: &Path, node_id: Option<&str>) {
    let meta = constellation_meta::Meta::open(dir.join("meta.db")).unwrap();
    if let Some(id) = node_id {
        meta.kv_set_durable("node_id", id).unwrap();
    }
    MetaStore::mkdir(&meta, ROOT_INO, "acked", 0o755, 0, 0).unwrap();
    // (The change and its outcome.)
    assert_eq!(meta.journal_len().unwrap(), 2, "the change is journaled");
}

/// Nothing answers on the control socket.
fn gone() -> FakeDaemons {
    FakeDaemons::new(false, Err(ControlError::unavailable("no socket")))
}

fn kept(f: &Fixture, dir: &Path, name: &str) {
    assert!(dir.join("meta.db").exists(), "the state dir is kept");
    assert!(f.manager.entry(name).unwrap().is_some(), "and the row");
}

/// A store that cannot be opened may hold anything: it was taken for one no
/// node claimed, and deleted.
#[test]
fn export_keeps_a_state_dir_whose_store_cannot_be_read() {
    let f = Fixture::new();
    let dir = f.registered("fs");
    unshipped_store(&dir, Some("42"));
    let marker = dir.join("meta.db/version");
    let version = std::fs::read(&marker).unwrap();
    for broken in [Some(b"a later format".to_vec()), None] {
        match &broken {
            Some(bytes) => std::fs::write(&marker, bytes).unwrap(),
            None => std::fs::remove_file(&marker).unwrap(),
        }
        let e = f.export("fs", false, &gone()).unwrap_err();
        assert!(e.message.contains("nothing removed"), "{e:?}");
        assert!(e.message.contains(dir.to_str().unwrap()), "{e:?}");
        assert!(e.message.contains("--force"), "{e:?}");
        kept(&f, &dir, "fs");
    }
    // Held by a process: the same, and no lock of a daemon to say so.
    std::fs::write(&marker, &version).unwrap();
    let held = constellation_meta::Meta::open(dir.join("meta.db")).unwrap();
    let e = f.export("fs", false, &gone()).unwrap_err();
    assert!(e.message.contains("nothing removed"), "{e:?}");
    kept(&f, &dir, "fs");

    // Nor with --force: whose it is, nobody knows.
    let e = f.export("fs", true, &gone()).unwrap_err();
    assert!(e.message.contains("move the directory away"), "{e:?}");
    kept(&f, &dir, "fs");
    drop(held);
    std::fs::rename(&dir, f.dir.path().join("aside")).unwrap();
    f.export("fs", true, &gone()).unwrap();
    assert!(f.manager.entry("fs").unwrap().is_none());
}

#[test]
fn export_never_removes_a_faulted_store() {
    let f = Fixture::new();
    let dir = f.registered("fs");
    unshipped_store(&dir, Some("42"));
    std::fs::write(dir.join("meta.db/store-fault.json"), b"{").unwrap();
    for force in [false, true] {
        let e = f.export("fs", force, &gone()).unwrap_err();
        assert!(e.message.contains("nothing removed"), "{e:?}");
        kept(&f, &dir, "fs");
    }
}

/// Forced or not: only the older version can tell what the store holds, and ship it.
#[test]
fn export_never_removes_a_store_with_records_of_an_older_version() {
    let f = Fixture::new();
    let dir = f.registered("fs");
    unshipped_store(&dir, Some("42"));
    let meta = constellation_meta::Meta::open(dir.join("meta.db")).unwrap();
    meta.kv_set("sealed_tenures", "1:1").unwrap();
    drop(meta);
    for force in [false, true] {
        let e = f.export("fs", force, &gone()).unwrap_err();
        assert!(e.message.contains("nothing removed"), "{e:?}");
        assert!(e.message.contains("older version"), "{e:?}");
        kept(&f, &dir, "fs");
    }
}

/// A dead daemon's journal was deleted with its state dir, its node retired
/// first so that it could never ship it.
#[test]
fn export_keeps_a_dead_daemons_unshipped_changes_and_does_not_retire_it() {
    for claimed in [true, false] {
        let f = Fixture::new();
        let dir = f.registered("fs");
        let url = f.manager.entry("fs").unwrap().unwrap().s3;
        let (store, _) = f.rt.block_on(f.manager.open(&url, None)).unwrap();
        let id =
            f.rt.block_on(constellation_store_s3::claim_node_id(store.inner().clone()))
                .unwrap();
        let id_text = id.to_string();
        unshipped_store(&dir, claimed.then_some(id_text.as_str()));
        let e = f.export("fs", false, &gone()).unwrap_err();
        assert!(e.message.contains("not in the bucket"), "{e:?}");
        assert!(e.message.contains("2 journal rows"), "{e:?}");
        assert!(e.message.contains("mkdir /acked"), "{e:?}");
        kept(&f, &dir, "fs");
        let node =
            f.rt.block_on(constellation_store_s3::get_node(store.inner().clone(), id))
                .unwrap()
                .unwrap();
        assert!(!node.retired, "not retired: it can still ship");

        if !claimed {
            // Whose changes they are, nobody knows.
            let e = f.export("fs", true, &gone()).unwrap_err();
            assert!(e.message.contains("has no node id"), "{e:?}");
            kept(&f, &dir, "fs");
            continue;
        }
        let notes = f.export("fs", true, &gone()).unwrap();
        assert!(
            notes.iter().any(|n| matches!(n, ExportNote::Discarded(w)
                    if w.contains("2 journal rows") && w.contains("mkdir /acked"))),
            "{notes:?}"
        );
        assert!(!dir.exists());
    }
}

/// A store that holds nothing but a kept change is not an empty one.
#[test]
fn export_keeps_a_store_with_a_kept_change() {
    let f = Fixture::new();
    let dir = f.registered("fs");
    let url = f.manager.entry("fs").unwrap().unwrap().s3;
    let (store, _) = f.rt.block_on(f.manager.open(&url, None)).unwrap();
    let id =
        f.rt.block_on(constellation_store_s3::claim_node_id(store.inner().clone()))
            .unwrap();
    std::fs::create_dir_all(&dir).unwrap();
    let meta = constellation_meta::Meta::open(dir.join("meta.db")).unwrap();
    meta.kv_set("node_id", &id.to_string()).unwrap();
    meta.keep_a_change_for_tests().unwrap();
    drop(meta);
    let e = f.export("fs", false, &gone()).unwrap_err();
    assert!(e.message.contains("1 kept change"), "{e:?}");
    kept(&f, &dir, "fs");
    // The operator's own decision still deletes it.
    let notes = f.export("fs", true, &gone()).unwrap();
    assert!(
        notes
            .iter()
            .any(|n| matches!(n, ExportNote::Discarded(w) if w.contains("kept change"))),
        "{notes:?}"
    );
}

/// Nor is one that holds nothing but an operation set aside. (Fails before: the
/// node was retired and the store deleted.)
#[test]
fn export_keeps_a_store_with_an_operation_set_aside() {
    let f = Fixture::new();
    let dir = f.registered("fs");
    let url = f.manager.entry("fs").unwrap().unwrap().s3;
    let (store, _) = f.rt.block_on(f.manager.open(&url, None)).unwrap();
    let store = store.inner().clone();
    let id =
        f.rt.block_on(constellation_store_s3::claim_node_id(store.clone()))
            .unwrap();
    let meta = constellation_meta::Meta::open(dir.join("meta.db")).unwrap();
    meta.kv_set_durable("node_id", &id.to_string()).unwrap();
    meta.set_an_operation_aside_for_tests().unwrap();
    drop(meta);
    let said = f.export("fs", false, &gone());
    assert!(dir.join("meta.db").exists(), "deleted: {said:?}");
    kept(&f, &dir, "fs");
    let e = said.unwrap_err();
    assert!(e.message.contains("1 operation(s) set aside"), "{e:?}");
    let node = constellation_store_s3::get_node(store, id);
    assert!(!f.rt.block_on(node).unwrap().unwrap().retired);

    // Once that is dealt with, it goes without `--force`.
    let meta = constellation_meta::Meta::open(dir.join("meta.db")).unwrap();
    meta.settle_all_for_tests().unwrap();
    drop(meta);
    f.export("fs", false, &gone()).unwrap();
    assert!(!dir.exists());
}

/// `--force` names what it deletes of a mounted one too, before it does. (Fails
/// before: after a leave it said nothing.)
#[test]
fn a_forced_export_names_what_a_node_that_left_still_held() {
    let f = Fixture::new();
    let dir = f.registered("fs");
    let meta = constellation_meta::Meta::open(dir.join("meta.db")).unwrap();
    meta.kv_set_durable("node_id", "1").unwrap();
    meta.set_an_operation_aside_for_tests().unwrap();
    meta.keep_a_change_for_tests().unwrap();
    meta.note_left().unwrap();
    drop(meta);
    let leaving = FakeDaemons::new(true, Ok(Ok("left".into())));
    let mut said = String::new();
    let mut there = false;
    let mut notes = |note| {
        if let ExportNote::Discarded(what) = note {
            said = what;
            there = dir.join("meta.db").exists();
        }
    };
    f.rt.block_on(f.manager.export("fs", true, &leaving, &mut notes))
        .unwrap();
    for want in [
        "1 kept change(s):",
        "create /kept",
        "1 operation(s) set aside:",
        "Rmdir",
    ] {
        assert!(said.contains(want), "{want}: {said}");
    }
    assert!(
        said.starts_with("these changes are being deleted now"),
        "{said}"
    );
    assert!(!said.contains("retired by others"), "{said}");
    assert!(there && !dir.exists(), "said before it was deleted");
}

/// A mounted one is refused before its node leaves: afterwards no daemon shows the
/// operation. One that can't say what it holds is not taken for empty.
#[test]
fn export_asks_a_live_daemon_for_operations_set_aside_before_it_leaves() {
    let f = Fixture::new();
    let dir = f.registered("fs");
    let left = || FakeDaemons::new(true, Ok(Ok("left".into())));
    let mut daemons = left();
    daemons.unshipped = Ok(UnshippedReport {
        set_aside: 2,
        ..Default::default()
    });
    let e = f.export("fs", false, &daemons).unwrap_err();
    for want in [
        "not asked to leave",
        "2 operation(s) set aside",
        "export fs --force",
    ] {
        assert!(e.message.contains(want), "{e:?}");
    }
    assert!(daemons.left.lock().unwrap().is_empty(), "it left");
    assert!(dir.exists() && f.manager.entry("fs").unwrap().is_some());
    f.export("fs", true, &daemons).unwrap();
    assert!(!dir.exists());

    // (Fails before: a kept change was refused only after the leave.)
    let dir = f.registered("fs1");
    let mut keeping = left();
    keeping.unshipped = Ok(UnshippedReport {
        kept: 3,
        ..Default::default()
    });
    let e = f.export("fs1", false, &keeping).unwrap_err();
    for want in ["3 kept change(s)", "kept-aside fs1 --export"] {
        assert!(e.message.contains(want), "{e:?}");
    }
    assert!(keeping.left.lock().unwrap().is_empty() && dir.exists());

    let dir = f.registered("fs2");
    let mut silent = left();
    silent.unshipped = Err(ControlError::failed("unreadable"));
    let e = f.export("fs2", false, &silent).unwrap_err();
    assert!(e.message.contains("unreadable"), "{e:?}");
    assert!(silent.left.lock().unwrap().is_empty() && dir.exists());
}

/// A healthy backup that is a little behind the log: what it has not read there yet is
/// refused with "try again shortly", mounted or not, and never with a hint at --force,
/// which would delete it unread. (Fails before: it was called kept changes, to be deleted
/// for good with --force.)
#[test]
fn export_of_a_backup_a_little_behind_says_to_try_again() {
    let f = Fixture::new();
    let dir = f.registered("fs");
    let mut behind = FakeDaemons::new(true, Ok(Ok("left".into())));
    for (kept, not_yet_judged) in [(0, 2), (1, 2)] {
        behind.unshipped = Ok(UnshippedReport {
            kept,
            not_yet_judged,
            ..Default::default()
        });
        let e = f.export("fs", false, &behind).unwrap_err();
        for want in ["not asked to leave", "2 change(s)", "try again shortly"] {
            assert!(e.message.contains(want), "{want}: {e:?}");
        }
        assert!(!e.message.contains("--force"), "{e:?}");
        assert_eq!(e.message.contains("kept change"), kept > 0, "{e:?}");
        assert!(behind.left.lock().unwrap().is_empty() && dir.exists());
    }
    // One that reads on while it is asked again leaves. (Fails before: one look decided.)
    behind.unshipped = Ok(UnshippedReport {
        not_yet_judged: 2,
        ..Default::default()
    });
    *behind.behind_for.lock().unwrap() = 2;
    f.export("fs", false, &behind).unwrap();
    assert!(!dir.exists());

    // They came during the leave, so this node never looks for them: named, and what is
    // known of them.
    let dir = f.registered("fs2");
    let meta = constellation_meta::Meta::open(dir.join("meta.db")).unwrap();
    meta.kv_set_durable("node_id", "1").unwrap();
    meta.wait_for_the_log_for_tests().unwrap();
    meta.note_left().unwrap();
    drop(meta);
    let left = FakeDaemons::new(true, Ok(Ok("left".into())));
    let e = f.export("fs2", false, &left).unwrap_err();
    for want in [
        "Another node says",
        "Keep the directory",
        "to its head",
        "shipped",
    ] {
        assert!(e.message.contains(want), "{want}: {e:?}");
    }
    assert!(!e.message.contains("--force"), "{e:?}");
    kept(&f, &dir, "fs2");

    let dir = f.registered("fs1");
    let meta = constellation_meta::Meta::open(dir.join("meta.db")).unwrap();
    meta.kv_set_durable("node_id", "1").unwrap();
    meta.wait_for_the_log_for_tests().unwrap();
    drop(meta);
    let e = f.export("fs1", false, &gone()).unwrap_err();
    for want in ["Mount \"fs1\"", "try again shortly", "1 change(s)"] {
        assert!(e.message.contains(want), "{want}: {e:?}");
    }
    assert!(!e.message.contains("--force"), "{e:?}");
    assert!(!e.message.contains("kept change"), "{e:?}");
    kept(&f, &dir, "fs1");
}

/// A daemon answers, and is gone when it is asked to leave. What it left behind, at
/// whatever step of a leave, is looked at before anybody retires its node: only a member can ship.
/// (Fails before: the node was retired first, and then the store was refused.)
#[test]
fn export_retires_no_node_whose_daemon_ends_during_the_leave_unread() {
    type Left = fn(&constellation_meta::Meta);
    // What is on the disk after each step of the leave, whether the export may finish, and
    // what a refusal says.
    let steps: [(&str, Left, bool, &str); 7] = [
        (
            "before anything was shipped",
            |meta| {
                meta.mkdir(ROOT_INO, "acked", 0o755, 0, 0).unwrap();
            },
            false,
            "2 journal rows",
        ),
        (
            "before the chunks were sent",
            |meta| {
                let chunk = replicix_chunkfmt::ChunkHash([1; 32]);
                meta.add_pending_upload(&chunk, 2).unwrap();
            },
            false,
            "1 chunks not uploaded",
        ),
        (
            "after a change was kept aside",
            |meta| meta.keep_a_change_for_tests().unwrap(),
            false,
            "1 kept change(s)",
        ),
        ("with all of it shipped", |_| {}, true, ""),
        (
            "once the retirement was sent",
            |meta| meta.kv_set_durable("leave_unsettled", "1").unwrap(),
            true,
            "",
        ),
        (
            "before it answered",
            |meta| meta.note_left().unwrap(),
            true,
            "",
        ),
        (
            "once it had left, behind the log",
            |meta| {
                meta.wait_for_the_log_for_tests().unwrap();
                meta.note_left().unwrap();
            },
            false,
            "this one left before it had read that far",
        ),
    ];
    for (step, on_disk, finishes, why) in steps {
        let f = Fixture::new();
        let dir = f.registered("fs");
        let url = f.manager.entry("fs").unwrap().unwrap().s3;
        let (store, _) = f.rt.block_on(f.manager.open(&url, None)).unwrap();
        let store = store.inner().clone();
        let claim = constellation_store_s3::claim_node_id(store.clone());
        let id = f.rt.block_on(claim).unwrap();
        let meta = constellation_meta::Meta::open(dir.join("meta.db")).unwrap();
        meta.kv_set_durable("node_id", &id.to_string()).unwrap();
        meta.set_node_prefix(id).unwrap();
        on_disk(&meta);
        let left = meta.kv_get("left").unwrap().is_some();
        drop(meta);
        let cut_off = || FakeDaemons::new(true, Err(ControlError::unavailable("cut off")));
        let said = f.export("fs", false, &cut_off());
        let node = constellation_store_s3::get_node(store.clone(), id);
        let retired = f.rt.block_on(node).unwrap().unwrap().retired;
        // (One that left has retired itself: nobody does it again.)
        assert_eq!(retired, finishes && !left, "{step}: {said:?}");
        match said {
            Ok(_) => assert!(finishes && !dir.exists(), "{step}"),
            Err(e) => {
                assert!(!finishes, "{step}: {e:?}");
                kept(&f, &dir, "fs");
                assert!(e.message.contains(why), "{step}: {e:?}");
                // (One that left has nothing to finish, and can't be mounted.)
                for want in ["before its leave was finished", "Mount \"fs\""] {
                    assert_eq!(e.message.contains(want), !left, "{step}: {want}: {e:?}");
                }
            }
        }
    }

    // One that can't be read stays, and so does its node, with --force too.
    for force in [false, true] {
        let f = Fixture::new();
        let dir = f.registered("fs");
        std::fs::create_dir_all(dir.join("meta.db")).unwrap();
        std::fs::write(dir.join("meta.db/part"), b"x").unwrap();
        let cut_off = FakeDaemons::new(true, Err(ControlError::unavailable("cut off")));
        let e = f.export("fs", force, &cut_off).unwrap_err();
        assert!(e.message.contains("a damaged store"), "{e:?}");
        kept(&f, &dir, "fs");
    }
}

/// A dead node that still has the root lease is not retired, forced or not: nobody
/// knows yet what ends with it. Once the lease is given back it is. (Fails before: it
/// was retired, and its lease fenced.)
#[test]
fn export_does_not_retire_a_dead_node_that_is_still_the_root() {
    use constellation_store_s3::log::PARTITION;
    let f = Fixture::new();
    let dir = f.registered("fs");
    let url = f.manager.entry("fs").unwrap().unwrap().s3;
    let (store, _) = f.rt.block_on(f.manager.open(&url, None)).unwrap();
    let store = store.inner().clone();
    let id =
        f.rt.block_on(constellation_store_s3::claim_node_id(store.clone()))
            .unwrap();
    let meta = constellation_meta::Meta::open(dir.join("meta.db")).unwrap();
    meta.kv_set_durable("node_id", &id.to_string()).unwrap();
    drop(meta);
    let lease = |released: bool| {
        // (Expired: a dead node's lease is, sooner or later.)
        let mut lease = replicix_objcas::Lease::granted(PARTITION, id, 1, 1_000);
        lease.released = released;
        let key = replicix_objcas::lease::lease_path(PARTITION);
        let body = serde_json::to_vec(&lease).unwrap();
        f.rt.block_on(store.put(&key, body.into())).unwrap();
    };
    lease(false);
    for force in [false, true] {
        let e = f.export("fs", force, &gone()).unwrap_err();
        assert!(e.message.contains("root lease"), "{e:?}");
        kept(&f, &dir, "fs");
        let node = constellation_store_s3::get_node(store.clone(), id);
        assert!(!f.rt.block_on(node).unwrap().unwrap().retired);
    }
    lease(true);
    // (The local backend has no conditional update to fence the lease with: that it
    // gets there is what counts.)
    let said = f.export("fs", false, &gone()).map_err(|e| e.message);
    assert!(!format!("{said:?}").contains("root lease"), "{said:?}");
    let node = constellation_store_s3::get_node(store, id);
    assert!(f.rt.block_on(node).unwrap().unwrap().retired);
}

/// The directory holds the store of another file system, whose node has the same id:
/// it stays, and the node of this one stays registered. (Fails before: the node was
/// retired and the store deleted.)
#[test]
fn export_keeps_another_file_systems_store_and_the_node_with_its_id() {
    for (left, changes) in [(false, false), (false, true), (true, true)] {
        let f = Fixture::new();
        let dir = f.registered("fs");
        let url = f.manager.entry("fs").unwrap().unwrap().s3;
        let (store, _) = f.rt.block_on(f.manager.open(&url, None)).unwrap();
        let store = store.inner().clone();
        let id =
            f.rt.block_on(constellation_store_s3::claim_node_id(store.clone()))
                .unwrap();
        // The node of `fs` ran, on another directory.
        let own = Arc::new(constellation_meta::Meta::open_in_memory().unwrap());
        f.rt.block_on(constellation_authority::mount::adopt_in_registry(
            store.clone(),
            &own,
            id,
            constellation_store_s3::mount::Backend::LocalFile,
        ))
        .unwrap();
        if changes {
            unshipped_store(&dir, Some(&id.to_string()));
        }
        let meta = constellation_meta::Meta::open(dir.join("meta.db")).unwrap();
        meta.kv_set_durable("node_id", &id.to_string()).unwrap();
        if left {
            meta.kv_set_durable("left", "1").unwrap();
        }
        drop(meta);
        for force in [false, true] {
            let e = f.export("fs", force, &gone()).unwrap_err();
            assert!(e.message.contains("nothing removed"), "{e:?}");
            if force || !changes {
                assert!(e.message.contains("another file system"), "{e:?}");
            }
            kept(&f, &dir, "fs");
            let node = constellation_store_s3::get_node(store.clone(), id);
            assert!(!f.rt.block_on(node).unwrap().unwrap().retired);
        }
    }
}

/// A node that others retired may hold the last copy of a change, and its store
/// can't tell: it is kept, and the refusal does not advise to mount it again.
#[test]
fn export_of_a_node_retired_by_others_keeps_what_it_may_be_the_last_to_hold() {
    let f = Fixture::new();
    let dir = f.registered("fs");
    unshipped_store(&dir, Some("42"));
    let meta = constellation_meta::Meta::open(dir.join("meta.db")).unwrap();
    meta.kv_set_durable("left", "1").unwrap();
    drop(meta);
    let e = f.export("fs", false, &gone()).unwrap_err();
    assert!(e.message.contains("retired by others"), "{e:?}");
    assert!(e.message.contains("can't be mounted again"), "{e:?}");
    kept(&f, &dir, "fs");
}

/// The daemon says it left, and what it holds is read all the same.
#[test]
fn export_reads_the_store_after_the_daemon_left() {
    let f = Fixture::new();
    let dir = f.registered("fs");
    unshipped_store(&dir, Some("42"));
    let leaving = FakeDaemons::new(true, Ok(Ok("left".into())));
    let e = f.export("fs", false, &leaving).unwrap_err();
    assert!(e.message.contains("not in the bucket"), "{e:?}");
    kept(&f, &dir, "fs");
}

#[test]
fn export_of_a_node_that_left_cleanly_or_of_an_empty_store_dir() {
    let f = Fixture::new();
    let dir = f.registered("fs");
    let meta = constellation_meta::Meta::open(dir.join("meta.db")).unwrap();
    meta.kv_set_durable("node_id", "42").unwrap();
    meta.kv_set_durable("left", "1").unwrap();
    drop(meta);
    let daemons = gone();
    assert_eq!(f.export("fs", false, &daemons).unwrap(), vec![]);
    assert!(daemons.left.lock().unwrap().is_empty(), "nothing to retire");
    assert!(!dir.exists());
    let e = f.export("fs", false, &gone()).unwrap_err();
    assert_eq!(e.kind, ErrorKind::NotFound);

    let dir = f.registered("fs2");
    std::fs::create_dir(dir.join("meta.db")).unwrap();
    assert_eq!(f.export("fs2", false, &gone()).unwrap(), vec![]);
    assert!(!dir.exists());
}

/// A daemon still starting has no store yet, or one no node claimed.
#[test]
fn export_of_a_name_a_daemon_is_starting_on_waits_for_it() {
    let f = Fixture::new();
    let dir = f.registered("fs");
    let held = daemon_lock(&dir).expect("free");
    let e = f.export("fs", false, &gone()).unwrap_err();
    assert!(e.message.contains("is held by a live process"), "{e:?}");
    assert!(dir.exists() && f.manager.entry("fs").unwrap().is_some());
    drop(held);
    f.export("fs", false, &gone()).unwrap();
}

/// A removal of a state directory's store that was killed after the rename, or
/// while deleting, does not stop the directory from being removed.
#[test]
fn export_finishes_a_removal_of_the_store_that_was_killed() {
    let f = Fixture::new();
    let dir = f.registered("fs");
    drop(constellation_meta::Meta::open(dir.join("meta.db")).unwrap());
    std::fs::rename(dir.join("meta.db"), dir.join("meta.db.deleting")).unwrap();
    std::fs::remove_file(dir.join("meta.db.deleting/version")).unwrap();
    std::fs::create_dir_all(dir.join("snapacct/db.deleting/keyspaces")).unwrap();
    f.export("fs", false, &gone()).unwrap();
    assert!(!dir.exists());
}
