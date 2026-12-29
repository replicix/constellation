//! A disk that loses, at a power cut, whatever was not synced.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;

use object_store::{ObjectStoreExt, PutMode, WriteMultipart};

use super::*;

/// What the syncs so far have put on disk: the files whose content is
/// there, and the entries each directory had when it was last synced.
/// `object_store`'s own syncs are not seen: what this store answers rests on
/// its own.
#[derive(Default)]
struct Platter {
    files: BTreeSet<u64>,
    dirs: BTreeMap<PathBuf, BTreeSet<(String, u64)>>,
    /// Fail the next sync, once.
    fail: bool,
    /// Remove the next file, or directory, asked to be synced, once.
    vanish: bool,
    vanish_dir: bool,
}

impl Platter {
    fn sync(&mut self, path: &FsPath) -> io::Result<()> {
        if std::mem::take(&mut self.fail) {
            return Err(io::Error::other("injected fsync failure"));
        }
        let meta = std::fs::metadata(path)?;
        if meta.is_file() && std::mem::take(&mut self.vanish) {
            std::fs::remove_file(path)?;
            return Err(io::ErrorKind::NotFound.into());
        }
        if meta.is_dir() && std::mem::take(&mut self.vanish_dir) {
            std::fs::remove_dir_all(path)?;
            return Err(io::ErrorKind::NotFound.into());
        }
        if meta.is_dir() {
            let mut entries = BTreeSet::new();
            for entry in std::fs::read_dir(path)? {
                let entry = entry?;
                entries.insert((
                    entry.file_name().to_string_lossy().into_owned(),
                    entry.metadata()?.ino(),
                ));
            }
            self.dirs.insert(path.to_path_buf(), entries);
        } else {
            self.files.insert(meta.ino());
        }
        Ok(())
    }

    /// Whether the last syncs of the directories on the way to `path`,
    /// from `dir` down, have its names: a removal that nobody synced comes
    /// back with the power.
    fn named(&self, dir: &FsPath, path: &FsPath) -> bool {
        let Ok(rest) = path.strip_prefix(dir) else {
            return false;
        };
        let mut at = dir.to_path_buf();
        rest.iter().all(|name| {
            let name = name.to_string_lossy();
            let there = self
                .dirs
                .get(&at)
                .is_some_and(|entries| entries.iter().any(|(n, _)| *n == name));
            at.push(&*name);
            there
        })
    }

    /// Cut the power: below `dir`, a name stays only if its directory was
    /// synced with it, and a file keeps its content only if it was synced.
    fn power_cut(&self, dir: &FsPath) {
        let kept = self.dirs.get(dir);
        for entry in std::fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let meta = entry.metadata().unwrap();
            let name = entry.file_name().to_string_lossy().into_owned();
            if !kept.is_some_and(|k| k.contains(&(name, meta.ino()))) {
                if meta.is_dir() {
                    std::fs::remove_dir_all(entry.path()).unwrap();
                } else {
                    std::fs::remove_file(entry.path()).unwrap();
                }
            } else if meta.is_dir() {
                self.power_cut(&entry.path());
            } else if !self.files.contains(&meta.ino()) {
                std::fs::write(entry.path(), b"").unwrap();
            }
        }
    }
}

struct Bucket {
    platter: Arc<Mutex<Platter>>,
    store: LocalDirStore,
    // Last: the store and what writes to it end before the folder goes.
    dir: tempfile::TempDir,
}

impl Bucket {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let platter = Arc::new(Mutex::new(Platter::default()));
        let disk = platter.clone();
        // The directories above are other tests' too: what they list may be
        // gone before it is looked at. No power cut reaches them.
        let own = dir.path().canonicalize().unwrap();
        let store = LocalDirStore::open_with(
            dir.path().join("bucket").to_str().unwrap(),
            Box::new(move |p| {
                if p.starts_with(&own) {
                    disk.lock().unwrap().sync(p)
                } else {
                    Ok(())
                }
            }),
        )
        .unwrap();
        Self {
            dir,
            platter,
            store,
        }
    }

    fn root(&self) -> PathBuf {
        self.dir.path().canonicalize().unwrap().join("bucket")
    }

    fn power_cut(&self) {
        // The bucket's own name has to have been synced, too.
        self.platter
            .lock()
            .unwrap()
            .power_cut(&self.dir.path().canonicalize().unwrap());
    }

    fn read(&self, key: &str) -> Option<Vec<u8>> {
        std::fs::read(self.root().join(key)).ok()
    }

    fn fail_next_sync(&self) {
        self.platter.lock().unwrap().fail = true;
    }

    /// An object some writer put there and never synced.
    fn plant(&self, key: &str, body: &[u8]) {
        let path = self.root().join(key);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, body).unwrap();
    }
}

const BODY: &[u8] = b"confirmed";

fn create() -> PutOptions {
    PutOptions::from(PutMode::Create)
}

#[tokio::test]
async fn every_write_survives_a_power_cut() {
    let b = Bucket::new();
    let put = [
        "chunks/ab/cd/abcd",
        "log/p0/0000000000000001.zst",
        "packs/aa",
        "mounts/0000000000000001.json",
        "meta.json",
    ];
    for key in put {
        b.store.put(&key.into(), BODY.into()).await.unwrap();
    }
    b.store
        .put_opts(&"commits/1".into(), BODY.into(), create())
        .await
        .unwrap();
    b.store
        .copy(&"meta.json".into(), &"copies/meta".into())
        .await
        .unwrap();
    let upload = b.store.put_multipart(&"blobs/big".into()).await.unwrap();
    let mut upload = WriteMultipart::new(upload);
    upload.write(BODY);
    upload.finish().await.unwrap();
    b.power_cut();
    for key in put.iter().chain(&["commits/1", "copies/meta", "blobs/big"]) {
        assert_eq!(b.read(key).as_deref(), Some(BODY), "{key}");
    }
}

/// A create that finds the object, and a `HEAD`, both let the caller drop
/// its own copy.
#[tokio::test]
async fn an_object_reported_there_survives_a_power_cut() {
    let b = Bucket::new();
    b.plant("chunks/ab/cd/created", BODY);
    b.plant("chunks/ef/01/headed", BODY);
    b.plant("copies/there", BODY);
    b.plant("copies/source", BODY);
    b.plant("log/p0/read", BODY);
    b.plant("chunks/99/00/unasked", BODY);
    let r = b
        .store
        .put_opts(&"chunks/ab/cd/created".into(), BODY.into(), create())
        .await;
    assert!(
        matches!(r, Err(object_store::Error::AlreadyExists { .. })),
        "{r:?}"
    );
    b.store.head(&"chunks/ef/01/headed".into()).await.unwrap();
    let r = b
        .store
        .copy_if_not_exists(&"copies/source".into(), &"copies/there".into())
        .await;
    assert!(
        matches!(r, Err(object_store::Error::AlreadyExists { .. })),
        "{r:?}"
    );
    // A node that reads its own segment back retires the rows in it.
    b.store.get(&"log/p0/read".into()).await.unwrap();
    // Reading data claims nothing.
    b.store.get(&"chunks/99/00/unasked".into()).await.unwrap();
    b.power_cut();
    assert_eq!(b.read("log/p0/read").as_deref(), Some(BODY));
    assert_eq!(b.read("chunks/ab/cd/created").as_deref(), Some(BODY));
    assert_eq!(b.read("chunks/ef/01/headed").as_deref(), Some(BODY));
    assert_eq!(b.read("copies/there").as_deref(), Some(BODY));
    // The model does lose what nobody synced.
    assert_eq!(b.read("chunks/99/00/unasked"), None);
}

#[tokio::test]
async fn a_delete_survives_a_power_cut() {
    let b = Bucket::new();
    for key in ["holds/1", "holds/2", "gc/a/b"] {
        b.store.put(&key.into(), BODY.into()).await.unwrap();
    }
    let named = |key: &str| {
        let platter = b.platter.lock().unwrap();
        platter.named(&b.root(), &b.root().join(key))
    };
    assert!(named("holds/1") && named("gc/a/b"));
    b.store.delete(&"holds/1".into()).await.unwrap();
    // The last object takes its directories with it.
    b.store.delete(&"gc/a/b".into()).await.unwrap();
    assert!(!named("holds/1"), "holds/1 comes back");
    assert!(!named("gc"), "gc/a/b comes back");
    assert!(named("holds/2"));
}

/// Names `object_store` could map to a file in its own way: the file this
/// store syncs is the one it wrote.
#[tokio::test]
async fn every_name_is_synced_where_it_was_written() {
    let b = Bucket::new();
    let names = [
        "exports/a%b c#d",
        "exports/100%/..hidden",
        "inbox/node 1/x?y=1&z",
        "snaps/é%2F/{a}|b^c~d",
        "snaps/a:b*c\"d<e>f",
    ];
    let keys: Vec<Path> = names
        .iter()
        .map(|n| Path::from(*n))
        .chain(["exports/a%20b", "exports/%2e%2e/x y"].map(|n| Path::parse(n).unwrap()))
        .collect();
    for key in &keys {
        b.store.put(key, BODY.into()).await.unwrap();
        b.store.head(key).await.unwrap();
    }
    b.power_cut();
    for key in &keys {
        let got = b.store.get(key).await.unwrap().bytes().await.unwrap();
        assert_eq!(&got[..], BODY, "{key}");
    }
}

/// An object removed before it could be synced was not stored.
#[tokio::test]
async fn a_write_that_is_gone_before_its_sync_is_an_error() {
    let b = Bucket::new();
    for (key, opts) in [
        ("chunks/aa/bb/x", create()),
        ("holds/1", PutOptions::default()),
    ] {
        b.platter.lock().unwrap().vanish = true;
        let r = b.store.put_opts(&key.into(), BODY.into(), opts).await;
        assert!(r.is_err(), "{key}: {r:?}");
    }
    // The object and its directory, after the object was synced.
    b.platter.lock().unwrap().vanish_dir = true;
    let r = b.store.put(&"gc/a/b".into(), BODY.into()).await;
    assert!(r.is_err(), "{r:?}");
    // Not a failed sync: the store goes on.
    b.store.put(&"holds/2".into(), BODY.into()).await.unwrap();
}

/// A sync that failed is an error, and the next one answering does not make
/// the object stored.
#[tokio::test]
async fn a_failed_sync_is_never_taken_back() {
    let b = Bucket::new();
    b.store.put(&"holds/1".into(), BODY.into()).await.unwrap();
    b.fail_next_sync();
    let r = b.store.put(&"chunks/ab/cd/x".into(), BODY.into()).await;
    assert!(r.is_err(), "{r:?}");
    assert!(b.read("chunks/ab/cd/x").is_some(), "published, not synced");
    let r = b
        .store
        .put_opts(&"chunks/ab/cd/x".into(), BODY.into(), create())
        .await;
    assert!(
        matches!(r, Err(object_store::Error::Generic { .. })),
        "{r:?}"
    );
    assert!(b.store.head(&"chunks/ab/cd/x".into()).await.is_err());
    assert!(b.store.put(&"other".into(), BODY.into()).await.is_err());
    assert!(b.read("other").is_none(), "nothing is written any more");
    assert!(b
        .store
        .copy(&"holds/1".into(), &"holds/3".into())
        .await
        .is_err());
    assert!(b.store.put_multipart(&"blobs/big".into()).await.is_err());
    assert!(b.store.delete(&"holds/1".into()).await.is_err());
    // A segment read back would retire rows; data read claims nothing.
    assert!(b.store.get(&"holds/1".into()).await.is_err());
    assert!(b.read("holds/1").is_some());
}

/// A sync that fails under a `HEAD` or a delete is an error too.
#[tokio::test]
async fn a_failed_sync_fails_the_head_and_the_delete() {
    let b = Bucket::new();
    b.store.put(&"holds/1".into(), BODY.into()).await.unwrap();
    b.fail_next_sync();
    assert!(b.store.head(&"holds/1".into()).await.is_err());
    let b = Bucket::new();
    b.store.put(&"holds/1".into(), BODY.into()).await.unwrap();
    b.fail_next_sync();
    assert!(b.store.delete(&"holds/1".into()).await.is_err());
}

/// The message [`Disk::note`] looks for is the one `object_store` writes.
#[test]
fn object_stores_own_sync_failure_is_remembered() {
    let b = Bucket::new();
    let upstream = |m: &str| -> object_store::Result<()> { Err(error(m.to_string())) };
    assert!(b
        .store
        .disk
        .note(upstream("No space left on device"))
        .is_err());
    assert!(
        b.store.disk.check().is_ok(),
        "a failed write is not a failed sync"
    );
    let r = upstream("Unable to sync data to disk for /x: Input/output error");
    assert!(b.store.disk.note(r).is_err());
    assert!(b.store.disk.check().is_err());
}

#[test]
fn the_store_syncs_before_it_publishes() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalDirStore::open(dir.path().to_str().unwrap()).unwrap();
    assert!(format!("{store:?}").contains("fsync: true"));
}
