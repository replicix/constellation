//! `locks.drop_held` over the control protocol, against a real (offline) engine.

use super::ops::tests::{fixture, Fixture};
use super::*;
use constellation_control::dispatch_in_process;
use constellation_fs_core::{ChunkInfo, Manifest};
use constellation_meta::MetaStore as _;
use replicix_chunkfmt::{ChunkHash, ChunkLayout};
use serde_json::{json, Value};

fn call(f: &Fixture, method: &str, params: Value) -> Result<Value, String> {
    let router = router(&f.svc);
    let answer = dispatch_in_process(&router, &Principal::InProcess, method, params);
    f.rt.block_on(answer).map_err(|e| e.message)
}

/// Without the word that it is not safe, a drop says so and changes nothing: not the journal,
/// the marks of the lost chunk, the replay queue, or the log.
#[test]
fn a_drop_without_the_flag_changes_nothing() {
    let f = fixture(&[&[]]);
    let meta = &f.svc.meta;
    let empty = json!({"path": "/f", "offset": 0, "data": "", "create": true});
    call(&f, "browse.write", empty).unwrap();
    let ino = meta.lookup(1, "f").unwrap().unwrap().ino;
    let lost = ChunkHash::of(b"gone");
    let manifest = Manifest {
        layout: ChunkLayout::new(4096),
        file_len: 4,
        chunks: ChunkInfo::Inline([(0, lost)].into_iter().collect()),
    };
    meta.set_manifest_dirty(ino, None, &manifest.encode(), 4, None, None, &[lost])
        .unwrap();
    meta.note_unrecoverable_chunks(&[(lost, ino)], false)
        .unwrap();
    // Whatever else was journaled goes out first.
    let head = || call(&f, "node.status", json!({})).unwrap()["spool"]["head_seq"].clone();
    for i in 0.. {
        // (Rows that are gone come out as one without records.)
        let journal = meta.journal_txs_from(0, usize::MAX).unwrap();
        let left = journal.iter().filter(|tx| !tx.records.is_empty()).count();
        if left == 1 && meta.held_summary().transactions == 1 {
            break;
        }
        assert!(i < 600, "setup: {journal:?}");
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    let state = || {
        (
            meta.journal_txs_from(0, usize::MAX).unwrap(),
            meta.unrecoverable_chunks().unwrap(),
            meta.pending_replays().unwrap().len(),
            head(),
        )
    };
    let before = state();

    let preview = call(&f, "locks.drop_held_preview", json!({"ino": ino})).unwrap();
    assert!(preview["refused"].is_null(), "{preview}");
    let taken = &preview["changes"][0]["changes"][0];
    assert!(taken.as_str().unwrap().starts_with("write /f"), "{preview}");
    let mut params = json!({"ino": ino, "confirm": preview["file"]});
    let refused = call(&f, "locks.drop_held", params.clone()).unwrap_err();
    assert!(refused.contains("--may-lose-other-changes"), "{refused}");
    std::thread::sleep(std::time::Duration::from_millis(500));
    assert_eq!(state(), before);

    params["may_lose_other_changes"] = true.into();
    call(&f, "locks.drop_held", params).unwrap();
    assert!(meta.unrecoverable_chunks().unwrap().is_empty());
}
