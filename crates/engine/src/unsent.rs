//! Changes that were only on a node's disk when it stopped. The node says so when
//! it starts again and until S3 has them, and the other nodes show it in `status`
//! meanwhile, from a note in the node's registry record (`NodeInfo::unsent`). The
//! note also counts the changes kept aside, which stay on the disk: a running node
//! shows those itself.
//!
//! The note is written at the end of an unmount, best effort: a node that
//! crashed, or that stopped while S3 was away, has none.

use constellation_meta::{Meta, MetaError, StartMark};
use constellation_store_s3::{note_unsent, take_back_unsent, RegistryScan, Unsent};
use object_store::ObjectStore;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::Instant;

/// The notes of the other nodes, one line each.
pub(crate) type UnsentNodes = Arc<Mutex<Vec<String>>>;

/// How long the unmount waits for its note at most.
const NOTE_WAIT: Duration = Duration::from_secs(1);

/// When a start says that the changes have not gone yet, and how often after.
const FIRST_REMINDER: Duration = Duration::from_secs(60);
const REMINDER: Duration = Duration::from_secs(600);

/// Note in the node's record that it stops with `changes` that only its disk has,
/// and with `kept` ones that are kept aside.
pub(crate) async fn note_at_stop(
    store: Arc<dyn ObjectStore>,
    (node_id, incarnation): (u64, u32),
    claim: Option<String>,
    (changes, kept): (u64, u64),
) {
    let note = note_unsent(
        store,
        node_id,
        claim.as_deref(),
        Unsent {
            incarnation,
            stopped_unix: replicix_objcas::lease::now_unix_ms() / 1000,
            changes,
            kept,
        },
    );
    let failed = match tokio::time::timeout(NOTE_WAIT, note).await {
        Ok(Ok(())) => return,
        Ok(Err(error)) => error.to_string(),
        Err(_) => format!("no answer within {NOTE_WAIT:?}"),
    };
    tracing::warn!(
        error = failed,
        changes,
        kept,
        "the other nodes do not see in `status` that this node stops with changes only it has"
    );
}

/// A running node's look at what was only on its disk when it started, and at
/// the notes in the registry.
pub(crate) struct UnsentWatch {
    pub(crate) node_id: u64,
    /// Of this start: an earlier one's note is taken back, not that of its own stop.
    incarnation: u32,
    pub(crate) claim: Option<String>,
    pub(crate) store: Arc<dyn ObjectStore>,
    pub(crate) meta: Arc<Meta>,
    pub(crate) others: UnsentNodes,
    left: Option<Left>,
}

/// Changes from before the start that S3 does not have.
struct Left {
    /// How many there were.
    changes: u64,
    start: StartMark,
    remind_at: Instant,
}

impl UnsentWatch {
    /// Before anything is written or sent by this start.
    pub(crate) fn start(
        node_id: u64,
        claim: Option<String>,
        store: Arc<dyn ObjectStore>,
        meta: Arc<Meta>,
        others: UnsentNodes,
    ) -> Result<Self, MetaError> {
        let changes = meta.unshipped()?.own_file_changes();
        if changes > 0 {
            tracing::warn!(
                changes,
                "carried over {changes} change(s) that were not in S3 yet; they are being sent now"
            );
        }
        let left = Some(Left {
            changes,
            start: meta.start_mark()?,
            remind_at: Instant::now() + FIRST_REMINDER,
        });
        Ok(Self {
            node_id,
            incarnation: meta.local_incarnation()?,
            claim,
            store,
            meta,
            others,
            left,
        })
    }

    /// `scan`: the listing this tick made; `None`: it failed.
    pub(crate) async fn tick(&mut self, scan: Option<&RegistryScan>) {
        if let Some(scan) = scan {
            *self.others.lock().unwrap() = scan.unsent_of_others(self.node_id);
        }
        if let Err(error) = self.look(scan.is_some()) {
            tracing::warn!(%error, "whether S3 has the changes from before the start is unknown");
            return;
        }
        // (At every tick: a note sent by the last stop may land late.)
        let noted = scan.is_some_and(|scan| scan.has_unsent(self.node_id));
        if self.left.is_none() && noted {
            let claim = self.claim.as_deref();
            if let Err(error) =
                take_back_unsent(self.store.clone(), self.node_id, claim, self.incarnation).await
            {
                tracing::debug!(%error, "the note of the last stop is still in our record");
            }
        }
    }

    /// Whether what was left has gone; says so, and now and then that it has not.
    fn look(&mut self, s3_answers: bool) -> Result<(), MetaError> {
        let Some(left) = &mut self.left else {
            return Ok(());
        };
        let changes = left.changes;
        if self.meta.unsent_from_before(left.start)? {
            if changes > 0 && Instant::now() >= left.remind_at {
                left.remind_at = Instant::now() + REMINDER;
                let why = if s3_answers {
                    "they could not be sent yet"
                } else {
                    "S3 does not answer"
                };
                tracing::warn!(
                    changes,
                    "the changes carried over by this start are still not in S3: {why}. Keep this \
                     node's state directory"
                );
            }
            return Ok(());
        }
        if changes > 0 {
            tracing::info!(changes, "S3 has the changes carried over by this start now");
        }
        self.left = None;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use constellation_fs_core::types::ROOT_INO;
    use constellation_meta::MetaStore;
    use constellation_store_s3::{claim_node_id, registry_scan};
    use object_store::memory::InMemory;

    /// The next start of the node with this store.
    fn start(store: &Arc<dyn ObjectStore>, meta: &Arc<Meta>) -> UnsentWatch {
        let incarnation = meta.local_incarnation().unwrap() + 1;
        meta.kv_set("incarnation", &incarnation.to_string())
            .unwrap();
        let others = UnsentNodes::default();
        let node_id = meta.node_prefix().unwrap();
        UnsentWatch::start(node_id, None, store.clone(), meta.clone(), others).unwrap()
    }

    /// The node of `watch` stops with a change only it has.
    async fn stop(watch: &UnsentWatch) {
        let stop = (watch.node_id, watch.incarnation);
        note_at_stop(watch.store.clone(), stop, None, (1, 0)).await;
    }

    /// A node that stopped with one directory that only its disk has, started again.
    async fn started_again() -> UnsentWatch {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let node_id = claim_node_id(store.clone()).await.unwrap();
        let meta = Arc::new(Meta::open_in_memory().unwrap());
        meta.set_node_prefix(node_id).unwrap();
        let watch = start(&store, &meta);
        meta.mkdir(ROOT_INO, "before", 0o755, 0, 0).unwrap();
        stop(&watch).await;
        start(&store, &meta)
    }

    /// Two ticks: the note as another node sees it then.
    async fn noted(watch: &mut UnsentWatch) -> bool {
        for _ in 0..2 {
            let scan = registry_scan(watch.store.as_ref()).await.unwrap();
            watch.tick(Some(&scan)).await;
        }
        let scan = registry_scan(watch.store.as_ref()).await.unwrap();
        scan.has_unsent(watch.node_id)
    }

    /// The note stays while the changes from before are on their way, also over a
    /// start that is cut off, and goes once they are through, also with later ones
    /// still here.
    #[tokio::test]
    async fn the_note_goes_once_the_changes_from_before_are_through() {
        let mut watch = started_again().await;
        assert!(noted(&mut watch).await);
        // Cut off, and started again.
        let mut watch = start(&watch.store, &watch.meta);
        let before = watch.meta.journal_tip().unwrap();
        watch.meta.mkdir(ROOT_INO, "since", 0o755, 0, 0).unwrap();
        assert!(noted(&mut watch).await);
        watch.meta.ack_journal(before).unwrap();
        assert!(!noted(&mut watch).await);
        assert!(!watch.meta.unshipped().unwrap().own_is_empty());
    }

    /// A note that lands after the start found nothing left goes as well.
    #[tokio::test]
    async fn a_note_that_lands_late_goes() {
        let mut watch = started_again().await;
        watch.meta.ack_journal(u64::MAX).unwrap();
        assert!(!noted(&mut watch).await);
        let stop = (watch.node_id, watch.incarnation - 1);
        note_at_stop(watch.store.clone(), stop, None, (1, 0)).await;
        assert!(!noted(&mut watch).await);
    }

    /// The node still looks at its record while it stops: it leaves the note of
    /// this stop alone, also where its listing showed an earlier one.
    #[tokio::test]
    async fn a_node_that_stops_does_not_take_its_own_note_back() {
        let mut watch = started_again().await;
        watch.meta.ack_journal(u64::MAX).unwrap();
        let earlier = registry_scan(watch.store.as_ref()).await.unwrap();
        stop(&watch).await;
        watch.tick(Some(&earlier)).await;
        assert!(noted(&mut watch).await);
        assert!(!noted(&mut start(&watch.store, &watch.meta)).await);
    }

    /// The other nodes' notes are for `status`, a node's own is not; without an
    /// answer from S3 they stay as they were.
    #[tokio::test]
    async fn the_notes_of_other_nodes_are_shown() {
        let mut watch = started_again().await;
        let other = claim_node_id(watch.store.clone()).await.unwrap();
        noted(&mut watch).await;
        assert!(watch.others.lock().unwrap().is_empty());
        note_at_stop(watch.store.clone(), (other, 1), None, (1, 0)).await;
        noted(&mut watch).await;
        watch.tick(None).await;
        let shown = watch.others.lock().unwrap().clone();
        assert!(
            shown.len() == 1 && shown[0].starts_with(&format!("node {other} ")),
            "{shown:?}"
        );
    }

    /// A store that does not answer, or refuses, costs the unmount a second at
    /// most; its result does not know of the note.
    #[tokio::test(start_paused = true)]
    async fn a_note_that_cannot_be_written_holds_nothing_up() {
        use constellation_store_s3::faulty::{Calls, Fault, FaultyStore, OpKind};
        use object_store::throttle::{ThrottleConfig, ThrottledStore};
        let silent = ThrottleConfig {
            wait_get_per_call: Duration::from_secs(3_600),
            ..Default::default()
        };
        let refusing = FaultyStore::new();
        claim_node_id(refusing.clone()).await.unwrap();
        refusing.script(OpKind::Put, "nodes/", Calls::Every, Fault::Status(503));
        let stores: [Arc<dyn ObjectStore>; 2] = [
            Arc::new(ThrottledStore::new(InMemory::new(), silent)),
            refusing,
        ];
        for store in stores {
            let began = Instant::now();
            note_at_stop(store, (1, 1), None, (1, 0)).await;
            assert!(began.elapsed() <= NOTE_WAIT + Duration::from_millis(10));
        }
    }
}
