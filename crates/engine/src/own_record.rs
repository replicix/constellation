//! A running node's watch on its own registry record: another node may have
//! retired it (`leave --node-id`), and it must stop writing then.

use crate::sync::SyncRequest;
use constellation_meta::Meta;
use constellation_store_s3::{get_node, NodeInfo, RegistryScan, StoreError};
use object_store::ObjectStore;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

/// What a listing of the registry, and a read of the node's record after it,
/// say about the node.
#[derive(Debug, PartialEq, Eq)]
enum Verdict {
    Member,
    /// The record says so.
    Retired,
    /// The record is gone from a registry that shows other nodes.
    Removed,
    /// Another claim made the record: another file system answers, or the
    /// record was deleted and the number claimed again.
    Foreign,
    /// Nothing is proved: the node goes on and asks again.
    Unknown(String),
}

/// A 404 is also what a missing bucket, a wrong endpoint or a proxy answers, so
/// it proves nothing alone.
fn verdict(
    (node_id, claim): (u64, Option<&str>),
    scan: Option<&RegistryScan>,
    read: Result<Option<NodeInfo>, StoreError>,
) -> Verdict {
    match read {
        Ok(Some(info)) if info.node_id != node_id => {
            Verdict::Unknown(format!("its record names node {}", info.node_id))
        }
        Ok(Some(info)) if !info.is_of(claim) => Verdict::Foreign,
        Ok(Some(info)) if info.retired => Verdict::Retired,
        Ok(Some(_)) => Verdict::Member,
        Ok(None) if scan.is_some_and(|scan| scan.shows_only_others(node_id)) => Verdict::Removed,
        Ok(None) => Verdict::Unknown(
            "the store answers that it does not exist, and its listing does not confirm that"
                .into(),
        ),
        Err(e) => Verdict::Unknown(e.to_string()),
    }
}

pub(crate) struct OwnRecord {
    pub(crate) node_id: u64,
    /// The claim that made the record (`NodeInfo::claim`), as the mount read it.
    pub(crate) claim: Option<String>,
    pub(crate) store: Arc<dyn ObjectStore>,
    pub(crate) meta: Arc<Meta>,
    pub(crate) departed: Arc<AtomicBool>,
    pub(crate) sync_tx: tokio::sync::mpsc::UnboundedSender<SyncRequest>,
    /// The last check proved nothing (said once, not at every check).
    pub(crate) in_doubt: bool,
}

impl OwnRecord {
    /// `scan`: the listing this tick made; `None`: it failed.
    pub(crate) async fn check(&mut self, scan: Option<&RegistryScan>) {
        // A scan that read the record as live leaves nothing to check. Only an
        // absent or retired one is read directly before anything stops (EC2
        // finding R2-2: this GET was one per node every 5 s).
        let claim = self.claim.as_deref();
        let verdict = if scan.is_some_and(|scan| scan.is_live(self.node_id, claim)) {
            Verdict::Member
        } else {
            let read = get_node(self.store.clone(), self.node_id).await;
            verdict((self.node_id, claim), scan, read)
        };
        let node_id = self.node_id;
        let was_in_doubt = std::mem::take(&mut self.in_doubt);
        match verdict {
            Verdict::Member => {
                if was_in_doubt {
                    tracing::info!(node_id, "our registry record is readable again");
                }
            }
            Verdict::Retired => {
                tracing::error!(node_id, "our registry record is retired; stopping writes");
                self.departed.store(true, Ordering::Relaxed);
                if let Err(error) = self.meta.kv_set("left", "1") {
                    // (A start reads the record again.)
                    tracing::error!(node_id, %error, "cannot note that this node has left");
                }
                let _ = self.sync_tx.send(SyncRequest::Retired);
            }
            // Not noted as left: with that, a store that holds changes could
            // never be mounted again, whatever becomes of the record.
            Verdict::Removed => {
                tracing::error!(
                    node_id,
                    "our registry record is gone while other nodes have theirs; stopping writes \
                     until this node is mounted again, once the record is back. Keep the state \
                     directory: it may hold changes that are nowhere else"
                );
                self.departed.store(true, Ordering::Relaxed);
            }
            Verdict::Foreign => {
                tracing::error!(
                    node_id,
                    "the registry record of our number is not ours: the bucket or the endpoint is \
                     another one now, or our record was deleted and the number claimed again; \
                     stopping writes until this node is mounted again on the right one. Keep the \
                     state directory: it may hold changes that are nowhere else"
                );
                self.departed.store(true, Ordering::Relaxed);
            }
            Verdict::Unknown(why) => {
                self.in_doubt = true;
                if !was_in_doubt {
                    tracing::warn!(
                        node_id,
                        why,
                        "cannot tell whether this node is still registered; going on, and asking \
                         again"
                    );
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use constellation_store_s3::{claim_node_id, leave_node, registry_scan, RecordRead};
    use object_store::memory::InMemory;
    use object_store::ObjectStoreExt;

    fn path(id: u64) -> object_store::path::Path {
        object_store::path::Path::from(format!("nodes/{id:08x}.json"))
    }

    async fn node() -> (OwnRecord, tokio::sync::mpsc::UnboundedReceiver<SyncRequest>) {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let node_id = claim_node_id(store.clone()).await.unwrap();
        let (sync_tx, asked) = tokio::sync::mpsc::unbounded_channel();
        let record = get_node(store.clone(), node_id).await.unwrap().unwrap();
        let own = OwnRecord {
            node_id,
            claim: record.claim,
            store,
            meta: Arc::new(Meta::open_in_memory().unwrap()),
            departed: Arc::default(),
            sync_tx,
            in_doubt: false,
        };
        (own, asked)
    }

    impl OwnRecord {
        async fn tick(&mut self) -> (bool, Option<String>) {
            let scan = registry_scan(self.store.as_ref()).await.ok();
            self.check(scan.as_ref()).await;
            self.state()
        }

        fn state(&self) -> (bool, Option<String>) {
            let left = self.meta.kv_get("left").unwrap();
            (self.departed.load(Ordering::Relaxed), left)
        }
    }

    /// The bucket answers 404 for everything (it is gone, or something else
    /// answers): the node goes on, and is a member once its record is back.
    #[tokio::test]
    async fn a_404_without_proof_stops_nothing() {
        let (mut own, _asked) = node().await;
        let key = path(own.node_id);
        let record = own.store.get(&key).await.unwrap().bytes().await.unwrap();
        own.store.delete(&key).await.unwrap();
        assert_eq!(own.tick().await, (false, None));
        assert!(own.in_doubt);
        // The listing failed, while the record's read says 404.
        own.check(None).await;
        assert_eq!(own.state(), (false, None));
        // The listing has it still.
        let listed = RegistryScan {
            records: vec![
                (key.to_string(), RecordRead::Missing),
                (path(99).to_string(), other(99)),
            ],
        };
        own.check(Some(&listed)).await;
        assert_eq!(own.state(), (false, None));
        assert!(own.in_doubt);
        own.store.put(&key, record.into()).await.unwrap();
        assert_eq!(own.tick().await, (false, None));
        assert!(!own.in_doubt);
    }

    fn other(node_id: u64) -> RecordRead {
        let record = serde_json::json!({
            "node_id": node_id, "hostname": "h", "created_unix": 1, "ro": false, "retired": false,
        });
        RecordRead::Info(serde_json::from_value(record).unwrap())
    }

    /// Gone beside other nodes' records: it stops, and its store stays usable.
    #[tokio::test]
    async fn a_removed_record_stops_the_node_without_a_note() {
        let (mut own, mut asked) = node().await;
        claim_node_id(own.store.clone()).await.unwrap();
        assert_eq!(own.tick().await, (false, None));
        own.store.delete(&path(own.node_id)).await.unwrap();
        assert_eq!(own.tick().await, (true, None));
        assert!(asked.try_recv().is_err());
    }

    /// Retired: it stops for good, also when the listing fails.
    #[tokio::test]
    async fn a_retired_record_stops_the_node_for_good() {
        for listed in [true, false] {
            let (mut own, mut asked) = node().await;
            leave_node(own.store.clone(), own.node_id).await.unwrap();
            if listed {
                own.tick().await;
            } else {
                own.check(None).await;
            }
            assert_eq!(own.state(), (true, Some("1".into())));
            assert!(matches!(asked.try_recv(), Ok(SyncRequest::Retired)));
        }
    }

    #[test]
    fn another_nodes_record_says_nothing() {
        let RecordRead::Info(info) = other(7) else {
            unreachable!()
        };
        let mut info = *info;
        info.retired = true;
        let read = |id, claim| verdict((id, claim), None, Ok(Some(info.clone())));
        // (A record without a claim is taken as it is.)
        assert_eq!(read(7, Some("ours")), Verdict::Retired);
        let said = read(8, None);
        assert!(matches!(said, Verdict::Unknown(_)), "{said:?}");
    }

    /// Another file system's bucket answers, whose node of our number is live
    /// or retired: this node stops, and its store is not marked as left.
    #[tokio::test]
    async fn a_record_of_another_claim_marks_no_store_as_left() {
        for retired in [false, true] {
            for listed in [true, false] {
                let (mut own, mut asked) = node().await;
                let (other, _) = node().await;
                assert_eq!(other.node_id, own.node_id);
                assert!(other.claim.is_some() && other.claim != own.claim);
                if retired {
                    leave_node(other.store.clone(), own.node_id).await.unwrap();
                }
                own.store = other.store;
                if listed {
                    own.tick().await;
                } else {
                    own.check(None).await;
                }
                assert_eq!(own.state(), (true, None));
                assert!(asked.try_recv().is_err());
            }
        }
    }
}
