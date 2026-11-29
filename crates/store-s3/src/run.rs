//! GET-next over a sequentially keyed stream: the fetch shared by
//! [`crate::log::LogStore::get_run`], [`crate::commits::CommitChain::get_run`]
//! and [`crate::inbox::InboxStore::get_run`].
//!
//! Every GET is a spawned task rather than a future polled in place. A
//! run usually ends at its *first* key (a tail probe that finds nothing
//! new), and the in-place shape (`buffered(k)`, stop at the first miss)
//! then drops the other `k - 1` requests mid-flight. hyper cannot return
//! an HTTP/1 connection to the pool while a request on it is unfinished,
//! so it closes it: every probe cost up to `k` fresh TCP connections. At
//! `tail_width = 16`, three idle-ish nodes left ~2,000 sockets a second
//! in TIME-WAIT and exhausted the ephemeral port range within seconds,
//! after which every S3 request failed to connect. A spawned GET that
//! nobody awaits still runs to completion — reads its 404 body and hands
//! the connection back — while the caller still returns at the first gap
//! without waiting for the stragglers. The same holds if the caller
//! itself is cancelled.

use crate::error::StoreError;
use bytes::Bytes;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use std::sync::Arc;

/// The bodies that arrived, in key order, before the first failed GET,
/// and that failure. Nothing at or after the failed key is in `bodies`,
/// whether its GET arrived or not: the run stays contiguous.
#[derive(Debug)]
pub(crate) struct RunPrefix {
    pub(crate) bodies: Vec<Bytes>,
    pub(crate) error: Option<StoreError>,
}

/// Fetch `keys` concurrently (all in flight at once) and return the
/// bodies of the longest present prefix, in order. A `NotFound` ends the
/// run; replies past it are discarded unread by the caller, but still
/// drained by their own tasks. The first failed GET fails the whole run
/// (the commit chain and the inbox read a short run as "the head is
/// here", so they must never see a truncated one).
pub(crate) async fn get_run(
    store: &Arc<dyn ObjectStore>,
    keys: impl IntoIterator<Item = Path>,
) -> Result<Vec<Bytes>, StoreError> {
    let RunPrefix { bodies, error } = fetch(store, keys).await;
    match error {
        Some(e) => Err(e),
        None => Ok(bodies),
    }
}

/// As [`get_run`], but a failed GET ends the run with the bodies before
/// it kept: the caller learns both what arrived and why the run is short.
/// Only the log tail calls this; a run with an error is never a complete
/// one.
pub(crate) async fn get_run_prefix(
    store: &Arc<dyn ObjectStore>,
    keys: impl IntoIterator<Item = Path>,
) -> RunPrefix {
    fetch(store, keys).await
}

async fn fetch(store: &Arc<dyn ObjectStore>, keys: impl IntoIterator<Item = Path>) -> RunPrefix {
    let fetches: Vec<_> = keys
        .into_iter()
        .map(|key| {
            let store = Arc::clone(store);
            tokio::spawn(async move {
                match store.get(&key).await {
                    Ok(res) => res.bytes().await.map(Some),
                    Err(object_store::Error::NotFound { .. }) => Ok(None),
                    Err(e) => Err(e),
                }
            })
        })
        .collect();
    let mut bodies = Vec::new();
    // Dropping a `JoinHandle` detaches its task, so an early return below
    // leaves the rest to finish on their own.
    for fetch in fetches {
        let error = match fetch.await {
            Ok(Ok(Some(body))) => {
                bodies.push(body);
                continue;
            }
            Ok(Ok(None)) => break,
            Ok(Err(e)) => e,
            Err(join) if join.is_panic() => std::panic::resume_unwind(join.into_panic()),
            Err(join) => object_store::Error::Generic {
                store: "S3",
                source: Box::new(join),
            },
        };
        return RunPrefix {
            bodies,
            error: Some(error.into()),
        };
    }
    RunPrefix {
        bodies,
        error: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;
    use object_store::PutPayload;

    #[tokio::test]
    async fn stops_at_the_first_gap_in_key_order() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        for i in [0u8, 1, 3] {
            store
                .put(&Path::from(format!("k/{i}")), PutPayload::from(vec![i]))
                .await
                .unwrap();
        }
        let keys = (0..5).map(|i| Path::from(format!("k/{i}")));
        let run = get_run(&store, keys).await.unwrap();
        assert_eq!(run, vec![Bytes::from(vec![0u8]), Bytes::from(vec![1u8])]);
        assert!(get_run(&store, Vec::new()).await.unwrap().is_empty());
    }

    /// Keys `k/0..k/3` all present; the GET of `k/<failing>` times out.
    async fn faulty_run_store(failing: &[u8]) -> Arc<crate::faulty::FaultyStore> {
        use crate::faulty::{Calls, Fault, OpKind};
        let faulty = crate::faulty::FaultyStore::new();
        for i in 0u8..4 {
            faulty
                .inner()
                .put(&Path::from(format!("k/{i}")), PutPayload::from(vec![i]))
                .await
                .expect("seed the key");
        }
        for i in failing {
            faulty.script(OpKind::Get, &format!("k/{i}"), Calls::Every, Fault::Timeout);
        }
        faulty
    }

    fn run_keys(n: u8) -> Vec<Path> {
        (0..n).map(|i| Path::from(format!("k/{i}"))).collect()
    }

    #[tokio::test]
    async fn a_failed_get_keeps_the_bodies_before_it_and_none_after() {
        let faulty = faulty_run_store(&[2]).await;
        let store: Arc<dyn ObjectStore> = faulty;
        let got = get_run_prefix(&store, run_keys(4)).await;
        assert_eq!(
            got.bodies,
            vec![Bytes::from(vec![0u8]), Bytes::from(vec![1u8])]
        );
        assert!(got.error.is_some(), "the failed GET is reported");
        // The all-or-error run drops the prefix, as before.
        assert!(get_run(&store, run_keys(4)).await.is_err());
    }

    #[tokio::test]
    async fn a_failure_between_present_keys_ends_the_prefix_there() {
        let faulty = faulty_run_store(&[1]).await;
        let store: Arc<dyn ObjectStore> = faulty;
        let got = get_run_prefix(&store, run_keys(4)).await;
        assert_eq!(got.bodies, vec![Bytes::from(vec![0u8])]);
        assert!(got.error.is_some());
    }

    #[tokio::test]
    async fn a_first_key_failure_has_an_empty_prefix() {
        let faulty = faulty_run_store(&[0]).await;
        let store: Arc<dyn ObjectStore> = faulty;
        let got = get_run_prefix(&store, run_keys(4)).await;
        assert!(got.bodies.is_empty());
        assert!(got.error.is_some());
    }

    #[tokio::test]
    async fn a_not_found_before_a_failure_completes_the_run() {
        let faulty = faulty_run_store(&[3]).await;
        faulty
            .inner()
            .delete(&Path::from("k/2"))
            .await
            .expect("remove the key");
        let store: Arc<dyn ObjectStore> = faulty;
        let got = get_run_prefix(&store, run_keys(4)).await;
        assert_eq!(got.bodies.len(), 2);
        assert!(
            got.error.is_none(),
            "the gap ends the run before the failure"
        );
        assert_eq!(get_run(&store, run_keys(4)).await.expect("ok run").len(), 2);
    }
}
