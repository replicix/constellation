//! The streaming methods: `node.logs.tail` and `browse.read` (chunks),
//! `stats.subscribe` and `events.subscribe` (events).
//!
//! **Events** come from an [`EventBus`] (a broadcast channel). Hosts may
//! publish their own; the service's watcher — started with the first
//! subscriber, stopped when the service is dropped — observes the rest once
//! a second: views mounted and unmounted (whoever mounted them: the CLI's
//! first mount never passes through `view.mount`), the write lease acquired
//! and lost, peers connected and disconnected. A subscriber that falls more
//! than the channel's capacity behind skips the lost events (and is told so
//! by an `events.lagged` event) rather than stalling the others.
//!
//! **Stats** are samples of the same numbers `/metrics` exports, taken
//! from `node.status` every `interval_ms` (at least 100 ms).

use super::{blocking, EngineControl};
use bytes::Bytes;
use constellation_control::methods::{
    BrowseRead, EventsSubscribe, NodeKeptAsideExport, NodeKeptAsideSave, NodeLogsTail,
    StatsSubscribe,
};
use constellation_control::proto::types::{ControlEvent, StatsSample, StatusReport};
use constellation_control::proto::{ControlError, JsonValue};
use constellation_control::Router;
use futures::stream::{self, StreamExt};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;
use tokio::sync::broadcast;

/// Events buffered per subscriber before it starts skipping.
const EVENT_CAPACITY: usize = 256;
/// How often a `node.logs.tail --follow` looks for new lines.
const FOLLOW_POLL: Duration = Duration::from_millis(250);
/// How often the watcher looks for transitions.
const WATCH_PERIOD: Duration = Duration::from_secs(1);

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Where daemon events are published.
pub(crate) struct EventBus {
    tx: broadcast::Sender<ControlEvent>,
    watching: AtomicBool,
}

impl EventBus {
    pub(crate) fn new() -> EventBus {
        EventBus {
            tx: broadcast::channel(EVENT_CAPACITY).0,
            watching: AtomicBool::new(false),
        }
    }

    pub(crate) fn publish(&self, topic: &str, data: serde_json::Value) {
        let _ = self.tx.send(ControlEvent {
            unix_ms: now_ms(),
            topic: topic.to_string(),
            data: JsonValue(data),
        });
    }
}

/// What the watcher compares from one look to the next.
#[derive(Default, PartialEq)]
struct Observed {
    views: BTreeMap<u64, String>,
    lease_held: bool,
    peers: BTreeSet<u64>,
}

fn observe(svc: &EngineControl) -> Observed {
    Observed {
        views: svc
            .host
            .views()
            .into_iter()
            .map(|v| (v.id, v.mountpoint.display().to_string()))
            .collect(),
        lease_held: svc.lease.status().held,
        peers: svc
            .peers
            .snapshot()
            .into_iter()
            .filter(|p| p.connected)
            .map(|p| p.node_id)
            .collect(),
    }
}

fn publish_changes(svc: &EngineControl, before: &Observed, now: &Observed) {
    for (id, mountpoint) in &now.views {
        if !before.views.contains_key(id) {
            svc.publish(
                "view.mounted",
                serde_json::json!({"id": id, "mountpoint": mountpoint}),
            );
        }
    }
    for (id, mountpoint) in &before.views {
        if !now.views.contains_key(id) {
            svc.publish(
                "view.unmounted",
                serde_json::json!({"id": id, "mountpoint": mountpoint}),
            );
        }
    }
    if now.lease_held != before.lease_held {
        let topic = if now.lease_held {
            "lease.acquired"
        } else {
            "lease.lost"
        };
        svc.publish(topic, serde_json::json!({"node_id": svc.node_id}));
    }
    for id in now.peers.difference(&before.peers) {
        svc.publish("peer.connected", serde_json::json!({"node_id": id}));
    }
    for id in before.peers.difference(&now.peers) {
        svc.publish("peer.disconnected", serde_json::json!({"node_id": id}));
    }
}

/// Start the watcher once (see the module docs).
fn ensure_watcher(svc: &Arc<EngineControl>) {
    if svc.events.watching.swap(true, Ordering::SeqCst) {
        return;
    }
    let weak: Weak<EngineControl> = Arc::downgrade(svc);
    svc.rt.spawn(async move {
        let mut before: Option<Observed> = None;
        loop {
            let Some(svc) = weak.upgrade() else { return };
            let now = match tokio::task::spawn_blocking(move || {
                let now = observe(&svc);
                (svc, now)
            })
            .await
            {
                Ok((svc, now)) => {
                    if let Some(before) = &before {
                        publish_changes(&svc, before, &now);
                    }
                    now
                }
                Err(_) => return,
            };
            before = Some(now);
            tokio::time::sleep(WATCH_PERIOD).await;
        }
    });
}

fn wanted(topics: &[String], topic: &str) -> bool {
    topics.is_empty()
        || topics.iter().any(|t| {
            topic == t
                || topic
                    .strip_prefix(t.as_str())
                    .is_some_and(|rest| rest.starts_with('.'))
        })
}

/// The gauges and counters of a status report, by the `/metrics` names: the
/// numbers of `node.status` meant for monitoring. Each must be on the page too
/// (`every_sampled_number_is_on_the_metrics_page`).
pub(crate) fn sample_of(status: &StatusReport) -> StatsSample {
    let mut counters = BTreeMap::new();
    let mut gauges = BTreeMap::new();
    let mut c = |name: &str, v: u64| {
        counters.insert(format!("constellation_{name}"), v);
    };
    c("coop_peer_hits_total", status.coop.peer_hits);
    c("coop_s3_fetches_total", status.coop.s3_fetches);
    c("prune_runs_total", status.prune.runs);
    c("prune_deleted_total", status.prune.deleted);
    c("forwarded_ok_total", status.forwarded_ok);
    c("forwarded_err_total", status.forwarded_err);
    c("s3_get_total", status.s3.get);
    c("s3_put_total", status.s3.put);
    c("s3_list_total", status.s3.list);
    c("s3_delete_total", status.s3.delete);
    c(
        "fuse_requests_stalled_total",
        status.fuse_requests.stalled_total,
    );
    // The op metrics by name are labelled series (`/metrics`); a sample
    // carries their stable totals.
    let (ops, refused) = status
        .vfs_ops
        .series
        .iter()
        .fold((0, 0), |(all, bad), series| {
            let total: u64 = series.outcomes.values().sum();
            let ok = series.outcomes.get("ok").copied().unwrap_or(0);
            (all + total, bad + total - ok)
        });
    c("vfs_ops_total", ops);
    c("vfs_ops_refused_total", refused);
    c("cache_memory_hits_total", status.cache.memory_hits);
    c("cache_memory_misses_total", status.cache.memory_misses);
    c(
        "cache_memory_coalesced_total",
        status.cache.memory_coalesced,
    );
    c(
        "cache_memory_evictions_total",
        status.cache.memory_evictions,
    );
    c(
        "staging_damaged_files_total",
        status.cache.staging_damaged_files,
    );
    c("held_acked_lost_total", status.held.acked_lost_total);
    c(
        "ack_read_holds_refused_total",
        status.ack.read_holds_refused,
    );
    c(
        "ack_read_holds_abandoned_total",
        status.ack.read_holds_abandoned,
    );
    c(
        "speculation_committed_rolled_back_total",
        status.speculation.committed_rolled_back,
    );
    c(
        "speculation_answered_lost_total",
        status.speculation.answered_lost,
    );
    c(
        "speculation_replay_conflicts_total",
        status.speculation.replay_conflicts,
    );
    c(
        "locks_writeback_refused_total",
        status.locks.writeback_refused,
    );
    c(
        "delegation_append_over_refusal_total",
        status.delegation.append_over_refusal,
    );
    c(
        "delegation_append_skipped_total",
        status.delegation.append_skipped,
    );
    c(
        "delegation_reads_errors_total",
        status.delegation.reads.errors,
    );
    c("reship_tail_diverged_total", status.reship.tail_diverged);
    // Plan 38 §5: the FUSE transport counters, their labelled series
    // summed as the op metrics' are.
    c(
        "fuse_transport_fallbacks_total",
        status
            .fuse
            .transport_fallbacks
            .iter()
            .map(|f| f.count)
            .sum(),
    );
    c(
        "fuse_zero_copy_reads_total",
        status.fuse.zero_copy_reads_total,
    );
    c(
        "fuse_lock_wait_downgrades_total",
        status.fuse.lock_wait_downgrades_total,
    );
    let mut g = |name: &str, v: f64| {
        gauges.insert(format!("constellation_{name}"), v);
    };
    // (Left out if it could not be read, as on `/metrics`.)
    if let Some(backlog) = status.spool.journal_backlog {
        g("spool_backlog", backlog as f64);
    }
    g("spool_head_sequence", status.spool.head_seq as f64);
    g(
        "gc_unpublished_chunks_lost",
        status.gc.unpublished_chunks_lost as f64,
    );
    g("held_transactions", status.held.transactions as f64);
    g("held_set_aside", status.held.set_aside.len() as f64);
    g("held_not_read", status.held.not_read.len() as f64);
    g(
        "speculation_copies_stalled",
        status.speculation.copies_stalled as f64,
    );
    g(
        "speculation_refused_settles_stalled",
        status.speculation.refused_settles_stalled as f64,
    );
    g("cache_used_bytes", status.cache.used_bytes as f64);
    g("cache_budget_bytes", status.cache.budget_bytes as f64);
    g("cache_chunks", status.cache.chunks as f64);
    g("cache_pinned_bytes", status.cache.pinned_bytes as f64);
    g(
        "cache_memory_budget_bytes",
        status.cache.memory_budget_bytes as f64,
    );
    g(
        "cache_memory_used_bytes",
        status.cache.memory_used_bytes as f64,
    );
    g("cache_memory_chunks", status.cache.memory_chunks as f64);
    g(
        "cache_memory_protected_bytes",
        status.cache.memory_protected_bytes as f64,
    );
    g("lease_held", u8::from(status.lease.held) as f64);
    g("lease_epoch", status.lease.epoch as f64);
    g("writeback_dirty_bytes", status.writeback.dirty_bytes as f64);
    if let Some(uploads) = status.writeback.pending_uploads {
        g("writeback_pending_uploads", uploads as f64);
    }
    g("fsync_waiting", status.fsync.waiting as f64);
    g("fsync_longest_wait_ms", status.fsync.longest_wait_ms as f64);
    g("prefetch_inflight", status.prefetch.inflight as f64);
    g(
        "fuse_requests_in_flight",
        status.fuse_requests.in_flight as f64,
    );
    g("fuse_requests_stalled", status.fuse_requests.stalled as f64);
    g("views", status.mounts.len() as f64);
    // Per-mount gauges as one number each: passthrough opens summed over
    // the mounts, the deepest ring queue (0: no mount is on a ring).
    g(
        "fuse_passthrough_opens",
        status
            .fuse
            .mounts
            .iter()
            .map(|m| m.passthrough.opens)
            .sum::<u64>() as f64,
    );
    g(
        "fuse_uring_queue_depth",
        status
            .fuse
            .mounts
            .iter()
            .map(|m| m.uring_queue_depth)
            .max()
            .unwrap_or(0) as f64,
    );
    g("cache_open_pins", status.cache.open_pins as f64);
    StatsSample {
        unix_ms: now_ms(),
        counters,
        gauges,
    }
}

pub(super) fn register_subscriptions(r: &mut Router, svc: &Arc<EngineControl>) {
    {
        let svc = svc.clone();
        r.register_events::<StatsSubscribe, _, _, _>(move |_ctx, p| {
            let svc = svc.clone();
            async move {
                let period = Duration::from_millis(p.interval_ms.max(100));
                Ok(stream::unfold(
                    (svc, true),
                    move |(svc, first)| async move {
                        if !first {
                            tokio::time::sleep(period).await;
                        }
                        let s = svc.clone();
                        let sample = blocking(move || Ok(sample_of(&s.status()))).await;
                        Some((sample, (svc, false)))
                    },
                ))
            }
        });
    }
    let svc = svc.clone();
    r.register_events::<EventsSubscribe, _, _, _>(move |_ctx, p| {
        let svc = svc.clone();
        async move {
            let rx = svc.events.tx.subscribe();
            ensure_watcher(&svc);
            let topics = p.topics;
            Ok(stream::unfold(
                (rx, topics),
                |(mut rx, topics)| async move {
                    loop {
                        match rx.recv().await {
                            Ok(event) if wanted(&topics, &event.topic) => {
                                return Some((Ok(event), (rx, topics)));
                            }
                            Ok(_) => continue,
                            Err(broadcast::error::RecvError::Lagged(skipped)) => {
                                let event = ControlEvent {
                                    unix_ms: now_ms(),
                                    topic: "events.lagged".into(),
                                    data: JsonValue(serde_json::json!({"skipped": skipped})),
                                };
                                return Some((Ok(event), (rx, topics)));
                            }
                            Err(broadcast::error::RecvError::Closed) => return None,
                        }
                    }
                },
            ))
        }
    });
}

pub(super) fn register_logs_tail(r: &mut Router, svc: &Arc<EngineControl>) {
    let svc = svc.clone();
    r.register_chunks::<NodeLogsTail, _, _, _>(move |_ctx, p| {
        let logs = svc.log_buffer.clone();
        async move {
            // The old `LogTail` capped the request at 10 000 lines.
            let (pos, lines) = logs.tail_at(p.lines.min(10_000));
            let text = |lines: Vec<String>| -> Bytes {
                let mut out = String::new();
                for line in lines {
                    out.push_str(&line);
                    out.push('\n');
                }
                Bytes::from(out)
            };
            let first = text(lines);
            let follow = p.follow;
            Ok(stream::unfold(
                (logs, pos, Some(first)),
                move |(logs, pos, first)| async move {
                    if let Some(first) = first {
                        return Some((Ok(first), (logs, pos, None)));
                    }
                    if !follow {
                        return None;
                    }
                    loop {
                        tokio::time::sleep(FOLLOW_POLL).await;
                        let (next, lines) = logs.since(pos);
                        if !lines.is_empty() {
                            return Some((Ok(text(lines)), (logs, next, None)));
                        }
                    }
                },
            )
            .filter(|item: &Result<Bytes, ControlError>| {
                std::future::ready(!matches!(item, Ok(b) if b.is_empty()))
            }))
        }
    });
}

pub(super) fn register_browse_read(r: &mut Router, svc: &Arc<EngineControl>) {
    let svc = svc.clone();
    r.register_chunks::<BrowseRead, _, _, _>(move |ctx, p| {
        let svc = svc.clone();
        let principal = ctx.principal.clone();
        async move {
            let browser = svc.browser(&principal)?;
            // A bounded hand-off: the reading thread waits for the consumer,
            // so at most a few slices are in memory whatever the file size.
            let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bytes, ControlError>>(4);
            tokio::task::spawn_blocking(move || {
                let sent = browser.read(&p.path, p.offset, p.length, |bytes| {
                    tx.blocking_send(Ok(Bytes::from(bytes))).is_ok()
                });
                if let Err(e) = sent {
                    let _ = tx.blocking_send(Err(e));
                }
            });
            Ok(stream::unfold(rx, |mut rx| async move {
                rx.recv().await.map(|item| (item, rx))
            }))
        }
    });
}

pub(super) fn register_kept_aside_export(r: &mut Router, svc: &Arc<EngineControl>) {
    let svc = svc.clone();
    r.register_chunks::<NodeKeptAsideExport, _, _, _>(move |ctx, p| {
        let svc = svc.clone();
        let principal = ctx.principal.clone();
        async move {
            let manifest = svc.kept_aside_manifest(&p.id, p.ino)?;
            let browser = svc.browser(&principal)?;
            let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bytes, ControlError>>(4);
            tokio::task::spawn_blocking(move || {
                let sent = browser.export(&manifest, |bytes| tx.blocking_send(Ok(bytes)).is_ok());
                if let Err(e) = sent {
                    let _ = tx.blocking_send(Err(e));
                }
            });
            Ok(stream::unfold(rx, |mut rx| async move {
                rx.recv().await.map(|item| (item, rx))
            }))
        }
    });
}

pub(super) fn register_kept_aside_save(r: &mut Router, svc: &Arc<EngineControl>) {
    let svc = svc.clone();
    r.register_chunks::<NodeKeptAsideSave, _, _, _>(move |ctx, p| {
        let svc = svc.clone();
        let principal = ctx.principal.clone();
        async move {
            // (A refusal is the call's answer, not the end of a stream.)
            svc.to_settle(&p)?;
            let browser = svc.browser(&principal)?;
            let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bytes, ControlError>>(4);
            tokio::task::spawn_blocking(move || {
                let export = |manifest: &[u8], sink: &mut dyn FnMut(Bytes) -> bool| {
                    browser.export(manifest, sink)
                };
                // (An empty piece would end the stream early.)
                let send = |bytes: Bytes| bytes.is_empty() || tx.blocking_send(Ok(bytes)).is_ok();
                if let Err(e) = svc.save_kept_aside(&p, export, send) {
                    let _ = tx.blocking_send(Err(e));
                }
            });
            Ok(stream::unfold(rx, |mut rx| async move {
                rx.recv().await.map(|item| (item, rx))
            }))
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use constellation_control::proto::types::MountInfo;
    use constellation_control::web::render_metrics;

    /// Sampled numbers `/metrics` does not have under the same name, and why.
    const NOT_ON_THE_PAGE: &[(&str, &str)] = &[(
        "constellation_vfs_ops_refused_total",
        "the page has it as constellation_vfs_ops_total's series with an outcome other than ok",
    )];

    /// Different numbers in fields that are easily mixed up, so that a metric
    /// that shows another field's number is seen.
    fn status_with_distinct_numbers() -> StatusReport {
        let mut status = StatusReport::default();
        let mut next = 100;
        let mut number = || {
            next += 1;
            next
        };
        status.cache.staging_damaged_files = number();
        status.writeback.dirty_bytes = number();
        status.writeback.pending_uploads = Some(number());
        status.spool.journal_backlog = Some(number());
        status.forwarded_ok = number();
        status.forwarded_err = number();
        status.s3.get = number();
        status.s3.put = number();
        status.s3.list = number();
        status.s3.delete = number();
        status.fuse_requests.in_flight = number();
        status.fuse_requests.stalled = number();
        status.fuse_requests.stalled_total = number();
        status.held.acked_lost_total = number();
        status.held.transactions = number();
        status.ack.read_holds_refused = number();
        status.ack.read_holds_abandoned = number();
        status.speculation.committed_rolled_back = number();
        status.speculation.replay_conflicts = number();
        status.speculation.copies_stalled = number();
        status.speculation.refused_settles_stalled = number();
        status.locks.writeback_refused = number();
        status.delegation.append_over_refusal = number();
        status.delegation.append_skipped = number();
        status.delegation.reads.errors = number();
        status.reship.tail_diverged = number();
        status.gc.unpublished_chunks_lost = number();
        status.held.set_aside = vec![Default::default(); 2];
        status.held.not_read = vec![Default::default(); 3];
        status.mounts = vec![MountInfo {
            id: 1,
            subtree: "/".into(),
            mountpoint: "/mnt/a".into(),
            mounted_ms_ago: 0,
            transport: None,
        }];
        status
    }

    /// 0 pending would say that the node can go.
    #[test]
    fn a_number_that_could_not_be_read_is_no_metric() {
        let mut status = StatusReport::default();
        let shown = |status: &StatusReport| {
            let page = render_metrics(status, None);
            let on_page = |name: &str| page.lines().any(|l| l.starts_with(&format!("{name} ")));
            let gauges = sample_of(status).gauges;
            [
                on_page("constellation_spool_backlog"),
                on_page("constellation_writeback_pending_uploads"),
                on_page("constellation_speculation_outstanding"),
                on_page("constellation_speculation_pending_replay"),
                on_page("constellation_speculation_local"),
                gauges.contains_key("constellation_spool_backlog"),
                gauges.contains_key("constellation_writeback_pending_uploads"),
            ]
        };
        assert_eq!(shown(&status), [false; 7]);
        status.spool.journal_backlog = Some(0);
        status.writeback.pending_uploads = Some(0);
        status.speculation.outstanding = Some(0);
        status.speculation.pending_replay = Some(0);
        status.speculation.local = Some(0);
        assert_eq!(shown(&status), [true; 7]);
    }

    /// A number added to the stream but not to the page is one no alert can
    /// use. Labelled metrics are compared by name only.
    #[test]
    fn every_sampled_number_is_on_the_metrics_page() {
        let status = status_with_distinct_numbers();
        let page = render_metrics(&status, None);
        let sample = sample_of(&status);
        let numbers = sample
            .counters
            .iter()
            .map(|(name, v)| (name, *v as f64))
            .chain(sample.gauges.iter().map(|(name, v)| (name, *v)));
        let mut wrong = Vec::new();
        for (name, sampled) in numbers {
            let on_page = page.contains(&format!("# TYPE {name} "));
            let excepted = NOT_ON_THE_PAGE.iter().any(|(n, _)| n == name);
            if on_page == excepted {
                wrong.push(format!(
                    "{name}: on the page {on_page}, excepted {excepted}"
                ));
            }
            let shown = page
                .lines()
                .find_map(|l| l.strip_prefix(name.as_str())?.strip_prefix(' '));
            if let Some(shown) = shown {
                if shown.parse::<f64>().unwrap() != sampled {
                    wrong.push(format!(
                        "{name}: the page has {shown}, the sample {sampled}"
                    ));
                }
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }
}
