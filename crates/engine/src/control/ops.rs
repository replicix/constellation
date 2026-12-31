//! `node.ops` (plan 31 §6.10): the request watchdog's registry
//! (`constellation_vfs::OpWatch`), attributed to views; and the unified op
//! metrics as `status` carries them (`vfs_ops`, which `/metrics` renders as
//! `constellation_vfs_ops_total` and `constellation_vfs_op_seconds`).
//!
//! Every view registers its ops through a handle tagged with its id and
//! labels (`OpWatch::for_view`, set in `View::set_id`/`apply_spec`), so an
//! entry knows its view even though the registry is one per engine. The
//! report lists the operations in flight, oldest first (capped at
//! [`api::OPS_LIST_MAX`]; the counts never are), and summarises them per
//! view with the view's labels; every open view has a summary, idle ones
//! included, so an operator sees the view table and not only the busy
//! rows. `view` narrows both to one view (an unknown id is `NotFound`);
//! `min_age_s` keeps operations at least that old.

use super::*;
use api::{OpEntry, OpsParams, OpsReport, VfsOpSeries, VfsOpsStatus, ViewOps, OPS_LIST_MAX};
use constellation_vfs::watch::InFlightOp;
use std::time::Duration;

impl EngineControl {
    /// `node.ops`.
    pub(crate) fn node_ops(&self, p: &OpsParams) -> Result<OpsReport, ControlError> {
        let views = self.engine.views();
        if let Some(id) = p.view {
            if !views.iter().any(|v| v.id == id) {
                return Err(ControlError::not_found("no such view"));
            }
        }
        let watch = self.engine.op_watch();
        Ok(ops_report(&views, watch.ops(), watch.threshold(), p))
    }
}

/// The report for `ops` (the registry's, oldest first) with `views` open.
fn ops_report(
    views: &[crate::node::ViewInfo],
    ops: Vec<InFlightOp>,
    threshold: Duration,
    p: &OpsParams,
) -> OpsReport {
    let min_age = Duration::from_secs(p.min_age_s.unwrap_or(0));
    let ops: Vec<InFlightOp> = ops
        .into_iter()
        .filter(|op| op.age >= min_age)
        .filter(|op| {
            p.view
                .is_none_or(|id| op.view.as_ref().is_some_and(|v| v.id == id))
        })
        .collect();
    let mut report = OpsReport {
        stall_threshold_s: threshold.as_secs(),
        ..OpsReport::default()
    };
    // One summary per open view, then the ops of no view (an untagged
    // handle), if any.
    let mut summaries: Vec<ViewOps> = views
        .iter()
        .filter(|v| p.view.is_none_or(|id| id == v.id))
        .map(|v| ViewOps {
            view: Some(v.id),
            labels: v.labels.clone(),
            ..ViewOps::default()
        })
        .collect();
    for op in &ops {
        let id = op.view.as_ref().map(|v| v.id);
        let at = match summaries.iter().position(|s| s.view == id) {
            Some(at) => at,
            // A view that closed with an op still finishing, or an op of
            // no view: summarised under what its tag says.
            None => {
                summaries.push(ViewOps {
                    view: id,
                    labels: op
                        .view
                        .as_ref()
                        .map(|v| v.labels.clone())
                        .unwrap_or_default(),
                    ..ViewOps::default()
                });
                summaries.len() - 1
            }
        };
        let summary = &mut summaries[at];
        let age_s = op.age.as_secs();
        report.in_flight += 1;
        summary.in_flight += 1;
        if op.stalled {
            report.stalled += 1;
            summary.stalled += 1;
        }
        if !op.blocking {
            report.oldest_s = report.oldest_s.max(age_s);
            summary.oldest_s = summary.oldest_s.max(age_s);
        }
    }
    report.truncated = ops.len() > OPS_LIST_MAX;
    report.ops = ops
        .iter()
        .take(OPS_LIST_MAX)
        .map(|op| OpEntry {
            op: op.op.to_string(),
            ino: op.ino,
            age_s: op.age.as_secs(),
            stage: op.stage.to_string(),
            tid: op.tid as u32,
            blocking: op.blocking,
            stalled: op.stalled,
            view: op.view.as_ref().map(|v| v.id),
        })
        .collect();
    report.views = summaries;
    report
}

/// The unified op metrics as `status` reports them
/// (`constellation_vfs::metrics::snapshot`).
pub(crate) fn vfs_ops_status() -> VfsOpsStatus {
    use constellation_vfs::metrics::{snapshot, BUCKET_BOUNDS_NS};
    VfsOpsStatus {
        bucket_bounds_s: BUCKET_BOUNDS_NS.iter().map(|ns| *ns as f64 / 1e9).collect(),
        series: snapshot()
            .into_iter()
            .map(|s| VfsOpSeries {
                frontend: s.frontend.to_string(),
                view: s.view,
                transport: s.transport.to_string(),
                op: s.op.to_string(),
                outcomes: s
                    .outcomes
                    .into_iter()
                    .map(|(outcome, n)| (outcome.to_string(), n))
                    .collect(),
                buckets: s.buckets,
                sum_ns: s.sum_ns,
            })
            .collect(),
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::node::ViewInfo as EngineViewInfo;
    use crate::{DeferredEvents, EngineConfig, EngineProfile, P2pMode, ViewSpec};
    use constellation_control::{dispatch_in_process, web};
    use constellation_platform::HostServices;
    use constellation_store_s3::{ChunkStore, FsMeta};
    use constellation_types::Code;
    use constellation_vfs::watch::ViewTag;
    use constellation_vfs::{Blocking, Caller, Name, Observer, OpKind, Vfs, ROOT_INO};
    use serde_json::json;
    use tower::ServiceExt;

    /// A host whose views are the ones the test hands it, and whose
    /// process-wide FUSE counters are the test's too.
    struct Host(Mutex<Vec<HostView>>, Mutex<api::FuseStatus>);

    impl ControlHost for Host {
        fn views(&self) -> Vec<HostView> {
            self.0.lock().unwrap().clone()
        }
        fn fuse_counters(&self) -> api::FuseStatus {
            self.1.lock().unwrap().clone()
        }
        fn mount(&self, _: &ViewMountParams, _: Option<OwnedFd>) -> Result<ViewInfo, ControlError> {
            Err(ControlError::unsupported("the fixture mounts nothing"))
        }
        fn unmount(
            &self,
            _: &constellation_control::proto::types::ViewUnmountParams,
        ) -> Result<String, ControlError> {
            Err(ControlError::unsupported("the fixture mounts nothing"))
        }
        fn detach_all(&self) {}
        fn handover_status(&self) -> HandoverStatus {
            HandoverStatus::default()
        }
        fn handoff(
            &self,
            _: &HandoffParams,
            _: Option<OwnedFd>,
            _: Option<&constellation_control::authz::ServiceMatch>,
        ) -> Result<HandoffReport, ControlError> {
            Err(ControlError::unsupported("the fixture cannot hand over"))
        }
    }

    /// Also the fixture of `super::snapshot_tests`.
    pub(in crate::control) struct Fixture {
        pub(in crate::control) rt: tokio::runtime::Runtime,
        pub(in crate::control) svc: Arc<EngineControl>,
        host: Arc<Host>,
        views: Vec<Arc<View>>,
        // Last: the store and what writes to it end before the folder goes.
        pub(in crate::control) dir: tempfile::TempDir,
    }

    /// An offline engine with one view per label set.
    pub(in crate::control) fn fixture(labels: &[&[(&str, &str)]]) -> Fixture {
        fixture_with(labels, None)
    }

    /// [`fixture`] with the space-accounting service's knobs (`None`: the
    /// environment's).
    pub(in crate::control) fn fixture_with(
        labels: &[&[(&str, &str)]],
        snapacct: Option<crate::snapacct::SnapAcctConfig>,
    ) -> Fixture {
        fixture_on(
            tempfile::tempdir().unwrap(),
            Some(FsMeta::new(1024 * 1024, "raw")),
            labels,
            snapacct,
        )
    }

    /// An engine with a new state directory on the filesystem in
    /// `dir`/backend, which is made first if `create` says what it is.
    pub(in crate::control) fn fixture_on(
        dir: tempfile::TempDir,
        create: Option<FsMeta>,
        labels: &[&[(&str, &str)]],
        snapacct: Option<crate::snapacct::SnapAcctConfig>,
    ) -> Fixture {
        let backend = format!("file://{}", dir.path().join("backend").display());
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let store = ChunkStore::new(rt.block_on(crate::backend::open_backend(&backend)).unwrap());
        if let Some(meta) = create {
            rt.block_on(store.create_fs(&meta)).unwrap();
        }
        let engine = Arc::new(
            Engine::start(
                EngineConfig {
                    state_dir: Some(dir.path().join("state")),
                    cache_size: 16 * 1024 * 1024,
                    runtime: Some(rt.handle().clone()),
                    snapacct,
                    ..EngineConfig::new(&backend)
                },
                HostServices::native(),
                EngineProfile {
                    p2p: P2pMode::Off,
                    ..EngineProfile::desktop()
                },
            )
            .unwrap(),
        );
        let mut hosted = Vec::new();
        let mut views = Vec::new();
        for (n, set) in labels.iter().enumerate() {
            let labels: BTreeMap<String, String> = set
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect();
            let view = engine
                .open_view(
                    ViewSpec {
                        labels: labels.clone(),
                        ..ViewSpec::new("/")
                    },
                    // What the FUSE adapter declares: its `FORGET`s reach the
                    // view (an unlinked file stays for the kernel's lookups).
                    constellation_vfs::FrontendCaps {
                        reports_forget: true,
                        ..constellation_vfs::FrontendCaps::linux_fuse(false)
                    },
                    DeferredEvents::new(),
                )
                .unwrap();
            hosted.push(HostView {
                id: view.id(),
                subtree: "/".into(),
                mountpoint: format!("/ops-test/{n}").into(),
                since: Instant::now(),
                labels,
                qos: Default::default(),
                confine_links: false,
                // No FUSE session in this fixture.
                fuse: None,
                view: Some(view.clone()),
            });
            views.push(view);
        }
        let prefetch = views[0].prefetch_stats();
        let host = Arc::new(Host(Mutex::new(hosted), Mutex::default()));
        let svc = EngineControl::new(
            engine,
            host.clone(),
            crate::log_buffer::LogBuffer::default(),
            prefetch,
            "ops-test",
        );
        Fixture {
            dir,
            rt,
            svc,
            host,
            views,
        }
    }

    #[test]
    fn node_ops_lists_the_ops_in_flight_per_view_with_labels() {
        let f = fixture(&[&[("pv", "pv-a"), ("namespace", "team-a")], &[]]);
        let (a, b) = (&f.views[0], &f.views[1]);
        let _read = a.op_watch().enter("read", 7);
        let _lock = b.op_watch().enter_blocking("setlk", 9);
        _read.stage("chunk fetch: S3");

        let all = f.svc.node_ops(&OpsParams::default()).unwrap();
        assert_eq!((all.in_flight, all.stalled, all.ops.len()), (2, 0, 2));
        assert!(!all.truncated);
        assert_eq!(all.views.len(), 2, "one summary per open view");
        let of = |report: &OpsReport, id: u64| {
            report
                .views
                .iter()
                .find(|v| v.view == Some(id))
                .unwrap()
                .clone()
        };
        let sa = of(&all, a.id());
        assert_eq!((sa.in_flight, sa.stalled), (1, 0));
        assert_eq!(sa.labels.get("pv").map(String::as_str), Some("pv-a"));
        assert_eq!(
            sa.labels.get("namespace").map(String::as_str),
            Some("team-a")
        );
        assert_eq!(of(&all, b.id()).in_flight, 1);
        let read = all.ops.iter().find(|o| o.op == "read").unwrap();
        assert_eq!(
            (read.ino, read.stage.as_str(), read.view, read.blocking),
            (7, "chunk fetch: S3", Some(a.id()), false)
        );
        assert!(all.ops.iter().find(|o| o.op == "setlk").unwrap().blocking);

        // The view filter: that view's ops and summary only.
        let only_b = f
            .svc
            .node_ops(&OpsParams {
                view: Some(b.id()),
                ..OpsParams::default()
            })
            .unwrap();
        assert_eq!(
            (only_b.in_flight, only_b.ops.len(), only_b.views.len()),
            (1, 1, 1)
        );
        assert_eq!(only_b.ops[0].op, "setlk");
        assert_eq!(only_b.views[0].view, Some(b.id()));
        // An idle view still has its (empty) row.
        drop(_read);
        let idle_a = f
            .svc
            .node_ops(&OpsParams {
                view: Some(a.id()),
                ..OpsParams::default()
            })
            .unwrap();
        assert_eq!(
            (idle_a.in_flight, idle_a.ops.len(), idle_a.views.len()),
            (0, 0, 1)
        );
        // An age no op has reached, and a view that does not exist.
        let none = f
            .svc
            .node_ops(&OpsParams {
                min_age_s: Some(3600),
                ..OpsParams::default()
            })
            .unwrap();
        assert_eq!((none.in_flight, none.ops.len()), (0, 0));
        let unknown = f
            .svc
            .node_ops(&OpsParams {
                view: Some(u64::MAX),
                ..OpsParams::default()
            })
            .unwrap_err();
        assert_eq!(
            unknown.kind,
            constellation_control::proto::ErrorKind::NotFound
        );

        // Over the control protocol, as an operator's client calls it.
        let router = router(&f.svc);
        let value =
            f.rt.block_on(dispatch_in_process(
                &router,
                &Principal::InProcess,
                "node.ops",
                json!({"view": a.id()}),
            ))
            .unwrap();
        assert_eq!(value["in_flight"], 0);
        assert_eq!(value["views"][0]["view"], a.id());
        assert_eq!(value["views"][0]["labels"]["pv"], "pv-a");
        assert_eq!(value["stall_threshold_s"], 30);
        let refused =
            f.rt.block_on(dispatch_in_process(
                &router,
                &Principal::InProcess,
                "node.ops",
                json!({"view": 424242}),
            ))
            .unwrap_err();
        assert_eq!(
            refused.kind,
            constellation_control::proto::ErrorKind::NotFound
        );
    }

    #[test]
    fn stalled_ops_are_counted_per_view_and_the_listing_is_capped() {
        let tag = |id| {
            Some(Arc::new(ViewTag {
                id,
                labels: [("pv".to_string(), format!("pv-{id}"))].into(),
            }))
        };
        let op = |name: &'static str, age: u64, stalled, view| InFlightOp {
            op: name,
            ino: 1,
            age: Duration::from_secs(age),
            stage: "meta read",
            tid: 1,
            blocking: false,
            stalled,
            view,
        };
        let views = [EngineViewInfo {
            id: 1,
            root: "/".into(),
            labels: [("pv".to_string(), "pv-1".to_string())].into(),
            since: Instant::now(),
        }];
        let ops = vec![
            op("read", 90, true, tag(1)),
            op("lookup", 40, true, tag(1)),
            op("getattr", 2, false, tag(1)),
            // A view that is gone, and an op of no view.
            op("write", 5, false, tag(9)),
            op("statfs", 1, false, None),
        ];
        let r = ops_report(
            &views,
            ops.clone(),
            Duration::from_secs(30),
            &OpsParams::default(),
        );
        assert_eq!(
            (r.in_flight, r.stalled, r.oldest_s, r.stall_threshold_s),
            (5, 2, 90, 30)
        );
        let by_view = |id| r.views.iter().find(|v| v.view == id).unwrap().clone();
        let one = by_view(Some(1));
        assert_eq!((one.in_flight, one.stalled, one.oldest_s), (3, 2, 90));
        assert_eq!(one.labels["pv"], "pv-1");
        assert_eq!(
            by_view(Some(9)).labels["pv"],
            "pv-9",
            "a closed view keeps its tag's labels"
        );
        assert_eq!(by_view(None).in_flight, 1);
        let old = ops_report(
            &views,
            ops.clone(),
            Duration::from_secs(30),
            &OpsParams {
                min_age_s: Some(30),
                ..OpsParams::default()
            },
        );
        assert_eq!(
            old.ops.iter().map(|o| o.op.as_str()).collect::<Vec<_>>(),
            ["read", "lookup"]
        );
        assert!(old.ops.iter().all(|o| o.stalled));
        let many: Vec<InFlightOp> = (0..OPS_LIST_MAX + 5)
            .map(|_| op("read", 1, false, tag(1)))
            .collect();
        let capped = ops_report(&views, many, Duration::from_secs(30), &OpsParams::default());
        assert_eq!(
            capped.in_flight as usize,
            OPS_LIST_MAX + 5,
            "counts are never capped"
        );
        assert_eq!((capped.ops.len(), capped.truncated), (OPS_LIST_MAX, true));
    }

    /// The DoD of plan 31 C7: the metrics named in §6.10 are emitted per
    /// op and scraped from `/metrics` with the right labels and counts —
    /// the view label is the allowlisted `pv`, never the label map.
    #[test]
    fn metrics_are_scraped_with_their_labels_and_counts() {
        let f = fixture(&[&[
            ("pv", "pv-9"),
            ("namespace", "team-a"),
            ("pvc", "claim-7f3a"),
        ]]);
        let view = &f.views[0];
        let identity = view.identity();
        assert_eq!(identity.metric_view.as_deref(), Some("pv-9"));
        // A frontend of this test's own, so the process-wide registry other
        // tests share cannot add to these counts.
        let obs = Observer::new("scrape-test", &identity, "dev_fuse");
        let caller = Caller::root();
        for _ in 0..3 {
            let op = obs.begin(OpKind::Getattr, ROOT_INO);
            let _in = op.enter();
            let attr =
                Blocking::run(|r| view.getattr(&op.ctx(&caller), ROOT_INO, None, op.responder(r)));
            assert!(attr.is_ok());
        }
        for _ in 0..2 {
            let op = obs.begin(OpKind::Lookup, ROOT_INO);
            let _in = op.enter();
            let entry = Blocking::run(|r| {
                view.lookup(
                    &op.ctx(&caller),
                    ROOT_INO,
                    Name::new(b"absent"),
                    op.responder(r),
                )
            });
            assert_eq!(entry.unwrap_err().code(), Code::NotFound);
        }

        let app = web::app(Arc::new(router(&f.svc)));
        let body = f.rt.block_on(async {
            let request = axum::http::Request::builder()
                .uri("/metrics")
                .header("host", "127.0.0.1")
                .body(axum::body::Body::empty())
                .unwrap();
            let response = app.oneshot(request).await.unwrap();
            assert_eq!(response.status(), 200);
            assert!(response.headers()["content-type"]
                .to_str()
                .unwrap()
                .starts_with("text/plain; version=0.0.4"));
            let bytes = axum::body::to_bytes(response.into_body(), 64 << 20)
                .await
                .unwrap();
            String::from_utf8(bytes.to_vec()).unwrap()
        });
        let labels = r#"frontend="scrape-test",view="pv-9""#;
        for line in [
            "# TYPE constellation_vfs_ops_total counter".to_string(),
            "# TYPE constellation_vfs_op_seconds histogram".to_string(),
            format!(
                r#"constellation_vfs_ops_total{{{labels},op="getattr",transport="dev_fuse",outcome="ok"}} 3"#
            ),
            format!(
                r#"constellation_vfs_ops_total{{{labels},op="lookup",transport="dev_fuse",outcome="NotFound"}} 2"#
            ),
            format!(
                r#"constellation_vfs_op_seconds_count{{{labels},op="getattr",transport="dev_fuse"}} 3"#
            ),
            format!(
                r#"constellation_vfs_op_seconds_bucket{{{labels},op="getattr",transport="dev_fuse",le="+Inf"}} 3"#
            ),
            format!(
                r#"constellation_vfs_op_seconds_count{{{labels},op="lookup",transport="dev_fuse"}} 2"#
            ),
        ] {
            assert!(body.lines().any(|l| l == line), "{line}\n{body}");
        }
        // Plan 44: the log writer's counters.
        for line in [
            "# TYPE constellation_log_dropped_lines_total counter",
            "constellation_log_dropped_lines_total 0",
            "# TYPE constellation_log_queued_bytes gauge",
            "constellation_log_queued_bytes 0",
        ] {
            assert!(body.lines().any(|l| l == line), "{line}\n{body}");
        }
        // Cumulative, monotone buckets ending at the count.
        let cumulative: Vec<u64> = body
            .lines()
            .filter(|l| {
                l.starts_with("constellation_vfs_op_seconds_bucket{")
                    && l.contains(labels)
                    && l.contains(r#"op="getattr""#)
            })
            .map(|l| l.rsplit(' ').next().unwrap().parse().unwrap())
            .collect();
        assert_eq!(cumulative.len(), 22, "21 bounds and +Inf");
        assert!(cumulative.windows(2).all(|w| w[0] <= w[1]));
        assert_eq!(*cumulative.last().unwrap(), 3);
        // Bounded cardinality: the other labels never reach a series.
        assert!(!body.contains("team-a") && !body.contains("claim-7f3a"));
        // The same numbers ride `stats.subscribe`'s samples, as totals.
        let sample = streams::sample_of(&f.svc.status());
        assert!(sample.counters["constellation_vfs_ops_total"] >= 5);
        assert!(sample.counters["constellation_vfs_ops_refused_total"] >= 2);
    }

    /// `node.unshipped` reads the store, so a pod is not deleted on a guess.
    #[test]
    fn unshipped_reports_what_the_store_holds() {
        let f = fixture(&[&[]]);
        // A journal row or two of the new filesystem may still be unshipped.
        let before = f.svc.unshipped().unwrap().uploads;
        f.svc
            .meta
            .add_pending_upload(&replicix_chunkfmt::ChunkHash([1; 32]), 2)
            .unwrap();
        assert_eq!(f.svc.unshipped().unwrap().uploads, before + 1);
    }

    /// The Kubernetes controller deletes the pod of an engine that left, and the
    /// store with it, if this report is empty. (It was, with an operation set aside.)
    #[test]
    fn an_operation_set_aside_is_reported_as_unshipped() {
        use constellation_meta::MetaStore;
        let f = fixture(&[&[]]);
        // (The rows of the new filesystem are shipped.)
        let rows = f.svc.meta.take_journal(100).unwrap();
        f.svc.meta.ack_journal(rows.last().unwrap().0).unwrap();
        assert!(f.svc.unshipped().unwrap().is_empty());
        f.svc.meta.set_an_operation_aside_for_tests().unwrap();
        let report = f.svc.unshipped().unwrap();
        assert!(!report.is_empty(), "{report:?}");
        let pending = api::pending_line(Some(&report), &[]);
        assert!(pending.starts_with("1 operation(s) set aside"), "{pending}");
    }

    /// A list of `status.held` that cannot be read is named with its error, and nobody
    /// is told that nothing is pending.
    #[test]
    fn status_names_each_list_that_it_could_not_read() {
        use constellation_meta::MetaStore;
        let f = fixture(&[&[]]);
        // (The rows of the new filesystem are shipped.)
        let rows = f.svc.meta.take_journal(100).unwrap();
        f.svc.meta.ack_journal(rows.last().unwrap().0).unwrap();
        assert_eq!(f.svc.node_status().pending, "nothing pending");
        let mut wrong = Vec::new();
        for (read, list) in [
            ("lost chunks", "inodes"),
            ("remote chunks", "remote"),
            ("replay queue", "awaiting"),
            ("operations set aside", "set_aside"),
            ("copies with zeros", "copies_with_zeros"),
        ] {
            constellation_meta::fail_reads_on_this_thread_for_tests(read, 0, u32::MAX);
            let status = f.svc.node_status();
            let waiting = crate::held::waiting(&f.svc.meta, 1, 1, &mut Vec::new()).unwrap();
            constellation_meta::fail_reads_on_this_thread_for_tests(read, 0, 0);
            let named = |line: &str| line.contains(&format!("{list}: "));
            let listed = status.held.not_read.iter().any(|n| named(n));
            let awaited = status.writeback.remote_chunks_awaited;
            let no_repair = waiting.repair.starts_with("none");
            if !listed
                || !named(&status.pending)
                || awaited.is_none() != (list == "remote")
                || no_repair == ["inodes", "remote"].contains(&list)
            {
                wrong.push((list, listed, status.pending, awaited, waiting.repair));
            }
        }
        assert!(
            wrong.is_empty(),
            "(list, in not_read, pending, chunks awaited, repair): {wrong:#?}"
        );
        constellation_meta::fail_reads_on_this_thread_for_tests("oldest cause", 0, 1);
        let mut not_read = Vec::new();
        let waiting = crate::held::waiting(&f.svc.meta, 1, 1, &mut not_read).unwrap();
        assert!(waiting.repair.starts_with("not known"), "{waiting:?}");
        assert!(not_read[0].starts_with("waiting: "), "{not_read:?}");
    }

    /// A number of `status` that cannot be read is `null`, not 0 or a default, and
    /// named with its error; nobody is told that nothing is pending.
    #[test]
    fn status_shows_no_number_that_it_could_not_read() {
        use constellation_meta::MetaStore;
        let f = fixture(&[&[]]);
        // (The rows of the new filesystem are shipped.)
        let rows = f.svc.meta.take_journal(100).unwrap();
        f.svc.meta.ack_journal(rows.last().unwrap().0).unwrap();
        // (Its journal is counted as stranded only then.)
        f.svc.meta.kv_set("lease_lost", "1").unwrap();
        const NUMBERS: [&str; 8] = [
            "/writeback/pending_uploads",
            "/spool/journal_backlog",
            "/reintegration/stranded_records",
            "/speculation/outstanding",
            "/speculation/pending_replay",
            "/speculation/local",
            "/quota",
            "/enrolled",
        ];
        let shown = || {
            let status = serde_json::to_value(f.svc.node_status()).unwrap();
            let number = |at: &&str| status.pointer(at).unwrap().is_null();
            let null: Vec<_> = NUMBERS.into_iter().filter(|at| number(at)).collect();
            let text = |at: &str| status.pointer(at).unwrap().to_string();
            (null, text("/held/not_read"), text("/pending"))
        };
        let all_read = (vec![], "[]".to_string(), "\"nothing pending\"".to_string());
        assert_eq!(shown(), all_read);
        let mut wrong = Vec::new();
        for (read, name, numbers) in [
            ("pending upload count", "pending_uploads", &NUMBERS[..1]),
            ("journal count", "journal_backlog", &NUMBERS[1..2]),
            ("unmarked journal count", "stranded_records", &NUMBERS[2..3]),
            ("speculation counts", "speculation", &NUMBERS[3..6]),
            ("quota", "quota", &NUMBERS[6..7]),
        ] {
            constellation_meta::fail_reads_on_this_thread_for_tests(read, 0, u32::MAX);
            let (null, not_read, pending) = shown();
            constellation_meta::fail_reads_on_this_thread_for_tests(read, 0, 0);
            let named = |text: &str| text.contains(&format!("{name}: "));
            if null != numbers || !named(&not_read) || !named(&pending) {
                wrong.push((read, null, not_read, pending));
            }
        }
        // (The marks `left` and `lease_lost` are the same kind of read.)
        constellation_meta::fail_reads_on_this_thread_for_tests("kv_get", 0, u32::MAX);
        let (null, not_read, _) = shown();
        constellation_meta::fail_reads_on_this_thread_for_tests("kv_get", 0, 0);
        let named = not_read.contains("enrolled: ") && not_read.contains("stranded_records: ");
        if null != ["/reintegration/stranded_records", "/enrolled"] || !named {
            wrong.push(("kv_get", null, not_read, String::new()));
        }
        assert!(
            wrong.is_empty(),
            "(read, null, not_read, pending): {wrong:#?}"
        );
        assert_eq!(shown(), all_read);
        // The list of prune policies does not call one "inert" for a quota nobody read.
        let policy = b"lru(high=85%, low=70%)";
        let name = constellation_meta::PRUNE_XATTR;
        let mode = constellation_meta::SetXattrMode::Set;
        f.svc.meta.set_xattr(1, name, policy, mode).unwrap();
        let note = f.svc.prune_ls().unwrap().remove(0).note;
        assert!(note.unwrap().starts_with("inert"));
        constellation_meta::fail_reads_on_this_thread_for_tests("quota", 0, 1);
        assert!(f
            .svc
            .prune_ls()
            .unwrap_err()
            .starts_with("reading the quota"));
        // A mark that is read says what it says.
        f.svc.meta.kv_set("left", "1").unwrap();
        assert_eq!(f.svc.node_status().enrolled, Some(false));
    }

    /// Before a node is stopped or removed, people read `node.status`: it shows
    /// what the journal does not have, too. A read that fails shows as unknown.
    #[test]
    fn status_shows_what_another_node_answered_and_the_log_lacks() {
        use constellation_meta::{LogRecord, MetaStore, MutateOp, Rid};
        let f = fixture(&[&[]]);
        // (The rows of the new filesystem are shipped.)
        let rows = f.svc.meta.take_journal(100).unwrap();
        f.svc.meta.ack_journal(rows.last().unwrap().0).unwrap();
        let router = router(&f.svc);
        let status = || -> api::StatusReport {
            let asked =
                dispatch_in_process(&router, &Principal::InProcess, "node.status", json!({}));
            serde_json::from_value(f.rt.block_on(asked).unwrap()).unwrap()
        };
        assert_eq!(status().pending, "nothing pending");
        let (ino, name) = ((7 << 40) | 1, "f");
        let rid = Rid {
            node: status().node_id,
            incarnation: 1,
            seq: 1 << 30,
        };
        let op = MutateOp::Create {
            parent: 1,
            name: name.into(),
            ino,
            mode: 0o644,
            uid: 0,
            gid: 0,
        };
        let records = [
            LogRecord::Create {
                parent: 1,
                name: name.into(),
                ino,
                mode: 0o644,
                uid: 0,
                gid: 0,
                time_ns: 1,
            },
            LogRecord::Completed { rid },
        ];
        let shadow = f.svc.meta.install_shadow(rid, 1 << 20, &op, &records);
        assert!(shadow.unwrap().installed());
        let shown = status();
        assert_eq!(
            shown.pending,
            "not in S3 yet: 1 operation(s) another node answered"
        );
        assert_eq!(shown.unshipped.expect("read").awaiting_log, 1);
        assert_eq!(shown.spool.journal_backlog, Some(0));
        // An operation in the replay queue counts, whoever will answer it.
        let queued = Rid { seq: 1, ..rid };
        let meta = &f.svc.meta;
        meta.queue_replay(queued, &op, &Default::default()).unwrap();
        assert_eq!(
            status().pending,
            "not in S3 yet: 1 operation(s) to run again, 1 operation(s) another node answered"
        );
        // (A row that cannot be read.)
        f.svc.meta.kv_set("stream_acked", "x").unwrap();
        let shown = status();
        assert_eq!(shown.unshipped, None);
        assert!(shown.pending.starts_with("unknown"), "{}", shown.pending);
    }

    /// Plan 44: `status` carries the log writer's counters, and
    /// `node.logs.flush`'s barrier waits for the lines logged before it.
    #[test]
    fn status_reports_the_log_writer_and_flush_waits_for_it() {
        use crate::log_buffer::QueueConfig;
        use std::io::Write;
        use tracing_subscriber::fmt::MakeWriter;
        struct Gate(
            Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>,
            Arc<std::sync::Mutex<Vec<u8>>>,
        );
        impl Write for Gate {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                // Bounded: a failing test must not hang the test binary.
                let (open, timeout) = self
                    .0
                     .1
                    .wait_timeout_while(
                        self.0 .0.lock().unwrap(),
                        std::time::Duration::from_secs(30),
                        |open| !*open,
                    )
                    .unwrap();
                if timeout.timed_out() && !*open {
                    return Err(std::io::ErrorKind::TimedOut.into());
                }
                drop(open);
                self.1.lock().unwrap().extend_from_slice(bytes);
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let f = fixture(&[&[]]);
        assert_eq!(f.svc.status().log.mode, "sync");
        let gate = Arc::new((std::sync::Mutex::new(false), std::sync::Condvar::new()));
        let got = Arc::new(std::sync::Mutex::new(Vec::new()));
        f.svc
            .log_buffer
            .start(
                QueueConfig::with_limit(1 << 20),
                Box::new(Gate(gate.clone(), got.clone())),
            )
            .unwrap();
        for i in 0..3 {
            f.svc
                .log_buffer
                .make_writer()
                .write_all(format!("line {i}\n").as_bytes())
                .unwrap();
        }
        // The sink is stalled: status shows the queue, the flush gives up
        // at its bound and says how much is left.
        let log = f.svc.status().log;
        assert_eq!((log.mode.as_str(), log.limit_bytes), ("queue", 1 << 20));
        assert_eq!(
            (log.queued_lines, log.written_lines, log.dropped_lines),
            (3, 0, 0)
        );
        assert!(log.queued_bytes > 0);
        let flush = f.svc.logs_flush(50);
        assert!(!flush.complete);
        assert_eq!(flush.unwritten_lines, 3);
        *gate.0.lock().unwrap() = true;
        gate.1.notify_all();
        let flush = f.svc.logs_flush(5_000);
        assert!(flush.complete, "{flush:?}");
        assert_eq!(f.svc.status().log.written_lines, 3);
        assert_eq!(got.lock().unwrap().as_slice(), b"line 0\nline 1\nline 2\n");
        // Lines the previous image lost at its exec are dropped lines here.
        f.svc.log_buffer.note_exec_loss(5);
        let log = f.svc.status().log;
        assert_eq!(
            (
                log.dropped_lines,
                log.drop_episodes,
                log.lost_at_previous_exec,
                log.carried_at_previous_exec
            ),
            (5, 1, 5, 0)
        );
        // A bound above the cap is capped, not an error.
        assert!(f.svc.logs_flush(u64::MAX).complete);
    }

    /// Plan 31 C7a: the control protocol's file browser is a frontend of
    /// the view like the FUSE session, so its ops are counted and timed
    /// the same way — `frontend="control"` in `/metrics` and in
    /// `node.status`'s `vfs_ops` — not only seen by the watchdog. Each
    /// browse call's ops are the ones the view ran for it, by outcome.
    #[test]
    fn browse_ops_are_counted_like_a_mounts() {
        use crate::control::browse::{ControlVfs, FRONTEND};
        let f = fixture(&[&[("pv", "pv-browse")]]);
        let view = f.views[0].clone();
        let browser = ControlVfs::new(view, Caller::root());
        browser.mkdir("/d", None, false).unwrap();
        browser.stat("/d").unwrap();
        assert_eq!(
            browser.stat("/absent").unwrap_err().code,
            Some(Code::NotFound)
        );
        browser
            .write("/d/f", 0, b"hello", true, None, false)
            .unwrap();
        let mut got = Vec::new();
        browser
            .read("/d/f", 0, None, |bytes| {
                got.extend_from_slice(&bytes);
                true
            })
            .unwrap();
        assert_eq!(got, b"hello");

        // Per call: `mkdir` looks `/d` up (absent); `stat /d` looks it up
        // and gets its attributes; `stat /absent` misses; `write` looks
        // up `/d` and `f` (absent), creates, writes, fsyncs, flushes and
        // releases, then gets the attributes; `read` looks up both,
        // opens, reads the data and the end of the file, and releases.
        let status = f.svc.status();
        let series: std::collections::BTreeMap<String, std::collections::BTreeMap<String, u64>> =
            status
                .vfs_ops
                .series
                .iter()
                .filter(|s| s.frontend == FRONTEND && s.view.as_deref() == Some("pv-browse"))
                .map(|s| (s.op.clone(), s.outcomes.clone()))
                .collect();
        let count = |op: &str, outcome: &str| {
            series
                .get(op)
                .and_then(|o| o.get(outcome))
                .copied()
                .unwrap_or(0)
        };
        assert_eq!(count("mkdir", "ok"), 1, "{series:?}");
        assert_eq!(count("lookup", "NotFound"), 3, "{series:?}");
        assert_eq!(count("lookup", "ok"), 4, "{series:?}");
        assert_eq!(count("create", "ok"), 1, "{series:?}");
        assert_eq!(count("open", "ok"), 1, "{series:?}");
        assert_eq!(count("getattr", "ok"), 2, "{series:?}");
        assert_eq!(count("flush", "ok"), 1, "{series:?}");
        assert_eq!(count("write", "ok"), 1, "{series:?}");
        assert_eq!(count("fsync", "ok"), 1, "{series:?}");
        assert_eq!(
            count("read", "ok"),
            2,
            "the data, then end of file: {series:?}"
        );
        assert_eq!(count("release", "ok"), 2, "{series:?}");

        let app = web::app(Arc::new(router(&f.svc)));
        let body = f.rt.block_on(async {
            let request = axum::http::Request::builder()
                .uri("/metrics")
                .header("host", "127.0.0.1")
                .body(axum::body::Body::empty())
                .unwrap();
            let response = app.oneshot(request).await.unwrap();
            let bytes = axum::body::to_bytes(response.into_body(), 64 << 20)
                .await
                .unwrap();
            String::from_utf8(bytes.to_vec()).unwrap()
        });
        let labels = r#"frontend="control",view="pv-browse""#;
        for line in [
            format!(
                r#"constellation_vfs_ops_total{{{labels},op="mkdir",transport="n/a",outcome="ok"}} 1"#
            ),
            format!(
                r#"constellation_vfs_ops_total{{{labels},op="lookup",transport="n/a",outcome="NotFound"}} 3"#
            ),
            format!(
                r#"constellation_vfs_op_seconds_count{{{labels},op="lookup",transport="n/a"}} 7"#
            ),
        ] {
            assert!(body.lines().any(|l| l == line), "{line}\n{body}");
        }
    }

    /// The chunk memory cache reports in `node.status`'s cache section,
    /// on `/metrics`, and in `stats.subscribe`'s samples.
    #[test]
    fn the_chunk_memory_cache_is_reported() {
        use constellation_fs_core::cache::ChunkState;
        use replicix_chunkfmt::ChunkHash;
        let f = fixture(&[&[]]);
        let data = vec![0x5a; 64 * 1024];
        let hash = ChunkHash::of(&data);
        f.svc.cache.insert(&hash, &data, ChunkState::Clean).unwrap();
        for _ in 0..3 {
            let got = f.svc.cache.get_shared(&hash).unwrap().unwrap();
            assert_eq!(got.len(), data.len());
        }
        let cache = f.svc.status().cache;
        // The engine's 16 MiB disk cache bounds the default budget.
        assert_eq!(cache.memory_budget_bytes, 16 * 1024 * 1024);
        assert_eq!(
            (cache.memory_hits, cache.memory_misses, cache.memory_chunks),
            (2, 1, 1)
        );
        assert_eq!(cache.memory_used_bytes, 64 * 1024);

        let app = web::app(Arc::new(router(&f.svc)));
        let body = f.rt.block_on(async {
            let request = axum::http::Request::builder()
                .uri("/metrics")
                .header("host", "127.0.0.1")
                .body(axum::body::Body::empty())
                .unwrap();
            let response = app.oneshot(request).await.unwrap();
            let bytes = axum::body::to_bytes(response.into_body(), 64 << 20)
                .await
                .unwrap();
            String::from_utf8(bytes.to_vec()).unwrap()
        });
        for line in [
            "constellation_cache_memory_budget_bytes 16777216",
            "constellation_cache_memory_used_bytes 65536",
            "constellation_cache_memory_chunks 1",
            "constellation_cache_memory_hits_total 2",
            "constellation_cache_memory_misses_total 1",
            "constellation_cache_memory_evictions_total 0",
        ] {
            assert!(body.lines().any(|l| l == line), "{line}\n{body}");
        }
        let sample = streams::sample_of(&f.svc.status());
        assert_eq!(sample.counters["constellation_cache_memory_hits_total"], 2);
        assert_eq!(
            sample.gauges["constellation_cache_memory_used_bytes"],
            65536.0
        );
    }

    /// Plan 40 §4.11/D11: a listing moves the node's `readdir` block of
    /// `node.status`, and a mount's `unlinked_refs` is its view's count of
    /// orphans kept for the kernel's references.
    #[test]
    fn the_listing_counters_and_unlinked_refs_reach_node_status() {
        use constellation_vfs::{CollectDir, Fh, OpCtx, OpenFlags, OpenOwner};
        let f = fixture(&[&[]]);
        let view = &f.views[0];
        let caller = Caller::new(0, 0, None);
        let cx = |op| OpCtx::new(op, &caller);
        assert_eq!(f.svc.status().readdir, api::ReaddirStatus::default());
        let d =
            Blocking::run(|r| view.mkdir(&cx(OpKind::Mkdir), ROOT_INO, Name::new("d"), 0o755, r))
                .unwrap()
                .attr
                .ino;
        let mut files = Vec::new();
        for i in 0..40 {
            let name = format!("f{i:02}");
            let (e, o) = Blocking::run(|r| {
                view.create(
                    &cx(OpKind::Create),
                    d,
                    Name::new(&name),
                    0o100644,
                    OpenFlags::READ | OpenFlags::WRITE,
                    OpenOwner::NONE,
                    r,
                )
            })
            .unwrap();
            Blocking::run(|r| {
                view.release(
                    &cx(OpKind::Release),
                    e.attr.ino,
                    o.fh,
                    OpenFlags::WRITE,
                    None,
                    r,
                )
            })
            .unwrap();
            files.push((name, e.attr.ino));
        }
        let page = |fh: Fh, cookie: u64, limit: usize| {
            let (sink, wait) = CollectDir::pair(limit);
            view.readdir(&cx(OpKind::Readdir), d, fh, cookie, false, sink);
            wait.wait()
        };
        // A listing through an open stream, in pages of 4: hints, and the
        // directory pinned meanwhile.
        let fh = Blocking::run(|r| view.opendir(&cx(OpKind::Opendir), d, r)).unwrap();
        let (mut cookie, mut listed) = (0, Vec::new());
        loop {
            let entries = page(fh, cookie, 4).unwrap();
            let Some(last) = entries.last() else { break };
            cookie = last.next;
            listed.extend(entries);
        }
        assert_eq!(listed.len(), 42, "40 names, . and ..");
        let open = f.svc.status().readdir;
        assert!(open.hint_hits >= 9, "{open:?}");
        assert_eq!((open.open_streams, open.pinned_dirs), (1, 1), "{open:?}");
        assert!(open.pinned_bytes > 0, "{open:?}");
        assert_eq!(open.cold_scans, 0, "{open:?}");
        Blocking::run(|r| view.releasedir(&cx(OpKind::Releasedir), d, fh, r)).unwrap();
        let closed = f.svc.status().readdir;
        assert_eq!(
            (closed.open_streams, closed.pinned_dirs, closed.pinned_bytes),
            (0, 0, 0)
        );
        assert!(closed.hint_bytes > 0, "the last pages stay as hints");

        // A cookie from the first pages, which only the last four remain
        // of: a cold scan.
        page(Fh(0), listed[5].next, 4).unwrap();
        let cold = f.svc.status().readdir;
        assert_eq!(cold.cold_scans, 1, "{cold:?}");
        // `f00`..`f03`: the scan stopped at the name the cookie stands for.
        assert_eq!(cold.cold_scan_entries, 4, "{cold:?}");
        // The same cookie after its name was removed: nothing to resume
        // from, `ENOENT`, counted.
        let gone = listed[17].next;
        let name = String::from_utf8(listed[17].name.clone().into_bytes()).unwrap();
        Blocking::run(|r| view.unlink(&cx(OpKind::Unlink), d, Name::new(&name), r)).unwrap();
        assert_eq!(page(Fh(0), gone, 4).unwrap_err().code(), Code::NotFound);
        let lost = f.svc.status().readdir;
        assert_eq!(lost.lost_cookies, 1, "{lost:?}");
        assert_eq!(lost.cold_scans, 2, "the scan that did not find it");

        // `unlinked_refs` per mount: the host reports a FUSE section for
        // the view, the engine fills in what is the view's.
        f.host.0.lock().unwrap()[0].fuse = Some(Default::default());
        let refs = || f.svc.status().fuse.mounts[0].unlinked_refs;
        // The file unlinked above for the lost cookie is one already.
        assert_eq!(refs(), 1);
        let first = files.iter().find(|(n, _)| *n == name).unwrap().1;
        let (victim, ino) = files.iter().find(|(n, _)| *n != name).unwrap().clone();
        Blocking::run(|r| view.unlink(&cx(OpKind::Unlink), d, Name::new(&victim), r)).unwrap();
        assert_eq!(refs(), 2, "kept for the kernel's references");
        view.forget(ino);
        assert_eq!(refs(), 1, "given back at its FORGET");
        view.forget(first);
        assert_eq!(refs(), 0);
    }

    /// Plan 38 §5: the host's per-session FUSE state reaches
    /// `node.status.fuse` per mount — its passthrough section included
    /// (plan 38 Z3b: the session's is the authoritative one), the view's
    /// own filled in where the host has none; the host's process-wide fallback
    /// counter reaches `/metrics` and `stats.subscribe`; and the mount's
    /// `MountInfo::transport` is the same value.
    #[test]
    fn the_fuse_section_reports_each_mount_and_the_fallbacks() {
        let f = fixture(&[&[], &[]]);
        let fallback = api::FuseFallback {
            from: "uring".into(),
            to: "dev_fuse".into(),
            reason: "kernel_not_offered".into(),
            detail: "fuse.enable_uring is N".into(),
            at_unix_ms: 1_700_000_000_000,
        };
        let host = &f.host;
        {
            let mut views = host.0.lock().unwrap();
            // The first view has a FUSE session that fell back; the second
            // has none (a control-only view) and is not in the section.
            views[0].fuse = Some(api::FuseMountStatus {
                transport: "dev_fuse".into(),
                last_fallback: Some(fallback.clone()),
                // The id is overwritten by the engine; the session's
                // passthrough section is kept.
                id: 999,
                passthrough: api::FusePassthroughStatus {
                    enabled: true,
                    opens: 42,
                    unavailable_reason: None,
                    refused_opens: 3,
                    opens_total: 9,
                },
                ..Default::default()
            });
        }
        *host.1.lock().unwrap() = api::FuseStatus {
            transport_fallbacks: vec![api::FuseFallbackCount {
                from: "uring".into(),
                to: "dev_fuse".into(),
                reason: "kernel_not_offered".into(),
                count: 1,
            }],
            ..Default::default()
        };

        let status = f.svc.status();
        let id = f.views[0].id();
        assert_eq!(status.fuse.mounts.len(), 1, "{:?}", status.fuse);
        let mount = &status.fuse.mounts[0];
        assert_eq!((mount.id, mount.mountpoint.as_str()), (id, "/ops-test/0"));
        assert_eq!(mount.last_fallback.as_ref(), Some(&fallback));
        assert_eq!(
            mount.passthrough,
            api::FusePassthroughStatus {
                enabled: true,
                opens: 42,
                unavailable_reason: None,
                refused_opens: 3,
                opens_total: 9,
            }
        );
        let info = status.mounts.iter().find(|m| m.id == id).unwrap();
        assert_eq!(info.transport.as_deref(), Some("dev_fuse"));
        // Round-trips as the schema describes it.
        let json = serde_json::to_value(&status.fuse).unwrap();
        assert_eq!(
            json["mounts"][0]["last_fallback"]["reason"],
            "kernel_not_offered"
        );
        let back: api::FuseStatus = serde_json::from_value(json).unwrap();
        assert_eq!(back, status.fuse);

        let app = web::app(Arc::new(router(&f.svc)));
        let body = f.rt.block_on(async {
            let request = axum::http::Request::builder()
                .uri("/metrics")
                .header("host", "127.0.0.1")
                .body(axum::body::Body::empty())
                .unwrap();
            let response = app.oneshot(request).await.unwrap();
            let bytes = axum::body::to_bytes(response.into_body(), 64 << 20)
                .await
                .unwrap();
            String::from_utf8(bytes.to_vec()).unwrap()
        });
        for line in [
            r#"constellation_fuse_transport_fallbacks_total{from="uring",to="dev_fuse",reason="kernel_not_offered"} 1"#,
            "constellation_fuse_zero_copy_reads_total 0",
            r#"constellation_fuse_passthrough_opens{mountpoint="/ops-test/0"} 42"#,
            r#"constellation_fuse_uring_queue_depth{mountpoint="/ops-test/0",transport="dev_fuse"} 0"#,
        ] {
            assert!(body.lines().any(|l| l == line), "{line}\n{body}");
        }
        let sample = streams::sample_of(&status);
        assert_eq!(
            sample.counters["constellation_fuse_transport_fallbacks_total"],
            1
        );
        assert_eq!(
            sample.counters["constellation_fuse_zero_copy_reads_total"],
            0
        );
        assert_eq!(sample.gauges["constellation_fuse_passthrough_opens"], 42.0);
        assert_eq!(sample.gauges["constellation_fuse_uring_queue_depth"], 0.0);

        // A host with no passthrough answer of its own gets the view's:
        // `linux_fuse` declares none until `FUSE_INIT` agrees it.
        host.0.lock().unwrap()[0].fuse.as_mut().unwrap().passthrough = Default::default();
        let mount = f.svc.status().fuse.mounts[0].passthrough.clone();
        assert!(!mount.enabled);
        assert_eq!(mount.opens, 0);
        assert_eq!(mount.unavailable_reason.as_deref(), Some("frontend"));
    }

    /// The writeback status's `dirty_bytes` counts what write sessions
    /// stage (`StagingBudget::active`), not the released slots they keep
    /// for reuse, which are free space; `cache.staging_bytes` (disk use)
    /// counts those too.
    #[test]
    fn writeback_dirty_bytes_leave_kept_staging_slots_out() {
        let f = fixture(&[&[]]);
        let budget = f.svc.staging_budget.clone();
        let dir = tempfile::tempdir().unwrap();
        let mut staging = crate::staging::Staging::create(
            dir.path(),
            5,
            0,
            4096,
            budget.clone(),
            HostServices::native().fs,
        )
        .unwrap();
        staging.write_at(0, &[1u8; 8192]).unwrap();
        staging.mark_dirty(0);
        staging.release_chunk(0);
        assert_eq!((budget.used(), budget.active()), (8192, 4096));
        let status = f.svc.status();
        assert_eq!(status.cache.staging_bytes, 8192);
        assert_eq!(
            status.writeback.dirty_bytes,
            f.svc.cache.dirty_bytes() + 4096,
            "a kept slot is not dirty"
        );
        staging.discard();
    }
}
