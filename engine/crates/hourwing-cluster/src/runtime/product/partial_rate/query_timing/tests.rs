// SPDX-License-Identifier: Apache-2.0

use super::super::*;
use super::TARGET;
use hourwing_tablet_contract::{
    select_shared_macro_subset, DEFAULT_MACRO_SEGMENTS, SLOTS_PER_MACRO_SEGMENT,
};
use tracing::field::{Field, Visit};
use tracing_subscriber::layer::{Context, SubscriberExt};
use tracing_subscriber::Layer;

const ENABLED: &str = "info,hourwing_cluster::query_timing=trace";
const RATE: &str = "sum by (private_label) (rate(private_total[5m]))";
const LOCAL: &[&str] = &["plan_ns", "fanout_ns", "inline_ns", "collect_ns"];
const MERGED: &[&str] = &[
    "plan_ns",
    "fanout_ns",
    "inline_ns",
    "collect_ns",
    "merge_ns",
];
const REMOTE: &[&str] = &["plan_ns", "fanout_ns", "inline_ns", "wait_ns", "collect_ns"];

#[derive(Debug, Default)]
struct Fields(BTreeMap<&'static str, serde_json::Value>);

impl Visit for Fields {
    fn record_u64(&mut self, field: &Field, value: u64) {
        self.0.insert(field.name(), value.into());
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name(), value.into());
    }

    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.0.insert(field.name(), format!("{value:?}").into());
    }
}

impl Fields {
    // Check the complete allowlist, including absence of phases never reached.
    fn check(&self, outcome: &str, phases: &[&str], fallback: Option<&str>) -> u64 {
        let fields = &self.0;
        let id = fields["query_id"].as_u64().unwrap();
        assert_eq!(fields["outcome"], outcome);
        let mut total: u64 = phases.iter().map(|&p| fields[p].as_u64().unwrap()).sum();
        let mut count = 3 + phases.len();
        if let Some(reason) = fallback {
            assert_eq!(fields["fallback"], reason);
            total += fields["fallback_ns"].as_u64().unwrap();
            count += 2;
        }
        assert_eq!(fields["total_ns"], total);
        assert_eq!(fields.len(), count, "{fields:?}");
        id
    }
}

#[derive(Clone, Default)]
struct Capture(Arc<Mutex<Vec<Fields>>>);

impl<S: tracing::Subscriber> Layer<S> for Capture {
    fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
        if event.metadata().target() == TARGET {
            assert!(event.is_root());
            assert_eq!(event.metadata().name(), "partial_query");
            let mut fields = Fields::default();
            event.record(&mut fields);
            self.0.lock().push(fields);
        }
    }
}

fn capture<R>(filter: &str, run: impl FnOnce() -> R) -> (R, Vec<Fields>) {
    let (_, targets) = crate::logging::settings(Some("json"), Some(filter)).unwrap();
    let capture = Capture::default();
    let subscriber = tracing_subscriber::registry()
        .with(targets)
        .with(capture.clone());
    let output = tracing::subscriber::with_default(subscriber, || {
        let _span = tracing::trace_span!(target: TARGET, "caller", secret = "private").entered();
        run()
    });
    let events = std::mem::take(&mut *capture.0.lock());
    (output, events)
}

fn timed<R>(run: impl FnOnce() -> R) -> (R, Fields) {
    let (output, mut events) = capture(ENABLED, run);
    assert_eq!(events.len(), 1, "{events:?}");
    (output, events.pop().unwrap())
}

fn open(root: &Path, remote: Option<SocketAddr>) -> Arc<ClusterRuntime> {
    let mut config = ClusterRuntimeConfig::new(root);
    config.node_count = if remote.is_some() { 2 } else { 1 };
    config.tablet_count = config.node_count as u16;
    let mut specs = build_uniform_shared_specs(config.node_count, config.tablet_count).unwrap();
    let mut peers = BTreeMap::from([(1, SocketAddr::from(([127, 0, 0, 1], 0)))]);
    if let Some(address) = remote {
        peers.insert(2, address);
        // Split the default scope's sorted shuffle subset across both owners.
        let subset = select_shared_macro_subset(
            ScopeId::DEFAULT,
            DEFAULT_MACRO_SEGMENTS,
            hourwing_router::DEFAULT_SHARED_SHUFFLE_K,
        )
        .unwrap();
        let cut = subset[subset.len() / 2] * SLOTS_PER_MACRO_SEGMENT;
        specs[0].slot_range = SlotRange::new(0, cut - 1).unwrap();
        specs[1].slot_range = SlotRange::new(cut, SLOTS_PER_GROUP - 1).unwrap();
    }
    let nodes: Vec<_> = peers.keys().copied().map(NodeId).collect();
    let control =
        LocalControlPlane::new(&nodes, &specs, &[], LeaseTimingConfig::default()).unwrap();
    let cardinality =
        cardinality::PrimaryCardinality::new(config.quota_limits, Default::default(), None);
    let runtime = ClusterRuntime::open_product(
        config,
        NodeRole::All,
        Arc::new(control),
        Arc::new(SystemMonoClock::new()),
        ProductRuntime {
            cluster_name: "query-timing".into(),
            rpc: PeerRpc::for_test(1, Arc::new(peers)),
            generation: "first".into(),
            writes: Default::default(),
            fanout: Default::default(),
            scheduler: Default::default(),
            cardinality: RwLock::new(cardinality),
            governance_snapshot_cache: Mutex::default(),
            local_429_cache: Mutex::default(),
            quota_explain: Default::default(),
            maintenance: Default::default(),
            maintenance_backlog: Default::default(),
            maintenance_gate: Default::default(),
            repair: Default::default(),
            backup_op_lock: Mutex::new(()),
            backup_v2: Mutex::default(),
            backup_control: None,
            local_disk: None,
            local_draining: None,
            node_admin: None,
            raft_status: None,
            _dir_lock: None,
        },
        &specs,
        false,
    )
    .unwrap();
    runtime.product_heartbeat();
    if remote.is_some() {
        let now = runtime.clock.now();
        runtime
            .control_plane
            .process_heartbeat_in_memory(NodeId(2), now, now, &[])
            .unwrap();
    }
    runtime
}

fn partial(
    runtime: &ClusterRuntime,
    expression: &str,
    deadline: Instant,
    cancel: &Arc<AtomicBool>,
) -> Result<ProductPartialOutcome, ClusterHttpError> {
    let (auth, snapshot) = runtime
        .authorize_read_request("/api/v1/query", &[])
        .unwrap();
    let parsed = parser::parse_query(expression).unwrap();
    let grid = QueryGrid::instant(600_000, 300_000, 60_000);
    runtime.try_product_partials(
        &auth,
        &snapshot,
        expression,
        parsed.expr(),
        grid,
        deadline,
        cancel,
    )
}

#[test]
fn default_is_silent_and_timing_preserves_authorized_results_and_raw_fallback() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = open(dir.path(), None);
    let mut input = Vec::new();
    for (metric, value) in [("private_total", 10.0), ("negative_total", -1.0)] {
        encode_series(
            &mut input,
            &[("__name__", metric), ("private_label", "private_value")],
            &[
                RemoteSample {
                    timestamp: 360_000,
                    value,
                },
                RemoteSample {
                    timestamp: 540_000,
                    value: 100.0,
                },
            ],
        );
    }
    runtime
        .ingest_remote_write(
            "/r/private-tenant/api/v1/write",
            &[],
            WriteProtocol::V1,
            &snappy_compress(&input),
            &input,
        )
        .unwrap();
    // A negative counter is declined by the real tablet scanner.
    for (expr, outcome, reason) in [
        (RATE, "complete", None),
        (
            "sum by (private_label) (rate(negative_total[5m]))",
            "raw",
            Some("declined"),
        ),
    ] {
        let query = || {
            let now = Instant::now();
            runtime
                .execute_promql(
                    "/r/private-tenant/api/v1/query",
                    &[(
                        b"traceparent",
                        b"00-11111111111111111111111111111111-2222222222222222-01",
                    )],
                    &[("query".into(), expr.into()), ("time".into(), "600".into())],
                    false,
                    false,
                    now,
                    now + Duration::from_secs(5),
                )
                .unwrap()
        };
        let (baseline, events) = capture(crate::logging::DEFAULT_FILTER, query);
        assert!(events.is_empty());
        let (observed, event) = timed(query);
        assert_eq!(observed, baseline);
        assert_eq!(observed.1.as_deref(), Some("private-tenant"));
        let body: serde_json::Value = serde_json::from_slice(&observed.0).unwrap();
        assert_eq!(
            body["data"]["result"][0]["metric"]["private_label"],
            "private_value"
        );
        event.check(
            outcome,
            if reason.is_some() { LOCAL } else { MERGED },
            reason,
        );
    }
}

#[test]
fn concurrent_attempts_do_not_share_phases_or_reclassify_deadlines_and_cancellation() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = open(dir.path(), None);
    let barrier = std::sync::Barrier::new(6);
    std::thread::scope(|scope| {
        let jobs: Vec<_> = (0..6)
            .map(|i| {
                let runtime = &runtime;
                let barrier = &barrier;
                scope.spawn(move || {
                    let cancel = Arc::new(AtomicBool::new(i % 3 == 1));
                    let (result, event) = timed(|| {
                        barrier.wait();
                        let mut deadline = Instant::now();
                        if i % 3 == 0 {
                            deadline += Duration::from_secs(5);
                        }
                        partial(runtime, RATE, deadline, &cancel)
                    });
                    if i % 3 == 0 {
                        assert!(matches!(result, Ok(ProductPartialOutcome::Complete { .. })));
                        event.check("complete", MERGED, None)
                    } else {
                        let expected = if i % 3 == 1 { "cancelled" } else { "timeout" };
                        assert_eq!(result.err().unwrap().error_type, expected);
                        event.check(expected, &["plan_ns"], None)
                    }
                })
            })
            .collect();
        let ids: BTreeSet<_> = jobs.into_iter().map(|job| job.join().unwrap()).collect();
        assert_eq!(ids.len(), 6);
    });
    assert_eq!(runtime.query_memory.used(), 0);
}

#[test]
fn node_memory_rejection_is_never_a_partial_budget_fallback() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = open(dir.path(), None);
    let mut held = runtime.query_memory.reservation();
    held.add(runtime.config.memory.query_bytes()).unwrap();
    let (result, event) = timed(|| {
        partial(
            &runtime,
            RATE,
            Instant::now() + Duration::from_secs(5),
            &Arc::default(),
        )
    });
    assert_eq!(result.err().unwrap().error_type, "query_memory");
    event.check("query_memory", LOCAL, None);
    drop(held);
    assert_eq!(runtime.query_memory.used(), 0);
}

#[test]
fn planner_bypass_has_no_owner_or_merge_cost() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = open(dir.path(), None);
    let expression = r#"sum(private_metric{key="private_value"})"#;
    let parsed = parser::parse_query(expression).unwrap();
    let grid = QueryGrid::instant(600_000, 300_000, 60_000);
    let (spec, _) = classify(parsed.expr(), grid).unwrap();
    let version = runtime.refresh_snapshot().unwrap().catalog_version();
    runtime
        .window_planner
        .plan(ScopeId::DEFAULT, version, expression, &spec)
        .sample_next(&runtime.window_planner);
    let (result, event) = timed(|| {
        partial(
            &runtime,
            expression,
            Instant::now() + Duration::from_secs(5),
            &Arc::default(),
        )
    });
    assert!(matches!(result, Ok(ProductPartialOutcome::Ordinary(_))));
    event.check("ordinary", &["plan_ns"], Some("planner"));
}

#[test]
fn an_unwind_closes_only_the_interrupted_attempt_and_keeps_the_panic() {
    let (result, event) = timed(|| {
        std::panic::catch_unwind(|| {
            QueryTiming::observe(|timing| {
                timing.enter(Phase::Fanout);
                panic!("private panic detail");
            })
        })
    });
    assert!(result.is_err());
    event.check("unwound", &["plan_ns", "fanout_ns"], None);
}

#[tokio::test]
async fn worker_join_preserves_mixed_version_budget_decline_timeout_failure_and_cancel() {
    let dir = tempfile::tempdir().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let runtime = open(dir.path(), Some(listener.local_addr().unwrap()));
    let peer = runtime.product().unwrap().rpc.with_id(2);
    let cancel = Arc::new(AtomicBool::new(false));
    let peer_cancel = Arc::clone(&cancel);
    let server = tokio::spawn(peer.serve(listener, move |_, method, body| {
        let peer_cancel = Arc::clone(&peer_cancel);
        async move {
            if method == peer_rpc::READ_WINDOW_NODE {
                let request: node::NodeWindow = serde_json::from_slice(&body).unwrap();
                assert_eq!(serde_json::to_vec(&request).unwrap(), &*body);
                return Err("unknown data-plane RPC".into());
            }
            assert_eq!(method, peer_rpc::READ_PARTIAL_RATE);
            let plan: RateRequest = serde_json::from_slice(&body).unwrap();
            assert_eq!(serde_json::to_vec(&plan).unwrap(), &*body);
            let reply = match plan.expression.as_str() {
                RATE => RateReply::CostLimit("private peer budget error".into()),
                "sum(private_metric)" => RateReply::UseRawEvaluator,
                "sum(slow_metric)" => RateReply::Timeout,
                "sum(cancelled_metric)" => {
                    peer_cancel.store(true, Ordering::Relaxed);
                    return Err("query cancelled".into());
                }
                _ => return Err("private peer failure".into()),
            };
            peer_rpc::reply(Ok(reply)).map_err(|e| e.to_string())
        }
    }));
    tokio::task::spawn_blocking(move || {
        let mut ids = BTreeSet::new();
        for (expr, outcome, reason) in [
            (RATE, "ineligible", Some("partial_budget")),
            ("sum(private_metric)", "ordinary", Some("declined")),
            ("sum(slow_metric)", "timeout", None),
            ("sum(failed_metric)", "unavailable", None),
            ("sum(cancelled_metric)", "cancelled", None),
        ] {
            let (result, event) = timed(|| {
                partial(
                    &runtime,
                    expr,
                    Instant::now() + Duration::from_secs(5),
                    &cancel,
                )
            });
            match outcome {
                "ineligible" => assert!(matches!(result, Ok(ProductPartialOutcome::Ineligible))),
                "ordinary" => assert!(matches!(result, Ok(ProductPartialOutcome::Ordinary(_)))),
                _ => assert_eq!(result.err().unwrap().error_type, outcome),
            }
            assert!(ids.insert(event.check(outcome, REMOTE, reason)));
        }
    })
    .await
    .unwrap();
    server.abort();
}
