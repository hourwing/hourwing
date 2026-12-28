// SPDX-License-Identifier: Apache-2.0

use super::TARGET;
use crate::peer_rpc::PeerRpc;
use crate::runtime::product::{cardinality::PrimaryCardinality, ProductRuntime};
use crate::runtime::*;
use hourwing_router::{AccessMode, ScopeGrant, TokenPrincipal};
use tracing::field::{Field, Visit};
use tracing_subscriber::layer::{Context, SubscriberExt};
use tracing_subscriber::Layer;

const ENABLED: &str = "info,hourwing_cluster::query_attempt=trace";
const TIMING_ONLY: &str = "info,hourwing_cluster::query_timing=trace";
const BOTH: &str = "hourwing_cluster::query_attempt=trace,hourwing_cluster::query_timing=trace";
const URI: &str = "/r/private-tenant/api/v1/query";
const RATE: &str = "sum by (private_label) (rate(private_total[5m]))";
const DECLINED: &str = "sum by (private_label) (rate(negative_total[5m]))";
const ORDINARY: &str = r#"sum(private_total{private_label="private_value"})"#;

#[derive(Debug, Default)]
struct Fields(BTreeMap<&'static str, serde_json::Value>);

impl Visit for Fields {
    fn record_u64(&mut self, field: &Field, value: u64) {
        self.0.insert(field.name(), value.into());
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name(), value.into());
    }

    fn record_debug(&mut self, field: &Field, _: &dyn std::fmt::Debug) {
        panic!("unexpected field {}", field.name());
    }
}

#[derive(Debug, Default)]
struct Events {
    coordinators: Vec<Fields>,
    partials: Vec<Fields>,
}

impl Events {
    fn partial_id(&self, outcome: &str) -> u64 {
        let [event] = self.partials.as_slice() else {
            panic!("expected one partial event, got {self:?}");
        };
        let fields = &event.0;
        assert_eq!(fields["outcome"], outcome);
        let mut elapsed = fields["plan_ns"].as_u64().unwrap();
        let mut count = 4;
        if matches!(outcome, "complete" | "raw" | "query_memory") {
            for phase in ["fanout_ns", "inline_ns", "collect_ns"] {
                elapsed += fields[phase].as_u64().unwrap();
                count += 1;
            }
        }
        if outcome == "complete" {
            elapsed += fields["merge_ns"].as_u64().unwrap();
            count += 1;
        }
        if matches!(outcome, "ordinary" | "raw") {
            let reason = if outcome == "ordinary" {
                "planner"
            } else {
                "declined"
            };
            assert_eq!(fields["fallback"], reason);
            elapsed += fields["fallback_ns"].as_u64().unwrap();
            count += 2;
        }
        assert_eq!(fields["total_ns"], elapsed);
        assert_eq!(fields.len(), count, "unexpected fields {fields:?}");
        fields["query_id"].as_u64().unwrap()
    }
}

fn check(
    events: &Events,
    child: Option<&str>,
    partial: &str,
    evaluation: &str,
    verification: &str,
    outcome: &str,
) -> u64 {
    let [event] = events.coordinators.as_slice() else {
        panic!("expected one coordinator event, got {events:?}");
    };
    let fields = &event.0;
    assert_eq!(fields["partial"], partial);
    assert_eq!(fields["evaluation"], evaluation);
    assert_eq!(fields["verification"], verification);
    assert_eq!(fields["outcome"], outcome);
    let id = fields["attempt_id"].as_u64().unwrap();
    let total = fields["total_ns"].as_u64().unwrap();
    let mut elapsed = fields["partial_ns"].as_u64().unwrap();
    let mut count = 7;
    if let Some(child) = child {
        assert_eq!(fields["partial_query_id"], events.partial_id(child));
        count += 1;
    } else {
        assert!(events.partials.is_empty());
        assert!(!fields.contains_key("partial_query_id"));
    }
    for (phase, ran) in [
        ("local_ns", partial != "failed"),
        ("encode_ns", evaluation != "unknown"),
        (
            "verify_ns",
            !matches!(verification, "not_run" | "no_tickets"),
        ),
    ] {
        if ran {
            elapsed += fields[phase].as_u64().unwrap();
            count += 1;
        } else {
            assert!(!fields.contains_key(phase));
        }
    }
    assert!(total >= elapsed);
    assert_eq!(fields.len(), count, "unexpected fields {fields:?}");
    id
}

struct Capture<F> {
    events: Arc<Mutex<Events>>,
    after_partial: F,
}

impl<S: tracing::Subscriber, F: Fn() + 'static> Layer<S> for Capture<F> {
    fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
        match event.metadata().target() {
            TARGET => {
                assert!(event.is_root());
                assert_eq!(event.metadata().name(), "coordinator_query");
                let mut fields = Fields::default();
                event.record(&mut fields);
                self.events.lock().coordinators.push(fields);
            }
            // Test-only synchronous fault injection after the real merge, before
            // the caller can verify. Release the capture lock before callbacks.
            "hourwing_cluster::query_timing" if event.metadata().name() == "partial_query" => {
                assert!(event.is_root());
                let mut fields = Fields::default();
                event.record(&mut fields);
                self.events.lock().partials.push(fields);
                (self.after_partial)();
            }
            _ => {}
        }
    }
}

fn capture<R>(
    filter: &str,
    after_partial: impl Fn() + Send + Sync + 'static,
    run: impl FnOnce() -> R,
) -> (R, Events) {
    let (_, targets) = crate::logging::settings(Some("json"), Some(filter)).unwrap();
    let events = Arc::new(Mutex::new(Events::default()));
    let subscriber = tracing_subscriber::registry().with(targets).with(Capture {
        events: Arc::clone(&events),
        after_partial,
    });
    let result = tracing::subscriber::with_default(subscriber, || {
        let _span = tracing::trace_span!(target: TARGET, "caller", secret = "private").entered();
        run()
    });
    let records = std::mem::take(&mut *events.lock());
    (result, records)
}

// A real local product primary, with no listener or remote workers.
fn open() -> (tempfile::TempDir, Arc<ClusterRuntime>) {
    let dir = tempfile::tempdir().unwrap();
    let mut config = ClusterRuntimeConfig::new(dir.path());
    config.node_count = 1;
    config.tablet_count = 1;
    config.auth_policy.register_token(
        "private-token",
        TokenPrincipal::new(
            "private-principal",
            vec![ScopeGrant::Exact {
                key: RouteKey::parse_user_key("private-tenant").unwrap(),
                access: AccessMode::Read,
            }],
        ),
    );
    let specs = build_uniform_shared_specs(1, 1).unwrap();
    let control =
        LocalControlPlane::new(&[NodeId(1)], &specs, &[], LeaseTimingConfig::default()).unwrap();
    let peers = BTreeMap::from([(1, SocketAddr::from(([127, 0, 0, 1], 0)))]);
    let cardinality = PrimaryCardinality::new(config.quota_limits, Default::default(), None);
    let runtime = ClusterRuntime::open_product(
        config,
        NodeRole::All,
        Arc::new(control),
        Arc::new(SystemMonoClock::new()),
        ProductRuntime {
            cluster_name: "query-attempt".into(),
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
    (dir, runtime)
}

fn query(rt: &ClusterRuntime, expr: &str) -> Result<(Vec<u8>, Option<String>), ClusterHttpError> {
    let now = Instant::now();
    rt.execute_promql(
        URI,
        &[(b"authorization", b"Bearer private-token")],
        &[("query".into(), expr.into()), ("time".into(), "600".into())],
        false,
        false,
        now,
        now + Duration::from_secs(5),
    )
}

fn cancellable_query(
    rt: &ClusterRuntime,
    expr: &str,
    cancel: &Arc<AtomicBool>,
) -> Result<(), ClusterHttpError> {
    let now = Instant::now();
    rt.promql_response_with_cancel(
        URI,
        &[(b"authorization", b"Bearer private-token")],
        &[("query".into(), expr.into()), ("time".into(), "600".into())],
        false,
        false,
        now,
        now + Duration::from_secs(5),
        cancel,
    )
    .map(|_| ())
}

fn revoke(primary: &ClusterRuntime) {
    primary
        .control_plane
        .confirm_lease_revoked(NodeId(1), TabletId(1), Epoch(1), primary.clock.now())
        .unwrap();
}

fn sample_ordinary(rt: &ClusterRuntime) {
    let (auth, snapshot) = rt.authorize_read_request(URI, &[]).unwrap();
    let expr = parser::parse(ORDINARY).unwrap();
    let grid = QueryGrid::instant(600_000, 300_000, 60_000).with_start_timestamps(false);
    let AstPushdownPlan::PartialAgg(spec) = analyze_pushdown(&expr, grid, false).unwrap() else {
        panic!("expected an eligible aggregate");
    };
    rt.window_planner
        .plan(
            auth.authorized_scopes[0],
            snapshot.catalog_version(),
            ORDINARY,
            &spec,
        )
        .sample_next(&rt.window_planner);
}

#[test]
fn real_product_pinned_and_raw_results_are_identical_with_one_private_event_each() {
    let (_dir, rt) = open();
    let mut ids = BTreeSet::new();
    for (expr, partial, evaluation, verification) in [
        (RATE, "complete", "product", "passed"),
        (ORDINARY, "ordinary", "pinned", "passed"),
        (DECLINED, "raw", "raw", "passed"),
        ("private_total", "ineligible", "raw", "passed"),
        ("1", "ineligible", "raw", "no_tickets"),
    ] {
        let run = || {
            if expr == ORDINARY {
                sample_ordinary(&rt);
            }
            query(&rt, expr).unwrap()
        };
        let (baseline, silent) = capture(crate::logging::DEFAULT_FILTER, || {}, run);
        assert!(silent.coordinators.is_empty() && silent.partials.is_empty());
        let (traced, events) = capture(ENABLED, || {}, run);
        assert_eq!(traced, baseline);
        assert_eq!(traced.1.as_deref(), Some("private-tenant"));
        if matches!(expr, RATE | DECLINED) {
            let body: serde_json::Value = serde_json::from_slice(&traced.0).unwrap();
            assert_eq!(
                body["data"]["result"][0]["metric"]["private_label"],
                "private_value"
            );
        }
        let id = check(&events, None, partial, evaluation, verification, "ok");
        assert!(ids.insert(id));
        let (timed, child_only) = capture(TIMING_ONLY, || {}, run);
        assert_eq!(timed, baseline);
        assert!(child_only.coordinators.is_empty());
        child_only.partial_id(partial);
        let (linked, both) = capture(BOTH, || {}, run);
        assert_eq!(linked, baseline);
        let id = check(
            &both,
            Some(partial),
            partial,
            evaluation,
            verification,
            "ok",
        );
        assert!(ids.insert(id));
    }
    assert_eq!(rt.query_memory.used(), 0);
}

#[test]
fn revoked_after_merge_fails_final_verification_without_counting_a_success() {
    let (_dir, rt) = open();
    let before = rt.metrics_snapshot();
    let primary = Arc::clone(&rt);
    let (result, events) = capture(BOTH, move || revoke(&primary), || query(&rt, RATE));
    let error = result.unwrap_err();
    assert_eq!(error.status_code, 503);
    assert_eq!(error.error_type, "unavailable");
    assert_eq!(error.message, "read primary placement changed");
    check(
        &events,
        Some("complete"),
        "complete",
        "product",
        "failed",
        "failed",
    );
    assert_eq!(rt.metrics_snapshot(), before);
    assert_eq!(rt.query_memory.used(), 0);
}

#[test]
fn cancellation_after_merge_and_partial_errors_never_claim_verification() {
    let (_dir, rt) = open();
    let cancel = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&cancel);
    let (result, events) = capture(
        BOTH,
        move || flag.store(true, Ordering::Relaxed),
        || cancellable_query(&rt, RATE, &cancel),
    );
    assert_eq!(result.unwrap_err().error_type, "cancelled");
    check(
        &events,
        Some("complete"),
        "complete",
        "unknown",
        "not_run",
        "cancelled",
    );

    let mut held = rt.query_memory.reservation();
    held.add(rt.config.memory.query_bytes()).unwrap();
    let (result, events) = capture(BOTH, || {}, || query(&rt, RATE));
    assert_eq!(result.unwrap_err().error_type, "query_memory");
    check(
        &events,
        Some("query_memory"),
        "failed",
        "unknown",
        "not_run",
        "failed",
    );
    drop(held);
    assert_eq!(rt.query_memory.used(), 0);
}

#[test]
fn concurrent_product_queries_link_only_their_own_partial_including_failed_returns() {
    let (_dir, rt) = open();
    // Revoking the lease must not invalidate the other readers' tickets.
    let (_other_dir, other) = open();
    sample_ordinary(&rt);
    let cases = [
        (RATE, "complete", "product", "passed", "ok"),
        (RATE, "complete", "product", "passed", "ok"),
        (ORDINARY, "ordinary", "pinned", "passed", "ok"),
        (DECLINED, "raw", "raw", "passed", "ok"),
        ("private_total", "ineligible", "raw", "passed", "ok"),
        (RATE, "complete", "product", "failed", "failed"),
        (RATE, "complete", "unknown", "not_run", "cancelled"),
    ];
    let barrier = std::sync::Barrier::new(cases.len());
    std::thread::scope(|scope| {
        let mut jobs = Vec::new();
        for (expr, partial, evaluation, verification, outcome) in cases {
            let runtime = if outcome == "failed" { &other } else { &rt };
            let primary = Arc::clone(runtime);
            let barrier = &barrier;
            jobs.push(scope.spawn(move || {
                let cancel = Arc::new(AtomicBool::new(false));
                let flag = Arc::clone(&cancel);
                let (result, events) = capture(
                    BOTH,
                    move || match outcome {
                        "failed" => revoke(&primary),
                        "cancelled" => flag.store(true, Ordering::Relaxed),
                        _ => {}
                    },
                    || {
                        barrier.wait();
                        cancellable_query(runtime, expr, &cancel)
                    },
                );
                match outcome {
                    "failed" => assert_eq!(result.unwrap_err().error_type, "unavailable"),
                    "cancelled" => assert_eq!(result.unwrap_err().error_type, "cancelled"),
                    _ => result.unwrap(),
                }
                // Each thread's subscriber saw exactly its own synchronous call.
                let id = check(
                    &events,
                    Some(partial),
                    partial,
                    evaluation,
                    verification,
                    outcome,
                );
                (id, events.partials[0].0["query_id"].as_u64().unwrap())
            }));
        }
        let mut parents = BTreeSet::new();
        let mut children = BTreeSet::new();
        for job in jobs {
            let (parent, child) = job.join().unwrap();
            assert!(parents.insert(parent));
            assert!(children.insert(child));
        }
    });
    assert_eq!(rt.query_memory.used(), 0);
    assert_eq!(other.query_memory.used(), 0);
}

fn direct_partial(rt: &ClusterRuntime, expression: &str) -> super::PartialResult {
    let (auth, snapshot) = rt.authorize_read_request(URI, &[]).unwrap();
    let parsed = parser::parse_query(expression).unwrap();
    rt.try_product_partials(
        &auth,
        &snapshot,
        expression,
        parsed.expr(),
        QueryGrid::instant(600_000, 300_000, 60_000),
        Instant::now() + Duration::from_secs(5),
        &Arc::default(),
    )
}

#[test]
fn nested_query_and_standalone_partial_cannot_replace_the_direct_child() {
    let (_dir, rt) = open();
    for (filter, child) in [(BOTH, Some("complete")), (ENABLED, None)] {
        let (nested, outer) = capture(
            filter,
            || {},
            || {
                let mut nested = None;
                let (result, attempt) = QueryAttempt::observe_partials(Instant::now(), || {
                    let partial = direct_partial(&rt, RATE);
                    // Finish a nested coordinator first, then a bare partial.
                    // Neither may supply a missing ID or replace an existing one.
                    let (_, events) = capture(BOTH, || {}, || query(&rt, DECLINED).unwrap());
                    nested = Some(check(&events, Some("raw"), "raw", "raw", "passed", "ok"));
                    let (_, bare) = capture(BOTH, || {}, || direct_partial(&rt, "1").unwrap());
                    assert!(bare.coordinators.is_empty());
                    bare.partial_id("ineligible");
                    partial
                });
                result.unwrap();
                // Stop at handoff. No verification or success was reported.
                drop(attempt);
                nested.unwrap()
            },
        );
        let parent = check(&outer, child, "complete", "unknown", "not_run", "unknown");
        assert_ne!(parent, nested);
    }
    assert_eq!(rt.query_memory.used(), 0);
}

#[test]
fn unwind_restores_the_thread_before_unpaired_and_reused_calls() {
    let (_dir, rt) = open();
    let (result, interrupted) = capture(
        BOTH,
        || panic!("interrupt after partial event"),
        || std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| query(&rt, RATE))),
    );
    assert!(result.is_err());
    assert!(interrupted.coordinators.is_empty());
    let first = interrupted.partial_id("complete");
    assert!(super::DIRECT_PARTIAL.try_with(|_| ()).is_err());

    let (_, bare) = capture(BOTH, || {}, || direct_partial(&rt, RATE).unwrap());
    assert!(bare.coordinators.is_empty());
    assert_ne!(first, bare.partial_id("complete"));
    let (_, single) = capture(ENABLED, || {}, || query(&rt, RATE).unwrap());
    check(&single, None, "complete", "product", "passed", "ok");
    let (_, reused) = capture(BOTH, || {}, || query(&rt, RATE).unwrap());
    check(
        &reused,
        Some("complete"),
        "complete",
        "product",
        "passed",
        "ok",
    );
    assert_eq!(rt.query_memory.used(), 0);
}
