// SPDX-License-Identifier: Apache-2.0
//! T2: Cross-tablet classic histogram commit-skew verification tests (Report §2 / F1).
//!
//! Proves end-to-end on a 3-storage-node + 1-gateway product cluster (16 tablets, RF=2) that:
//! 1. A single Remote Write batch carrying classic histogram buckets (`le="0.1"`, `"0.5"`, `"1"`,
//!    `"+Inf"`) routes across distinct tablets and commits independently per tablet.
//! 2. Forward pause (`le="+Inf"` commits first, `0.1`/`0.5`/`1` paused right before commit):
//!    using Report §2's 4-bucket sample (`t-45/t-30/t-15 = 1000`, `t = 4000`), an in-flight
//!    `histogram_quantile(0.99, sum by (le) (rate(x_bucket[1m])))` query on storage pushdown
//!    silently returns the skewed value `1.0` (no warnings/infos), and converges cleanly to
//!    `0.099` once all buckets commit and the write returns HTTP 204.
//! 3. Reverse pause (`0.1`/`0.5`/`1` commit first, `le="+Inf"` paused):
//!    - On Report §2's sample (`1000 -> 4000`), lagging `+Inf` triggers Prometheus monotonicity
//!      repair (`infos` non-empty) and converges to `0.099` with empty `infos` after commit.
//!    - On a slow-latency spike (`0.1`/`0.5`/`1`: `1000 -> 2000`, `+Inf`: `1000 -> 4000`, true
//!      p99 = `1.0`), lagging `+Inf` produces a false-negative skewed p99 of `0.099` (`< 0.5`)
//!      with monotonicity repair `infos`, then converges to `1.0` (`> 0.5`, empty `infos`) once
//!      `+Inf` commits.

use crate::http_server::handle_http_request;
use crate::product::{
    create_peer_certificates_for_nodes, GatewayNode, ProductNode, ProductOpenOptions,
};
use crate::runtime::ClusterRuntime;
use crate::NodeRole;
use bytes::Bytes;
use hourwing_remote::{encode_series, snappy_compress, Sample};
use hourwing_router::RouteKey;
use hourwing_tablet_contract::{
    encode_canonical_label_bytes, CanonicalLabel, NodeId, ScopeId, TabletId,
};
use http_body_util::{BodyExt, Full};
use hyper::{Method, Request, StatusCode};
use parking_lot::{Condvar, Mutex};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const TEST_CLUSTER_NAME: &str = "t2-commit-skew-test";
const TEST_ROUTE_KEY: &str = "t2-skew";

static PAUSE_ACTIVE: AtomicBool = AtomicBool::new(false);

struct PauseState {
    target_tablets: BTreeSet<TabletId>,
    arrived_tablets: BTreeSet<TabletId>,
}

struct PauseGate {
    state: Mutex<BTreeMap<&'static str, PauseState>>,
    cv: Condvar,
}

fn pause_gate() -> &'static PauseGate {
    static GATE: OnceLock<PauseGate> = OnceLock::new();
    GATE.get_or_init(|| PauseGate {
        state: Mutex::new(BTreeMap::new()),
        cv: Condvar::new(),
    })
}

/// Test-only pause hook called in `replicate_primary_prefix` immediately before acquiring
/// `wal_gate` / `pool.write()` to advance `committed_seq` (zero locks held).
///
/// Scoped by `cluster_name` and fast-pathed by `PAUSE_ACTIVE` so parallel unit tests in
/// `hourwing-cluster` experience zero interference.
pub(super) fn maybe_pause_before_commit(
    cluster_name: &str,
    tablets: impl IntoIterator<Item = TabletId>,
) {
    if !PAUSE_ACTIVE.load(Ordering::Acquire) {
        return;
    }
    let incoming: Vec<TabletId> = tablets.into_iter().collect();
    let gate = pause_gate();
    let mut states = gate.state.lock();
    let Some(state) = states.get_mut(cluster_name) else {
        return;
    };
    let matched: Vec<TabletId> = incoming
        .into_iter()
        .filter(|tid| state.target_tablets.contains(tid))
        .collect();
    if matched.is_empty() {
        return;
    }
    for tid in matched {
        state.arrived_tablets.insert(tid);
    }
    gate.cv.notify_all();

    // Bounded safety wait so an unexpected test panic can never hang a worker thread.
    let deadline = Instant::now() + Duration::from_secs(10);
    while states.contains_key(cluster_name) {
        if gate.cv.wait_until(&mut states, deadline).timed_out() {
            break;
        }
    }
}

struct CommitPauseGuard(&'static str);

impl CommitPauseGuard {
    fn arm(cluster: &'static str, tablets: impl IntoIterator<Item = TabletId>) -> Self {
        let mut states = pause_gate().state.lock();
        assert!(!states.contains_key(cluster));
        states.insert(
            cluster,
            PauseState {
                target_tablets: tablets.into_iter().collect(),
                arrived_tablets: BTreeSet::new(),
            },
        );
        PAUSE_ACTIVE.store(true, Ordering::Release);
        Self(cluster)
    }

    async fn wait_all_arrived(&self, timeout: Duration) {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            {
                let states = pause_gate().state.lock();
                let state = &states[self.0];
                if state.target_tablets.is_subset(&state.arrived_tablets) {
                    return;
                }
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for target tablets to reach pre-commit pause hook"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    fn release(&self) {
        let gate = pause_gate();
        let mut states = gate.state.lock();
        states.remove(self.0);
        PAUSE_ACTIVE.store(!states.is_empty(), Ordering::Release);
        gate.cv.notify_all();
    }
}

impl Drop for CommitPauseGuard {
    fn drop(&mut self) {
        self.release();
    }
}

fn free_addr() -> std::net::SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    listener.local_addr().expect("local addr")
}

fn aligned_now_ms() -> i64 {
    let ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("wall clock")
        .as_millis() as i64;
    (ms / 1000) * 1000
}

type SeriesSpec<'a> = (&'a [(&'a str, &'a str)], &'a [(i64, f64)]);

fn encode_rw1(series: &[SeriesSpec<'_>]) -> Bytes {
    let mut raw = Vec::new();
    for (labels, samples) in series {
        let s: Vec<Sample> = samples
            .iter()
            .map(|&(timestamp, value)| Sample { value, timestamp })
            .collect();
        encode_series(&mut raw, labels, &s);
    }
    Bytes::from(snappy_compress(&raw))
}

async fn send_req(
    runtime: Arc<ClusterRuntime>,
    method: Method,
    uri: &str,
    body: Bytes,
    is_rw1: bool,
) -> (StatusCode, Bytes) {
    let mut builder = Request::builder().method(method).uri(uri);
    if is_rw1 {
        builder = builder
            .header("content-encoding", "snappy")
            .header("content-type", "application/x-protobuf");
    }
    let req = builder.body(Full::new(body)).expect("build request");
    let resp = handle_http_request(runtime, req).await;
    let status = resp.status();
    let bytes = resp
        .into_body()
        .collect()
        .await
        .expect("collect body")
        .to_bytes();
    (status, bytes)
}

async fn write_rw1(runtime: &Arc<ClusterRuntime>, route_prefix: &str, series: &[SeriesSpec<'_>]) {
    let uri = format!("{route_prefix}/api/v1/write");
    let (status, body) = send_req(
        Arc::clone(runtime),
        Method::POST,
        &uri,
        encode_rw1(series),
        true,
    )
    .await;
    assert_eq!(
        status,
        StatusCode::NO_CONTENT,
        "RW1 write to {uri} failed: {}",
        String::from_utf8_lossy(&body)
    );
}

async fn query_instant(
    runtime: &Arc<ClusterRuntime>,
    route_prefix: &str,
    expr: &str,
    ts_ms: i64,
) -> Value {
    let ts_sec = (ts_ms / 1000).to_string();
    let qs = form_urlencoded::Serializer::new(String::new())
        .append_pair("query", expr)
        .append_pair("time", &ts_sec)
        .finish();
    let uri = format!("{route_prefix}/api/v1/query?{qs}");
    let (status, body) =
        send_req(Arc::clone(runtime), Method::GET, &uri, Bytes::new(), false).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "instant query `{expr}` failed ({status}): {}",
        String::from_utf8_lossy(&body)
    );
    serde_json::from_slice(&body).expect("instant query JSON")
}

fn single_scalar_result(doc: &Value, context: &str) -> f64 {
    let arr = doc["data"]["result"]
        .as_array()
        .unwrap_or_else(|| panic!("{context}: missing data.result in {doc}"));
    assert_eq!(
        arr.len(),
        1,
        "{context}: expected 1 instant vector result, got {doc}"
    );
    arr[0]["value"][1]
        .as_str()
        .expect("value string")
        .parse::<f64>()
        .expect("parse f64")
}

fn annotations(doc: &Value, field: &str) -> Vec<String> {
    doc.get(field)
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .map(|v| v.as_str().expect("annotation string").to_owned())
                .collect()
        })
        .unwrap_or_default()
}

async fn wait_bucket_visible(
    runtime: &Arc<ClusterRuntime>,
    route_prefix: &str,
    metric: &str,
    le: &str,
    ts_ms: i64,
    expected: f64,
) {
    let expr = format!(r#"{metric}{{le="{le}"}}"#);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let doc = query_instant(runtime, route_prefix, &expr, ts_ms).await;
        if let Some(arr) = doc["data"]["result"].as_array() {
            if let Some(val) = arr
                .first()
                .and_then(|row| row["value"][1].as_str())
                .and_then(|s| s.parse::<f64>().ok())
            {
                if (val - expected).abs() < 1e-9 {
                    return;
                }
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {expr} == {expected} at {ts_ms}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

struct HistogramRouting {
    metric: String,
    finite_tablets: [TabletId; 3],
    inf_tablet: TabletId,
}

/// Finds a deterministic classic histogram metric name `<prefix>_<i>_bucket` whose four buckets
/// (`0.1`, `0.5`, `1`, `+Inf`) route to four distinct tablets AND whose `+Inf` tablet has a
/// primary node distinct from all three finite-bucket primary nodes, so either `+Inf` or the
/// finite buckets can commit independently while the counterpart is paused.
fn find_disjoint_histogram_metric(
    runtime: &ClusterRuntime,
    scope_id: ScopeId,
    prefix: &str,
    ts_ms: i64,
) -> HistogramRouting {
    let snapshot = runtime.refresh_snapshot().expect("routing snapshot");
    for i in 0..1000u32 {
        let metric = format!("{prefix}_{i}_bucket");
        let route_bucket = |le: &str| -> (TabletId, NodeId) {
            let mut labels = vec![
                CanonicalLabel::new("__name__", metric.as_str()).expect("metric label"),
                CanonicalLabel::new("le", le).expect("le label"),
            ];
            labels.sort_by(|a, b| a.name.cmp(&b.name));
            let packed = encode_canonical_label_bytes(&labels);
            let target = snapshot
                .route_write_target(scope_id, &packed, ts_ms)
                .expect("route write target");
            (target.tablet.tablet_id, target.tablet.primary.node_id)
        };
        let (t_01, p_01) = route_bucket("0.1");
        let (t_05, p_05) = route_bucket("0.5");
        let (t_1, p_1) = route_bucket("1");
        let (t_inf, p_inf) = route_bucket("+Inf");

        let distinct_tablets: BTreeSet<TabletId> = [t_01, t_05, t_1, t_inf].into_iter().collect();
        if distinct_tablets.len() == 4 && p_inf != p_01 && p_inf != p_05 && p_inf != p_1 {
            return HistogramRouting {
                metric,
                finite_tablets: [t_01, t_05, t_1],
                inf_tablet: t_inf,
            };
        }
    }
    panic!("could not find a disjoint 4-bucket histogram routing for prefix `{prefix}`");
}

struct TestCluster {
    temp: tempfile::TempDir,
    storage_nodes: Vec<Arc<ProductNode>>,
    storage_tasks: Vec<tokio::task::JoinHandle<()>>,
    gw: Arc<GatewayNode>,
    gw_task: tokio::task::JoinHandle<()>,
}

fn start_storage(
    root: &std::path::Path,
    id: u64,
) -> (Arc<ProductNode>, tokio::task::JoinHandle<()>) {
    let dir = root.join(format!("node-{id}"));
    let opts = ProductOpenOptions {
        role: NodeRole::Storage,
        ..ProductOpenOptions::default()
    };
    let node = Arc::new(
        ProductNode::open_with_options(
            dir,
            &root.join("cluster.json"),
            &root.join("tls").join(format!("node-{id}")),
            id,
            true,
            opts,
        )
        .expect("open storage node"),
    );
    let http_addr = free_addr().to_string();
    let serve_node = Arc::clone(&node);
    let task = tokio::spawn(async move {
        let _ = serve_node.serve(&http_addr).await;
    });
    (node, task)
}

async fn start_cluster(name: &str, route_key: &str) -> TestCluster {
    let temp = tempfile::tempdir().expect("tempdir");
    let manifest_path = temp.path().join("cluster.json");
    let tls = temp.path().join("tls");
    create_peer_certificates_for_nodes(&tls, 4).expect("issue peer TLS identities");

    let rpc_listeners: Vec<TcpListener> = (0..3)
        .map(|_| TcpListener::bind("127.0.0.1:0").expect("bind rpc"))
        .collect();
    let peers: BTreeMap<u64, String> = (1u64..=3)
        .zip(
            rpc_listeners
                .iter()
                .map(|l| l.local_addr().expect("rpc addr").to_string()),
        )
        .collect();
    drop(rpc_listeners);

    let manifest = json!({
        "cluster": name,
        "peers": peers,
        "tablets": 16,
        "retention_period": "7d",
        "self_monitoring": false,
        "route_key_shared_k": {
            (route_key): 32
        }
    });
    std::fs::write(
        &manifest_path,
        serde_json::to_vec_pretty(&manifest).expect("manifest json"),
    )
    .expect("write manifest");

    let mut storage_nodes = Vec::new();
    let mut storage_tasks = Vec::new();
    for id in 1u64..=3 {
        let (node, task) = start_storage(temp.path(), id);
        storage_nodes.push(node);
        storage_tasks.push(task);
    }

    let gw_opts = ProductOpenOptions {
        role: NodeRole::Gateway,
        ..ProductOpenOptions::default()
    };
    let gw = Arc::new(
        GatewayNode::open(&manifest_path, &tls.join("gateway"), gw_opts).expect("open gateway"),
    );
    let gw_http = free_addr().to_string();
    let gw_task = {
        let g = Arc::clone(&gw);
        tokio::spawn(async move {
            let _ = g.serve(&gw_http).await;
        })
    };

    // Wait for Raft leadership, catalog bootstrap, and all 16 primary leases.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        let (st, _) = send_req(
            Arc::clone(gw.runtime()),
            Method::GET,
            "/-/ready",
            Bytes::new(),
            false,
        )
        .await;
        if st == StatusCode::OK {
            let (st_cluster, body) = send_req(
                Arc::clone(gw.runtime()),
                Method::GET,
                "/api/v1/status/cluster",
                Bytes::new(),
                false,
            )
            .await;
            if st_cluster == StatusCode::OK {
                let doc: Value = serde_json::from_slice(&body).expect("status json");
                let ready = doc["data"]["tablets"].as_array().is_some_and(|t| {
                    t.len() == 16
                        && t.iter()
                            .all(|e| e["primary_lease_valid"].as_bool().unwrap_or(false))
                });
                if ready {
                    break;
                }
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for cluster readiness"
        );
        tokio::time::sleep(Duration::from_millis(150)).await;
    }

    TestCluster {
        temp,
        storage_nodes,
        storage_tasks,
        gw,
        gw_task,
    }
}

impl TestCluster {
    async fn close(self) {
        self.gw_task.abort();
        let _ = self.gw_task.await;
        self.gw.close().expect("gateway close");
        for task in self.storage_tasks {
            task.abort();
            let _ = task.await;
        }
        for node in self.storage_nodes {
            node.close().expect("storage node close");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t2_cross_tablet_histogram_commit_skew_and_convergence() {
    let cluster = start_cluster(TEST_CLUSTER_NAME, TEST_ROUTE_KEY).await;
    let route_prefix = format!("/r/{TEST_ROUTE_KEY}");
    let gw_rt = Arc::clone(cluster.gw.runtime());
    let t = aligned_now_ms();

    // Register route key `t2-skew` via a warmup write so `resolve_scope_id` succeeds.
    write_rw1(
        &gw_rt,
        &route_prefix,
        &[(&[("__name__", "t2_warmup_gauge")], &[(t - 60_000, 1.0)])],
    )
    .await;
    let scope_id = gw_rt
        .refresh_snapshot()
        .expect("routing snapshot")
        .resolve_scope_id(&RouteKey::parse_user_key(TEST_ROUTE_KEY).expect("route key"))
        .expect("resolve t2-skew scope id");

    // -------------------------------------------------------------------------
    // Scenario 1 (Forward pause — Report §2 exact sample):
    //   t-45 / t-30 / t-15 = 1000 for all 4 buckets; single batch writes t = 4000.
    //   Commit `le="+Inf"` first while pausing `le="0.1"`, `"0.5"`, `"1"`.
    //   Expected during pause: skewed value == 1.0 (silent, no warnings/infos).
    //   Expected after full commit: converges cleanly to 0.099.
    // -------------------------------------------------------------------------
    let fwd = find_disjoint_histogram_metric(&gw_rt, scope_id, "t2_fwd", t);
    let baseline = [
        (t - 45_000, 1000.0),
        (t - 30_000, 1000.0),
        (t - 15_000, 1000.0),
    ];
    write_rw1(
        &gw_rt,
        &route_prefix,
        &[
            (
                &[("__name__", fwd.metric.as_str()), ("le", "0.1")],
                &baseline,
            ),
            (
                &[("__name__", fwd.metric.as_str()), ("le", "0.5")],
                &baseline,
            ),
            (&[("__name__", fwd.metric.as_str()), ("le", "1")], &baseline),
            (
                &[("__name__", fwd.metric.as_str()), ("le", "+Inf")],
                &baseline,
            ),
        ],
    )
    .await;

    let fwd_expr = format!(
        "histogram_quantile(0.99, sum by (le) (rate({}[1m])))",
        fwd.metric
    );
    let fwd_raw_expr = format!(
        r#"label_replace(({fwd_expr}), "__hw_force_raw__", "", "__hw_never_present__", ".+")"#
    );

    let fwd_body = encode_rw1(&[
        (
            &[("__name__", fwd.metric.as_str()), ("le", "0.1")],
            &[(t, 4000.0)],
        ),
        (
            &[("__name__", fwd.metric.as_str()), ("le", "0.5")],
            &[(t, 4000.0)],
        ),
        (
            &[("__name__", fwd.metric.as_str()), ("le", "1")],
            &[(t, 4000.0)],
        ),
        (
            &[("__name__", fwd.metric.as_str()), ("le", "+Inf")],
            &[(t, 4000.0)],
        ),
    ]);

    {
        let pause = CommitPauseGuard::arm(TEST_CLUSTER_NAME, fwd.finite_tablets);
        let rt_write = Arc::clone(&gw_rt);
        let write_uri = format!("{route_prefix}/api/v1/write");
        let write_task = tokio::spawn(async move {
            send_req(rt_write, Method::POST, &write_uri, fwd_body, true).await
        });

        pause.wait_all_arrived(Duration::from_secs(5)).await;
        wait_bucket_visible(&gw_rt, &route_prefix, &fwd.metric, "+Inf", t, 4000.0).await;
        assert!(
            !write_task.is_finished(),
            "single multi-tablet write must still be in flight while finite buckets are paused"
        );

        let before = gw_rt.metrics_snapshot();
        let skewed_doc = query_instant(&gw_rt, &route_prefix, &fwd_expr, t).await;
        let after = gw_rt.metrics_snapshot();
        assert_eq!(
            after.storage_rate_queries,
            before.storage_rate_queries + 1,
            "T2 forward-skew query must hit storage pushdown (`storage_rate_queries`)"
        );
        assert_eq!(
            after.fallback_queries_executed, before.fallback_queries_executed,
            "T2 forward-skew query must not fall back"
        );
        let skewed_val = single_scalar_result(&skewed_doc, "forward-pause skewed");
        assert!(
            (skewed_val - 1.0).abs() < 1e-9,
            "expected forward-pause skewed quantile 1.0, got {skewed_val} (doc={skewed_doc})"
        );
        assert!(
            annotations(&skewed_doc, "warnings").is_empty(),
            "forward-pause skew should emit no warnings: {skewed_doc}"
        );
        assert!(
            annotations(&skewed_doc, "infos").is_empty(),
            "forward-pause skew remains monotonic and emits no infos: {skewed_doc}"
        );

        // Confirm full Evaluator observes the exact same cross-tablet skew (not pushdown-only).
        let raw_skew_doc = query_instant(&gw_rt, &route_prefix, &fwd_raw_expr, t).await;
        let raw_skew_val = single_scalar_result(&raw_skew_doc, "forward-pause raw evaluator");
        assert!(
            (raw_skew_val - 1.0).abs() < 1e-9,
            "expected full Evaluator to observe identical forward-pause skew 1.0, got {raw_skew_val}"
        );

        pause.release();
        let (st, body) = write_task.await.expect("join forward write task");
        assert_eq!(
            st,
            StatusCode::NO_CONTENT,
            "forward write failed after release: {}",
            String::from_utf8_lossy(&body)
        );
    }

    let before_conv = gw_rt.metrics_snapshot();
    let converged_doc = query_instant(&gw_rt, &route_prefix, &fwd_expr, t).await;
    let after_conv = gw_rt.metrics_snapshot();
    assert_eq!(
        after_conv.storage_rate_queries,
        before_conv.storage_rate_queries + 1,
        "T2 post-commit convergence query must hit storage pushdown"
    );
    let converged_val = single_scalar_result(&converged_doc, "forward-pause converged");
    assert!(
        (converged_val - 0.099).abs() < 1e-9,
        "expected converged p99 == 0.099 after all buckets committed, got {converged_val}"
    );
    assert!(annotations(&converged_doc, "warnings").is_empty());
    assert!(annotations(&converged_doc, "infos").is_empty());

    // -------------------------------------------------------------------------
    // Scenario 2a (Reverse pause — Report §2 exact sample):
    //   Commit `le="0.1"`, `"0.5"`, `"1"` first while pausing `le="+Inf"`.
    //   During pause: `rate(le="1") = 66.67 > rate(le="+Inf") = 0`, so PromQL
    //   repairs monotonicity (`infos` non-empty); after `+Inf` commits, value
    //   converges to 0.099 with empty `infos`.
    // -------------------------------------------------------------------------
    let rev = find_disjoint_histogram_metric(&gw_rt, scope_id, "t2_rev", t);
    write_rw1(
        &gw_rt,
        &route_prefix,
        &[
            (
                &[("__name__", rev.metric.as_str()), ("le", "0.1")],
                &baseline,
            ),
            (
                &[("__name__", rev.metric.as_str()), ("le", "0.5")],
                &baseline,
            ),
            (&[("__name__", rev.metric.as_str()), ("le", "1")], &baseline),
            (
                &[("__name__", rev.metric.as_str()), ("le", "+Inf")],
                &baseline,
            ),
        ],
    )
    .await;

    let rev_expr = format!(
        "histogram_quantile(0.99, sum by (le) (rate({}[1m])))",
        rev.metric
    );
    let rev_body = encode_rw1(&[
        (
            &[("__name__", rev.metric.as_str()), ("le", "0.1")],
            &[(t, 4000.0)],
        ),
        (
            &[("__name__", rev.metric.as_str()), ("le", "0.5")],
            &[(t, 4000.0)],
        ),
        (
            &[("__name__", rev.metric.as_str()), ("le", "1")],
            &[(t, 4000.0)],
        ),
        (
            &[("__name__", rev.metric.as_str()), ("le", "+Inf")],
            &[(t, 4000.0)],
        ),
    ]);

    {
        let pause = CommitPauseGuard::arm(TEST_CLUSTER_NAME, [rev.inf_tablet]);
        let rt_write = Arc::clone(&gw_rt);
        let write_uri = format!("{route_prefix}/api/v1/write");
        let write_task = tokio::spawn(async move {
            send_req(rt_write, Method::POST, &write_uri, rev_body, true).await
        });

        pause.wait_all_arrived(Duration::from_secs(5)).await;
        for le in ["0.1", "0.5", "1"] {
            wait_bucket_visible(&gw_rt, &route_prefix, &rev.metric, le, t, 4000.0).await;
        }
        assert!(
            !write_task.is_finished(),
            "reverse-pause single write must still be in flight while +Inf is paused"
        );

        let before = gw_rt.metrics_snapshot();
        let rev_skew_doc = query_instant(&gw_rt, &route_prefix, &rev_expr, t).await;
        let after = gw_rt.metrics_snapshot();
        assert_eq!(
            after.storage_rate_queries,
            before.storage_rate_queries + 1,
            "T2 reverse-pause query must hit storage pushdown"
        );
        let rev_skew_val = single_scalar_result(&rev_skew_doc, "reverse-pause skewed");
        assert!(
            (rev_skew_val - 0.099).abs() < 1e-9,
            "expected monotonicity-repaired value 0.099 while +Inf lags, got {rev_skew_val}"
        );
        let rev_infos = annotations(&rev_skew_doc, "infos");
        assert!(
            rev_infos.iter().any(|s| s.contains("monotonicity")),
            "expected monotonicity repair info annotation while +Inf lags, got {rev_skew_doc}"
        );

        pause.release();
        let (st, body) = write_task.await.expect("join reverse write task");
        assert_eq!(
            st,
            StatusCode::NO_CONTENT,
            "reverse write failed after release: {}",
            String::from_utf8_lossy(&body)
        );
    }

    let before_rev_conv = gw_rt.metrics_snapshot();
    let rev_conv_doc = query_instant(&gw_rt, &route_prefix, &rev_expr, t).await;
    let after_rev_conv = gw_rt.metrics_snapshot();
    assert_eq!(
        after_rev_conv.storage_rate_queries,
        before_rev_conv.storage_rate_queries + 1,
        "T2 reverse post-commit query must hit storage pushdown"
    );
    assert!(
        (single_scalar_result(&rev_conv_doc, "reverse converged") - 0.099).abs() < 1e-9,
        "expected reverse converged p99 == 0.099"
    );
    assert!(
        annotations(&rev_conv_doc, "infos").is_empty(),
        "monotonicity info must disappear once +Inf commits: {rev_conv_doc}"
    );

    // -------------------------------------------------------------------------
    // Scenario 2b (Reverse pause false-negative — slow-request spike):
    //   t-45 / t-30 / t-15 = 1000; at t, finite buckets rise to 2000 while
    //   `le="+Inf"` rises to 4000 (true p99 == 1.0 > 0.5).
    //   Pausing `+Inf` causes monotonicity repair to cap `+Inf` at the finite
    //   rate, silently under-reporting p99 as 0.099 (< 0.5) until `+Inf` commits.
    // -------------------------------------------------------------------------
    let fn_hist = find_disjoint_histogram_metric(&gw_rt, scope_id, "t2_fn", t);
    write_rw1(
        &gw_rt,
        &route_prefix,
        &[
            (
                &[("__name__", fn_hist.metric.as_str()), ("le", "0.1")],
                &baseline,
            ),
            (
                &[("__name__", fn_hist.metric.as_str()), ("le", "0.5")],
                &baseline,
            ),
            (
                &[("__name__", fn_hist.metric.as_str()), ("le", "1")],
                &baseline,
            ),
            (
                &[("__name__", fn_hist.metric.as_str()), ("le", "+Inf")],
                &baseline,
            ),
        ],
    )
    .await;

    let fn_expr = format!(
        "histogram_quantile(0.99, sum by (le) (rate({}[1m])))",
        fn_hist.metric
    );
    let fn_body = encode_rw1(&[
        (
            &[("__name__", fn_hist.metric.as_str()), ("le", "0.1")],
            &[(t, 2000.0)],
        ),
        (
            &[("__name__", fn_hist.metric.as_str()), ("le", "0.5")],
            &[(t, 2000.0)],
        ),
        (
            &[("__name__", fn_hist.metric.as_str()), ("le", "1")],
            &[(t, 2000.0)],
        ),
        (
            &[("__name__", fn_hist.metric.as_str()), ("le", "+Inf")],
            &[(t, 4000.0)],
        ),
    ]);

    {
        let pause = CommitPauseGuard::arm(TEST_CLUSTER_NAME, [fn_hist.inf_tablet]);
        let rt_write = Arc::clone(&gw_rt);
        let write_uri = format!("{route_prefix}/api/v1/write");
        let write_task = tokio::spawn(async move {
            send_req(rt_write, Method::POST, &write_uri, fn_body, true).await
        });

        pause.wait_all_arrived(Duration::from_secs(5)).await;
        for le in ["0.1", "0.5", "1"] {
            wait_bucket_visible(&gw_rt, &route_prefix, &fn_hist.metric, le, t, 2000.0).await;
        }
        assert!(
            !write_task.is_finished(),
            "false-negative single write must still be in flight while +Inf is paused"
        );

        let before = gw_rt.metrics_snapshot();
        let fn_skew_doc = query_instant(&gw_rt, &route_prefix, &fn_expr, t).await;
        let after = gw_rt.metrics_snapshot();
        assert_eq!(
            after.storage_rate_queries,
            before.storage_rate_queries + 1,
            "T2 reverse false-negative query must hit storage pushdown"
        );
        let fn_skew_val = single_scalar_result(&fn_skew_doc, "reverse false-negative skewed");
        assert!(
            (fn_skew_val - 0.099).abs() < 1e-9,
            "expected under-reported p99 == 0.099 (< 0.5) while +Inf lags, got {fn_skew_val}"
        );
        assert!(
            annotations(&fn_skew_doc, "infos")
                .iter()
                .any(|s| s.contains("monotonicity")),
            "expected monotonicity repair info while +Inf lags: {fn_skew_doc}"
        );

        pause.release();
        let (st, body) = write_task.await.expect("join false-negative write task");
        assert_eq!(
            st,
            StatusCode::NO_CONTENT,
            "false-negative write failed after release: {}",
            String::from_utf8_lossy(&body)
        );
    }

    let before_fn_conv = gw_rt.metrics_snapshot();
    let fn_conv_doc = query_instant(&gw_rt, &route_prefix, &fn_expr, t).await;
    let after_fn_conv = gw_rt.metrics_snapshot();
    assert_eq!(
        after_fn_conv.storage_rate_queries,
        before_fn_conv.storage_rate_queries + 1,
        "T2 reverse false-negative convergence query must hit storage pushdown"
    );
    let fn_conv_val = single_scalar_result(&fn_conv_doc, "reverse false-negative converged");
    assert!(
        (fn_conv_val - 1.0).abs() < 1e-9,
        "expected true p99 == 1.0 (> 0.5) once +Inf commits, got {fn_conv_val}"
    );
    assert!(annotations(&fn_conv_doc, "warnings").is_empty());
    assert!(annotations(&fn_conv_doc, "infos").is_empty());

    cluster.close().await;
}

async fn wait_until(deadline: Instant, phase: &str, condition: impl Fn() -> bool) {
    while !condition() {
        assert!(Instant::now() < deadline, "timed out waiting for {phase}");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

impl TestCluster {
    fn leader(&self) -> Option<&crate::control_plane::OpenRaftVoterHandle> {
        self.storage_nodes
            .iter()
            .map(|n| n.voter_for_test())
            .find(|v| v.is_raft_leader())
    }

    fn join_fourth_storage(&mut self) {
        let root = self.temp.path();
        let path = root.join("cluster.json");
        let staged = root.join("cluster.next.json");
        let mut manifest: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        manifest["join_peers"] = json!({"4": free_addr().to_string()});
        std::fs::write(&staged, serde_json::to_vec(&manifest).unwrap()).unwrap();
        std::fs::rename(staged, path).unwrap();
        let (node, task) = start_storage(root, 4);
        self.storage_nodes.push(node);
        self.storage_tasks.push(task);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn secondary_switch_recovers_reported_tail_without_another_write() {
    use hourwing_tablet_contract::{
        CommittedReadView, Epoch, ReadWatermark, ScopeGroupId, TabletSeq, TabletStorageEngine,
        TimeRange,
    };

    const NAME: &str = "secondary-switch";
    const KEY: &str = "rf2-switch";
    const GROUP: ScopeGroupId = ScopeGroupId::SHARED;
    const T: TabletId = TabletId(12);
    let mut cluster = start_cluster(NAME, KEY).await;
    let gw = Arc::clone(cluster.gw.runtime());
    let prefix = format!("/r/{KEY}");
    let now = aligned_now_ms();
    write_rw1(&gw, &prefix, &[]).await;
    let snap = gw.refresh_snapshot().unwrap();
    let scope = snap
        .resolve_scope_id(&RouteKey::parse_user_key(KEY).unwrap())
        .unwrap();

    // Equal load on all 16 tablets makes 12 a secondary-only replacement (3/1 -> 3/4).
    let mut keys = BTreeMap::new();
    for i in 0..10_000 {
        let key = format!("s{i}");
        let labels = [
            CanonicalLabel::new("__name__", "switch_probe").unwrap(),
            CanonicalLabel::new("k", key.as_str()).unwrap(),
        ];
        let packed = encode_canonical_label_bytes(&labels);
        let target = snap.route_write_target(scope, &packed, now).unwrap();
        keys.entry(target.tablet.tablet_id).or_insert(key);
        if keys.len() == 16 {
            break;
        }
    }
    assert_eq!(keys.len(), 16);
    let labels: Vec<_> = keys
        .values()
        .map(|k| [("__name__", "switch_probe"), ("k", k.as_str())])
        .collect();
    let baseline = [(now - 30_000, 100.0)];
    let series: Vec<SeriesSpec<'_>> = labels
        .iter()
        .map(|l| (l.as_slice(), baseline.as_slice()))
        .collect();
    write_rw1(&gw, &prefix, &series).await;
    let primary = Arc::clone(cluster.storage_nodes[2].runtime());
    let (_, p) = primary.product_node().unwrap();
    let requests = || {
        primary
            .product()
            .unwrap()
            .writes
            .requests
            .load(Ordering::Relaxed)
    };
    let before = requests();
    wait_until(
        Instant::now() + Duration::from_secs(10),
        "baseline heartbeats",
        || {
            let Some(leader) = cluster.leader() else {
                return false;
            };
            let cat = leader.catalog_snapshot_for_test();
            let wm = leader.watermarks_for_test();
            cat.tablets.len() == 16
                && cat.tablets.values().all(|t| {
                    [t.primary, t.secondary.unwrap()]
                        .iter()
                        .all(|n| wm.get(&(GROUP, TabletId(t.tablet_id), NodeId(*n))) == Some(&1))
                })
        },
    )
    .await;

    let body = encode_rw1(&[(
        &[("__name__", "switch_probe"), ("k", keys[&T].as_str())],
        &[(now, 200.0)],
    )]);
    let pause = CommitPauseGuard::arm(NAME, [T]);
    let started = Instant::now();
    let task = tokio::spawn({
        let rt = gw.clone();
        let uri = format!("{prefix}/api/v1/write");
        async move { send_req(rt, Method::POST, &uri, body, true).await }
    });
    pause.wait_all_arrived(Duration::from_secs(5)).await;
    let paused = Instant::now();
    wait_until(
        started + Duration::from_secs(5),
        "old secondary ahead of primary",
        || {
            let Some(leader) = cluster.leader() else {
                return false;
            };
            let wm = leader.watermarks_for_test();
            wm.get(&(GROUP, T, NodeId(1))) == Some(&2) && wm.get(&(GROUP, T, NodeId(3))) == Some(&1)
        },
    )
    .await;
    let initial = cluster.leader().unwrap().catalog_snapshot_for_test();
    let t = &initial.tablets[&(GROUP.0, T.0)];
    assert_eq!((t.primary, t.secondary, t.epoch), (3, Some(1), 1));
    eprintln!("tablet=12 epoch=1 primary=3 primary_report=1 secondary=1 secondary_report=2");

    cluster.join_fourth_storage();
    let (_, n) = cluster.storage_nodes[3].runtime().product_node().unwrap();
    // Let the normal 4s retry window elapse while the old worker holds the tablet.
    // Installation, heartbeats and actual history copying must still make progress.
    wait_until(
        started + Duration::from_secs(10),
        "new secondary enrolled and backfilled through 1",
        || {
            let pool = n.pool.read();
            let ready = pool.tablet_coverage(T).is_ok_and(|c| {
                c.epoch == Epoch(2) && c.is_fully_caught_up() && c.committed_seq == TabletSeq(1)
            });
            ready
                && started.elapsed() >= Duration::from_millis(4100)
                && p.leases.read().get(&T).is_some_and(|lease| {
                    lease
                        .check_before_read(Epoch(2), TabletSeq(1), None, primary.clock.as_ref())
                        .is_ok()
                })
        },
    )
    .await;
    let switched = cluster.leader().unwrap().catalog_snapshot_for_test();
    let t = &switched.tablets[&(GROUP.0, T.0)];
    assert_eq!((t.primary, t.secondary, t.epoch), (3, Some(4), 2));
    assert_eq!((t.committed_seq, t.secondary_backfill_cut_seq), (2, 2));
    assert_eq!(t.retained_donors[&1].max_donatable_seq, 2);
    assert!(!t.is_dual_covered());
    {
        let pool = p.pool.read();
        let f = pool.tablet_fence_state(T).unwrap();
        assert_eq!((f.durable_seq.0, f.committed_seq.0), (2, 1));
        assert_eq!(pool.export_enrollment(T, Epoch(2)).unwrap().cut.0, 1);
    }
    assert!(!task.is_finished());
    eprintln!("tablet=12 epoch=2 cut=2 donor=1 primary=3 durable=2 committed=1 export=1 live_lease=true secondary=4 backfilled=1");
    {
        let pool = n.pool.read();
        let f = pool.tablet_fence_state(T).unwrap();
        assert_eq!((f.durable_seq.0, f.committed_seq.0), (1, 1));
    }
    let released = Instant::now();
    pause.release();
    eprintln!(
        "tablet=12 observed_pause_ms={} request_at_release_ms={}",
        released.duration_since(paused).as_millis(),
        released.duration_since(started).as_millis()
    );
    let (status, body) = task.await.unwrap();
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body:?}");
    assert!(
        String::from_utf8_lossy(&body).contains("fence changed"),
        "{body:?}"
    );
    assert_eq!(requests(), before + 1);
    wait_until(
        released + Duration::from_secs(35),
        "dual coverage and donor retirement",
        || {
            let Some(leader) = cluster.leader() else {
                return false;
            };
            let cat = leader.catalog_snapshot_for_test();
            let t = &cat.tablets[&(GROUP.0, T.0)];
            assert_eq!(
                (t.primary, t.secondary, t.epoch, t.committed_seq),
                (3, Some(4), 2, 2)
            );
            if !t.is_dual_covered() {
                assert!(t.retained_donors.contains_key(&1));
            }
            t.is_dual_covered() && t.retained_donors.is_empty() && cat.expansion.is_none()
        },
    )
    .await;
    assert!(released.elapsed() <= Duration::from_secs(35));
    eprintln!("tablet=12 original_http=503 dual_coverage=2 donors=0 expansion_complete=true elapsed_ms={} primary_requests={before}->{}", released.elapsed().as_millis(),requests());
    for member in [p, n] {
        let pool = member.pool.read();
        let f = pool.tablet_fence_state(T).unwrap();
        assert_eq!((f.durable_seq.0, f.committed_seq.0), (2, 2));
        assert_eq!(f.lineage.epoch_of(TabletSeq(2)), Some(Epoch(1)));
        let view = pool
            .open_read_view(T, scope, ReadWatermark::new(Epoch(2), TabletSeq(2)))
            .unwrap();
        let defs = view.visible_series();
        assert_eq!(defs.len(), 1);
        let rows = view
            .query_series_samples(
                defs[0].series_id,
                TimeRange::inclusive(now - 30_000, now).unwrap(),
            )
            .unwrap();
        assert_eq!(
            rows.iter()
                .map(|r| (r.timestamp_ms, r.origin.epoch, r.origin.tablet_seq))
                .collect::<Vec<_>>(),
            [(now - 30_000, 1, 1), (now, 1, 2)]
        );
        assert_eq!(rows[0].value, super::SampleValue::Float(100.0));
        assert_eq!(rows[1].value, super::SampleValue::Float(200.0));
    }
    assert!(p
        .pool
        .read()
        .pending_primary_replication(T, Epoch(2))
        .unwrap()
        .is_empty());
    // The acknowledged batch must be visible exactly once for every key.
    let doc = query_instant(&gw, &prefix, "switch_probe", now - 30_000).await;
    let mut expected: BTreeSet<_> = keys.values().map(String::as_str).collect();
    for item in doc["data"]["result"].as_array().unwrap() {
        assert!(
            expected.remove(item["metric"]["k"].as_str().unwrap()),
            "{item}"
        );
        assert_eq!(
            item["value"][1].as_str().unwrap().parse::<f64>().unwrap(),
            100.0
        );
    }
    assert!(expected.is_empty(), "missing baseline keys: {expected:?}");
    let expr = format!("switch_probe{{k=\"{}\"}}", keys[&T]);
    let doc = query_instant(&gw, &prefix, &expr, now).await;
    assert_eq!(single_scalar_result(&doc, &expr), 200.0);
    assert_eq!(requests(), before + 1);
    eprintln!("tablet=12 both_disks=2/2 rows_per_copy=2 origin_epoch=1 baseline=16/16 promql=100,200 later_writes=0");
    cluster.close().await;
}
