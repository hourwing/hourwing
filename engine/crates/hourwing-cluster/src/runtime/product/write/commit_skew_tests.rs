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

use crate::control_plane::CpReplicatedCatalog;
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
    encode_canonical_label_bytes, CanonicalLabel, NodeId, ScopeId, TabletFenceState, TabletId,
    TabletRole,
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
static REPAIR_PAUSE_ACTIVE: AtomicBool = AtomicBool::new(false);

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

fn repair_pause_gate() -> &'static PauseGate {
    static GATE: OnceLock<PauseGate> = OnceLock::new();
    GATE.get_or_init(|| PauseGate {
        state: Mutex::new(BTreeMap::new()),
        cv: Condvar::new(),
    })
}

/// Test-only pause hook called inside `repair_primary_prefix` after claiming the tablet
/// and verifying the contemporary route, fence, and lease (zero locks held).
pub(super) fn maybe_pause_in_prefix_repair(cluster_name: &str, tablet: TabletId) {
    if !REPAIR_PAUSE_ACTIVE.load(Ordering::Acquire) {
        return;
    }
    let gate = repair_pause_gate();
    let mut states = gate.state.lock();
    let Some(state) = states.get_mut(cluster_name) else {
        return;
    };
    if !state.target_tablets.contains(&tablet) {
        return;
    }
    state.arrived_tablets.insert(tablet);
    gate.cv.notify_all();

    let deadline = Instant::now() + Duration::from_secs(10);
    while states.contains_key(cluster_name) {
        if gate.cv.wait_until(&mut states, deadline).timed_out() {
            break;
        }
    }
}

struct RepairPauseGuard(&'static str);

impl RepairPauseGuard {
    fn arm(cluster: &'static str, tablets: impl IntoIterator<Item = TabletId>) -> Self {
        let mut states = repair_pause_gate().state.lock();
        assert!(!states.contains_key(cluster));
        states.insert(
            cluster,
            PauseState {
                target_tablets: tablets.into_iter().collect(),
                arrived_tablets: BTreeSet::new(),
            },
        );
        REPAIR_PAUSE_ACTIVE.store(true, Ordering::Release);
        Self(cluster)
    }

    async fn wait_all_arrived(&self, timeout: Duration) {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            {
                let states = repair_pause_gate().state.lock();
                let state = &states[self.0];
                if state.target_tablets.is_subset(&state.arrived_tablets) {
                    return;
                }
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for repair_primary_prefix pause hook"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    fn release(&self) {
        let gate = repair_pause_gate();
        let mut states = gate.state.lock();
        states.remove(self.0);
        REPAIR_PAUSE_ACTIVE.store(!states.is_empty(), Ordering::Release);
        gate.cv.notify_all();
    }
}

impl Drop for RepairPauseGuard {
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
    start_cluster_with_quotas(name, route_key, None).await
}

async fn start_cluster_with_quotas(
    name: &str,
    route_key: &str,
    cardinality_quotas: Option<Value>,
) -> TestCluster {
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

    let mut manifest = json!({
        "cluster": name,
        "peers": peers,
        "tablets": 16,
        "retention_period": "7d",
        "self_monitoring": false,
        "route_key_shared_k": {
            (route_key): 32
        }
    });
    if let Some(quotas) = cardinality_quotas {
        manifest["cardinality_quotas"] = quotas;
    }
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

/// R1.5: After background `repair_primary_prefix` has already started and claimed tablet 12,
/// a concurrent foreground same-tablet same-identity same-payload retry queues behind repair,
/// deduplicates cleanly to `(origin_epoch=1, seq=2)`, does not double-append WAL or double-charge
/// active/new-series quota, and reads back identically on both disks and PromQL.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn r15_concurrent_foreground_retry_deduplicates_with_active_prefix_repair() {
    use hourwing_tablet_contract::{
        CommittedReadView, Epoch, ReadWatermark, ScopeGroupId, TabletSeq, TabletStorageEngine,
        TimeRange,
    };

    const NAME: &str = "r15-concurrent-dedup";
    const KEY: &str = "r15-dedup";
    const GROUP: ScopeGroupId = ScopeGroupId::SHARED;
    const T: TabletId = TabletId(12);

    // 16 equal-width tablets => shard_limit=2 active and shard_burst=2 (hourly=0) per tablet.
    // Tablet 12 holds 1 baseline series + 1 retried new series = 2/2 burst; any double-charge
    // immediately trips HTTP 429, and a 3rd series on tablet 12 proves the quota ceiling is live.
    let quotas = json!({
        "scopes": {
            (KEY): {
                "max_active_series": 32,
                "new_series_burst": 32,
                "max_new_series_per_hour": 0
            }
        }
    });
    let mut cluster = start_cluster_with_quotas(NAME, KEY, Some(quotas)).await;
    let gw = Arc::clone(cluster.gw.runtime());
    let prefix = format!("/r/{KEY}");
    let now = aligned_now_ms();
    write_rw1(&gw, &prefix, &[]).await;
    let snap = gw.refresh_snapshot().unwrap();
    let scope = snap
        .resolve_scope_id(&RouteKey::parse_user_key(KEY).unwrap())
        .unwrap();

    let mut keys: BTreeMap<TabletId, Vec<String>> = BTreeMap::new();
    let mut extra_t12 = Vec::new();
    for i in 0..40_000 {
        let key = format!("s{i}");
        let labels = [
            CanonicalLabel::new("__name__", "switch_probe").unwrap(),
            CanonicalLabel::new("k", key.as_str()).unwrap(),
        ];
        let packed = encode_canonical_label_bytes(&labels);
        let target = snap.route_write_target(scope, &packed, now).unwrap();
        let tid = target.tablet.tablet_id;
        let want = if tid == T { 1 } else { 2 };
        let slot = keys.entry(tid).or_default();
        if slot.len() < want {
            slot.push(key);
        } else if tid == T && extra_t12.len() < 2 {
            extra_t12.push(key);
        }
        if keys.len() == 16
            && keys
                .iter()
                .all(|(&id, v)| v.len() == if id == T { 1 } else { 2 })
            && extra_t12.len() == 2
        {
            break;
        }
    }
    assert_eq!(keys.len(), 16);
    assert_eq!(extra_t12.len(), 2);
    let retry_key = extra_t12[0].clone();
    let overflow_key = extra_t12[1].clone();

    // 15 non-target tablets get 2 baseline series and tablet 12 gets 1 (31 total), so adding
    // `retry_key` brings every tablet to weight 2 (32/32 cluster active & 2/2 tablet-12 burst)
    // and keeps tablet 12 a secondary-only replacement (3/1 -> 3/4, epoch 2).
    let labels: Vec<_> = keys
        .values()
        .flatten()
        .map(|k| [("__name__", "switch_probe"), ("k", k.as_str())])
        .collect();
    assert_eq!(labels.len(), 31);
    let baseline = [(now - 30_000, 100.0)];
    let series: Vec<SeriesSpec<'_>> = labels
        .iter()
        .map(|l| (l.as_slice(), baseline.as_slice()))
        .collect();
    write_rw1(&gw, &prefix, &series).await;

    let primary = Arc::clone(cluster.storage_nodes[2].runtime());
    let (_, p) = primary.product_node().unwrap();
    let p_writes = &primary.product().unwrap().writes;
    let before_reqs = p_writes.requests.load(Ordering::Relaxed);
    let before_wal_groups = p_writes.status()["primary_wal_groups"].as_u64().unwrap();

    wait_until(
        Instant::now() + Duration::from_secs(10),
        "r15 baseline heartbeats",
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

    // Exact same body bytes will be sent by the original epoch-1 write and the concurrent retry.
    let retry_body = encode_rw1(&[(
        &[("__name__", "switch_probe"), ("k", retry_key.as_str())],
        &[(now, 200.0)],
    )]);
    let t0 = Instant::now();
    let commit_pause = CommitPauseGuard::arm(NAME, [T]);
    let orig_task = tokio::spawn({
        let rt = gw.clone();
        let uri = format!("{prefix}/api/v1/write");
        let body = retry_body.clone();
        async move { send_req(rt, Method::POST, &uri, body, true).await }
    });
    commit_pause.wait_all_arrived(Duration::from_secs(5)).await;
    wait_until(
        t0 + Duration::from_secs(5),
        "r15 old secondary ahead of primary",
        || {
            let Some(leader) = cluster.leader() else {
                return false;
            };
            let wm = leader.watermarks_for_test();
            wm.get(&(GROUP, T, NodeId(1))) == Some(&2) && wm.get(&(GROUP, T, NodeId(3))) == Some(&1)
        },
    )
    .await;

    cluster.join_fourth_storage();
    let (_, n) = cluster.storage_nodes[3].runtime().product_node().unwrap();
    wait_until(
        t0 + Duration::from_secs(10),
        "r15 new secondary enrolled and backfilled through 1",
        || {
            let pool = n.pool.read();
            let ready = pool.tablet_coverage(T).is_ok_and(|c| {
                c.epoch == Epoch(2) && c.is_fully_caught_up() && c.committed_seq == TabletSeq(1)
            });
            ready
                && t0.elapsed() >= Duration::from_millis(4100)
                && p.leases.read().get(&T).is_some_and(|lease| {
                    lease
                        .check_before_read(Epoch(2), TabletSeq(1), None, primary.clock.as_ref())
                        .is_ok()
                })
        },
    )
    .await;

    // Arm repair pause before releasing the old epoch-1 write so background repair catches
    // tablet 12 immediately after the old write fails with 503.
    let repair_pause = RepairPauseGuard::arm(NAME, [T]);
    commit_pause.release();
    let (orig_status, orig_body) = orig_task.await.unwrap();
    assert_eq!(
        orig_status,
        StatusCode::SERVICE_UNAVAILABLE,
        "{orig_body:?}"
    );
    assert!(
        String::from_utf8_lossy(&orig_body).contains("fence changed"),
        "{orig_body:?}"
    );
    assert_eq!(p_writes.requests.load(Ordering::Relaxed), before_reqs + 1);
    let after_orig_wal_groups = p_writes.status()["primary_wal_groups"].as_u64().unwrap();
    assert_eq!(after_orig_wal_groups, before_wal_groups + 1);

    // Wait until background `repair_primary_prefix` has actually started, claimed tablet 12,
    // and verified contemporary route/fence/lease.
    repair_pause.wait_all_arrived(Duration::from_secs(10)).await;
    let t_repair_paused_ms = t0.elapsed().as_millis();
    assert!(
        p_writes.active_on(T),
        "repair_primary_prefix must hold ActiveTabletsGuard on tablet 12"
    );
    assert_eq!(p.fences.get(T).unwrap().committed_seq, TabletSeq(1));
    assert_eq!(n.fences.get(T).unwrap().committed_seq, TabletSeq(1));

    // Refresh gateway routing cache so the foreground retry targets the switched epoch-2 pair
    // directly while background `repair_primary_prefix` holds tablet 12.
    gw.control_plane.invalidate_routing_cache();
    let _ = gw.refresh_snapshot();

    // Send concurrent foreground same-tablet same-identity same-payload retry while repair holds T.
    let t_retry_sent_ms = t0.elapsed().as_millis();
    let retry_task = tokio::spawn({
        let rt = gw.clone();
        let uri = format!("{prefix}/api/v1/write");
        let body = retry_body.clone();
        async move { send_req(rt, Method::POST, &uri, body, true).await }
    });
    wait_until(
        Instant::now() + Duration::from_secs(5),
        "r15 foreground retry queued behind active repair_primary_prefix",
        || p_writes.queued_on(T),
    )
    .await;
    let t_retry_queued_ms = t0.elapsed().as_millis();
    assert!(
        !retry_task.is_finished(),
        "foreground retry must wait behind active repair_primary_prefix"
    );
    assert!(
        p_writes.active_on(T),
        "repair_primary_prefix must still own tablet 12 when foreground retry is queued"
    );
    assert_eq!(p.fences.get(T).unwrap().committed_seq, TabletSeq(1));

    let t_repair_released_ms = t0.elapsed().as_millis();
    assert!(t_repair_paused_ms <= t_retry_sent_ms);
    assert!(t_retry_sent_ms <= t_retry_queued_ms);
    assert!(t_retry_queued_ms <= t_repair_released_ms);
    repair_pause.release();

    let (retry_status, retry_resp) = retry_task.await.unwrap();
    assert_eq!(
        retry_status,
        StatusCode::NO_CONTENT,
        "concurrent same-identity retry must deduplicate to 204: {}",
        String::from_utf8_lossy(&retry_resp)
    );

    wait_until(
        Instant::now() + Duration::from_secs(20),
        "r15 dual coverage and donor retirement",
        || {
            let Some(leader) = cluster.leader() else {
                return false;
            };
            let cat = leader.catalog_snapshot_for_test();
            let t = &cat.tablets[&(GROUP.0, T.0)];
            t.is_dual_covered() && t.retained_donors.is_empty() && cat.expansion.is_none()
        },
    )
    .await;

    // Foreground deduplicated retry must not append a new WAL batch on the primary.
    let final_wal_groups = p_writes.status()["primary_wal_groups"].as_u64().unwrap();
    assert_eq!(
        final_wal_groups, after_orig_wal_groups,
        "deduplicated foreground retry must not append another WAL group"
    );
    assert!(
        p_writes.requests.load(Ordering::Relaxed) >= before_reqs + 2,
        "expected original write plus concurrent foreground retry on primary"
    );

    // Dual-disk watermarks, lineage, and exact row count (no duplicate, no seq 3).
    for member in [p, n] {
        let pool = member.pool.read();
        let f = pool.tablet_fence_state(T).unwrap();
        assert_eq!((f.durable_seq.0, f.committed_seq.0), (2, 2));
        assert_eq!(f.lineage.epoch_of(TabletSeq(2)), Some(Epoch(1)));
        let view = pool
            .open_read_view(T, scope, ReadWatermark::new(Epoch(2), TabletSeq(2)))
            .unwrap();
        let defs = view.visible_series();
        assert_eq!(
            defs.len(),
            2,
            "expected baseline + retry_key series on tablet 12"
        );
        let mut by_origin = Vec::new();
        for def in defs {
            let rows = view
                .query_series_samples(
                    def.series_id,
                    TimeRange::inclusive(now - 30_000, now).unwrap(),
                )
                .unwrap();
            assert_eq!(rows.len(), 1, "each series must have exactly one sample");
            by_origin.push((
                rows[0].origin.epoch,
                rows[0].origin.tablet_seq,
                rows[0].value.clone(),
            ));
        }
        by_origin.sort_by_key(|&(e, s, _)| (e, s));
        assert_eq!(
            by_origin,
            vec![
                (1, 1, super::SampleValue::Float(100.0)),
                (1, 2, super::SampleValue::Float(200.0)),
            ]
        );
    }
    assert!(p
        .pool
        .read()
        .pending_primary_replication(T, Epoch(2))
        .unwrap()
        .is_empty());

    // Quota verification: exact 32 active & 32 new_series_in_window (no double-charge),
    // and a 3rd new series on tablet 12 must trip HTTP 429 (proving the 32/32 active & 2/2 burst
    // ceiling is live).
    let (card_st, card_body) = send_req(
        Arc::clone(&gw),
        Method::GET,
        &format!("{prefix}/api/v1/status/cardinality?window=5m"),
        Bytes::new(),
        false,
    )
    .await;
    assert_eq!(
        card_st,
        StatusCode::OK,
        "{}",
        String::from_utf8_lossy(&card_body)
    );
    let card_doc: Value = serde_json::from_slice(&card_body).unwrap();
    assert_eq!(
        card_doc["data"]["totals"]["active_series"], 32,
        "{card_doc}"
    );
    assert_eq!(
        card_doc["data"]["totals"]["new_series_in_window"], 32,
        "{card_doc}"
    );

    let overflow_body = encode_rw1(&[(
        &[("__name__", "switch_probe"), ("k", overflow_key.as_str())],
        &[(now, 300.0)],
    )]);
    let (ov_st, ov_body) = send_req(
        Arc::clone(&gw),
        Method::POST,
        &format!("{prefix}/api/v1/write"),
        overflow_body,
        true,
    )
    .await;
    assert_eq!(
        ov_st,
        StatusCode::TOO_MANY_REQUESTS,
        "3rd new series on tablet 12 must hit quota ceiling 32/32 (burst 2/2): {}",
        String::from_utf8_lossy(&ov_body)
    );
    let ov_text = String::from_utf8_lossy(&ov_body);
    assert!(
        ov_text.contains("active_series") || ov_text.contains("new_series_rate"),
        "{ov_text}"
    );
    for member in [p, n] {
        let pool = member.pool.read();
        let f = pool.tablet_fence_state(T).unwrap();
        assert_eq!((f.durable_seq.0, f.committed_seq.0), (2, 2));
    }

    // Point-by-point PromQL readback: 31 baseline points == 100.0, retry_key == 200.0, overflow absent.
    let doc = query_instant(&gw, &prefix, "switch_probe", now - 30_000).await;
    let mut expected: BTreeSet<_> = keys.values().flatten().map(String::as_str).collect();
    assert_eq!(expected.len(), 31);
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
    let retry_expr = format!("switch_probe{{k=\"{retry_key}\"}}");
    let retry_doc = query_instant(&gw, &prefix, &retry_expr, now).await;
    assert_eq!(single_scalar_result(&retry_doc, &retry_expr), 200.0);
    let ov_expr = format!("switch_probe{{k=\"{overflow_key}\"}}");
    let ov_doc = query_instant(&gw, &prefix, &ov_expr, now).await;
    assert!(
        ov_doc["data"]["result"].as_array().unwrap().is_empty(),
        "{ov_doc}"
    );

    eprintln!(
        "r15_proof repair_paused_ms={t_repair_paused_ms} retry_sent_ms={t_retry_sent_ms} retry_queued_ms={t_retry_queued_ms} repair_released_ms={t_repair_released_ms} orig_http=503 retry_http=204 overflow_http=429 wal_groups={before_wal_groups}->{final_wal_groups} active=32 new_in_window=32 both_disks=2/2"
    );
    cluster.close().await;
}

fn r16_catalog_ready(
    cat: &CpReplicatedCatalog,
    target: (u32, u64),
    expected_nodes: &BTreeMap<u64, bool>,
) -> bool {
    let t = &cat.tablets[&target];
    t.is_dual_covered()
        && t.retained_donors.is_empty()
        && cat.expansion.is_none()
        && cat.tablets.len() == 16
        && &cat.storage_nodes == expected_nodes
}

// Raft can retire a donor before its local Remove is published. V2 captures the entire pool.
fn r16_check_replicas(
    cat: &CpReplicatedCatalog,
    mut local: BTreeMap<(u64, u64), TabletFenceState>,
) -> Result<(), String> {
    use hourwing_tablet_contract::ScopeGroupId;

    for id in 1..=16 {
        let t = &cat.tablets[&(ScopeGroupId::SHARED.0, id)];
        if !t.is_dual_covered()
            || !t.retained_donors.is_empty()
            || t.active_migration.is_some()
            || t.allocated_epoch != t.epoch
        {
            return Err(format!("unsettled tablet {id}: {t:?}"));
        }
        let mut check = |node, role| {
            let f = local
                .remove(&(node, id))
                .ok_or_else(|| format!("missing {role:?} for tablet {id} on node-{node}"))?;
            if f.role != role
                || f.installed_epoch.0 != t.epoch
                || f.fenced_epoch.0 != t.epoch
                || f.durable_seq != f.committed_seq
                || f.committed_seq.0 < t.committed_seq
                || f.checkpoint_cut_seq > f.committed_seq
            {
                return Err(format!(
                    "expected {role:?} on node-{node} at epoch {} through {}, got {f:?}",
                    t.epoch, t.committed_seq
                ));
            }
            Ok(f.committed_seq)
        };
        let primary = check(t.primary, TabletRole::Primary)?;
        let secondary = check(t.secondary.unwrap(), TabletRole::Secondary)?;
        if primary != secondary {
            return Err(format!(
                "tablet {id} primary {primary:?}, secondary {secondary:?}"
            ));
        }
    }
    if !local.is_empty() {
        for (&(_, id), f) in &local {
            assert!(
                (1..=16).contains(&id) && f.role == TabletRole::RetainedSource,
                "unexpected replicas: {local:?}"
            );
        }
        return Err(format!("waiting for local reclamation: {local:?}"));
    }
    Ok(())
}

#[test]
fn r16_backup_waits_for_local_reclamation_after_donor_retirement() {
    use crate::control_plane::{
        CpMigrationPhase, CpMigrationRecord, CpRetainedDonor, CpTabletRecord, StorageExpansion,
    };
    use hourwing_tablet_contract::{Epoch, TabletSeq};

    // Observed v45 placement: 1-4 handed off to node 4, 12/14/15/16 replaced their secondary.
    let mut cat = CpReplicatedCatalog {
        catalog_version: 45,
        storage_nodes: (1..=4).map(|n| (n, true)).collect(),
        ..Default::default()
    };
    let mut local = BTreeMap::new();
    for spec in crate::runtime::build_uniform_shared_specs(3, 16).unwrap() {
        let id = spec.tablet_id.0;
        let old_secondary = spec.secondary.unwrap().0;
        let (primary, secondary, epoch) = match id {
            1..=4 => (4, spec.primary.0, 3),
            12 | 14..=16 => (spec.primary.0, 4, 2),
            _ => (spec.primary.0, old_secondary, 1),
        };
        let seq = if id == 12 { 2 } else { 1 };
        let committed_seq = if epoch == 1 { 0 } else { seq };
        let t = CpTabletRecord {
            scope_group: spec.scope_group.0,
            tablet_id: id,
            slot_start: spec.slot_range.start,
            slot_end_inclusive: spec.slot_range.end_inclusive,
            epoch,
            allocated_epoch: epoch,
            backfill_started: false,
            primary,
            secondary: Some(secondary),
            primary_caught_up: true,
            secondary_caught_up: true,
            primary_verified_seq: Some(committed_seq),
            secondary_verified_seq: Some(committed_seq),
            committed_seq,
            primary_pending_time_ranges: vec![],
            secondary_backfill_cut_seq: 0,
            secondary_pending_time_ranges: vec![],
            backfill_donor_node: (epoch > 1).then_some(primary),
            covered_time_bounds: None,
            retained_donors: BTreeMap::new(),
            active_migration: None,
        };
        cat.tablets.insert((spec.scope_group.0, id), t);
        let copy = |node, role, installed| {
            let mut f =
                TabletFenceState::new(spec.tablet_id, spec.slot_range, Epoch(installed), role)
                    .unwrap();
            f.fenced_epoch = Epoch(epoch);
            f.committed_seq = TabletSeq(seq);
            f.durable_seq = f.committed_seq;
            f.checkpoint_cut_seq = TabletSeq(if node == 3 && matches!(id, 8 | 9) {
                0
            } else {
                1
            });
            f
        };
        local.insert((primary, id), copy(primary, TabletRole::Primary, epoch));
        local.insert(
            (secondary, id),
            copy(secondary, TabletRole::Secondary, epoch),
        );
        if epoch == 3 {
            local.insert(
                (old_secondary, id),
                copy(old_secondary, TabletRole::RetainedSource, 1),
            );
        }
    }

    let t = &cat.tablets[&(0, 12)];
    assert!(t.is_dual_covered() && t.retained_donors.is_empty() && cat.expansion.is_none());
    assert_eq!(local.len(), 36);
    assert!(r16_check_replicas(&cat, local.clone())
        .unwrap_err()
        .contains("RetainedSource"));
    for key in [(2, 1), (3, 2), (2, 4)] {
        assert_eq!(local.remove(&key).unwrap().role, TabletRole::RetainedSource);
    }
    assert!(r16_check_replicas(&cat, local.clone()).is_err());
    // Removing an active copy instead leaves 32 entries with the wrong roles.
    let mut missing_primary = local.clone();
    missing_primary.remove(&(4, 3)).unwrap();
    assert_eq!(missing_primary.len(), 32);
    assert!(r16_check_replicas(&cat, missing_primary).is_err());
    assert_eq!(
        local.remove(&(1, 3)).unwrap().role,
        TabletRole::RetainedSource
    );
    r16_check_replicas(&cat, local.clone()).unwrap();

    // Both checkpoints are still 1. Keep the pair equal and only violate the catalog floor.
    let mut behind = local.clone();
    for node in [3, 4] {
        let f = behind.get_mut(&(node, 12)).unwrap();
        f.committed_seq = TabletSeq(1);
        f.durable_seq = f.committed_seq;
    }
    assert!(r16_check_replicas(&cat, behind)
        .is_err_and(|e| e.starts_with("expected Primary on node-3 at epoch 2 through 2,")));

    for f in local.values_mut() {
        f.checkpoint_cut_seq = f.committed_seq;
    }
    r16_check_replicas(&cat, local.clone()).unwrap();

    let ready = |c: &CpReplicatedCatalog| r16_catalog_ready(c, (0, 12), &cat.storage_nodes);
    assert!(ready(&cat));
    let mut changed = cat.clone();
    changed.expansion = Some(StorageExpansion {
        node: 4,
        primaries: BTreeSet::from([1, 2, 3, 4]),
        secondaries: BTreeSet::from([12, 14, 15, 16]),
    });
    assert!(!ready(&changed));
    let mut changed = cat.clone();
    changed.storage_nodes.insert(4, false);
    assert!(!ready(&changed));
    let mut changed = cat.clone();
    changed.tablets.remove(&(0, 16)).unwrap();
    assert!(!ready(&changed));

    // Tablet 12 remains ready while an unrelated tablet fails one catalog check.
    let unsettled = |edit: fn(&mut CpTabletRecord)| {
        let mut changed = cat.clone();
        edit(changed.tablets.get_mut(&(0, 3)).unwrap());
        r16_check_replicas(&changed, local.clone())
            .is_err_and(|e| e.starts_with("unsettled tablet 3:"))
    };
    assert!(unsettled(|t| t.secondary_verified_seq = Some(0)));
    assert!(unsettled(|t| t.allocated_epoch += 1));
    assert!(unsettled(|t| {
        t.retained_donors.insert(
            1,
            CpRetainedDonor {
                node_id: 1,
                max_donatable_seq: 1,
                covered_time_bounds: None,
                is_migration_source: false,
                from_seq: 1,
            },
        );
    }));
    assert!(unsettled(|t| {
        t.active_migration = Some(CpMigrationRecord {
            source_node: 3,
            target_node: 1,
            companion_node: 4,
            migrating_primary: false,
            start_epoch: t.epoch,
            phase: CpMigrationPhase::LearnerCatchingUp {
                snapshot_cut_seq: 1,
            },
        });
    }));

    // Change only one field of the captured primary, even for malformed fence states.
    let bad_primary = |edit: fn(&mut TabletFenceState)| {
        let mut copies = local.clone();
        edit(copies.get_mut(&(4, 3)).unwrap());
        r16_check_replicas(&cat, copies)
            .is_err_and(|e| e.starts_with("expected Primary on node-4 at epoch 3 through 1,"))
    };
    assert!(bad_primary(|f| f.role = TabletRole::Secondary));
    assert!(bad_primary(|f| f.installed_epoch = Epoch(2)));
    assert!(bad_primary(|f| f.fenced_epoch = Epoch(4)));
    assert!(bad_primary(|f| f.durable_seq = TabletSeq(2)));
    assert!(bad_primary(|f| f.checkpoint_cut_seq = TabletSeq(2)));

    let mut skew = local.clone();
    let secondary = skew.get_mut(&(3, 3)).unwrap();
    secondary.committed_seq = TabletSeq(2);
    secondary.durable_seq = secondary.committed_seq;
    assert!(r16_check_replicas(&cat, skew).is_err_and(|e| e.starts_with("tablet 3 primary ")));

    // A third active copy must trigger the unexpected-replica assertion.
    local.insert((1, 3), local[&(3, 3)].clone());
    let panic = std::panic::catch_unwind(|| r16_check_replicas(&cat, local)).unwrap_err();
    assert!(panic
        .downcast_ref::<String>()
        .is_some_and(|e| e.starts_with("unexpected replicas:")));
}

/// R1.6: On the normal product path, a real V2 backup cut requested while `repair_primary_prefix`
/// is actively running during secondary replacement is refused before publication (expansion /
/// retained donor / unverified primary guard), leaves zero `backups-v2/<cut_id>` artifacts and
/// zero leaked freeze, and once repair converges a real V2 cut succeeds with consistent cut point
/// `K`, verified read-only `backup-inspect` across all 4 nodes, and intact PromQL readback.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn r16_v2_backup_refused_during_active_prefix_repair_and_succeeds_after_convergence() {
    use crate::backup_inspect::inspect_backup_node_dir;
    use hourwing_tablet_contract::{Epoch, ScopeGroupId, TabletSeq};

    const NAME: &str = "r16-v2-backup-overlap";
    const KEY: &str = "r16-backup";
    const GROUP: ScopeGroupId = ScopeGroupId::SHARED;
    const T: TabletId = TabletId(12);
    const DENIED_CUT: &str = "r16-during-repair";
    const VALID_CUT: &str = "r16-after-repair";

    let mut cluster = start_cluster(NAME, KEY).await;
    let gw = Arc::clone(cluster.gw.runtime());
    let prefix = format!("/r/{KEY}");
    let now = aligned_now_ms();
    write_rw1(&gw, &prefix, &[]).await;
    let snap = gw.refresh_snapshot().unwrap();
    let scope = snap
        .resolve_scope_id(&RouteKey::parse_user_key(KEY).unwrap())
        .unwrap();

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
    let p_writes = &primary.product().unwrap().writes;
    let before_reqs = p_writes.requests.load(Ordering::Relaxed);

    wait_until(
        Instant::now() + Duration::from_secs(10),
        "r16 baseline heartbeats",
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
    let t0 = Instant::now();
    let commit_pause = CommitPauseGuard::arm(NAME, [T]);
    let orig_task = tokio::spawn({
        let rt = gw.clone();
        let uri = format!("{prefix}/api/v1/write");
        async move { send_req(rt, Method::POST, &uri, body, true).await }
    });
    commit_pause.wait_all_arrived(Duration::from_secs(5)).await;
    wait_until(
        t0 + Duration::from_secs(5),
        "r16 old secondary ahead of primary",
        || {
            let Some(leader) = cluster.leader() else {
                return false;
            };
            let wm = leader.watermarks_for_test();
            wm.get(&(GROUP, T, NodeId(1))) == Some(&2) && wm.get(&(GROUP, T, NodeId(3))) == Some(&1)
        },
    )
    .await;

    cluster.join_fourth_storage();
    let (_, n) = cluster.storage_nodes[3].runtime().product_node().unwrap();
    wait_until(
        t0 + Duration::from_secs(10),
        "r16 new secondary enrolled and backfilled through 1",
        || {
            let pool = n.pool.read();
            let ready = pool.tablet_coverage(T).is_ok_and(|c| {
                c.epoch == Epoch(2) && c.is_fully_caught_up() && c.committed_seq == TabletSeq(1)
            });
            ready
                && t0.elapsed() >= Duration::from_millis(4100)
                && p.leases.read().get(&T).is_some_and(|lease| {
                    lease
                        .check_before_read(Epoch(2), TabletSeq(1), None, primary.clock.as_ref())
                        .is_ok()
                })
        },
    )
    .await;

    let repair_pause = RepairPauseGuard::arm(NAME, [T]);
    commit_pause.release();
    let (orig_status, orig_body) = orig_task.await.unwrap();
    assert_eq!(
        orig_status,
        StatusCode::SERVICE_UNAVAILABLE,
        "{orig_body:?}"
    );
    assert_eq!(p_writes.requests.load(Ordering::Relaxed), before_reqs + 1);

    // Wait until background `repair_primary_prefix` is actively running on tablet 12.
    repair_pause.wait_all_arrived(Duration::from_secs(10)).await;
    let t_repair_paused_ms = t0.elapsed().as_millis();
    assert!(p_writes.active_on(T));
    let during_cat = cluster.leader().unwrap().catalog_snapshot_for_test();
    assert!(during_cat.expansion.is_some());
    assert!(during_cat.tablets[&(GROUP.0, T.0)]
        .retained_donors
        .contains_key(&1));

    // Issue a real V2 backup cut request through the gateway while prefix repair is active.
    let t_cut_sent_ms = t0.elapsed().as_millis();
    let denied_payload = Bytes::from(
        json!({"cut_id": DENIED_CUT, "wait_ms": 5000})
            .to_string()
            .into_bytes(),
    );
    let (denied_st, denied_body) = send_req(
        Arc::clone(&gw),
        Method::POST,
        "/api/v1/cluster/backup/v2/cut",
        denied_payload,
        false,
    )
    .await;
    let t_cut_refused_ms = t0.elapsed().as_millis();
    let denied_text = String::from_utf8_lossy(&denied_body).into_owned();
    assert_eq!(
        denied_st,
        StatusCode::SERVICE_UNAVAILABLE,
        "V2 backup cut must be refused during active repair/expansion: {denied_text}"
    );
    assert!(
        denied_text.contains("expansion/rebalance")
            || denied_text.contains("retained_donors")
            || denied_text.contains("not verified"),
        "unexpected V2 refusal reason: {denied_text}"
    );

    // Zero published snapshot artifacts on any storage node, and repair remains intact.
    for id in 1u64..=4 {
        let cut_dir = cluster
            .temp
            .path()
            .join(format!("node-{id}"))
            .join("backups-v2")
            .join(DENIED_CUT);
        assert!(
            !cut_dir.exists(),
            "refused V2 cut must not publish {}",
            cut_dir.display()
        );
    }
    assert!(
        p_writes.active_on(T),
        "refused V2 cut must not disrupt active repair_primary_prefix"
    );

    let t_repair_released_ms = t0.elapsed().as_millis();
    assert!(t_repair_paused_ms <= t_cut_sent_ms);
    assert!(t_cut_sent_ms <= t_cut_refused_ms);
    assert!(t_cut_refused_ms <= t_repair_released_ms);
    repair_pause.release();

    let recovery_deadline = Instant::now() + Duration::from_secs(35);
    let expected_nodes: BTreeMap<u64, bool> = (1..=4).map(|n| (n, true)).collect();
    let last_mismatch = std::cell::RefCell::new(String::new());
    wait_until(
        recovery_deadline,
        "r16 dual coverage, donor retirement, expansion completion and local reclamation",
        || {
            let Some(leader) = cluster.leader() else {
                return false;
            };
            let term = leader.current_term();
            let cat = leader.catalog_snapshot_for_test();
            if !r16_catalog_ready(&cat, (GROUP.0, T.0), &expected_nodes) {
                return false;
            }
            let mut local = BTreeMap::new();
            assert_eq!(cluster.storage_nodes.len(), 4);
            for (expected, node) in (1..=4).zip(&cluster.storage_nodes) {
                if node.voter_for_test().catalog_snapshot_for_test() != cat {
                    return false;
                }
                let (id, storage) = node.runtime().product_node().unwrap();
                assert_eq!(id.0, expected);
                let Some(pool) = storage.pool.try_read() else {
                    return false;
                };
                for (group, f) in pool.tablet_fences() {
                    assert_eq!(group, GROUP);
                    let key = (id.0, f.tablet_id.0);
                    assert!(
                        local.insert(key, f.clone_without_slot_maxima()).is_none(),
                        "duplicate replica {key:?}"
                    );
                }
            }
            if leader.catalog_snapshot_for_test() != cat
                || !leader.is_raft_leader()
                || leader.current_term() != term
            {
                return false;
            }
            if let Err(error) = r16_check_replicas(&cat, local) {
                let mut previous = last_mismatch.borrow_mut();
                if *previous != error {
                    eprintln!("R16 catalog {}: {error}", cat.catalog_version);
                    *previous = error;
                }
                return false;
            }
            Instant::now() < recovery_deadline
        },
    )
    .await;
    let replicas_ready_ms = t0.elapsed().as_millis();
    assert_eq!(
        p_writes.requests.load(Ordering::Relaxed),
        before_reqs + 1,
        "recovery must complete without any later foreground write"
    );

    // Once converged, a real V2 backup cut must succeed and match offline read-only inspection.
    let valid_payload = Bytes::from(
        json!({"cut_id": VALID_CUT, "wait_ms": 15000})
            .to_string()
            .into_bytes(),
    );
    let (cut_st, cut_body) = send_req(
        Arc::clone(&gw),
        Method::POST,
        "/api/v1/cluster/backup/v2/cut",
        valid_payload,
        false,
    )
    .await;
    eprintln!(
        "r16_replicas_ready_ms={replicas_ready_ms} post_cut_response_ms={}",
        t0.elapsed().as_millis()
    );
    assert_eq!(
        cut_st,
        StatusCode::OK,
        "post-recovery V2 cut failed: {}",
        String::from_utf8_lossy(&cut_body)
    );
    let mut cut_doc: Value = serde_json::from_slice(&cut_body).unwrap();
    if cut_doc["data"]["state"] == "pending" {
        let attempt = cut_doc["data"]["attempt"].as_str().unwrap().to_owned();
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            let (st, b) = send_req(
                Arc::clone(&gw),
                Method::GET,
                &format!("/api/v1/cluster/backup/v2/status?attempt={attempt}"),
                Bytes::new(),
                false,
            )
            .await;
            assert_eq!(st, StatusCode::OK, "{}", String::from_utf8_lossy(&b));
            cut_doc = serde_json::from_slice(&b).unwrap();
            if cut_doc["data"]["state"] != "pending" {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "timed out polling V2 backup status"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    assert_eq!(cut_doc["data"]["state"], "complete", "{cut_doc}");
    let receipt = &cut_doc["data"]["receipt"];
    assert_eq!(
        receipt["cut_point"]["active_node_ids"],
        json!([1, 2, 3, 4]),
        "{receipt}"
    );
    let receipt_cut_sha = receipt["cut_point_sha256"].as_str().unwrap();
    let receipt_tablets_sha = receipt["expected_tablets_sha256"].as_str().unwrap();

    for id in 1u64..=4 {
        let snap_dir = cluster
            .temp
            .path()
            .join(format!("node-{id}"))
            .join("backups-v2")
            .join(VALID_CUT);
        assert!(
            snap_dir.join("complete.json").is_file(),
            "missing complete.json on node-{id}"
        );
        let inspected = inspect_backup_node_dir(&snap_dir.join("payload"))
            .unwrap_or_else(|e| panic!("backup-inspect failed on node-{id}: {e}"));
        assert_eq!(inspected.node_id, id);
        assert_eq!(inspected.cut_point_sha256, receipt_cut_sha);
        assert_eq!(inspected.expected_tablets_sha256, receipt_tablets_sha);
        if id == 3 || id == 4 {
            let t12 = inspected
                .actual_tablets
                .iter()
                .find(|t| t.tablet_id == T.0)
                .unwrap_or_else(|| panic!("tablet 12 missing in node-{id} archive"));
            assert_eq!((t12.epoch, t12.durable_seq, t12.committed_seq), (2, 2, 2));
            assert_eq!(t12.role, if id == 3 { "primary" } else { "secondary" });
        }
    }

    // Confirm post-backup PromQL readback across all 16 baseline series and tablet 12 seq 2.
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
    let t12_doc = query_instant(&gw, &prefix, &expr, now).await;
    assert_eq!(single_scalar_result(&t12_doc, &expr), 200.0);
    assert_eq!(p_writes.requests.load(Ordering::Relaxed), before_reqs + 1);

    eprintln!(
        "r16_proof repair_paused_ms={t_repair_paused_ms} cut_sent_ms={t_cut_sent_ms} cut_refused_ms={t_cut_refused_ms} repair_released_ms={t_repair_released_ms} refused_http=503 post_cut_state=complete nodes_inspected=4/4 cut_sha_prefix={} t12_archived=2/2 promql=100,200 later_writes=0",
        &receipt_cut_sha[..16]
    );
    cluster.close().await;
}
