// SPDX-License-Identifier: Apache-2.0
//! T1: Independent end-to-end differential tests comparing distributed storage pushdown
//! (`READ_PARTIAL_RATE` -> `storage_rate_queries` / `storage_window_queries`) against the
//! full PromQL `Evaluator` fallback path (`fallback_queries_executed`), explicitly bypassing
//! center-side `execute_tablet_partial` pushdown via `label_replace(...)` (which triggers
//! `FallbackReason::LabelTransform` in `analyze_pushdown` and `None` in `HistogramSplit::find`
//! while leaving labels, float bit patterns including `-0`/`NaN`, and annotations untouched).

use bytes::Bytes;
use hourwing_cluster::http_server::handle_http_request;
use hourwing_cluster::product::{
    create_peer_certificates, GatewayNode, ProductNode, ProductOpenOptions,
};
use hourwing_cluster::runtime::{ClusterRuntime, ClusterRuntimeConfig};
use hourwing_cluster::NodeRole;
use hourwing_promql::STALE_NAN;
use hourwing_remote::{encode_series, snappy_compress, Sample};
use http_body_util::{BodyExt, Full};
use hyper::{Method, Request, StatusCode};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::net::{SocketAddr, TcpListener};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

type SeriesSpec<'a> = (&'a [(&'a str, &'a str)], &'a [(i64, f64)]);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StoragePushdownCounter {
    Rate,
    Window,
}

#[derive(Clone, Copy, Debug)]
struct RangeWindow {
    start_ms: i64,
    end_ms: i64,
    step_secs: u64,
}

type ServeTask = tokio::task::JoinHandle<Result<(), String>>;

async fn assert_tasks_alive(tasks: &mut BTreeMap<String, ServeTask>, context: &str) {
    let finished: Vec<String> = tasks
        .iter()
        .filter_map(|(name, task)| task.is_finished().then_some(name.clone()))
        .collect();
    if let Some(name) = finished.into_iter().next() {
        let task = tasks.remove(&name).expect("finished serve task");
        let outcome = task.await;
        panic!("{context}: {name} serve task exited unexpectedly: {outcome:?}");
    }
}

async fn wait_for_http_healthy(addr: SocketAddr, label: &str, task: &mut ServeTask) {
    let deadline = Instant::now() + Duration::from_secs(20);
    let request = b"GET /-/healthy HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
    loop {
        if task.is_finished() {
            let outcome = task.await;
            panic!("{label} serve task exited before binding {addr}: {outcome:?}");
        }
        let probe = async {
            let mut stream = tokio::time::timeout(Duration::from_secs(1), TcpStream::connect(addr))
                .await
                .map_err(|_| "connect timeout".to_owned())?
                .map_err(|e| e.to_string())?;
            tokio::time::timeout(Duration::from_secs(2), async {
                stream.write_all(request).await?;
                stream.flush().await
            })
            .await
            .map_err(|_| "write timeout".to_owned())?
            .map_err(|e| e.to_string())?;
            let mut raw = Vec::new();
            tokio::time::timeout(Duration::from_secs(2), stream.read_to_end(&mut raw))
                .await
                .map_err(|_| "read timeout".to_owned())?
                .map_err(|e| e.to_string())?;
            let status = std::str::from_utf8(&raw)
                .ok()
                .and_then(|s| s.split_whitespace().nth(1))
                .and_then(|s| s.parse::<u16>().ok());
            match status {
                Some(200) => Ok(()),
                Some(code) => Err(format!("HTTP {code}")),
                None => Err("invalid HTTP response".to_owned()),
            }
        }
        .await;
        let last_err = match probe {
            Ok(()) => return,
            Err(err) => err,
        };
        if task.is_finished() {
            let outcome = task.await;
            panic!("{label} serve task exited while waiting for {addr}: {outcome:?}");
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {label} /-/healthy on {addr}: {last_err}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

/// Whole-second epoch timestamp in milliseconds so PromQL `time=` seconds are exact.
fn aligned_now_ms() -> i64 {
    let ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("wall clock")
        .as_millis() as i64;
    (ms / 1000) * 1000
}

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

async fn query_range(
    runtime: &Arc<ClusterRuntime>,
    route_prefix: &str,
    expr: &str,
    start_ms: i64,
    end_ms: i64,
    step_secs: u64,
) -> Value {
    let start_sec = (start_ms / 1000).to_string();
    let end_sec = (end_ms / 1000).to_string();
    let step = format!("{step_secs}s");
    let qs = form_urlencoded::Serializer::new(String::new())
        .append_pair("query", expr)
        .append_pair("start", &start_sec)
        .append_pair("end", &end_sec)
        .append_pair("step", &step)
        .finish();
    let uri = format!("{route_prefix}/api/v1/query_range?{qs}");
    let (status, body) =
        send_req(Arc::clone(runtime), Method::GET, &uri, Bytes::new(), false).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "range query `{expr}` failed ({status}): {}",
        String::from_utf8_lossy(&body)
    );
    serde_json::from_slice(&body).expect("range query JSON")
}

/// Wraps `expr` in a no-op `label_replace` whose source label never exists and whose regex `.+`
/// never matches `""`. This guarantees:
/// 1. `HistogramSplit::find` returns `None`;
/// 2. `analyze_pushdown` returns `Fallback(FallbackReason::LabelTransform)` so BOTH storage
///    pushdown (`try_product_partials`) and center-side `execute_tablet_partial` are bypassed;
/// 3. The full `Evaluator` runs directly (`fallback_queries_executed += 1`) without altering
///    labels, float bit patterns (including `-0.0` / `NaN`), or warnings/infos.
fn force_full_evaluator_expr(expr: &str) -> String {
    format!(r#"label_replace(({expr}), "__hw_force_raw__", "", "__hw_never_present__", ".+")"#)
}

fn parse_annotations(doc: &Value, field: &str) -> Vec<String> {
    doc.get(field)
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .map(|v| v.as_str().expect("annotation string").to_owned())
                .collect()
        })
        .unwrap_or_default()
}

fn extract_series_points(doc: &Value) -> BTreeMap<BTreeMap<String, String>, Vec<(f64, String)>> {
    let result_type = doc["data"]["resultType"].as_str().expect("data.resultType");
    let rows = doc["data"]["result"].as_array().expect("data.result array");
    let mut out = BTreeMap::new();
    for row in rows {
        let mut labels = BTreeMap::new();
        for (k, v) in row["metric"].as_object().expect("metric object") {
            labels.insert(k.clone(), v.as_str().expect("label value").to_owned());
        }
        let points = match result_type {
            "vector" => {
                let pair = row["value"].as_array().expect("vector value pair");
                vec![(
                    pair[0].as_f64().expect("ts"),
                    pair[1].as_str().expect("val string").to_owned(),
                )]
            }
            "matrix" => row["values"]
                .as_array()
                .expect("matrix values array")
                .iter()
                .map(|pair| {
                    let p = pair.as_array().expect("matrix pair");
                    (
                        p[0].as_f64().expect("ts"),
                        p[1].as_str().expect("val string").to_owned(),
                    )
                })
                .collect(),
            other => panic!("unexpected resultType {other}"),
        };
        let prev = out.insert(labels, points);
        assert!(prev.is_none(), "duplicate label set in PromQL result");
    }
    out
}

fn assert_promql_responses_equivalent(
    case: &str,
    pushed: &Value,
    raw: &Value,
    zero_sign_diffs: &mut Vec<String>,
) {
    assert_eq!(
        pushed["status"].as_str(),
        Some("success"),
        "{case}: pushed status"
    );
    assert_eq!(
        raw["status"].as_str(),
        Some("success"),
        "{case}: raw status"
    );
    assert_eq!(
        pushed["data"]["resultType"], raw["data"]["resultType"],
        "{case}: resultType mismatch"
    );

    assert_eq!(
        parse_annotations(pushed, "warnings"),
        parse_annotations(raw, "warnings"),
        "{case}: warnings mismatch"
    );
    assert_eq!(
        parse_annotations(pushed, "infos"),
        parse_annotations(raw, "infos"),
        "{case}: infos mismatch"
    );

    let pushed_map = extract_series_points(pushed);
    let raw_map = extract_series_points(raw);
    assert_eq!(
        pushed_map.keys().collect::<Vec<_>>(),
        raw_map.keys().collect::<Vec<_>>(),
        "{case}: label sets mismatch (pushed={pushed_map:?}, raw={raw_map:?})"
    );

    for (labels, pushed_pts) in &pushed_map {
        let raw_pts = &raw_map[labels];
        assert_eq!(
            pushed_pts.len(),
            raw_pts.len(),
            "{case} {labels:?}: point count mismatch"
        );
        for ((ts_a, str_a), (ts_b, str_b)) in pushed_pts.iter().zip(raw_pts.iter()) {
            assert!(
                (ts_a - ts_b).abs() < 1e-9,
                "{case} {labels:?}: timestamp mismatch {ts_a} vs {ts_b}"
            );
            let val_a: f64 = str_a
                .parse()
                .unwrap_or_else(|e| panic!("{case}: parse pushed `{str_a}`: {e}"));
            let val_b: f64 = str_b
                .parse()
                .unwrap_or_else(|e| panic!("{case}: parse raw `{str_b}`: {e}"));
            if val_a.is_nan() || val_b.is_nan() {
                assert!(
                    val_a.is_nan() && val_b.is_nan(),
                    "{case} {labels:?}: NaN mismatch pushed={str_a} raw={str_b}"
                );
            } else if val_a == 0.0 && val_b == 0.0 {
                if val_a.is_sign_negative() != val_b.is_sign_negative() {
                    zero_sign_diffs.push(format!(
                        "{case} labels={labels:?} ts={ts_a}: pushed={str_a} raw={str_b}"
                    ));
                }
            } else {
                let tol = 1e-12 * val_a.abs().max(val_b.abs()).max(1.0);
                assert!(
                    (val_a - val_b).abs() <= tol,
                    "{case} {labels:?} ts={ts_a}: value mismatch pushed={val_a} ({str_a}) vs raw={val_b} ({str_b})"
                );
            }
        }
    }
}

async fn assert_storage_pushdown_instant_parity(
    runtime: &Arc<ClusterRuntime>,
    route_prefix: &str,
    case: &str,
    expr: &str,
    ts_ms: i64,
    expected_counter: StoragePushdownCounter,
    zero_sign_diffs: &mut Vec<String>,
) -> Value {
    let before = runtime.metrics_snapshot();
    let pushed = query_instant(runtime, route_prefix, expr, ts_ms).await;
    let after_pushed = runtime.metrics_snapshot();

    match expected_counter {
        StoragePushdownCounter::Rate => {
            assert_eq!(
                after_pushed.storage_rate_queries,
                before.storage_rate_queries + 1,
                "{case}: expected storage_rate_queries to increment for `{expr}`"
            );
            assert_eq!(
                after_pushed.storage_window_queries, before.storage_window_queries,
                "{case}: unexpected storage_window_queries increment for `{expr}`"
            );
        }
        StoragePushdownCounter::Window => {
            assert_eq!(
                after_pushed.storage_window_queries,
                before.storage_window_queries + 1,
                "{case}: expected storage_window_queries to increment for `{expr}`"
            );
            assert_eq!(
                after_pushed.storage_rate_queries, before.storage_rate_queries,
                "{case}: unexpected storage_rate_queries increment for `{expr}`"
            );
        }
    }
    assert_eq!(
        after_pushed.pushdown_queries_executed,
        before.pushdown_queries_executed + 1,
        "{case}: expected pushdown_queries_executed to increment for `{expr}`"
    );
    assert_eq!(
        after_pushed.fallback_queries_executed, before.fallback_queries_executed,
        "{case}: storage pushdown query unexpectedly fell back for `{expr}`"
    );

    let raw_expr = force_full_evaluator_expr(expr);
    let raw = query_instant(runtime, route_prefix, &raw_expr, ts_ms).await;
    let after_raw = runtime.metrics_snapshot();

    assert_eq!(
        after_raw.fallback_queries_executed,
        after_pushed.fallback_queries_executed + 1,
        "{case}: reference query did not bypass center-side pushdown into full Evaluator (`{raw_expr}`)"
    );
    assert_eq!(
        after_raw.pushdown_queries_executed, after_pushed.pushdown_queries_executed,
        "{case}: reference query unexpectedly incremented pushdown_queries_executed"
    );
    assert_eq!(
        after_raw.storage_rate_queries, after_pushed.storage_rate_queries,
        "{case}: reference query unexpectedly hit storage_rate_queries"
    );
    assert_eq!(
        after_raw.storage_window_queries, after_pushed.storage_window_queries,
        "{case}: reference query unexpectedly hit storage_window_queries"
    );

    assert_promql_responses_equivalent(case, &pushed, &raw, zero_sign_diffs);
    pushed
}

async fn assert_storage_pushdown_range_parity(
    runtime: &Arc<ClusterRuntime>,
    route_prefix: &str,
    case: &str,
    expr: &str,
    window: RangeWindow,
    expected_counter: StoragePushdownCounter,
    zero_sign_diffs: &mut Vec<String>,
) -> Value {
    let before = runtime.metrics_snapshot();
    let pushed = query_range(
        runtime,
        route_prefix,
        expr,
        window.start_ms,
        window.end_ms,
        window.step_secs,
    )
    .await;
    let after_pushed = runtime.metrics_snapshot();

    match expected_counter {
        StoragePushdownCounter::Rate => {
            assert_eq!(
                after_pushed.storage_rate_queries,
                before.storage_rate_queries + 1,
                "{case}: expected range storage_rate_queries increment for `{expr}`"
            );
        }
        StoragePushdownCounter::Window => {
            assert_eq!(
                after_pushed.storage_window_queries,
                before.storage_window_queries + 1,
                "{case}: expected range storage_window_queries increment for `{expr}`"
            );
        }
    }
    assert_eq!(
        after_pushed.fallback_queries_executed, before.fallback_queries_executed,
        "{case}: range storage pushdown unexpectedly fell back for `{expr}`"
    );

    let raw_expr = force_full_evaluator_expr(expr);
    let raw = query_range(
        runtime,
        route_prefix,
        &raw_expr,
        window.start_ms,
        window.end_ms,
        window.step_secs,
    )
    .await;
    let after_raw = runtime.metrics_snapshot();

    assert_eq!(
        after_raw.fallback_queries_executed,
        after_pushed.fallback_queries_executed + 1,
        "{case}: range reference query did not hit full Evaluator"
    );
    assert_eq!(
        after_raw.pushdown_queries_executed, after_pushed.pushdown_queries_executed,
        "{case}: range reference query unexpectedly hit pushdown"
    );

    assert_promql_responses_equivalent(case, &pushed, &raw, zero_sign_diffs);
    pushed
}

async fn sum_storage_counter(nodes: &[Arc<ProductNode>], metric_name: &str) -> u64 {
    let prefix = format!("{metric_name} ");
    let mut total = 0u64;
    for node in nodes {
        let (st, body) = send_req(
            Arc::clone(node.runtime()),
            Method::GET,
            "/metrics",
            Bytes::new(),
            false,
        )
        .await;
        assert_eq!(st, StatusCode::OK, "scrape /metrics");
        let text = String::from_utf8_lossy(&body);
        for line in text.lines() {
            if let Some(rest) = line.strip_prefix(&prefix) {
                if let Ok(v) = rest.trim().parse::<u64>() {
                    total += v;
                }
            }
        }
    }
    total
}

fn single_value_for(doc: &Value, label_key: &str, label_val: &str) -> f64 {
    let map = extract_series_points(doc);
    let mut key = BTreeMap::new();
    key.insert(label_key.to_owned(), label_val.to_owned());
    let pts = map
        .get(&key)
        .unwrap_or_else(|| panic!("missing group {label_key}={label_val} in {map:?}"));
    assert_eq!(pts.len(), 1, "expected single instant point");
    pts[0].1.parse::<f64>().expect("parse float")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t1_storage_pushdown_differential_vs_full_evaluator() {
    let temp = tempfile::tempdir().expect("tempdir");
    let manifest_path = temp.path().join("cluster.json");
    let tls = temp.path().join("tls");
    create_peer_certificates(&tls).expect("issue peer TLS identities");

    let mut rpc_listeners: BTreeMap<u64, TcpListener> = (1u64..=3)
        .map(|id| (id, TcpListener::bind("127.0.0.1:0").expect("bind rpc")))
        .collect();
    let mut storage_http_listeners: BTreeMap<u64, TcpListener> = (1u64..=3)
        .map(|id| (id, TcpListener::bind("127.0.0.1:0").expect("bind http")))
        .collect();
    let peers: BTreeMap<u64, String> = (1u64..=3)
        .map(|id| {
            (
                id,
                rpc_listeners[&id]
                    .local_addr()
                    .expect("rpc addr")
                    .to_string(),
            )
        })
        .collect();

    let route_key = "t1-diff";
    let route_prefix = format!("/r/{route_key}");
    // Span all 16 tablets across the 3 storage nodes (`route_key_shared_k = 32`).
    let manifest = json!({
        "cluster": "t1-pushdown-diff",
        "peers": peers,
        "tablets": 16,
        "retention_period": "7d",
        "self_monitoring": false,
        "route_key_shared_k": {
            "t1-diff": 32
        }
    });
    std::fs::write(
        &manifest_path,
        serde_json::to_vec_pretty(&manifest).expect("manifest json"),
    )
    .expect("write manifest");

    let mut storage_nodes_by_id = BTreeMap::new();
    for id in 1u64..=3 {
        let dir = temp.path().join(format!("node-{id}"));
        let opts = ProductOpenOptions {
            role: NodeRole::Storage,
            ..ProductOpenOptions::default()
        };
        let node = Arc::new(
            ProductNode::open_with_options(
                dir,
                &manifest_path,
                &tls.join(format!("node-{id}")),
                id,
                true,
                opts,
            )
            .expect("open storage node"),
        );
        storage_nodes_by_id.insert(id, node);
    }

    let mut tasks: BTreeMap<String, ServeTask> = BTreeMap::new();
    for id in [3u64, 2, 1] {
        let rpc_listener = rpc_listeners.remove(&id).expect("rpc listener");
        let http_listener = storage_http_listeners.remove(&id).expect("http listener");
        let http_addr = http_listener.local_addr().expect("http addr");
        let listen = http_addr.to_string();
        let serve_node = Arc::clone(&storage_nodes_by_id[&id]);
        drop((rpc_listener, http_listener));
        let mut task = tokio::spawn(async move { serve_node.serve(&listen).await });
        wait_for_http_healthy(http_addr, &format!("storage-{id}"), &mut task).await;
        tasks.insert(format!("storage-{id}"), task);
    }
    let storage_nodes: Vec<Arc<ProductNode>> = storage_nodes_by_id.into_values().collect();

    let gw_opts = ProductOpenOptions {
        role: NodeRole::Gateway,
        ..ProductOpenOptions::default()
    };
    let gw = Arc::new(
        GatewayNode::open(&manifest_path, &tls.join("gateway"), gw_opts).expect("open gateway"),
    );
    let gw_task = {
        let g = Arc::clone(&gw);
        tokio::spawn(async move { g.serve("127.0.0.1:0").await })
    };
    tasks.insert("gateway".to_owned(), gw_task);

    // Wait for Raft leadership, catalog bootstrap, and all 16 primary leases.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        assert_tasks_alive(&mut tasks, "waiting for cluster readiness").await;
        let (st, _) = send_req(
            Arc::clone(gw.runtime()),
            Method::GET,
            "/-/ready",
            Bytes::new(),
            false,
        )
        .await;
        assert_tasks_alive(&mut tasks, "waiting for cluster readiness").await;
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
            "timed out waiting for 3-storage + 1-gateway 16-tablet readiness"
        );
        tokio::time::sleep(Duration::from_millis(150)).await;
    }

    let gw_rt = Arc::clone(gw.runtime());
    let t = aligned_now_ms();
    let mut zero_sign_diffs = Vec::new();

    // -------------------------------------------------------------------------
    // Case 6 (staged first so batch 1 flushes into an on-disk L0 part while
    // batch 2 remains in active staging/memtable): Duplicate timestamps &
    // out-of-order samples across distinct storage layers.
    // -------------------------------------------------------------------------
    let cp_rows_before = sum_storage_counter(
        &storage_nodes,
        "hourwing_tablet_maintenance_checkpoint_rows_total",
    )
    .await;
    let cp_parts_before = sum_storage_counter(
        &storage_nodes,
        "hourwing_tablet_maintenance_checkpoint_parts_total",
    )
    .await;

    // Batch 1: 5 samples (10 replica rows under RF=2).
    write_rw1(
        &gw_rt,
        &route_prefix,
        &[
            (
                &[
                    ("__name__", "t1_dedup_gauge"),
                    ("service", "dedup"),
                    ("pod", "d0"),
                ],
                &[(t - 30_000, 5.0), (t, 10.0)],
            ),
            (
                &[
                    ("__name__", "t1_dedup_requests_total"),
                    ("service", "dedup"),
                    ("pod", "d0"),
                ],
                &[(t - 45_000, 100.0), (t - 15_000, 100.0), (t, 100.0)],
            ),
        ],
    )
    .await;

    // Wait for background maintenance checkpoint (~1s) to flush Batch 1 to on-disk L0 part(s).
    let cp_deadline = tokio::time::Instant::now() + Duration::from_secs(12);
    loop {
        let rows_now = sum_storage_counter(
            &storage_nodes,
            "hourwing_tablet_maintenance_checkpoint_rows_total",
        )
        .await;
        let parts_now = sum_storage_counter(
            &storage_nodes,
            "hourwing_tablet_maintenance_checkpoint_parts_total",
        )
        .await;
        if rows_now >= cp_rows_before + 10 && parts_now > cp_parts_before {
            break;
        }
        assert!(
            tokio::time::Instant::now() < cp_deadline,
            "timed out waiting for Batch 1 L0 checkpoint (rows={rows_now}/{}, parts={parts_now}/{})",
            cp_rows_before + 10,
            cp_parts_before
        );
        tokio::time::sleep(Duration::from_millis(150)).await;
    }

    // Batch 2 (memtable/staging): duplicate-timestamp overwrite `(t, 20.0)` / `(t, 40.0)`
    // plus out-of-order earlier samples `(t - 15s, 15.0)` and `(t - 30s, 10.0)`.
    write_rw1(
        &gw_rt,
        &route_prefix,
        &[
            (
                &[
                    ("__name__", "t1_dedup_gauge"),
                    ("service", "dedup"),
                    ("pod", "d0"),
                ],
                &[(t - 15_000, 15.0), (t, 20.0)],
            ),
            (
                &[
                    ("__name__", "t1_dedup_requests_total"),
                    ("service", "dedup"),
                    ("pod", "d0"),
                ],
                &[(t - 30_000, 100.0), (t, 130.0)],
            ),
        ],
    )
    .await;

    // Query immediately so Batch 1 is in flushed L0 part and Batch 2 is in fresh staging.
    let dedup_inst = assert_storage_pushdown_instant_parity(
        &gw_rt,
        &route_prefix,
        "dup-layer-instant",
        "sum by (service) (t1_dedup_gauge)",
        t,
        StoragePushdownCounter::Window,
        &mut zero_sign_diffs,
    )
    .await;
    assert!(
        (single_value_for(&dedup_inst, "service", "dedup") - 20.0).abs() < 1e-12,
        "expected newer-origin duplicate winner 20.0 across L0+memtable"
    );

    let dedup_sum = assert_storage_pushdown_instant_parity(
        &gw_rt,
        &route_prefix,
        "dup-ooo-sum-over-time",
        "sum by (service) (sum_over_time(t1_dedup_gauge[1m]))",
        t,
        StoragePushdownCounter::Window,
        &mut zero_sign_diffs,
    )
    .await;
    assert!(
        (single_value_for(&dedup_sum, "service", "dedup") - 40.0).abs() < 1e-12,
        "expected sorted merge 5 + 15 + 20 = 40 across L0+memtable"
    );

    let dedup_inc = assert_storage_pushdown_instant_parity(
        &gw_rt,
        &route_prefix,
        "dup-ooo-counter-increase",
        "sum by (service) (increase(t1_dedup_requests_total[1m]))",
        t,
        StoragePushdownCounter::Window,
        &mut zero_sign_diffs,
    )
    .await;
    assert!(
        (single_value_for(&dedup_inc, "service", "dedup") - 40.0).abs() < 1e-9,
        "expected increase(100,100,100,130 over 45s -> 30 * 60/45 = 40.0)"
    );

    // -------------------------------------------------------------------------
    // Case 1: Counter reset (10, 20, 5, 15 at 15s intervals, [1m] window at t).
    // Raw delta = (20 - 10) + 15 = 25; extrapolated increase = 25 * 60/45 = 33.3333...
    // -------------------------------------------------------------------------
    let reset_pods: Vec<String> = (0..8).map(|i| format!("p{i}")).collect();
    let reset_samples = [
        (t - 45_000, 10.0),
        (t - 30_000, 20.0),
        (t - 15_000, 5.0),
        (t, 15.0),
    ];
    let mut reset_raw = Vec::new();
    for pod in &reset_pods {
        let labels = [
            ("__name__", "t1_reset_requests_total"),
            ("service", "checkout"),
            ("pod", pod.as_str()),
        ];
        let samples: Vec<Sample> = reset_samples
            .iter()
            .map(|&(timestamp, value)| Sample { timestamp, value })
            .collect();
        encode_series(&mut reset_raw, &labels, &samples);
    }
    let (st, body) = send_req(
        Arc::clone(&gw_rt),
        Method::POST,
        &format!("{route_prefix}/api/v1/write"),
        Bytes::from(snappy_compress(&reset_raw)),
        true,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::NO_CONTENT,
        "reset write failed: {}",
        String::from_utf8_lossy(&body)
    );

    let reset_inc = assert_storage_pushdown_instant_parity(
        &gw_rt,
        &route_prefix,
        "counter-reset-increase",
        "sum by (service) (increase(t1_reset_requests_total[1m]))",
        t,
        StoragePushdownCounter::Window,
        &mut zero_sign_diffs,
    )
    .await;
    let expected_reset_inc = 8.0 * 25.0 * (60.0 / 45.0);
    assert!(
        (single_value_for(&reset_inc, "service", "checkout") - expected_reset_inc).abs() < 1e-9,
        "expected reset increase {expected_reset_inc}"
    );

    let reset_rate = assert_storage_pushdown_instant_parity(
        &gw_rt,
        &route_prefix,
        "counter-reset-rate",
        "sum by (service) (rate(t1_reset_requests_total[1m]))",
        t,
        StoragePushdownCounter::Rate,
        &mut zero_sign_diffs,
    )
    .await;
    let expected_reset_rate = 8.0 * (25.0 / 45.0);
    assert!(
        (single_value_for(&reset_rate, "service", "checkout") - expected_reset_rate).abs() < 1e-9,
        "expected reset rate {expected_reset_rate}"
    );

    assert_storage_pushdown_range_parity(
        &gw_rt,
        &route_prefix,
        "counter-reset-rate-range",
        "sum by (service) (rate(t1_reset_requests_total[1m]))",
        RangeWindow {
            start_ms: t - 15_000,
            end_ms: t,
            step_secs: 15,
        },
        StoragePushdownCounter::Rate,
        &mut zero_sign_diffs,
    )
    .await;

    // -------------------------------------------------------------------------
    // Case 2: Window left boundary (point at exact t - 60s MUST be excluded).
    // -------------------------------------------------------------------------
    let boundary_counter_pts = [
        (t - 60_000, 1000.0),
        (t - 45_000, 110.0),
        (t - 30_000, 120.0),
        (t - 15_000, 130.0),
        (t, 140.0),
    ];
    let boundary_gauge_pts = [
        (t - 60_000, 1000.0),
        (t - 45_000, 10.0),
        (t - 30_000, 20.0),
        (t - 15_000, 30.0),
        (t, 40.0),
    ];
    write_rw1(
        &gw_rt,
        &route_prefix,
        &[
            (
                &[
                    ("__name__", "t1_boundary_requests_total"),
                    ("service", "edge"),
                    ("pod", "b0"),
                ],
                &boundary_counter_pts,
            ),
            (
                &[
                    ("__name__", "t1_boundary_gauge"),
                    ("service", "edge"),
                    ("pod", "b0"),
                ],
                &boundary_gauge_pts,
            ),
        ],
    )
    .await;

    let b_inc = assert_storage_pushdown_instant_parity(
        &gw_rt,
        &route_prefix,
        "window-left-boundary-increase",
        "sum by (service) (increase(t1_boundary_requests_total[1m]))",
        t,
        StoragePushdownCounter::Window,
        &mut zero_sign_diffs,
    )
    .await;
    assert!(
        (single_value_for(&b_inc, "service", "edge") - 40.0).abs() < 1e-9,
        "point at t-60s must be excluded from (t-60s, t]"
    );

    let b_sum = assert_storage_pushdown_instant_parity(
        &gw_rt,
        &route_prefix,
        "window-left-boundary-sum",
        "sum by (service) (sum_over_time(t1_boundary_gauge[1m]))",
        t,
        StoragePushdownCounter::Window,
        &mut zero_sign_diffs,
    )
    .await;
    assert!(
        (single_value_for(&b_sum, "service", "edge") - 100.0).abs() < 1e-12,
        "point at t-60s (1000.0) must be excluded; expected 10+20+30+40 = 100.0"
    );

    // -------------------------------------------------------------------------
    // Case 3: Stale marker (trailing STALE_NAN at instant query -> no result).
    // -------------------------------------------------------------------------
    let stale = f64::from_bits(STALE_NAN);
    write_rw1(
        &gw_rt,
        &route_prefix,
        &[
            (
                &[
                    ("__name__", "t1_stale_gauge"),
                    ("service", "gone"),
                    ("pod", "s0"),
                ],
                &[(t - 15_000, 42.0), (t, stale)],
            ),
            (
                &[
                    ("__name__", "t1_stale_gauge"),
                    ("service", "live"),
                    ("pod", "s1"),
                ],
                &[(t - 15_000, 5.0), (t, 7.0)],
            ),
            (
                &[
                    ("__name__", "t1_stale_gauge"),
                    ("service", "live"),
                    ("pod", "s2"),
                ],
                &[(t - 15_000, 99.0), (t, stale)],
            ),
            (
                &[
                    ("__name__", "t1_all_stale_gauge"),
                    ("service", "gone"),
                    ("pod", "s3"),
                ],
                &[(t - 15_000, 12.0), (t, stale)],
            ),
        ],
    )
    .await;

    let stale_mixed = assert_storage_pushdown_instant_parity(
        &gw_rt,
        &route_prefix,
        "stale-marker-mixed",
        "sum by (service) (t1_stale_gauge)",
        t,
        StoragePushdownCounter::Window,
        &mut zero_sign_diffs,
    )
    .await;
    assert_eq!(extract_series_points(&stale_mixed).len(), 1);
    assert!((single_value_for(&stale_mixed, "service", "live") - 7.0).abs() < 1e-12);

    let stale_empty = assert_storage_pushdown_instant_parity(
        &gw_rt,
        &route_prefix,
        "stale-marker-all-stale-empty",
        "sum by (service) (t1_all_stale_gauge)",
        t,
        StoragePushdownCounter::Window,
        &mut zero_sign_diffs,
    )
    .await;
    assert!(extract_series_points(&stale_empty).is_empty());

    // -------------------------------------------------------------------------
    // Case 4: Extrema with NaN + finite extrema / signed zero.
    // Note: Per partial_rate.rs (`validate_and_reuse`), storage nodes accept
    // `STALE_NAN` on storage pushdown but intentionally decline ordinary `NaN`
    // (`RateReply::UseRawEvaluator`) so the coordinator discards partials and
    // runs the full Evaluator (`fallback_queries_executed += 1`). Both paths
    // are verified below; center-side `execute_tablet_partial` NaN merging is
    // additionally verified in `t1_center_pushdown_extrema_with_nan_vs_full_evaluator`.
    // -------------------------------------------------------------------------
    write_rw1(
        &gw_rt,
        &route_prefix,
        &[
            (
                &[
                    ("__name__", "t1_extrema_finite_gauge"),
                    ("service", "s1"),
                    ("pod", "e0"),
                ],
                &[(t, 3.0)],
            ),
            (
                &[
                    ("__name__", "t1_extrema_finite_gauge"),
                    ("service", "s1"),
                    ("pod", "e1"),
                ],
                &[(t, 1.5)],
            ),
            (
                &[
                    ("__name__", "t1_extrema_finite_gauge"),
                    ("service", "s1"),
                    ("pod", "e2"),
                ],
                &[(t, stale)],
            ),
            (
                &[
                    ("__name__", "t1_extrema_finite_gauge"),
                    ("service", "zero"),
                    ("pod", "z0"),
                ],
                &[(t, -0.0)],
            ),
            (
                &[
                    ("__name__", "t1_extrema_finite_gauge"),
                    ("service", "zero"),
                    ("pod", "z1"),
                ],
                &[(t, 0.0)],
            ),
            (
                &[
                    ("__name__", "t1_extrema_nan_gauge"),
                    ("service", "mix"),
                    ("pod", "n0"),
                ],
                &[(t, f64::NAN)],
            ),
            (
                &[
                    ("__name__", "t1_extrema_nan_gauge"),
                    ("service", "mix"),
                    ("pod", "n1"),
                ],
                &[(t, 3.0)],
            ),
            (
                &[
                    ("__name__", "t1_extrema_nan_gauge"),
                    ("service", "all_nan"),
                    ("pod", "n2"),
                ],
                &[(t, f64::NAN)],
            ),
        ],
    )
    .await;

    let ext_max = assert_storage_pushdown_instant_parity(
        &gw_rt,
        &route_prefix,
        "extrema-finite-and-stale-max",
        "max by (service) (t1_extrema_finite_gauge)",
        t,
        StoragePushdownCounter::Window,
        &mut zero_sign_diffs,
    )
    .await;
    assert!((single_value_for(&ext_max, "service", "s1") - 3.0).abs() < 1e-12);
    assert_eq!(single_value_for(&ext_max, "service", "zero"), 0.0);

    let ext_min = assert_storage_pushdown_instant_parity(
        &gw_rt,
        &route_prefix,
        "extrema-finite-and-stale-min",
        "min by (service) (t1_extrema_finite_gauge)",
        t,
        StoragePushdownCounter::Window,
        &mut zero_sign_diffs,
    )
    .await;
    assert!((single_value_for(&ext_min, "service", "s1") - 1.5).abs() < 1e-12);

    // Ordinary NaN on product path: storage node declines via `RateReply::UseRawEvaluator`
    // (`validate_and_reuse`), and for non-legacy window plans `try_product_partials` returns
    // `ProductPartialOutcome::Ordinary(plan)` (`partial_rate.rs:648-657`) so the coordinator
    // discards storage partials and re-evaluates on pinned views (`pushdown_queries_executed += 1`).
    // Compare that result against the explicit `label_replace(...)` full `Evaluator` oracle.
    let nan_expr = "max by (service) (t1_extrema_nan_gauge)";
    let before_nan = gw_rt.metrics_snapshot();
    let nan_actual = query_instant(&gw_rt, &route_prefix, nan_expr, t).await;
    let after_nan = gw_rt.metrics_snapshot();
    assert_eq!(
        after_nan.storage_window_queries, before_nan.storage_window_queries,
        "ordinary NaN must decline storage pushdown (`RateReply::UseRawEvaluator`)"
    );
    assert_eq!(
        after_nan.pushdown_queries_executed,
        before_nan.pushdown_queries_executed + 1,
        "non-legacy ordinary NaN window declines to Ordinary coordinator pushdown path"
    );
    assert_eq!(
        after_nan.fallback_queries_executed, before_nan.fallback_queries_executed,
        "Ordinary coordinator pushdown path should complete without raw Evaluator fallback"
    );
    let nan_raw = query_instant(
        &gw_rt,
        &route_prefix,
        &force_full_evaluator_expr(nan_expr),
        t,
    )
    .await;
    let after_nan_raw = gw_rt.metrics_snapshot();
    assert_eq!(
        after_nan_raw.fallback_queries_executed,
        after_nan.fallback_queries_executed + 1,
        "ordinary NaN reference query must bypass pushdown into full Evaluator"
    );
    assert_eq!(
        after_nan_raw.pushdown_queries_executed, after_nan.pushdown_queries_executed,
        "ordinary NaN reference query must not increment pushdown_queries_executed"
    );
    assert_promql_responses_equivalent(
        "extrema-ordinary-nan-fallback",
        &nan_actual,
        &nan_raw,
        &mut zero_sign_diffs,
    );
    assert!((single_value_for(&nan_actual, "service", "mix") - 3.0).abs() < 1e-12);
    assert!(single_value_for(&nan_actual, "service", "all_nan").is_nan());

    // -------------------------------------------------------------------------
    // Case 5: Sparse grouping (group present on only 1 of 16 tablets; no 0-fill).
    // -------------------------------------------------------------------------
    let wide_pods: Vec<String> = (0..12).map(|i| format!("w{i}")).collect();
    let mut sparse_raw = Vec::new();
    encode_series(
        &mut sparse_raw,
        &[
            ("__name__", "t1_sparse_requests_total"),
            ("service", "only_one"),
            ("pod", "solo"),
        ],
        &[
            Sample {
                timestamp: t - 45_000,
                value: 110.0,
            },
            Sample {
                timestamp: t - 30_000,
                value: 120.0,
            },
            Sample {
                timestamp: t - 15_000,
                value: 130.0,
            },
            Sample {
                timestamp: t,
                value: 140.0,
            },
        ],
    );
    for pod in &wide_pods {
        encode_series(
            &mut sparse_raw,
            &[
                ("__name__", "t1_sparse_requests_total"),
                ("service", "wide"),
                ("pod", pod.as_str()),
            ],
            &[
                Sample {
                    timestamp: t - 45_000,
                    value: 101.0,
                },
                Sample {
                    timestamp: t - 30_000,
                    value: 102.0,
                },
                Sample {
                    timestamp: t - 15_000,
                    value: 103.0,
                },
                Sample {
                    timestamp: t,
                    value: 104.0,
                },
            ],
        );
    }
    let (st, body) = send_req(
        Arc::clone(&gw_rt),
        Method::POST,
        &format!("{route_prefix}/api/v1/write"),
        Bytes::from(snappy_compress(&sparse_raw)),
        true,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::NO_CONTENT,
        "sparse write failed: {}",
        String::from_utf8_lossy(&body)
    );

    let sparse_rate = assert_storage_pushdown_instant_parity(
        &gw_rt,
        &route_prefix,
        "sparse-grouping-rate",
        "sum by (service) (rate(t1_sparse_requests_total[1m]))",
        t,
        StoragePushdownCounter::Rate,
        &mut zero_sign_diffs,
    )
    .await;
    assert_eq!(extract_series_points(&sparse_rate).len(), 2);
    assert!((single_value_for(&sparse_rate, "service", "only_one") - (30.0 / 45.0)).abs() < 1e-9);
    assert!((single_value_for(&sparse_rate, "service", "wide") - (12.0 * 3.0 / 45.0)).abs() < 1e-9);

    let sparse_count = assert_storage_pushdown_instant_parity(
        &gw_rt,
        &route_prefix,
        "sparse-grouping-count",
        "count by (service) (t1_sparse_requests_total)",
        t,
        StoragePushdownCounter::Window,
        &mut zero_sign_diffs,
    )
    .await;
    assert_eq!(extract_series_points(&sparse_count).len(), 2);
    assert!((single_value_for(&sparse_count, "service", "only_one") - 1.0).abs() < 1e-12);
    assert!((single_value_for(&sparse_count, "service", "wide") - 12.0).abs() < 1e-12);

    // Record any F3 signed-zero differences without failing numeric parity.
    if !zero_sign_diffs.is_empty() {
        eprintln!("F3 signed-zero differences observed: {zero_sign_diffs:?}");
    }

    // Clean shutdown.
    let gw_task = tasks.remove("gateway").expect("gateway task");
    gw_task.abort();
    let _ = gw_task.await;
    gw.close().expect("gateway close");
    for task in tasks.into_values() {
        task.abort();
        let _ = task.await;
    }
    for node in storage_nodes {
        node.close().expect("storage node close");
    }
}

/// Exercises the center-side pushdown kernel (`execute_tablet_partial` +
/// `try_merge_tablet_partials` across multiple tablets) directly on ordinary `NaN` + `3.0`
/// extrema against the `label_replace(...)` full `Evaluator` oracle, complementing the
/// product-mode storage-refusal test above.
#[tokio::test]
async fn t1_center_pushdown_extrema_with_nan_vs_full_evaluator() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut cfg = ClusterRuntimeConfig::new(dir.path());
    cfg.node_count = 3;
    cfg.tablet_count = 16;

    let runtime = ClusterRuntime::open(cfg).expect("open 3-node 16-tablet cluster");
    let t = aligned_now_ms();

    write_rw1(
        &runtime,
        "",
        &[
            (
                &[
                    ("__name__", "t1_nan_extrema_gauge"),
                    ("service", "mix"),
                    ("pod", "a"),
                ],
                &[(t, f64::NAN)],
            ),
            (
                &[
                    ("__name__", "t1_nan_extrema_gauge"),
                    ("service", "mix"),
                    ("pod", "b"),
                ],
                &[(t, 3.0)],
            ),
            (
                &[
                    ("__name__", "t1_nan_extrema_gauge"),
                    ("service", "all_nan"),
                    ("pod", "c"),
                ],
                &[(t, f64::NAN)],
            ),
            (
                &[
                    ("__name__", "t1_nan_extrema_gauge"),
                    ("service", "all_nan"),
                    ("pod", "d"),
                ],
                &[(t, f64::NAN)],
            ),
        ],
    )
    .await;

    let mut zero_sign_diffs = Vec::new();
    for (case, expr) in [
        (
            "center-pushdown-max-nan",
            "max by (service) (t1_nan_extrema_gauge)",
        ),
        (
            "center-pushdown-min-nan",
            "min by (service) (t1_nan_extrema_gauge)",
        ),
    ] {
        let before = runtime.metrics_snapshot();
        let pushed = query_instant(&runtime, "", expr, t).await;
        let after_pushed = runtime.metrics_snapshot();
        assert_eq!(
            after_pushed.pushdown_queries_executed,
            before.pushdown_queries_executed + 1,
            "{case}: expected center-side pushdown to execute"
        );
        assert_eq!(
            after_pushed.fallback_queries_executed, before.fallback_queries_executed,
            "{case}: center-side pushdown unexpectedly fell back"
        );

        let raw_expr = force_full_evaluator_expr(expr);
        let raw = query_instant(&runtime, "", &raw_expr, t).await;
        let after_raw = runtime.metrics_snapshot();
        assert_eq!(
            after_raw.fallback_queries_executed,
            after_pushed.fallback_queries_executed + 1,
            "{case}: reference query did not hit full Evaluator"
        );
        assert_eq!(
            after_raw.pushdown_queries_executed, after_pushed.pushdown_queries_executed,
            "{case}: reference query unexpectedly hit pushdown"
        );

        assert_promql_responses_equivalent(case, &pushed, &raw, &mut zero_sign_diffs);
        assert!((single_value_for(&pushed, "service", "mix") - 3.0).abs() < 1e-12);
        assert!(single_value_for(&pushed, "service", "all_nan").is_nan());
    }
}
