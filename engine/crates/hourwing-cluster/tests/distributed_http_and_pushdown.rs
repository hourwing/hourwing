// SPDX-License-Identifier: Apache-2.0
//! End-to-end M1-G6 integration & differential tests for `ClusterRuntime` and `ClusterHttpApp`:
//! - 3-channel `RouteKey` multi-tenant isolation across 32 tablets on 3 nodes (`RF=2`);
//! - `RF=2` PacificA dual-disk durability across close + reopen (RW1, RW2 `start_timestamps`, metadata, L0/L1 parts);
//! - Distributed `hourwing_promql::pushdown` (`pushdown_queries_executed > 0`) vs single-node `Evaluator`
//!   bit-equivalence across 32 tablets + automatic M4 fallback (`quantile`, binary joins, `info()`, annotations);
//! - Fail-closed `503 Service Unavailable` with tenant-redacted diagnostics on unrecovered D7 coverage gaps.

use bytes::Bytes;
use hourwing_cluster::http_server::ClusterHttpApp;
use hourwing_cluster::runtime::{ClusterRuntime, ClusterRuntimeConfig};
use hourwing_encoding::varint::put_uvarint;
use hourwing_promql::eval::{Evaluator, QueryRange};
use hourwing_promql::parser::parse_query;
use hourwing_promql::{
    Labels as PromLabels, MemorySource, Sample as PromSample, SampleValue, Series as PromSeries,
    Value as PromValue,
};
use hourwing_remote::{
    encode_series, snappy_compress, snappy_decompress, MetricMetadata, Sample as RemoteSample,
};
use hourwing_router::{AccessMode, AuthPolicy, RouteKey, ScopeGrant, TokenPrincipal};
use hourwing_tablet_contract::{
    CoverageManifest, Epoch, NodeId, ScopeGroupId, SlotRange, TabletId, TabletRole, TabletSeq,
    TimeRange,
};
use http_body_util::{BodyExt, Full};
use hyper::header::HeaderMap;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use serde_json::{json, Value as JsonValue};
use std::convert::Infallible;
use std::sync::Arc;

/// Drives a full HTTP/1.1 wire round-trip over an in-memory `tokio::io::duplex` connection
/// so every test exercises real hyper HTTP/1.1 framing without requiring loopback TCP socket permission.
async fn send_http1(
    app: &Arc<ClusterHttpApp>,
    req: Request<Full<Bytes>>,
) -> (StatusCode, HeaderMap, Bytes) {
    let server_app = Arc::clone(app);
    let (client_io, server_io) = tokio::io::duplex(64 * 1024);

    let server_task = tokio::spawn(async move {
        let svc = service_fn(move |incoming: Request<hyper::body::Incoming>| {
            let a = Arc::clone(&server_app);
            async move { Ok::<Response<Full<Bytes>>, Infallible>(a.handle(incoming).await) }
        });
        http1::Builder::new()
            .serve_connection(TokioIo::new(server_io), svc)
            .await
            .expect("http1 server connection");
    });

    let (mut sender, client_conn) = hyper::client::conn::http1::handshake(TokioIo::new(client_io))
        .await
        .expect("http1 client handshake");
    let client_task = tokio::spawn(client_conn);

    let resp = sender.send_request(req).await.expect("send http1 request");
    let status = resp.status();
    let headers = resp.headers().clone();
    let body = resp
        .into_body()
        .collect()
        .await
        .expect("collect response body")
        .to_bytes();

    drop(sender);
    client_task
        .await
        .expect("client task join")
        .expect("client conn clean");
    server_task.await.expect("server task join");
    (status, headers, body)
}

fn proto_len_field(out: &mut Vec<u8>, field_num: u64, payload: &[u8]) {
    put_uvarint(out, (field_num << 3) | 2);
    put_uvarint(out, payload.len() as u64);
    out.extend_from_slice(payload);
}

fn push_rw1_series(out: &mut Vec<u8>, labels: &[(&str, &str)], samples: &[RemoteSample]) {
    let borrowed: Vec<(&[u8], &[u8])> = labels
        .iter()
        .map(|(k, v)| (k.as_bytes(), v.as_bytes()))
        .collect();
    encode_series(out, &borrowed, samples);
}

fn push_rw1_metadata(out: &mut Vec<u8>, meta: MetricMetadata<'_>) {
    let kind_code: u64 = match meta.kind {
        "counter" => 1,
        "gauge" => 2,
        "histogram" => 3,
        "gaugehistogram" => 4,
        "summary" => 5,
        "info" => 6,
        "stateset" => 7,
        _ => 0,
    };
    let mut body = Vec::new();
    put_uvarint(&mut body, 1 << 3);
    put_uvarint(&mut body, kind_code);
    proto_len_field(&mut body, 2, meta.family.as_bytes());
    if !meta.help.is_empty() {
        proto_len_field(&mut body, 4, meta.help.as_bytes());
    }
    if !meta.unit.is_empty() {
        proto_len_field(&mut body, 5, meta.unit.as_bytes());
    }
    // WriteRequest.metadata is field 3
    proto_len_field(out, 3, &body);
}

/// Encodes a minimal valid Prometheus Remote Write 2.0 RC5 protobuf payload with `start_timestamps` and metadata.
fn encode_rw2_snappy(
    metric_name: &str,
    job: &str,
    points: &[(i64, i64, f64)], // (start_ts, ts, val)
    help: &str,
) -> Vec<u8> {
    let symbols: [&[u8]; 6] = [
        b"",
        b"__name__",
        metric_name.as_bytes(),
        b"job",
        job.as_bytes(),
        help.as_bytes(),
    ];
    let mut raw = Vec::new();
    for sym in symbols {
        proto_len_field(&mut raw, 4, sym);
    }

    let mut ts_msg = Vec::new();
    let mut packed_refs = Vec::new();
    for r in [1u64, 2, 3, 4] {
        put_uvarint(&mut packed_refs, r);
    }
    proto_len_field(&mut ts_msg, 1, &packed_refs);

    for &(start_ts, ts, val) in points {
        let mut s_buf = Vec::new();
        s_buf.push(0x09);
        s_buf.extend_from_slice(&val.to_le_bytes());
        put_uvarint(&mut s_buf, 2 << 3);
        put_uvarint(&mut s_buf, ts as u64);
        if start_ts != 0 {
            put_uvarint(&mut s_buf, 3 << 3);
            put_uvarint(&mut s_buf, start_ts as u64);
        }
        proto_len_field(&mut ts_msg, 2, &s_buf);
    }

    let mut meta_buf = Vec::new();
    put_uvarint(&mut meta_buf, 1 << 3);
    put_uvarint(&mut meta_buf, 1); // COUNTER
    put_uvarint(&mut meta_buf, 3 << 3);
    put_uvarint(&mut meta_buf, 5); // help_ref -> symbols[5]
    proto_len_field(&mut ts_msg, 5, &meta_buf);

    proto_len_field(&mut raw, 5, &ts_msg);
    snappy_compress(&raw)
}

fn encode_remote_read_snappy(metric_name: &str, start_ms: i64, end_ms: i64) -> Vec<u8> {
    let mut matcher = Vec::new();
    proto_len_field(&mut matcher, 2, b"__name__");
    proto_len_field(&mut matcher, 3, metric_name.as_bytes());

    let mut query = Vec::new();
    put_uvarint(&mut query, 1 << 3);
    put_uvarint(&mut query, start_ms as u64);
    put_uvarint(&mut query, 2 << 3);
    put_uvarint(&mut query, end_ms as u64);
    proto_len_field(&mut query, 3, &matcher);

    let mut req = Vec::new();
    proto_len_field(&mut req, 1, &query);
    snappy_compress(&req)
}

#[tokio::test]
async fn multi_tenant_3_channel_isolation_across_32_tablets_on_3_nodes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut auth = AuthPolicy::strict();
    auth.register_token(
        "tok-acme",
        TokenPrincipal::new(
            "acme-svc",
            vec![ScopeGrant::Exact {
                key: RouteKey::parse_user_key("acme:pay").expect("rk acme"),
                access: AccessMode::ReadWrite,
            }],
        ),
    );
    auth.register_token(
        "tok-globex",
        TokenPrincipal::new(
            "globex-svc",
            vec![ScopeGrant::Exact {
                key: RouteKey::parse_user_key("globex:ads").expect("rk globex"),
                access: AccessMode::ReadWrite,
            }],
        ),
    );

    let mut cfg = ClusterRuntimeConfig::new(dir.path());
    cfg.node_count = 3;
    cfg.tablet_count = 32;
    cfg.auth_policy = auth;

    let runtime = ClusterRuntime::open(cfg).expect("open 3-node 32-tablet cluster");
    let app = ClusterHttpApp::new(Arc::clone(&runtime));

    let base_ts = 1_735_000_000_000i64;

    // 1) Write Tenant A (`acme:pay`) via Channel 1 (`/r/<route_key>/api/v1/write`) across many pods.
    let mut acme_raw = Vec::new();
    for i in 0..24 {
        let pod = format!("acme-pod-{i}");
        push_rw1_series(
            &mut acme_raw,
            &[
                ("__name__", "http_requests_total"),
                ("env", "prod"),
                ("pod", &pod),
                ("tenant_only_acme", "secret-a"),
            ],
            &[RemoteSample {
                timestamp: base_ts,
                value: 10.0,
            }],
        );
    }
    push_rw1_metadata(
        &mut acme_raw,
        MetricMetadata {
            family: "http_requests_total",
            kind: "counter",
            help: "acme counter help",
            unit: "",
        },
    );
    let (code, _, body) = send_http1(
        &app,
        Request::post("/r/acme:pay/api/v1/write")
            .header("host", "hourwing")
            .header("authorization", "Bearer tok-acme")
            .header("content-type", "application/x-protobuf")
            .header("content-encoding", "snappy")
            .body(Full::new(Bytes::from(snappy_compress(&acme_raw))))
            .expect("req"),
    )
    .await;
    assert_eq!(code, StatusCode::NO_CONTENT, "acme write failed: {body:?}");

    // 2) Write Tenant B (`globex:ads`) via Channel 2 (`X-Hourwing-Route-Key`) with identical metric name.
    let mut globex_raw = Vec::new();
    for i in 0..24 {
        let pod = format!("globex-pod-{i}");
        push_rw1_series(
            &mut globex_raw,
            &[
                ("__name__", "http_requests_total"),
                ("env", "prod"),
                ("pod", &pod),
                ("tenant_only_globex", "secret-b"),
            ],
            &[RemoteSample {
                timestamp: base_ts,
                value: 1000.0,
            }],
        );
    }
    push_rw1_metadata(
        &mut globex_raw,
        MetricMetadata {
            family: "http_requests_total",
            kind: "counter",
            help: "globex counter help",
            unit: "",
        },
    );
    let (code, _, body) = send_http1(
        &app,
        Request::post("/api/v1/write")
            .header("host", "hourwing")
            .header("authorization", "Bearer tok-globex")
            .header("x-hourwing-route-key", "globex:ads")
            .header("content-type", "application/x-protobuf")
            .header("content-encoding", "snappy")
            .body(Full::new(Bytes::from(snappy_compress(&globex_raw))))
            .expect("req"),
    )
    .await;
    assert_eq!(
        code,
        StatusCode::NO_CONTENT,
        "globex write failed: {body:?}"
    );

    // 3) Security gates: missing token -> 401, cross-tenant token -> 403, conflicting channels -> 400.
    let (unauth_code, _, _) = send_http1(
        &app,
        Request::get("/r/acme:pay/api/v1/query?query=sum(http_requests_total)&time=1735000000")
            .header("host", "hourwing")
            .body(Full::new(Bytes::new()))
            .expect("req"),
    )
    .await;
    assert_eq!(unauth_code, StatusCode::UNAUTHORIZED);

    let (forbid_code, _, _) = send_http1(
        &app,
        Request::get("/r/globex:ads/api/v1/query?query=sum(http_requests_total)&time=1735000000")
            .header("host", "hourwing")
            .header("authorization", "Bearer tok-acme")
            .body(Full::new(Bytes::new()))
            .expect("req"),
    )
    .await;
    assert_eq!(forbid_code, StatusCode::FORBIDDEN);

    let (conflict_code, _, _) = send_http1(
        &app,
        Request::get("/r/acme:pay/api/v1/query?query=sum(http_requests_total)&time=1735000000")
            .header("host", "hourwing")
            .header("authorization", "Bearer tok-acme")
            .header("x-scope-orgid", "globex:ads")
            .body(Full::new(Bytes::new()))
            .expect("req"),
    )
    .await;
    assert_eq!(conflict_code, StatusCode::BAD_REQUEST);

    // 4) Query Tenant A via Channel 3 (`X-Scope-OrgID: acme:pay`) -> sees ONLY 24 * 10 = 240!
    let (code, _, body) = send_http1(
        &app,
        Request::get("/api/v1/query?query=sum(http_requests_total)&time=1735000000")
            .header("host", "hourwing")
            .header("authorization", "Bearer tok-acme")
            .header("x-scope-orgid", "acme:pay")
            .body(Full::new(Bytes::new()))
            .expect("req"),
    )
    .await;
    assert_eq!(code, StatusCode::OK);
    let acme_q: JsonValue = serde_json::from_slice(&body).expect("json");
    assert_eq!(acme_q["data"]["result"][0]["value"][1], json!("240"));

    // 5) Query Tenant B via `/r/globex:ads/api/v1/query` -> sees ONLY 24 * 1000 = 24000!
    let (code, _, body) = send_http1(
        &app,
        Request::get("/r/globex:ads/api/v1/query?query=sum(http_requests_total)&time=1735000000")
            .header("host", "hourwing")
            .header("authorization", "Bearer tok-globex")
            .body(Full::new(Bytes::new()))
            .expect("req"),
    )
    .await;
    assert_eq!(code, StatusCode::OK);
    let globex_q: JsonValue = serde_json::from_slice(&body).expect("json");
    assert_eq!(globex_q["data"]["result"][0]["value"][1], json!("24000"));

    // 6) Verify strict label, metadata, remote_read, and tsdb-status isolation!
    let (code, _, body) = send_http1(
        &app,
        Request::get("/r/acme:pay/api/v1/labels")
            .header("host", "hourwing")
            .header("authorization", "Bearer tok-acme")
            .body(Full::new(Bytes::new()))
            .expect("req"),
    )
    .await;
    assert_eq!(code, StatusCode::OK);
    let acme_labels: JsonValue = serde_json::from_slice(&body).expect("json");
    assert_eq!(
        acme_labels["data"],
        json!(["__name__", "env", "pod", "tenant_only_acme"])
    );

    let (code, _, body) = send_http1(
        &app,
        Request::get("/api/v1/metadata")
            .header("host", "hourwing")
            .header("authorization", "Bearer tok-acme")
            .header("x-hourwing-route-key", "acme:pay")
            .body(Full::new(Bytes::new()))
            .expect("req"),
    )
    .await;
    assert_eq!(code, StatusCode::OK);
    let acme_meta: JsonValue = serde_json::from_slice(&body).expect("json");
    assert_eq!(
        acme_meta["data"]["http_requests_total"][0]["help"],
        json!("acme counter help")
    );

    let (code, _, body) = send_http1(
        &app,
        Request::get("/r/acme:pay/api/v1/status/tsdb")
            .header("host", "hourwing")
            .header("authorization", "Bearer tok-acme")
            .body(Full::new(Bytes::new()))
            .expect("req"),
    )
    .await;
    assert_eq!(code, StatusCode::OK);
    let acme_status: JsonValue = serde_json::from_slice(&body).expect("json");
    assert_eq!(acme_status["data"]["headStats"]["numSeries"], json!(24));
    assert_eq!(acme_status["data"]["headStats"]["chunkCount"], json!(24));
    assert_eq!(acme_status["data"]["headStats"]["minTime"], json!(base_ts));
    assert_eq!(acme_status["data"]["headStats"]["maxTime"], json!(base_ts));
    assert_eq!(
        acme_status["data"]["seriesCountByMetricName"],
        json!([{"name": "http_requests_total", "value": 24}])
    );
    assert_eq!(
        acme_status["data"]["seriesCountByLabelValuePair"]
            .as_array()
            .unwrap()
            .len(),
        10
    );
    let status_str = String::from_utf8_lossy(&body);
    assert!(!status_str.contains("globex"));
    assert!(!status_str.contains("secret-b"));

    let (code, _, body) = send_http1(
        &app,
        Request::get("/r/acme:pay/api/v1/series/count")
            .header("host", "hourwing")
            .header("authorization", "Bearer tok-acme")
            .body(Full::new(Bytes::new()))
            .expect("req"),
    )
    .await;
    assert_eq!(code, StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<JsonValue>(&body).unwrap(),
        json!({"status": "success", "data": [24]})
    );

    let rr_req = encode_remote_read_snappy("http_requests_total", base_ts - 1000, base_ts + 1000);
    let (code, _, rr_body) = send_http1(
        &app,
        Request::post("/r/acme:pay/api/v1/read")
            .header("host", "hourwing")
            .header("authorization", "Bearer tok-acme")
            .header("content-type", "application/x-protobuf")
            .header("content-encoding", "snappy")
            .body(Full::new(Bytes::from(rr_req)))
            .expect("req"),
    )
    .await;
    assert_eq!(code, StatusCode::OK);
    let mut rr_raw = Vec::new();
    snappy_decompress(&rr_body, 4 << 20, &mut rr_raw).expect("decompress remote read");
    let rr_str = String::from_utf8_lossy(&rr_raw);
    assert!(rr_str.contains("acme-pod-0"));
    assert!(!rr_str.contains("globex-pod-0"));

    runtime.close().expect("clean close");
}

#[tokio::test]
async fn rf2_dual_disk_persistence_across_close_and_reopen_with_rw1_rw2_and_compaction() {
    let dir = tempfile::tempdir().expect("tempdir");

    // Phase 1: Open 3-node RF=2 32-tablet cluster, write RW1 + RW2 + L0/L1 compaction + uncheckpointed WAL tail.
    {
        let mut cfg = ClusterRuntimeConfig::new(dir.path());
        cfg.node_count = 3;
        cfg.tablet_count = 32;
        let runtime = ClusterRuntime::open(cfg).expect("open phase 1");
        let app = ClusterHttpApp::new(Arc::clone(&runtime));

        let mut rw1_raw = Vec::new();
        push_rw1_series(
            &mut rw1_raw,
            &[("__name__", "disk_bytes_total"), ("host", "h1")],
            &[
                RemoteSample {
                    timestamp: 100_000,
                    value: 50.0,
                },
                RemoteSample {
                    timestamp: 160_000,
                    value: 110.0,
                },
            ],
        );
        push_rw1_series(
            &mut rw1_raw,
            &[("__name__", "disk_bytes_total"), ("host", "h2")],
            &[
                RemoteSample {
                    timestamp: 100_000,
                    value: 20.0,
                },
                RemoteSample {
                    timestamp: 160_000,
                    value: 80.0,
                },
            ],
        );
        push_rw1_metadata(
            &mut rw1_raw,
            MetricMetadata {
                family: "disk_bytes_total",
                kind: "counter",
                help: "total disk bytes",
                unit: "bytes",
            },
        );

        let (code, _, _) = send_http1(
            &app,
            Request::post("/r/team:alpha/api/v1/write")
                .header("host", "hourwing")
                .header("content-type", "application/x-protobuf")
                .header("content-encoding", "snappy")
                .body(Full::new(Bytes::from(snappy_compress(&rw1_raw))))
                .expect("req"),
        )
        .await;
        assert_eq!(code, StatusCode::NO_CONTENT);

        let (merge_code, _, _) = send_http1(
            &app,
            Request::post("/internal/force_merge")
                .header("host", "hourwing")
                .body(Full::new(Bytes::new()))
                .expect("req"),
        )
        .await;
        assert_eq!(merge_code, StatusCode::OK);

        // Write RW2 batch (uncheckpointed WAL tail) and verify RW2 written headers!
        let rw2 = encode_rw2_snappy(
            "rw2_events_total",
            "ingester",
            &[(90_000, 100_000, 5.0), (90_000, 160_000, 25.0)],
            "rw2 counter help",
        );
        let (rw2_code, rw2_hdrs, _) = send_http1(
            &app,
            Request::post("/r/team:alpha/api/v1/write")
                .header("host", "hourwing")
                .header(
                    "content-type",
                    "application/x-protobuf;proto=io.prometheus.write.v2.Request",
                )
                .header("content-encoding", "snappy")
                .body(Full::new(Bytes::from(rw2)))
                .expect("req"),
        )
        .await;
        assert_eq!(rw2_code, StatusCode::NO_CONTENT);
        assert_eq!(
            rw2_hdrs
                .get("x-prometheus-remote-write-samples-written")
                .and_then(|v| v.to_str().ok()),
            Some("2")
        );
        assert_eq!(
            rw2_hdrs
                .get("x-prometheus-remote-write-histograms-written")
                .and_then(|v| v.to_str().ok()),
            Some("0")
        );
        assert_eq!(
            rw2_hdrs
                .get("x-prometheus-remote-write-exemplars-written")
                .and_then(|v| v.to_str().ok()),
            Some("0")
        );

        runtime.close().expect("close phase 1");
    }

    for node_idx in 1..=3 {
        let node_dir = dir.path().join(format!("node-{node_idx}"));
        assert!(node_dir.join("MANIFEST").exists());
    }

    // Phase 2: Reopen from `<cluster_dir>` and verify both compacted L1 parts and uncheckpointed WAL tail!
    {
        let mut cfg = ClusterRuntimeConfig::new(dir.path());
        cfg.node_count = 3;
        cfg.tablet_count = 32;
        let runtime = ClusterRuntime::open(cfg).expect("reopen phase 2");
        let app = ClusterHttpApp::new(Arc::clone(&runtime));

        let (code, _, body) = send_http1(
            &app,
            Request::get("/r/team:alpha/api/v1/query?query=sum(disk_bytes_total)&time=160")
                .header("host", "hourwing")
                .body(Full::new(Bytes::new()))
                .expect("req"),
        )
        .await;
        assert_eq!(code, StatusCode::OK);
        let q1: JsonValue = serde_json::from_slice(&body).expect("json");
        assert_eq!(q1["data"]["result"][0]["value"][1], json!("190"));

        let (code2, _, body2) = send_http1(
            &app,
            Request::get("/r/team:alpha/api/v1/query?query=sum(rw2_events_total)&time=160")
                .header("host", "hourwing")
                .body(Full::new(Bytes::new()))
                .expect("req"),
        )
        .await;
        assert_eq!(code2, StatusCode::OK);
        let q2: JsonValue = serde_json::from_slice(&body2).expect("json");
        assert_eq!(q2["data"]["result"][0]["value"][1], json!("25"));

        // Verify start_timestamp_ms survives on BOTH sample index 0 (time=100) and sample index 1 (time=160).
        for t in [100, 160] {
            let (st_code, _, st_body) = send_http1(
                &app,
                Request::get(format!(
                    "/r/team:alpha/api/v1/query?query=start_timestamp(rw2_events_total)&time={t}"
                ))
                .header("host", "hourwing")
                .body(Full::new(Bytes::new()))
                .expect("req"),
            )
            .await;
            assert_eq!(st_code, StatusCode::OK);
            let qst: JsonValue = serde_json::from_slice(&st_body).expect("json");
            assert_eq!(
                qst["data"]["result"][0]["value"][1],
                json!("90"),
                "start_timestamp mismatch at time={t}"
            );
        }

        let (mcode, _, mbody) = send_http1(
            &app,
            Request::get("/r/team:alpha/api/v1/metadata")
                .header("host", "hourwing")
                .body(Full::new(Bytes::new()))
                .expect("req"),
        )
        .await;
        assert_eq!(mcode, StatusCode::OK);
        let meta: JsonValue = serde_json::from_slice(&mbody).expect("json");
        assert_eq!(
            meta["data"]["disk_bytes_total"][0]["help"],
            json!("total disk bytes")
        );
        assert_eq!(
            meta["data"]["rw2_events_total"][0]["help"],
            json!("rw2 counter help")
        );

        runtime.close().expect("close phase 2");
    }
}

#[tokio::test]
async fn distributed_pushdown_bit_equivalence_across_32_tablets_and_automatic_m4_fallback() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut cfg = ClusterRuntimeConfig::new(dir.path());
    cfg.node_count = 3;
    cfg.tablet_count = 32;
    let runtime = ClusterRuntime::open(cfg).expect("open 32-tablet cluster");
    let app = ClusterHttpApp::new(Arc::clone(&runtime));

    let mut raw_write = Vec::new();
    let mut oracle_series = Vec::new();
    let namespaces = ["ns-alpha", "ns-beta", "ns-gamma", "ns-delta"];
    let zones = ["az-1", "az-2"];
    let step_times = [60_000i64, 120_000, 180_000, 240_000, 300_000];

    for idx in 0..64u32 {
        let ns = namespaces[(idx as usize) % namespaces.len()];
        let az = zones[(idx as usize) % zones.len()];
        let pod = format!("pod-{idx:03}");
        let mut remote_pts = Vec::with_capacity(step_times.len());
        let mut prom_pts = Vec::with_capacity(step_times.len());
        let mut val = f64::from(idx + 1) * 1.25;
        for (step_i, &ts) in step_times.iter().enumerate() {
            if idx % 11 == 0 && step_i == 3 {
                val = 3.5;
            } else {
                val += f64::from((idx % 7) + 1) * 2.75 + (step_i as f64) * 0.5;
            }
            remote_pts.push(RemoteSample {
                timestamp: ts,
                value: val,
            });
            prom_pts.push(PromSample {
                timestamp: ts,
                start_timestamp: 0,
                value: SampleValue::Float(val),
            });
        }

        push_rw1_series(
            &mut raw_write,
            &[
                ("__name__", "rpc_calls_total"),
                ("az", az),
                ("job", "api"),
                ("namespace", ns),
                ("pod", &pod),
            ],
            &remote_pts,
        );
        oracle_series.push(PromSeries {
            labels: PromLabels::from([
                ("__name__".to_owned(), "rpc_calls_total".to_owned()),
                ("az".to_owned(), az.to_owned()),
                ("job".to_owned(), "api".to_owned()),
                ("namespace".to_owned(), ns.to_owned()),
                ("pod".to_owned(), pod.clone()),
            ]),
            samples: prom_pts,
        });

        let ratio_val = 2.0 + f64::from(idx % 3);
        push_rw1_series(
            &mut raw_write,
            &[
                ("__name__", "up_ratio"),
                ("az", az),
                ("job", "api"),
                ("namespace", ns),
                ("pod", &pod),
            ],
            &[
                RemoteSample {
                    timestamp: 240_000,
                    value: ratio_val,
                },
                RemoteSample {
                    timestamp: 300_000,
                    value: ratio_val,
                },
            ],
        );
        oracle_series.push(PromSeries {
            labels: PromLabels::from([
                ("__name__".to_owned(), "up_ratio".to_owned()),
                ("az".to_owned(), az.to_owned()),
                ("job".to_owned(), "api".to_owned()),
                ("namespace".to_owned(), ns.to_owned()),
                ("pod".to_owned(), pod.clone()),
            ]),
            samples: vec![
                PromSample {
                    timestamp: 240_000,
                    start_timestamp: 0,
                    value: SampleValue::Float(ratio_val),
                },
                PromSample {
                    timestamp: 300_000,
                    start_timestamp: 0,
                    value: SampleValue::Float(ratio_val),
                },
            ],
        });
    }

    push_rw1_series(
        &mut raw_write,
        &[
            ("__name__", "target_info"),
            ("job", "api"),
            ("version", "v3.16.0"),
        ],
        &[RemoteSample {
            timestamp: 300_000,
            value: 1.0,
        }],
    );
    oracle_series.push(PromSeries {
        labels: PromLabels::from([
            ("__name__".to_owned(), "target_info".to_owned()),
            ("job".to_owned(), "api".to_owned()),
            ("version".to_owned(), "v3.16.0".to_owned()),
        ]),
        samples: vec![PromSample {
            timestamp: 300_000,
            start_timestamp: 0,
            value: SampleValue::Float(1.0),
        }],
    });

    push_rw1_series(
        &mut raw_write,
        &[("__name__", "memory_usage_bytes"), ("job", "api")],
        &[
            RemoteSample {
                timestamp: 240_000,
                value: 100.0,
            },
            RemoteSample {
                timestamp: 300_000,
                value: 160.0,
            },
        ],
    );
    oracle_series.push(PromSeries {
        labels: PromLabels::from([
            ("__name__".to_owned(), "memory_usage_bytes".to_owned()),
            ("job".to_owned(), "api".to_owned()),
        ]),
        samples: vec![
            PromSample {
                timestamp: 240_000,
                start_timestamp: 0,
                value: SampleValue::Float(100.0),
            },
            PromSample {
                timestamp: 300_000,
                start_timestamp: 0,
                value: SampleValue::Float(160.0),
            },
        ],
    });

    let (wcode, _, _) = send_http1(
        &app,
        Request::post("/api/v1/write")
            .header("host", "hourwing")
            .header("content-type", "application/x-protobuf")
            .header("content-encoding", "snappy")
            .body(Full::new(Bytes::from(snappy_compress(&raw_write))))
            .expect("write"),
    )
    .await;
    assert_eq!(wcode, StatusCode::NO_CONTENT);

    let oracle_src = MemorySource {
        series: oracle_series,
    };

    // 1) Differential verification of Track-2 `u32` SymbolId pushdown queries (instant + range) across 32 tablets!
    let pushdown_queries = [
        "sum(rpc_calls_total)",
        "sum by (namespace) (rate(rpc_calls_total[3m]))",
        "avg without (pod) (irate(rpc_calls_total[3m]))",
        "min by (az) (avg_over_time(rpc_calls_total[4m]))",
        "max by (namespace, az) (sum_over_time(rpc_calls_total[4m]))",
        "count by (namespace) (last_over_time(rpc_calls_total[2m]))",
        "group by (az) (rpc_calls_total)",
        "topk(3, rate(rpc_calls_total[4m]))",
        "bottomk(2, rpc_calls_total)",
    ];

    for q_str in pushdown_queries {
        let before = runtime.metrics_snapshot().pushdown_queries_executed;

        let uri = format!(
            "/api/v1/query?{}",
            form_urlencoded::Serializer::new(String::new())
                .append_pair("query", q_str)
                .append_pair("time", "300")
                .finish()
        );
        let (code, _, body) = send_http1(
            &app,
            Request::get(&uri)
                .header("host", "hourwing")
                .body(Full::new(Bytes::new()))
                .expect("req"),
        )
        .await;
        assert_eq!(code, StatusCode::OK, "instant pushdown failed for {q_str}");
        let got_json: JsonValue = serde_json::from_slice(&body).expect("json");

        let parsed = parse_query(q_str).expect("parse");
        let mut ev = Evaluator::new(&oracle_src).with_query_positions(&parsed);
        let expected_val = ev.instant(parsed.expr(), 300_000).expect("oracle instant");
        assert_prom_vector_matches_json(&expected_val, &got_json["data"]["result"], q_str);

        let r_uri = format!(
            "/api/v1/query_range?{}",
            form_urlencoded::Serializer::new(String::new())
                .append_pair("query", q_str)
                .append_pair("start", "180")
                .append_pair("end", "300")
                .append_pair("step", "60s")
                .finish()
        );
        let (rcode, _, rbody) = send_http1(
            &app,
            Request::get(&r_uri)
                .header("host", "hourwing")
                .body(Full::new(Bytes::new()))
                .expect("req"),
        )
        .await;
        assert_eq!(rcode, StatusCode::OK, "range pushdown failed for {q_str}");
        let got_rjson: JsonValue = serde_json::from_slice(&rbody).expect("rjson");

        let mut rev = Evaluator::new(&oracle_src).with_query_positions(&parsed);
        let timing =
            QueryRange::from_nanos(180_000_000_000, 300_000_000_000, 60_000_000_000).expect("qr");
        let expected_rval = rev
            .range_with_timing(parsed.expr(), timing)
            .expect("oracle range");
        assert_prom_matrix_matches_json(&expected_rval, &got_rjson["data"]["result"], q_str);

        let after = runtime.metrics_snapshot().pushdown_queries_executed;
        assert_eq!(
            after,
            before + 2,
            "expected pushdown_queries_executed to increment by 2 for {q_str}"
        );
    }

    // 2) Verify automatic M4 fallback (`quantile`, binary join, `info()`, and non-counter `rate` info annotation)!
    let fallback_queries = [
        ("quantile by (namespace) (0.9, rpc_calls_total)", false),
        ("sum by (namespace) (rpc_calls_total / up_ratio)", false),
        ("count(info(rpc_calls_total))", false),
        ("sum(rate(memory_usage_bytes[2m]))", true),
    ];

    for (q_str, expect_info_annotation) in fallback_queries {
        let before_fb = runtime.metrics_snapshot().fallback_queries_executed;
        let uri = format!(
            "/api/v1/query?{}",
            form_urlencoded::Serializer::new(String::new())
                .append_pair("query", q_str)
                .append_pair("time", "300")
                .finish()
        );
        let (code, _, body) = send_http1(
            &app,
            Request::get(&uri)
                .header("host", "hourwing")
                .body(Full::new(Bytes::new()))
                .expect("req"),
        )
        .await;
        assert_eq!(code, StatusCode::OK, "fallback query failed for {q_str}");
        let got_json: JsonValue = serde_json::from_slice(&body).expect("json");

        let parsed = parse_query(q_str).expect("parse");
        let mut ev = Evaluator::new(&oracle_src).with_query_positions(&parsed);
        let expected_val = ev.instant(parsed.expr(), 300_000).expect("oracle fallback");
        assert_prom_vector_matches_json(&expected_val, &got_json["data"]["result"], q_str);

        if expect_info_annotation {
            let infos = got_json["infos"].as_array().expect("expected infos array");
            assert!(
                infos.iter().any(|s| s
                    .as_str()
                    .is_some_and(|t| t.contains("might not be a counter"))),
                "expected counter-name info annotation in {got_json}"
            );
        }

        let after_fb = runtime.metrics_snapshot().fallback_queries_executed;
        assert_eq!(
            after_fb,
            before_fb + 1,
            "expected fallback_queries_executed to increment for {q_str}"
        );
    }

    let (mcode, _, mbody) = send_http1(
        &app,
        Request::get("/metrics")
            .header("host", "hourwing")
            .body(Full::new(Bytes::new()))
            .expect("req"),
    )
    .await;
    assert_eq!(mcode, StatusCode::OK);
    let metrics_text = String::from_utf8_lossy(&mbody);
    assert!(metrics_text.contains("hourwing_pushdown_queries_executed 18"));
    assert!(metrics_text.contains("hourwing_fallback_queries_executed 4"));

    runtime.close().expect("clean close");
}

#[tokio::test]
async fn histogram_range_merges_buckets_before_quantiles_and_preserves_sparse_steps() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = ClusterRuntimeConfig::new(dir.path());
    cfg.node_count = 3;
    cfg.tablet_count = 32;
    let runtime = ClusterRuntime::open(cfg).unwrap();
    let app = ClusterHttpApp::new(Arc::clone(&runtime));
    let mut write = Vec::new();
    let mut source = MemorySource::default();
    for zone in ["east", "west"] {
        for pod in ["a", "b", "c"] {
            for (le, factor) in [
                ("1", 2),
                ("2", if zone == "east" { 1 } else { 3 }),
                ("+Inf", 4),
            ] {
                let labels = [
                    ("__name__", "time_bucket"),
                    ("le", le),
                    ("pod", pod),
                    ("zone", zone),
                ];
                let points: Vec<_> = (1..=7)
                    .filter(|t| !(le == "+Inf" && *t == 4))
                    .map(|t| RemoteSample {
                        timestamp: t * 1000,
                        value: ((if pod == "a" { t % 5 } else { t }) * factor) as f64,
                    })
                    .collect();
                push_rw1_series(&mut write, &labels, &points);
                source.series.push(PromSeries {
                    labels: labels
                        .into_iter()
                        .map(|(k, v)| (k.to_owned(), v.to_owned()))
                        .collect(),
                    samples: points
                        .iter()
                        .map(|s| PromSample {
                            timestamp: s.timestamp,
                            start_timestamp: 0,
                            value: SampleValue::Float(s.value),
                        })
                        .collect(),
                });
            }
        }
    }
    let (status, _, _) = send_http1(
        &app,
        Request::post("/api/v1/write")
            .header("host", "hourwing")
            .header("content-type", "application/x-protobuf")
            .header("content-encoding", "snappy")
            .body(Full::new(Bytes::from(snappy_compress(&write))))
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let histogram = "histogram_quantile(0.5, sum by(le,zone) (rate(time_bucket{pod!=\"d\"}[2s])))";
    for (expr, pushes) in [
        (histogram.to_owned(), 1),
        (format!("abs({histogram}) * 2"), 1),
        (histogram.replace("0.5", "1.5"), 1),
        (histogram.replace("0.5", "time()"), 0),
    ] {
        let query = parse_query(&expr).unwrap();
        let mut reference = Evaluator::new(&source).with_query_positions(&query);
        reference.reuse_windows = false;
        let expected = reference.range(query.expr(), 2000, 7000, 1000).unwrap();
        let (warnings, infos) = reference.annotations(&expr);
        let before = runtime.metrics_snapshot().pushdown_queries_executed;
        let params = form_urlencoded::Serializer::new(String::new())
            .append_pair("query", &expr)
            .append_pair("start", "2")
            .append_pair("end", "7")
            .append_pair("step", "1")
            .finish();
        let (status, _, body) = send_http1(
            &app,
            Request::get(format!("/api/v1/query_range?{params}"))
                .header("host", "hourwing")
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{expr}: {body:?}");
        let got: JsonValue = serde_json::from_slice(&body).unwrap();
        let result = &got["data"]["result"];
        assert_prom_matrix_matches_json(&expected, result, &expr);
        assert_eq!(result[0]["metric"], json!({"zone":"east"}));
        assert_eq!(result[1]["metric"], json!({"zone":"west"}));
        for (field, expected) in [("warnings", warnings), ("infos", infos)] {
            assert_eq!(
                got.get(field).cloned().unwrap_or_else(|| json!([])),
                json!(expected),
                "{expr} {field}"
            );
        }
        assert_eq!(
            runtime.metrics_snapshot().pushdown_queries_executed - before,
            pushes
        );
        assert_eq!(runtime.metrics_snapshot().storage_rate_queries, 0);
    }
    runtime.close().unwrap();
}

#[tokio::test]
async fn fail_closed_503_on_unrecovered_coverage_gap_with_tenant_redaction() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut cfg = ClusterRuntimeConfig::new(dir.path());
    cfg.node_count = 3;
    cfg.tablet_count = 32;
    let runtime = ClusterRuntime::open(cfg).expect("open cluster");
    let app = ClusterHttpApp::new(Arc::clone(&runtime));

    let mut raw = Vec::new();
    push_rw1_series(
        &mut raw,
        &[("__name__", "cpu_seconds_total"), ("host", "n1")],
        &[RemoteSample {
            timestamp: 500_000,
            value: 42.0,
        }],
    );
    let (wcode, _, _) = send_http1(
        &app,
        Request::post("/r/acme:core/api/v1/write")
            .header("host", "hourwing")
            .header("content-type", "application/x-protobuf")
            .header("content-encoding", "snappy")
            .body(Full::new(Bytes::from(snappy_compress(&raw))))
            .expect("req"),
    )
    .await;
    assert_eq!(wcode, StatusCode::NO_CONTENT);

    // Find one of the 4 macro-segment tablets owned by `acme:core` and inject an unrecovered backfill gap!
    let snap = runtime
        .control_plane()
        .routing_snapshot(hourwing_tablet_contract::MonoInstant(2_000_000_000))
        .expect("snap");
    let scope_id = snap
        .resolve_scope_id(&RouteKey::parse_user_key("acme:core").expect("rk"))
        .expect("scope_id");
    let targets = snap
        .resolve_query_tablets_for_scope(scope_id, TimeRange::inclusive(0, 600_000).expect("tr"))
        .expect("targets");
    assert_eq!(targets.len(), 4);
    let (_, target_tablet) = targets[0];
    let gap_tablet_id: TabletId = target_tablet.tablet_id;
    let gap_primary_node: NodeId = target_tablet.primary.node_id;
    let gap_slot_range: SlotRange = target_tablet.slot_range;

    let gapped_coverage = CoverageManifest::new_enrolling_with_backfill(
        ScopeGroupId::SHARED,
        gap_tablet_id,
        gap_slot_range,
        Epoch(2),
        TabletSeq(5),
        Some(TimeRange::inclusive(0, 600_000).expect("tr")),
        NodeId(99), // Unreachable/absent donor node -> unrecovered coverage gap!
    )
    .expect("gapped coverage");

    runtime
        .install_tablet_coverage(
            gap_primary_node,
            gap_tablet_id,
            TabletRole::Primary,
            gapped_coverage,
        )
        .expect("install gap");

    // 1) PromQL query MUST fail closed with 503 Service Unavailable and tenant-redacted `shard-<hex>`!
    let (qcode, _, qbody) = send_http1(
        &app,
        Request::get("/r/acme:core/api/v1/query?query=sum(cpu_seconds_total)&time=500")
            .header("host", "hourwing")
            .body(Full::new(Bytes::new()))
            .expect("req"),
    )
    .await;
    assert_eq!(qcode, StatusCode::SERVICE_UNAVAILABLE, "{qbody:?}");
    let qerr: JsonValue = serde_json::from_slice(&qbody).expect("json error");
    assert_eq!(qerr["status"], json!("error"));
    assert_eq!(qerr["errorType"], json!("unavailable"));
    let err_msg = qerr["error"].as_str().expect("error msg");
    assert!(
        err_msg.contains("shard-"),
        "expected redacted shard ref: {err_msg}"
    );
    assert!(
        !err_msg.contains("NodeId"),
        "must not leak physical NodeId to tenant: {err_msg}"
    );

    // 2) Series discovery MUST ALSO fail closed with 503 Service Unavailable!
    let (scode, _, _) = send_http1(
        &app,
        Request::get("/r/acme:core/api/v1/series?match%5B%5D=cpu_seconds_total")
            .header("host", "hourwing")
            .body(Full::new(Bytes::new()))
            .expect("req"),
    )
    .await;
    assert_eq!(scode, StatusCode::SERVICE_UNAVAILABLE);

    for endpoint in ["series/count", "status/tsdb"] {
        let (status, _, _) = send_http1(
            &app,
            Request::get(format!("/r/acme:core/api/v1/{endpoint}"))
                .header("host", "hourwing")
                .body(Full::new(Bytes::new()))
                .expect("inspection request"),
        )
        .await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{endpoint}");
    }

    runtime.close().expect("clean close");
}

fn assert_prom_vector_matches_json(expected: &PromValue, got: &JsonValue, query: &str) {
    let PromValue::Vector(samples) = expected else {
        panic!("expected Vector for {query}");
    };
    let arr = got.as_array().expect("result array");
    assert_eq!(arr.len(), samples.len(), "vector len mismatch on {query}");
    let mut exp_map = std::collections::BTreeMap::new();
    for s in samples {
        let mut m = serde_json::Map::new();
        for (k, v) in &s.labels {
            m.insert(String::from_utf8_lossy(k.as_bytes()).into_owned(), json!(v));
        }
        let SampleValue::Float(fv) = s.value else {
            panic!("expected float in {query}");
        };
        exp_map.insert(format!("{m:?}"), fv);
    }

    let mut got_map = std::collections::BTreeMap::new();
    for item in arr {
        let m = item["metric"].as_object().expect("metric obj");
        let fv: f64 = item["value"][1]
            .as_str()
            .expect("val str")
            .parse()
            .expect("parse f64");
        got_map.insert(format!("{m:?}"), fv);
    }

    for (k, exp_v) in exp_map {
        let got_v = got_map
            .get(&k)
            .copied()
            .unwrap_or_else(|| panic!("missing group {k} in {query}"));
        if exp_v.is_nan() {
            assert!(
                got_v.is_nan(),
                "expected NaN for {k} in {query}, got {got_v}"
            );
        } else {
            assert_eq!(
                got_v.to_bits(),
                exp_v.to_bits(),
                "bit mismatch for {k} in {query}: got {got_v} vs expected {exp_v}"
            );
        }
    }
}

fn assert_prom_matrix_matches_json(expected: &PromValue, got: &JsonValue, query: &str) {
    let PromValue::Matrix(series_list) = expected else {
        panic!("expected Matrix for {query}");
    };
    let arr = got.as_array().expect("matrix array");
    assert_eq!(
        arr.len(),
        series_list.len(),
        "matrix series len mismatch on {query}"
    );
    for (exp_s, got_item) in series_list.iter().zip(arr) {
        let got_vals = got_item["values"].as_array().expect("values array");
        assert_eq!(
            got_vals.len(),
            exp_s.samples.len(),
            "matrix points len mismatch on {query}"
        );
        for (exp_pt, got_pt) in exp_s.samples.iter().zip(got_vals) {
            let got_ts = (got_pt[0].as_f64().expect("ts") * 1000.0).round() as i64;
            assert_eq!(got_ts, exp_pt.timestamp, "ts mismatch on {query}");
            let SampleValue::Float(exp_f) = exp_pt.value else {
                panic!("expected float matrix sample");
            };
            let got_f: f64 = got_pt[1]
                .as_str()
                .expect("val str")
                .parse()
                .expect("parse f64");
            if exp_f.is_nan() {
                assert!(got_f.is_nan());
            } else {
                assert_eq!(
                    got_f.to_bits(),
                    exp_f.to_bits(),
                    "matrix bit mismatch at ts={} on {query}: got {got_f} vs expected {exp_f}",
                    exp_pt.timestamp
                );
            }
        }
    }
}

#[tokio::test]
async fn tenant_prefixed_global_endpoints_are_blocked_and_malformed_writes_do_not_allocate_routes()
{
    let dir = tempfile::tempdir().expect("tempdir");
    let mut cfg = ClusterRuntimeConfig::new(dir.path());
    cfg.node_count = 3;
    cfg.tablet_count = 8;
    let runtime = ClusterRuntime::open(cfg).expect("open cluster");
    let app = ClusterHttpApp::new(Arc::clone(&runtime));

    // Unprefixed global endpoints work, while `/r/<tenant>/...` forms must return 404.
    for path in ["/health", "/-/healthy", "/-/ready", "/metrics"] {
        let (ok_code, _, _) = send_http1(
            &app,
            Request::get(path)
                .header("host", "hourwing")
                .body(Full::new(Bytes::new()))
                .expect("req"),
        )
        .await;
        assert_eq!(ok_code, StatusCode::OK, "expected 200 on unprefixed {path}");

        let prefixed = format!("/r/tenant_a{path}");
        let (blocked_code, _, _) = send_http1(
            &app,
            Request::get(&prefixed)
                .header("host", "hourwing")
                .body(Full::new(Bytes::new()))
                .expect("req"),
        )
        .await;
        assert_eq!(
            blocked_code,
            StatusCode::NOT_FOUND,
            "tenant-prefixed {prefixed} must return 404"
        );
    }

    for admin_path in [
        "/r/tenant_a/api/v1/status/cluster",
        "/r/tenant_a/internal/checkpoint",
        "/r/tenant_a/internal/force_merge",
    ] {
        let (code, _, _) = send_http1(
            &app,
            Request::get(admin_path)
                .header("host", "hourwing")
                .body(Full::new(Bytes::new()))
                .expect("req"),
        )
        .await;
        assert_eq!(
            code,
            StatusCode::NOT_FOUND,
            "tenant-prefixed {admin_path} must return 404"
        );
    }

    // Malformed protobuf on an unknown RouteKey must return 400 and NOT allocate a ScopeId.
    let (bad_code, _, _) = send_http1(
        &app,
        Request::post("/r/junk_malformed/api/v1/write")
            .header("host", "hourwing")
            .header("content-type", "application/x-protobuf")
            .header("content-encoding", "snappy")
            .body(Full::new(Bytes::from(snappy_compress(&[0xff, 0xff, 0xff]))))
            .expect("req"),
    )
    .await;
    assert_eq!(bad_code, StatusCode::BAD_REQUEST);

    // Semantically invalid Remote Write (series with no labels) on an unknown RouteKey must return 400 and NOT allocate a ScopeId.
    let mut labelless_raw = Vec::new();
    push_rw1_series(
        &mut labelless_raw,
        &[],
        &[RemoteSample {
            timestamp: 100_000,
            value: 1.0,
        }],
    );
    let (sem_bad_code, _, _) = send_http1(
        &app,
        Request::post("/r/junk_labelless/api/v1/write")
            .header("host", "hourwing")
            .header("content-type", "application/x-protobuf")
            .header("content-encoding", "snappy")
            .body(Full::new(Bytes::from(snappy_compress(&labelless_raw))))
            .expect("req"),
    )
    .await;
    assert_eq!(sem_bad_code, StatusCode::BAD_REQUEST);

    // Duplicate label names and > MAX_LABELS (512) on unknown RouteKeys must return 400 and NOT allocate a ScopeId.
    let mut dup_raw = Vec::new();
    push_rw1_series(
        &mut dup_raw,
        &[("__name__", "m"), ("dup", "1"), ("dup", "2")],
        &[RemoteSample {
            timestamp: 100_000,
            value: 1.0,
        }],
    );
    let (dup_code, _, _) = send_http1(
        &app,
        Request::post("/r/junk_duplabel/api/v1/write")
            .header("host", "hourwing")
            .header("content-type", "application/x-protobuf")
            .header("content-encoding", "snappy")
            .body(Full::new(Bytes::from(snappy_compress(&dup_raw))))
            .expect("req"),
    )
    .await;
    assert_eq!(dup_code, StatusCode::BAD_REQUEST);

    let too_many_owned: Vec<(String, String)> = (0..513)
        .map(|i| (format!("l{i:03}"), "v".to_owned()))
        .collect();
    let too_many_refs: Vec<(&str, &str)> = too_many_owned
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    let mut too_many_raw = Vec::new();
    push_rw1_series(
        &mut too_many_raw,
        &too_many_refs,
        &[RemoteSample {
            timestamp: 100_000,
            value: 1.0,
        }],
    );
    let (many_code, _, _) = send_http1(
        &app,
        Request::post("/r/junk_toomanylabels/api/v1/write")
            .header("host", "hourwing")
            .header("content-type", "application/x-protobuf")
            .header("content-encoding", "snappy")
            .body(Full::new(Bytes::from(snappy_compress(&too_many_raw))))
            .expect("req"),
    )
    .await;
    assert_eq!(many_code, StatusCode::BAD_REQUEST);

    let snap = runtime
        .control_plane()
        .routing_snapshot(hourwing_tablet_contract::MonoInstant(0))
        .expect("snapshot");
    for rk in [
        "junk_malformed",
        "junk_labelless",
        "junk_duplabel",
        "junk_toomanylabels",
    ] {
        assert!(
            snap.directory()
                .resolve_scope_id(&hourwing_router::RouteKey::parse(rk).expect("rk"))
                .is_none(),
            "invalid write on {rk} must not allocate a ScopeId"
        );
    }

    // `/api/v1/export` must reject excessive selector counts with 422 cost_limit before parsing past the cap.
    let mut query = String::from("/api/v1/export?");
    for i in 0..33 {
        if i > 0 {
            query.push('&');
        }
        query.push_str(&format!("match%5B%5D=m{i}"));
    }
    let (exp_code, _, _) = send_http1(
        &app,
        Request::get(&query)
            .header("host", "hourwing")
            .body(Full::new(Bytes::new()))
            .expect("req"),
    )
    .await;
    assert_eq!(exp_code, StatusCode::UNPROCESSABLE_ENTITY);

    // `/api/v1/export` must also reject selectors exceeding per-selector matcher limit (65 > 64) during parsing.
    let mut many_matchers = String::from("{");
    for i in 0..65 {
        if i > 0 {
            many_matchers.push(',');
        }
        many_matchers.push_str(&format!("k{i}=\"v\""));
    }
    many_matchers.push('}');
    let matcher_uri = format!(
        "/api/v1/export?{}",
        form_urlencoded::Serializer::new(String::new())
            .append_pair("match[]", &many_matchers)
            .finish()
    );
    let (matcher_code, _, _) = send_http1(
        &app,
        Request::get(&matcher_uri)
            .header("host", "hourwing")
            .body(Full::new(Bytes::new()))
            .expect("req"),
    )
    .await;
    assert_eq!(matcher_code, StatusCode::UNPROCESSABLE_ENTITY);

    runtime.close().expect("close");
}
