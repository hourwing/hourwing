// SPDX-License-Identifier: Apache-2.0
//! End-to-end integration tests for:
//! - Single-binary compute/storage role separation (`--role=storage` + stateless `--role=gateway`)
//! - Built-in self-monitoring into isolated RouteKey `hourwing-internal`
//! - Unified `GET /api/v1/status/cluster` topology/Raft/tablet inspection API.

use bytes::Bytes;
use hourwing_cluster::http_server::handle_http_request;
use hourwing_cluster::product::{
    create_peer_certificates, GatewayNode, ProductNode, ProductOpenOptions,
};
use hourwing_cluster::{NodeRole, SELF_MONITORING_ROUTE_KEY};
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
    let deadline = Instant::now() + Duration::from_secs(15);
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

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("wall clock")
        .as_millis() as i64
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
    runtime: Arc<hourwing_cluster::runtime::ClusterRuntime>,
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn separated_storage_and_stateless_gateways_with_self_monitoring() {
    let temp = tempfile::tempdir().expect("tempdir");
    let manifest_path = temp.path().join("cluster.json");
    let tls = temp.path().join("tls");
    create_peer_certificates(&tls).expect("issue peer TLS identities");

    // Reserve distinct ephemeral sockets for all storage PeerRpc and HTTP endpoints up front.
    let mut rpc_listeners: BTreeMap<u64, TcpListener> = (1u64..=3)
        .map(|id| (id, TcpListener::bind("127.0.0.1:0").expect("bind rpc")))
        .collect();
    let mut storage_http_listeners: BTreeMap<u64, TcpListener> = (1u64..=3)
        .map(|id| (id, TcpListener::bind("127.0.0.1:0").expect("bind http")))
        .collect();
    let gw1_listener = TcpListener::bind("127.0.0.1:0").expect("bind gw1 http");
    let gw2_listener = TcpListener::bind("127.0.0.1:0").expect("bind gw2 http");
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

    let manifest = json!({
        "cluster": "role-sep-e2e",
        "peers": peers,
        "tablets": 4,
        "retention_period": "7d",
        "self_monitoring": true,
        "self_monitoring_interval": "500ms"
    });
    std::fs::write(
        &manifest_path,
        serde_json::to_vec_pretty(&manifest).expect("manifest json"),
    )
    .expect("write manifest");

    // Open all 3 dedicated storage nodes (`--role=storage`) before dropping any listener.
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

    // Start storage nodes sequentially (node 1 last) while unstarted sockets stay bound.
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

    // Open 2 pure stateless gateways (`--role=gateway`, ZERO disk, ZERO node ID, ZERO bootstrap).
    let gw_opts = ProductOpenOptions {
        role: NodeRole::Gateway,
        ..ProductOpenOptions::default()
    };
    let gw1 = Arc::new(
        GatewayNode::open(&manifest_path, &tls.join("gateway"), gw_opts.clone())
            .expect("open gateway 1"),
    );
    let gw2 = Arc::new(
        GatewayNode::open(&manifest_path, &tls.join("gateway"), gw_opts).expect("open gateway 2"),
    );

    let gw1_addr = gw1_listener.local_addr().expect("gw1 addr");
    let gw1_listen = gw1_addr.to_string();
    drop(gw1_listener);
    let mut gw1_task = {
        let gw = Arc::clone(&gw1);
        tokio::spawn(async move { gw.serve(&gw1_listen).await })
    };
    wait_for_http_healthy(gw1_addr, "gateway-1", &mut gw1_task).await;
    tasks.insert("gateway-1".to_owned(), gw1_task);

    let gw2_addr = gw2_listener.local_addr().expect("gw2 addr");
    let gw2_listen = gw2_addr.to_string();
    drop(gw2_listener);
    let mut gw2_task = {
        let gw = Arc::clone(&gw2);
        tokio::spawn(async move { gw.serve(&gw2_listen).await })
    };
    wait_for_http_healthy(gw2_addr, "gateway-2", &mut gw2_task).await;
    tasks.insert("gateway-2".to_owned(), gw2_task);

    // Wait for Raft election, catalog bootstrap, and active primary leases via Gateway 1 `/-/ready`.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        assert_tasks_alive(&mut tasks, "waiting for cluster readiness").await;
        let (st, _) = send_req(
            Arc::clone(gw1.runtime()),
            Method::GET,
            "/-/ready",
            Bytes::new(),
            false,
        )
        .await;
        assert_tasks_alive(&mut tasks, "waiting for cluster readiness").await;
        if st == StatusCode::OK {
            let (st_cluster, body) = send_req(
                Arc::clone(gw1.runtime()),
                Method::GET,
                "/api/v1/status/cluster",
                Bytes::new(),
                false,
            )
            .await;
            if st_cluster == StatusCode::OK {
                let doc: Value = serde_json::from_slice(&body).expect("status json");
                let tablets = doc["data"]["tablets"].as_array();
                let all_leases = tablets.is_some_and(|t| {
                    t.len() == 4
                        && t.iter()
                            .all(|e| e["primary_lease_valid"].as_bool().unwrap_or(false))
                });
                if all_leases {
                    break;
                }
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for separated 3-storage + 2-gateway cluster readiness"
        );
        tokio::time::sleep(Duration::from_millis(150)).await;
    }

    // 1. Storage nodes MUST reject external client writes & queries with 403 Forbidden,
    //    while allowing /-/ready, /metrics, and /api/v1/status/cluster.
    let s1_rt = Arc::clone(storage_nodes[0].runtime());
    let sample_ts = now_ms();
    let write_body = encode_rw1(&[(
        &[("__name__", "acme_http_requests_total"), ("env", "prod")],
        &[
            (sample_ts - 120_000, 100.0),
            (sample_ts - 60_000, 220.0),
            (sample_ts, 340.0),
        ],
    )]);

    let (st_write, body_write) = send_req(
        Arc::clone(&s1_rt),
        Method::POST,
        "/r/tenant-a/api/v1/write",
        write_body.clone(),
        true,
    )
    .await;
    assert_eq!(st_write, StatusCode::FORBIDDEN);
    assert!(
        String::from_utf8_lossy(&body_write).contains("storage-only role"),
        "expected storage-only role message, got {}",
        String::from_utf8_lossy(&body_write)
    );

    let (st_query, _) = send_req(
        Arc::clone(&s1_rt),
        Method::GET,
        "/r/tenant-a/api/v1/query?query=acme_http_requests_total",
        Bytes::new(),
        false,
    )
    .await;
    assert_eq!(st_query, StatusCode::FORBIDDEN);

    let (st_labels, _) = send_req(
        Arc::clone(&s1_rt),
        Method::GET,
        "/r/tenant-a/api/v1/labels",
        Bytes::new(),
        false,
    )
    .await;
    assert_eq!(st_labels, StatusCode::FORBIDDEN);

    let (st_metrics, metrics_body) = send_req(
        Arc::clone(&s1_rt),
        Method::GET,
        "/metrics",
        Bytes::new(),
        false,
    )
    .await;
    assert_eq!(st_metrics, StatusCode::OK);
    let metrics_text = String::from_utf8_lossy(&metrics_body);
    assert!(metrics_text.contains("hourwing_node_info{role=\"storage\""));

    // 2. Write via Gateway 1 -> Read back strongly via Gateway 2.
    let (st_gw1_write, gw1_write_body) = send_req(
        Arc::clone(gw1.runtime()),
        Method::POST,
        "/r/tenant-a/api/v1/write",
        write_body,
        true,
    )
    .await;
    assert_eq!(
        st_gw1_write,
        StatusCode::NO_CONTENT,
        "gw1 write failed: {}",
        String::from_utf8_lossy(&gw1_write_body)
    );

    let query_uri = format!(
        "/r/tenant-a/api/v1/query?query=acme_http_requests_total&time={}",
        sample_ts as f64 / 1000.0
    );
    let (st_gw2_q, gw2_q_body) = send_req(
        Arc::clone(gw2.runtime()),
        Method::GET,
        &query_uri,
        Bytes::new(),
        false,
    )
    .await;
    assert_eq!(st_gw2_q, StatusCode::OK);
    let q_doc: Value = serde_json::from_slice(&gw2_q_body).expect("gw2 query json");
    let res_arr = q_doc["data"]["result"].as_array().expect("result array");
    assert_eq!(res_arr.len(), 1);
    assert_eq!(res_arr[0]["value"][1].as_str(), Some("340"));

    // Verify PromQL rate() range query through Gateway 2.
    let rate_uri = format!(
        "/r/tenant-a/api/v1/query?query=rate(acme_http_requests_total%5B2m%5D)&time={}",
        sample_ts as f64 / 1000.0
    );
    let (st_rate, rate_body) = send_req(
        Arc::clone(gw2.runtime()),
        Method::GET,
        &rate_uri,
        Bytes::new(),
        false,
    )
    .await;
    assert_eq!(st_rate, StatusCode::OK);
    let rate_doc: Value = serde_json::from_slice(&rate_body).expect("rate json");
    let rate_val: f64 = rate_doc["data"]["result"][0]["value"][1]
        .as_str()
        .expect("rate value")
        .parse()
        .expect("float");
    assert!(
        (rate_val - 2.0).abs() < 0.01,
        "expected rate ~2.0, got {rate_val}"
    );

    // 3. Kill Gateway 1 -> Gateway 2 keeps serving writes & reads with zero Raft/storage disruption.
    let gw1_task = tasks.remove("gateway-1").expect("gateway-1 task");
    gw1_task.abort();
    let _ = gw1_task.await;
    gw1.close().expect("gw1 close");

    let next_ts = sample_ts + 15_000;
    let write_body2 = encode_rw1(&[(
        &[("__name__", "acme_http_requests_total"), ("env", "prod")],
        &[(next_ts, 250.0)],
    )]);
    let (st_gw2_w, _) = send_req(
        Arc::clone(gw2.runtime()),
        Method::POST,
        "/r/tenant-a/api/v1/write",
        write_body2,
        true,
    )
    .await;
    assert_eq!(st_gw2_w, StatusCode::NO_CONTENT);

    let query_uri2 = format!(
        "/r/tenant-a/api/v1/query?query=acme_http_requests_total&time={}",
        next_ts as f64 / 1000.0
    );
    let (st_gw2_q2, gw2_q2_body) = send_req(
        Arc::clone(gw2.runtime()),
        Method::GET,
        &query_uri2,
        Bytes::new(),
        false,
    )
    .await;
    assert_eq!(st_gw2_q2, StatusCode::OK);
    let q2_doc: Value = serde_json::from_slice(&gw2_q2_body).expect("gw2 query 2 json");
    assert_eq!(
        q2_doc["data"]["result"][0]["value"][1].as_str(),
        Some("250")
    );

    // 4. Verify built-in self-monitoring in isolated RouteKey `hourwing-internal`.
    let sm_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let mut saw_storage_and_gateway = false;
    while tokio::time::Instant::now() < sm_deadline {
        assert_tasks_alive(&mut tasks, "waiting for self-monitoring series").await;
        let uri = format!("/r/{SELF_MONITORING_ROUTE_KEY}/api/v1/query?query=hourwing_self_up");
        let (st, body) = send_req(
            Arc::clone(gw2.runtime()),
            Method::GET,
            &uri,
            Bytes::new(),
            false,
        )
        .await;
        if st == StatusCode::OK {
            let doc: Value = serde_json::from_slice(&body).expect("self-mon json");
            if let Some(arr) = doc["data"]["result"].as_array() {
                let has_storage = arr
                    .iter()
                    .any(|s| s["metric"]["role"].as_str() == Some("storage"));
                let has_gateway = arr
                    .iter()
                    .any(|s| s["metric"]["role"].as_str() == Some("gateway"));
                if has_storage && has_gateway {
                    saw_storage_and_gateway = true;
                    break;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert!(
        saw_storage_and_gateway,
        "expected both storage and gateway self-monitoring series in {SELF_MONITORING_ROUTE_KEY}"
    );

    // Confirm strict tenant isolation: neither tenant-a nor default scope can see `hourwing_self_up`.
    for isolated_uri in [
        "/r/tenant-a/api/v1/query?query=hourwing_self_up",
        "/api/v1/query?query=hourwing_self_up",
    ] {
        let (st, body) = send_req(
            Arc::clone(gw2.runtime()),
            Method::GET,
            isolated_uri,
            Bytes::new(),
            false,
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        let doc: Value = serde_json::from_slice(&body).expect("isolated json");
        assert_eq!(
            doc["data"]["result"].as_array().map(Vec::len),
            Some(0),
            "self-monitoring leaked into {isolated_uri}"
        );
    }

    // 5. Verify unified `GET /api/v1/status/cluster` on Gateway 2.
    let (st_status, status_body) = send_req(
        Arc::clone(gw2.runtime()),
        Method::GET,
        "/api/v1/status/cluster",
        Bytes::new(),
        false,
    )
    .await;
    assert_eq!(st_status, StatusCode::OK);
    let status_doc: Value = serde_json::from_slice(&status_body).expect("cluster status json");
    assert_eq!(status_doc["status"].as_str(), Some("success"));
    assert_eq!(status_doc["data"]["cluster"].as_str(), Some("role-sep-e2e"));
    assert_eq!(status_doc["data"]["mode"].as_str(), Some("product"));
    assert_eq!(status_doc["data"]["self"]["role"].as_str(), Some("gateway"));
    assert_eq!(status_doc["data"]["self"]["healthy"].as_bool(), Some(true));
    assert_eq!(
        status_doc["data"]["self"]["self_monitoring"]["enabled"].as_bool(),
        Some(true)
    );
    let leader = status_doc["data"]["raft"]["leader"]
        .as_u64()
        .expect("raft leader");
    assert!((1..=3).contains(&leader));
    let nodes = status_doc["data"]["nodes"].as_array().expect("nodes array");
    assert_eq!(nodes.len(), 3);
    for n in nodes {
        assert_eq!(n["reachable"].as_bool(), Some(true));
        assert_eq!(n["healthy"].as_bool(), Some(true));
        assert_eq!(n["role"].as_str(), Some("storage"));
    }
    let tablets = status_doc["data"]["tablets"]
        .as_array()
        .expect("tablets array");
    assert_eq!(tablets.len(), 4);
    let route_keys: Vec<&str> = status_doc["data"]["routes"]
        .as_array()
        .expect("routes")
        .iter()
        .filter_map(|r| r["route_key"].as_str())
        .collect();
    assert!(route_keys.contains(&"tenant-a"));
    assert!(route_keys.contains(&SELF_MONITORING_ROUTE_KEY));

    // Clean shutdown.
    let gw2_task = tasks.remove("gateway-2").expect("gateway-2 task");
    gw2_task.abort();
    let _ = gw2_task.await;
    gw2.close().expect("gw2 close");
    for task in tasks.into_values() {
        task.abort();
        let _ = task.await;
    }
    for node in storage_nodes {
        node.close().expect("storage node close");
    }
}
