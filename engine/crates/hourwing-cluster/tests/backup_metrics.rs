// SPDX-License-Identifier: Apache-2.0
//! Exercise the application router with real storage nodes and gateway forwarding.

use bytes::Bytes;
use hourwing_cluster::http_server::handle_http_request;
use hourwing_cluster::product::{create_peer_certificates, GatewayNode, ProductNode};
use hourwing_cluster::runtime::ClusterRuntime;
use http_body_util::{BodyExt, Full};
use hyper::{Method, Request, StatusCode};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::net::{SocketAddr, TcpListener};
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

type NodeTask = tokio::task::JoinHandle<Result<(), String>>;

async fn assert_active_tasks_alive(tasks: &mut BTreeMap<u64, NodeTask>, context: &str) {
    let finished: Vec<u64> = tasks
        .iter()
        .filter_map(|(&id, task)| task.is_finished().then_some(id))
        .collect();
    if let Some(id) = finished.into_iter().next() {
        let task = tasks.remove(&id).expect("finished node task");
        let outcome = task.await;
        panic!("{context}: node {id} serve task exited unexpectedly: {outcome:?}");
    }
}

async fn wait_for_http_healthy(addr: SocketAddr, id: u64, task: &mut NodeTask) {
    let deadline = Instant::now() + Duration::from_secs(20);
    let request = b"GET /-/healthy HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
    loop {
        if task.is_finished() {
            let outcome = task.await;
            panic!("node {id} serve task exited before binding {addr}: {outcome:?}");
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
            panic!("node {id} serve task exited while waiting for {addr}: {outcome:?}");
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for node {id} /-/healthy on {addr}: {last_err}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

const OPT_IN: &str = "HOURWING_BACKUP_V2_METRICS";
const CUT: &str = "/api/v1/cluster/backup/v2/cut";
const PAYLOAD: &[u8] = br#"{"cut_id":"metrics-nightly","wait_ms":0}"#;

async fn request(
    runtime: &Arc<ClusterRuntime>,
    method: Method,
    path: &str,
    body: &[u8],
) -> (StatusCode, String) {
    let req = Request::builder()
        .method(method)
        .uri(path)
        .body(Full::new(Bytes::copy_from_slice(body)))
        .expect("build request");
    let response = handle_http_request(Arc::clone(runtime), req).await;
    let status = response.status();
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("body")
        .to_bytes();
    (status, String::from_utf8(bytes.to_vec()).expect("UTF-8"))
}

async fn metrics(runtime: &Arc<ClusterRuntime>) -> BTreeMap<String, String> {
    let (status, body) = request(runtime, Method::GET, "/metrics", &[]).await;
    assert_eq!(status, StatusCode::OK);
    let mut values = BTreeMap::new();
    for line in body.lines() {
        let Some(sample) = line.strip_prefix("hourwing_backup_v2_") else {
            continue;
        };
        let (name, value) = sample.split_once(' ').expect("metric value");
        assert!(!name.contains('{'), "unexpected backup label: {sample}");
        assert!(value.parse::<f64>().is_ok(), "{sample}");
        let kind = if name.ends_with("_total") {
            "counter"
        } else {
            "gauge"
        };
        assert!(body.contains(&format!("# TYPE hourwing_backup_v2_{name} {kind}\n")));
        assert!(values.insert(name.to_owned(), value.to_owned()).is_none());
    }
    values
}

async fn wait_for_leases(runtime: &Arc<ClusterRuntime>, tasks: &mut BTreeMap<u64, NodeTask>) {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        assert_active_tasks_alive(tasks, "waiting for primary leases").await;
        let (status, body) = request(runtime, Method::GET, "/-/ready", &[]).await;
        assert_active_tasks_alive(tasks, "waiting for primary leases").await;
        if status == StatusCode::OK {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "waiting for primary leases: {body}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[test]
fn backup_metrics_follow_the_executing_node() {
    let enabled = matches!(std::env::var(OPT_IN).as_deref(), Ok("1"));
    check_application(enabled);
    if !enabled {
        // Isolate the startup opt-in without mutating the multithreaded test process.
        let status = Command::new(std::env::current_exe().expect("test executable"))
            .env(OPT_IN, "1")
            .args([
                "--exact",
                "backup_metrics_follow_the_executing_node",
                "--nocapture",
            ])
            .status()
            .expect("run the enabled case");
        assert!(status.success(), "enabled case: {status}");
    }
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn check_application(enabled: bool) {
    let temp = tempfile::tempdir().expect("tempdir");
    let manifest = temp.path().join("cluster.json");
    let tls = temp.path().join("tls");
    create_peer_certificates(&tls).expect("peer certificates");
    let mut peer_listeners: BTreeMap<u64, TcpListener> = (1u64..=3)
        .map(|id| (id, TcpListener::bind("127.0.0.1:0").expect("bind peer")))
        .collect();
    let mut http_listeners: BTreeMap<u64, TcpListener> = (1u64..=3)
        .map(|id| (id, TcpListener::bind("127.0.0.1:0").expect("bind HTTP")))
        .collect();
    let peers: BTreeMap<_, _> = (1u64..=3)
        .map(|id| {
            (
                id,
                peer_listeners[&id]
                    .local_addr()
                    .expect("peer address")
                    .to_string(),
            )
        })
        .collect();
    let config = json!({"cluster": "backup-metrics", "peers": peers, "tablets": 4});
    std::fs::write(&manifest, config.to_string()).expect("manifest");

    let mut nodes = BTreeMap::new();
    for id in 1u64..=3 {
        let node = Arc::new(
            ProductNode::open(
                temp.path().join(format!("node-{id}")),
                &manifest,
                &tls.join(format!("node-{id}")),
                id,
                true,
            )
            .expect("open product node"),
        );
        let initial = metrics(node.runtime()).await;
        if !enabled {
            assert!(initial.is_empty(), "backup metrics must default to off");
            node.close().expect("close idle node");
            return;
        }
        assert_eq!(initial["local_frozen"], "0");
        assert_eq!(initial["local_last_freeze_seconds"], "NaN");
        assert_eq!(initial["coordinator_attempts_total"], "0");
        assert_eq!(initial["coordinator_last_freeze_seconds"], "NaN");
        assert_eq!(initial["coordinator_last_cut_success"], "NaN");
        nodes.insert(id, node);
    }

    let mut tasks: BTreeMap<u64, NodeTask> = BTreeMap::new();
    for id in [3u64, 2, 1] {
        let peer_listener = peer_listeners.remove(&id).expect("peer listener");
        let http_listener = http_listeners.remove(&id).expect("HTTP listener");
        let http_addr = http_listener.local_addr().expect("HTTP address");
        let listen = http_addr.to_string();
        let serving = Arc::clone(&nodes[&id]);
        drop((peer_listener, http_listener));
        let mut task = tokio::spawn(async move { serving.serve(&listen).await });
        wait_for_http_healthy(http_addr, id, &mut task).await;
        tasks.insert(id, task);
    }
    let gateway = GatewayNode::open(&manifest, &tls.join("gateway"), Default::default())
        .expect("open gateway");
    let gw = gateway.runtime();
    for node in nodes.values() {
        wait_for_leases(node.runtime(), &mut tasks).await;
    }
    wait_for_leases(gw, &mut tasks).await;
    let (status, body) = request(gw, Method::POST, CUT, PAYLOAD).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let started: Value = serde_json::from_str(&body).expect("cut response");
    let attempt = started["data"]["attempt"].as_str().expect("attempt");
    let path = format!("/api/v1/cluster/backup/v2/status?attempt={attempt}");
    let mut pending = 0u64;
    for node in nodes.values() {
        let samples = metrics(node.runtime()).await;
        assert_eq!(samples["local_frozen"], "0");
        assert_eq!(samples["local_freezes_total"], "1");
        if samples["coordinator_pending"] == "1" {
            assert_eq!(samples["coordinator_completed_total"], "0");
            assert_eq!(samples["coordinator_last_cut_success"], "NaN");
            assert_ne!(samples["coordinator_last_freeze_seconds"], "NaN");
        }
        pending += samples["coordinator_pending"]
            .parse::<u64>()
            .expect("pending");
    }
    // With wait_ms=0 a small payload can still finish during the initial inline poll.
    assert_eq!(pending, u64::from(started["data"]["state"] == "pending"));
    let deadline = Instant::now() + Duration::from_secs(20);
    let receipt = loop {
        assert_active_tasks_alive(&mut tasks, "waiting for backup v2 finalization").await;
        let (status, body) = request(gw, Method::GET, &path, &[]).await;
        assert_active_tasks_alive(&mut tasks, "waiting for backup v2 finalization").await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let poll: Value = serde_json::from_str(&body).expect("status response");
        if poll["data"]["state"] == "complete" {
            break poll["data"]["receipt"].clone();
        }
        assert_eq!(poll["data"]["state"], "pending", "{body}");
        assert!(Instant::now() < deadline, "finalization timed out");
        tokio::time::sleep(Duration::from_millis(25)).await;
    };
    let leader = receipt["leader_node_id"].as_u64().expect("leader");
    let freeze_ms = receipt["freeze_ms"].as_u64().expect("freeze_ms");
    assert!(metrics(gw).await.is_empty());
    let mut prior = BTreeMap::new();
    for (&id, node) in &nodes {
        let samples = metrics(node.runtime()).await;
        let coordinated = if id == leader { "1" } else { "0" };
        assert_eq!(samples["coordinator_attempts_total"], coordinated);
        assert_eq!(samples["coordinator_completed_total"], coordinated);
        assert_eq!(samples["coordinator_failed_total"], "0");
        assert_eq!(samples["coordinator_pending"], "0");
        assert_eq!(samples["local_freezes_total"], "1");
        assert_eq!(samples["local_freeze_expirations_total"], "0");
        let duration = samples["local_last_freeze_seconds"]
            .parse::<f64>()
            .expect("duration");
        assert!(duration.is_finite() && duration >= 0.0);
        if id == leader {
            assert_eq!(samples["coordinator_last_cut_success"], "1");
            assert_eq!(
                samples["coordinator_last_freeze_seconds"],
                Duration::from_millis(freeze_ms).as_secs_f64().to_string()
            );
        } else {
            assert_eq!(samples["coordinator_last_cut_success"], "NaN");
            assert_eq!(samples["coordinator_last_freeze_seconds"], "NaN");
        }
        assert_eq!(metrics(node.runtime()).await, samples);
        prior.insert(id, samples);
    }

    // A fresh attempt collides during reservation. Re-reading the older receipt
    // must neither erase the failure nor count another cut or freeze.
    let (status, body) = request(gw, Method::POST, CUT, PAYLOAD).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert!(body.contains("already exists"), "{body}");
    for _ in 0..2 {
        let (status, body) = request(gw, Method::GET, &path, &[]).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let poll: Value = serde_json::from_str(&body).expect("poll");
        assert_eq!(poll["data"]["receipt"], receipt);
    }
    let mut failures = 0u64;
    for (&id, node) in &nodes {
        let samples = metrics(node.runtime()).await;
        assert_eq!(samples["local_freezes_total"], "1");
        assert_eq!(samples["coordinator_starting"], "0");
        assert_eq!(samples["coordinator_pending"], "0");
        for key in [
            "local_last_freeze_seconds",
            "coordinator_last_freeze_seconds",
        ] {
            assert_eq!(samples[key], prior[&id][key]);
        }
        let failed = samples["coordinator_failed_total"]
            .parse::<u64>()
            .expect("failed");
        let completed = u64::from(id == leader);
        assert_eq!(
            samples["coordinator_completed_total"],
            completed.to_string()
        );
        assert_eq!(
            samples["coordinator_attempts_total"],
            (completed + failed).to_string()
        );
        if failed != 0 {
            failures += failed;
            assert_eq!(samples["coordinator_last_cut_success"], "0");
        }
        assert_eq!(samples, metrics(node.runtime()).await);
    }
    assert_eq!(failures, 1);
    gateway.close().expect("close gateway");
    for task in tasks.into_values() {
        task.abort();
        let _ = task.await;
    }
    for node in nodes.values() {
        node.close().expect("close storage");
    }
}
