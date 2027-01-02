// SPDX-License-Identifier: Apache-2.0
//! Exercise the opt-in library call with real product nodes and loopback peer TLS.

use hourwing_cluster::control_plane::CpLogId;
use hourwing_cluster::product::{create_peer_certificates, ProductNode};
use hourwing_cluster::runtime::ClusterRuntime;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::net::{SocketAddr, TcpListener};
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

async fn observe(
    runtime: &Arc<ClusterRuntime>,
    target: u64,
    third_stopped: bool,
    tasks: &mut BTreeMap<u64, NodeTask>,
) -> Value {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        assert_active_tasks_alive(tasks, "observing move evidence").await;
        let observer = Arc::clone(runtime);
        let doc = tokio::task::spawn_blocking(move || observer.move_evidence_json(target))
            .await
            .expect("join observation")
            .expect("product evidence");
        assert_active_tasks_alive(tasks, "observing move evidence").await;
        let samples = doc["nodes"].as_array().expect("node samples");
        assert_eq!(samples.len(), 3);
        let observed = samples.iter().all(|s| {
            if third_stopped && s["node"] == 3 {
                return s["status"] == "no_reply";
            }
            s["status"] == "observed"
                && s["committed"]["index"].as_u64().is_some_and(|i| i > 0)
                && s["applied"]["index"].as_u64().is_some_and(|i| i > 0)
                && s["applied_voter_configs"] == json!([[1, 2, 3]])
        });
        if observed && doc["after_stop"]["applied_voters"].is_array() {
            return doc;
        }
        assert!(Instant::now() < deadline, "last evidence: {doc}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

fn assert_counts(doc: &Value, respondents: &[u64], shortfall: usize) {
    let counts = &doc["after_stop"];
    assert_eq!(
        counts["applied_voters"].as_array().expect("configs").len(),
        1
    );
    for group in [&counts["applied_voters"][0], &counts["founding_metadata"]] {
        assert_eq!(group["members"], json!([1, 2, 3]));
        assert_eq!(group["required"], 2);
        assert_eq!(group["status_respondents"], json!(respondents));
        assert_eq!(group["status_shortfall"], shortfall);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_status_round_per_call_preserves_positions_and_missing_peers() {
    let temp = tempfile::tempdir().expect("tempdir");
    let manifest = temp.path().join("cluster.json");
    let tls = temp.path().join("tls");
    create_peer_certificates(&tls).expect("peer certificates");
    let mut peer_listeners: BTreeMap<u64, TcpListener> = (1u64..=3)
        .map(|id| {
            (
                id,
                TcpListener::bind("127.0.0.1:0").expect("reserve peer port"),
            )
        })
        .collect();
    let mut http_listeners: BTreeMap<u64, TcpListener> = (1u64..=3)
        .map(|id| {
            (
                id,
                TcpListener::bind("127.0.0.1:0").expect("reserve HTTP port"),
            )
        })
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
    let config = json!({"cluster": "move-evidence", "peers": peers, "tablets": 4});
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

    let observer = Arc::clone(nodes[&1].runtime());
    let before = observe(&observer, 3, false, &mut tasks).await;
    assert_eq!(before["window"]["observer"], 1);
    assert_eq!(before["window"]["directory_before"], json!([1, 2, 3]));
    assert_eq!(before["window"]["directory_after"], json!([1, 2, 3]));
    assert!(before["window"]["elapsed_us"].is_u64());
    assert_eq!(before["scope"]["atomic"], false);
    assert_eq!(before["scope"]["linearizable"], false);
    assert_eq!(before["scope"]["per_node_times_known"], false);
    let unknowns = before["scope"]["not_proven"].as_array().expect("scope");
    assert!(unknowns.contains(&json!("log_catch_up")));
    assert!(unknowns.contains(&json!("move_authorization")));
    for (index, sample) in before["nodes"]
        .as_array()
        .expect("samples")
        .iter()
        .enumerate()
    {
        assert_eq!(sample["node"], index + 1);
        for field in ["committed", "applied", "membership_log_id"] {
            let _: CpLogId = serde_json::from_value(sample[field].clone()).expect("full log ID");
        }
    }
    assert_counts(&before, &[1, 2], 0);

    // Stop the actual serving task, including the peer listener and connections.
    let third = tasks.remove(&3).expect("third task");
    third.abort();
    assert!(third.await.expect_err("task cancelled").is_cancelled());
    nodes
        .remove(&3)
        .expect("third node")
        .close()
        .expect("close");

    let missing = observe(&observer, 3, true, &mut tasks).await;
    assert_counts(&missing, &[1, 2], 0);
    assert!(missing["nodes"][2]["committed"].is_null());
    assert!(missing["nodes"][2]["applied"].is_null());
    assert!(missing["gaps"]
        .as_array()
        .expect("gaps")
        .contains(&json!("target_unobserved")));

    // The absent peer must not shrink either denominator or be subtracted twice.
    let another = observe(&observer, 2, true, &mut tasks).await;
    assert_counts(&another, &[1], 1);
    for task in tasks.into_values() {
        task.abort();
        let _ = task.await;
    }
    for node in nodes.into_values() {
        node.close().expect("close storage");
    }
}
