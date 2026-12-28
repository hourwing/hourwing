// SPDX-License-Identifier: Apache-2.0
//! Exercise the opt-in library call with real product nodes and loopback peer TLS.

use hourwing_cluster::control_plane::CpLogId;
use hourwing_cluster::product::{create_peer_certificates, ProductNode};
use hourwing_cluster::runtime::ClusterRuntime;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::net::TcpListener;
use std::sync::Arc;
use std::time::{Duration, Instant};

async fn observe(runtime: &Arc<ClusterRuntime>, target: u64, third_stopped: bool) -> Value {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let observer = Arc::clone(runtime);
        let doc = tokio::task::spawn_blocking(move || observer.move_evidence_json(target))
            .await
            .expect("join observation")
            .expect("product evidence");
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
    let listeners: Vec<_> = (0..3)
        .map(|_| TcpListener::bind("127.0.0.1:0").expect("reserve peer port"))
        .collect();
    let peers: BTreeMap<_, _> = (1u64..=3)
        .zip(
            listeners
                .iter()
                .map(|l| l.local_addr().expect("peer address").to_string()),
        )
        .collect();
    let config = json!({"cluster": "move-evidence", "peers": peers, "tablets": 4});
    std::fs::write(&manifest, config.to_string()).expect("manifest");
    drop(listeners);

    let mut nodes = BTreeMap::new();
    let mut tasks = BTreeMap::new();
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
        let serving = Arc::clone(&node);
        tasks.insert(
            id,
            tokio::spawn(async move { serving.serve("127.0.0.1:0").await }),
        );
        nodes.insert(id, node);
    }

    let observer = Arc::clone(nodes[&1].runtime());
    let before = observe(&observer, 3, false).await;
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

    let missing = observe(&observer, 3, true).await;
    assert_counts(&missing, &[1, 2], 0);
    assert!(missing["nodes"][2]["committed"].is_null());
    assert!(missing["nodes"][2]["applied"].is_null());
    assert!(missing["gaps"]
        .as_array()
        .expect("gaps")
        .contains(&json!("target_unobserved")));

    // The absent peer must not shrink either denominator or be subtracted twice.
    let another = observe(&observer, 2, true).await;
    assert_counts(&another, &[1], 1);
    for task in tasks.into_values() {
        task.abort();
        let _ = task.await;
    }
    for node in nodes.into_values() {
        node.close().expect("close storage");
    }
}
