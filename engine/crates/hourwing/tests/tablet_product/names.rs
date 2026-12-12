// SPDX-License-Identifier: Apache-2.0
//! Peers addressed by host name, as a Kubernetes StatefulSet addresses its pods.

use super::*;

fn cluster_peer_addresses(node: &Node) -> Option<BTreeMap<u64, String>> {
    let (status, body) = node.http("GET", "/api/v1/status/cluster", &[]).ok()?;
    if status != 200 {
        return None;
    }
    let reply: Value = serde_json::from_slice(&body).ok()?;
    reply["data"]["nodes"]
        .as_array()?
        .iter()
        .map(|n| Some((n["node_id"].as_u64()?, n["peer_addr"].as_str()?.to_owned())))
        .collect()
}

/// Every process binds the address its name resolves to and reaches the others by name. After a
/// crash, one process restarts on `--peer-listen`, as in a Kubernetes pod, and the others still
/// reach it by name.
#[test]
fn tablet_product_peers_named_by_host_name_serve_across_a_restart() {
    let temp = tempfile::tempdir().unwrap();
    let name = |peer: SocketAddr| json!(format!("localhost:{}", peer.port()));
    let (mut nodes, _, config) =
        start_storage_cluster_named(temp.path(), json!({"cluster": "names"}), 3, 8, name);
    wait_for_ready_ingresses(&nodes);
    let expected: BTreeMap<_, _> = nodes
        .iter()
        .map(|n| (n.id, format!("localhost:{}", n.peer.port())))
        .collect();
    let listed = eventually("peer names in the cluster status", || {
        cluster_peer_addresses(&nodes[2])
    });
    assert_eq!(listed, expected);

    wait_for_query_readiness(&nodes[2], "", "sum(named_probe)", &[]);
    let write = |node: &Node, id: &str, value: f64| {
        let label = format!("write {id} through node {}", node.id);
        let (status, body) = after_takeover(&label, || {
            push(node, "", &[("named_probe", id, TIME_MS, value)])
        });
        assert_eq!(status, 204, "{label}: {}", String::from_utf8_lossy(&body));
    };
    write(&nodes[1], "a", 7.0);
    wait_for_query_readiness(&nodes[2], "", "sum(named_probe)", &["7"]);

    nodes[0].kill();
    let local = nodes[0].peer.to_string();
    nodes[0].start_with_options(&config, false, &["--peer-listen", &local]);
    wait_for_ready_ingresses(&nodes);
    write(&nodes[0], "b", 1.0);
    wait_for_query_readiness(&nodes[2], "", "sum(named_probe)", &["8"]);
}
