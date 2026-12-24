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

/// `HOURWING_PEER_ALLOWED_CIDRS` fails closed on invalid CIDRs and permits configured VPC ranges
/// at gateway/node startup without mutating `cluster.json`.
#[test]
fn gateway_honors_hourwing_peer_allowed_cidrs_env_and_fails_closed_on_invalid_cidr() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let server = root.join("hourwing-test-server");
    fs::copy(env!("CARGO_BIN_EXE_hourwing"), &server).unwrap();
    let tls = root.join("tls");
    issue_for_nodes(&server, &tls, 3);

    // 1. Invalid CIDR in HOURWING_PEER_ALLOWED_CIDRS must fail closed at startup.
    let loopback_cfg = root.join("loopback.json");
    fs::write(
        &loopback_cfg,
        serde_json::to_vec(&json!({
            "cluster": "env-bad-cidr",
            "tablets": 8,
            "peers": {
                "1": "127.0.0.1:19301",
                "2": "127.0.0.1:19302",
                "3": "127.0.0.1:19303"
            }
        }))
        .unwrap(),
    )
    .unwrap();
    let bad_listen = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let mut bad_child = spawn(
        Command::new(&server)
            .args(["--role", "gateway", "--tablet-config"])
            .arg(&loopback_cfg)
            .arg("--peer-tls-dir")
            .arg(tls.join("gateway"))
            .arg("--listen")
            .arg(bad_listen.to_string())
            .args(["--threads", "1"])
            .env("HOURWING_PEER_ALLOWED_CIDRS", "21.0.0.0/33")
            .stdout(Stdio::null())
            .stderr(Stdio::piped()),
    );
    let bad_deadline = Instant::now() + Duration::from_secs(3);
    let bad_status = loop {
        if let Some(status) = bad_child.try_wait().unwrap() {
            break Some(status);
        }
        if Instant::now() >= bad_deadline {
            let _ = bad_child.kill();
            let _ = bad_child.wait();
            break None;
        }
        thread::sleep(Duration::from_millis(50));
    };
    let bad_status = bad_status.expect("invalid HOURWING_PEER_ALLOWED_CIDRS must exit fail-closed");
    assert!(
        !bad_status.success(),
        "invalid HOURWING_PEER_ALLOWED_CIDRS must exit non-zero"
    );
    let mut bad_stderr = String::new();
    if let Some(mut err) = bad_child.stderr.take() {
        err.read_to_string(&mut bad_stderr).unwrap();
    }
    assert!(
        bad_stderr.contains("HOURWING_PEER_ALLOWED_CIDRS") || bad_stderr.contains("CIDR"),
        "expected CIDR error in stderr, got: {bad_stderr}"
    );

    // 2. Non-RFC-1918 VPC peers (21.196.213.x) are rejected without env, and accepted with
    // HOURWING_PEER_ALLOWED_CIDRS=21.0.0.0/8.
    let vpc21_cfg = root.join("vpc21.json");
    fs::write(
        &vpc21_cfg,
        serde_json::to_vec(&json!({
            "cluster": "env-vpc21",
            "tablets": 8,
            "peers": {
                "1": "21.196.213.191:9301",
                "2": "21.196.213.192:9301",
                "3": "21.196.213.193:9301"
            }
        }))
        .unwrap(),
    )
    .unwrap();
    let refused_listen = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let refused = Command::new(&server)
        .args(["--role", "gateway", "--tablet-config"])
        .arg(&vpc21_cfg)
        .arg("--peer-tls-dir")
        .arg(tls.join("gateway"))
        .arg("--listen")
        .arg(refused_listen.to_string())
        .args(["--threads", "1"])
        .env_remove("HOURWING_PEER_ALLOWED_CIDRS")
        .output()
        .unwrap();
    assert!(
        !refused.status.success(),
        "21.196.213.x must be refused without HOURWING_PEER_ALLOWED_CIDRS"
    );

    let ok_listen = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let ok_child = spawn(
        Command::new(&server)
            .args(["--role", "gateway", "--tablet-config"])
            .arg(&vpc21_cfg)
            .arg("--peer-tls-dir")
            .arg(tls.join("gateway"))
            .arg("--listen")
            .arg(ok_listen.to_string())
            .args(["--threads", "1"])
            .env("HOURWING_PEER_ALLOWED_CIDRS", "21.0.0.0/8")
            .stdout(Stdio::null())
            .stderr(File::create(root.join("gateway-vpc21.log")).unwrap()),
    );
    let gw = Node {
        id: 0,
        external: ok_listen,
        peer: ok_listen,
        dir: root.to_owned(),
        tls: tls.clone(),
        child: Some(ok_child),
    };
    eventually(
        "gateway with HOURWING_PEER_ALLOWED_CIDRS serves /-/healthy",
        || {
            gw.http("GET", "/-/healthy", &[])
                .is_ok_and(|(code, _)| code == 200)
                .then_some(())
        },
    );
}
