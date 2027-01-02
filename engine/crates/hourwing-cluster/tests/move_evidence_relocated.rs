// SPDX-License-Identifier: Apache-2.0
//! Exercise `ClusterRuntime::move_evidence_json` after a real Raft voter relocation (`1 -> 4`)
//! on a 4-node in-process loopback product cluster built from three founding `peers` (`1..=3`)
//! plus one dynamically joined `join_peers` learner (`4`).
//!
//! Verifies that once voter `1` is relocated to `4` and stopped as a learner, predicting a stop
//! of founding voter `2` (without stopping a second node) exposes the separation between:
//! - the applied Raft voter majority (`[2, 3, 4]`, respondents `[3, 4]`, `status_shortfall == 0`), and
//! - the founding metadata peer set (`[1, 2, 3]`, respondent `[3]`, `status_shortfall == 1`),
//!   while explicitly checking recovery counts after restarting `1` and preserving all scope
//!   disclaimers (never proving metadata commit availability or authorizing a host move).

use hourwing_cluster::control_plane::CpLogId;
use hourwing_cluster::product::{create_peer_certificates_for_nodes, ProductNode};
use hourwing_cluster::runtime::ClusterRuntime;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::net::{SocketAddr, TcpListener};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const WAIT_TIMEOUT: Duration = Duration::from_secs(30);
const POLL_INTERVAL: Duration = Duration::from_millis(100);

fn parse_log_id(value: &Value) -> Option<CpLogId> {
    if !value["leader_id"]["term"].is_u64()
        || !value["leader_id"]["node_id"].is_u64()
        || !value["index"].is_u64()
    {
        return None;
    }
    serde_json::from_value(value.clone()).ok()
}

fn has_gap(doc: &Value, gap: &str) -> bool {
    doc["gaps"]
        .as_array()
        .is_some_and(|gaps| gaps.contains(&json!(gap)))
}

async fn http_json_request(
    addr: SocketAddr,
    method: &str,
    path: &str,
    body: &[u8],
) -> std::io::Result<(u16, Vec<u8>)> {
    let mut stream = tokio::time::timeout(Duration::from_secs(2), TcpStream::connect(addr))
        .await
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "http connect timeout"))??;
    let request = if body.is_empty() {
        format!(
            "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nAccept: application/json\r\n\r\n"
        )
    } else {
        format!(
            "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nAccept: application/json\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
            body.len()
        )
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        stream.write_all(request.as_bytes()).await?;
        if !body.is_empty() {
            stream.write_all(body).await?;
        }
        stream.flush().await
    })
    .await
    .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "http write timeout"))??;
    let mut raw = Vec::new();
    tokio::time::timeout(Duration::from_secs(25), stream.read_to_end(&mut raw))
        .await
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "http read timeout"))??;
    let sep = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "missing HTTP header end")
        })?;
    let header = std::str::from_utf8(&raw[..sep]).unwrap_or("");
    let status = header
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok())
        .ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::InvalidData, "invalid HTTP status line")
        })?;
    Ok((status, raw[sep + 4..].to_vec()))
}

fn is_transient_503(status: u16, body: &[u8]) -> bool {
    if status != 503 {
        return false;
    }
    let Ok(doc) = serde_json::from_slice::<Value>(body) else {
        return true;
    };
    doc.get("errorType").and_then(Value::as_str) == Some("unavailable")
}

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
    let deadline = Instant::now() + WAIT_TIMEOUT;
    loop {
        if task.is_finished() {
            let outcome = task.await;
            panic!("node {id} serve task exited before binding {addr}: {outcome:?}");
        }
        let last_err = match http_json_request(addr, "GET", "/-/healthy", &[]).await {
            Ok((200, _)) => return,
            Ok((status, body)) => format!("HTTP {status}: {}", String::from_utf8_lossy(&body)),
            Err(err) => err.to_string(),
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

async fn wait_for_cluster_status(
    http_addr: SocketAddr,
    expected_self_node_id: u64,
    expected_voters: &[u64],
    expected_learner: u64,
    expected_gen: Option<CpLogId>,
    require_settled_tablets: bool,
    tasks: &mut BTreeMap<u64, NodeTask>,
) -> (CpLogId, Value) {
    let deadline = Instant::now() + WAIT_TIMEOUT;
    let voters_json = json!(expected_voters);
    let configs_json = json!([expected_voters]);
    let learners_json = json!([expected_learner]);
    let mut last_seen = String::from("no HTTP response yet");
    loop {
        assert_active_tasks_alive(tasks, "waiting for cluster status").await;
        let reply = http_json_request(http_addr, "GET", "/api/v1/status/cluster", &[]).await;
        assert_active_tasks_alive(tasks, "waiting for cluster status").await;
        if let Ok((status, body)) = reply {
            if status == 200 {
                if let Ok(doc) = serde_json::from_slice::<Value>(&body) {
                    let data = &doc["data"];
                    assert_eq!(
                        data["self"]["node_id"].as_u64(),
                        Some(expected_self_node_id),
                        "unexpected responder node_id on {http_addr} (expected {expected_self_node_id}): {doc}"
                    );
                    let raft = &data["raft"];
                    let leader_ok = raft["leader"]
                        .as_u64()
                        .is_some_and(|l| expected_voters.contains(&l));
                    let membership_ok = doc["status"] == "success"
                        && data["mode"] == "product"
                        && leader_ok
                        && raft["applied_voter_configs"] == configs_json
                        && raft["members"] == voters_json
                        && raft["learners"] == learners_json
                        && raft["storage_nodes"] == json!([1, 2, 3, 4])
                        && raft["expansion"].is_null()
                        && raft["removed_nodes"] == json!([])
                        && raft["pending_removals"] == json!([])
                        && raft["pending_handoff"] == json!(false)
                        && raft["draining_nodes"] == json!([]);
                    let membership_gen = parse_log_id(&raft["membership_log_id"]);
                    let gen_ok =
                        membership_gen.is_some_and(|id| expected_gen.is_none_or(|exp| id == exp));
                    let nodes_ok = data["nodes"].as_array().is_some_and(|nodes| {
                        nodes.len() == 4
                            && nodes.iter().all(|n| {
                                n["reachable"] == json!(true)
                                    && n["healthy"] == json!(true)
                                    && n["poisoned"] == json!(false)
                                    && n["draining"] == json!(false)
                                    && !n["build"].is_null()
                            })
                    });
                    let tablets_ok = !require_settled_tablets
                        || data["tablets"].as_array().is_some_and(|tablets| {
                            tablets.len() == 4
                                && tablets.iter().all(|t| {
                                    t["primary_caught_up"] == json!(true)
                                        && t["secondary_caught_up"] == json!(true)
                                })
                        });
                    if membership_ok && gen_ok && nodes_ok && tablets_ok {
                        return (
                            membership_gen.expect("validated membership_log_id"),
                            data.clone(),
                        );
                    }
                    last_seen = doc.to_string();
                } else {
                    last_seen = String::from_utf8_lossy(&body).into_owned();
                }
            } else {
                last_seen = format!("HTTP {status}: {}", String::from_utf8_lossy(&body));
            }
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for cluster status (voters={expected_voters:?}, learner={expected_learner}): {last_seen}"
        );
        tokio::time::sleep(POLL_INTERVAL).await;
    }
}

async fn post_relocate_until_settled(
    http_addr: SocketAddr,
    old_voter: u64,
    new_voter: u64,
    expected_gen: CpLogId,
    expected_voters: &[u64],
    tasks: &mut BTreeMap<u64, NodeTask>,
) -> (u16, Value) {
    let payload = json!({
        "old_voter": old_voter,
        "new_voter": new_voter,
        "expected_membership_log_id": expected_gen,
        "expected_voters": expected_voters,
    })
    .to_string();
    let deadline = Instant::now() + WAIT_TIMEOUT;
    loop {
        assert_active_tasks_alive(tasks, "waiting for voter relocate").await;
        let reply = http_json_request(
            http_addr,
            "POST",
            "/api/v1/cluster/voters/relocate",
            payload.as_bytes(),
        )
        .await;
        assert_active_tasks_alive(tasks, "waiting for voter relocate").await;
        let last_err = match reply {
            Ok((status, body)) if is_transient_503(status, &body) => {
                format!("HTTP {status}: {}", String::from_utf8_lossy(&body))
            }
            Ok((status, body)) => {
                let doc: Value = serde_json::from_slice(&body).unwrap_or_else(|e| {
                    panic!(
                        "non-JSON HTTP {status} response from relocate endpoint ({e}): {}",
                        String::from_utf8_lossy(&body)
                    )
                });
                return (status, doc);
            }
            Err(err) => err.to_string(),
        };
        assert!(
            Instant::now() < deadline,
            "timed out waiting for POST /api/v1/cluster/voters/relocate {old_voter}->{new_voter}: {last_err}"
        );
        tokio::time::sleep(POLL_INTERVAL).await;
    }
}

async fn observe_evidence(
    runtime: &Arc<ClusterRuntime>,
    target: u64,
    expected_voters: &[u64],
    expected_gen: Option<CpLogId>,
    stopped_node: Option<u64>,
    tasks: &mut BTreeMap<u64, NodeTask>,
) -> (CpLogId, Value) {
    let deadline = Instant::now() + WAIT_TIMEOUT;
    let configs_json = json!([expected_voters]);
    loop {
        assert_active_tasks_alive(tasks, "observing move evidence").await;
        let observer = Arc::clone(runtime);
        let doc = tokio::task::spawn_blocking(move || observer.move_evidence_json(target))
            .await
            .expect("join move_evidence_json")
            .expect("product move evidence");
        assert_active_tasks_alive(tasks, "observing move evidence").await;
        let samples = doc["nodes"].as_array().expect("node samples");
        if samples.len() == 4 && doc["after_stop"]["applied_voters"].is_array() {
            let mut common_leader = None;
            let mut common_term = None;
            let mut common_gen = None;
            let mut all_match = true;
            for (index, s) in samples.iter().enumerate() {
                let id = (index + 1) as u64;
                if s["node"] != id {
                    all_match = false;
                    break;
                }
                if stopped_node == Some(id) {
                    if s["status"] != "no_reply"
                        || !s["committed"].is_null()
                        || !s["applied"].is_null()
                        || !s["membership_log_id"].is_null()
                        || !s["applied_voter_configs"].is_null()
                    {
                        all_match = false;
                        break;
                    }
                    continue;
                }
                let committed = parse_log_id(&s["committed"]);
                let applied = parse_log_id(&s["applied"]);
                let membership = parse_log_id(&s["membership_log_id"]);
                let leader = s["leader"].as_u64();
                let term = s["term"].as_u64();
                let sample_ok = s["status"] == "observed"
                    && s["poisoned"] == json!(false)
                    && s["identity_paused"] == json!(false)
                    && s["pending_handoff"] == json!(false)
                    && s["applied_voter_configs"] == configs_json
                    && leader.is_some_and(|l| expected_voters.contains(&l))
                    && term.is_some()
                    && committed.is_some_and(|c| c.index > 0)
                    && applied.is_some_and(|a| a.index > 0)
                    && membership.is_some_and(|m| {
                        applied.is_some_and(|a| a.index >= m.index)
                            && expected_gen.is_none_or(|exp| m == exp)
                    });
                if !sample_ok {
                    all_match = false;
                    break;
                }
                let leader = leader.expect("leader");
                let term = term.expect("term");
                let membership = membership.expect("membership_log_id");
                if *common_leader.get_or_insert(leader) != leader
                    || *common_term.get_or_insert(term) != term
                    || *common_gen.get_or_insert(membership) != membership
                {
                    all_match = false;
                    break;
                }
            }
            if all_match {
                if let Some(membership_gen) = common_gen {
                    return (membership_gen, doc);
                }
            }
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for converged move evidence (target={target}, voters={expected_voters:?}, stopped={stopped_node:?}): {doc}"
        );
        tokio::time::sleep(POLL_INTERVAL).await;
    }
}

fn assert_scope_limits(doc: &Value, observer_id: u64, target: u64) {
    assert_eq!(doc["target"], target, "{doc}");
    assert_eq!(doc["window"]["observer"], observer_id, "{doc}");
    assert_eq!(
        doc["window"]["directory_before"],
        json!([1, 2, 3, 4]),
        "{doc}"
    );
    assert_eq!(
        doc["window"]["directory_after"],
        json!([1, 2, 3, 4]),
        "{doc}"
    );
    assert!(doc["window"]["elapsed_us"].is_u64(), "{doc}");
    assert_eq!(doc["scope"]["source"], "independent_status_samples");
    assert_eq!(doc["scope"]["per_node_times_known"], false);
    assert_eq!(doc["scope"]["atomic"], false);
    assert_eq!(doc["scope"]["linearizable"], false);
    let not_proven = doc["scope"]["not_proven"].as_array().expect("not_proven");
    for disclaimer in [
        "log_catch_up",
        "raft_commit_availability",
        "metadata_read_write_availability",
        "metadata_content_equality",
        "external_fencing",
        "move_authorization",
    ] {
        assert!(
            not_proven.contains(&json!(disclaimer)),
            "missing scope disclaimer {disclaimer}: {doc}"
        );
    }
}

fn assert_group(
    group: &Value,
    members: &[u64],
    required: usize,
    remaining: &[u64],
    respondents: &[u64],
    shortfall: usize,
    context: &str,
) {
    assert_eq!(group["members"], json!(members), "{context}: {group}");
    assert_eq!(group["required"], required, "{context}: {group}");
    assert_eq!(group["remaining"], json!(remaining), "{context}: {group}");
    assert_eq!(
        group["status_respondents"],
        json!(respondents),
        "{context}: {group}"
    );
    assert_eq!(group["status_shortfall"], shortfall, "{context}: {group}");
}

fn assert_no_structural_gaps(doc: &Value) {
    for forbidden in [
        "directory_changed",
        "target_not_founding_peer",
        "joint_membership",
        "applied_membership_disagreement",
        "missing_or_invalid_membership",
        "membership_inconsistent_with_applied",
        "leader_outside_voter_configs",
        "leader_view_disagreement",
        "leader_unobserved",
        "pending_handoff",
        "missing_handoff_state",
        "storage_fault_or_unknown",
        "log_id_conflict",
    ] {
        assert!(
            !has_gap(doc, forbidden),
            "unexpected gap {forbidden}: {doc}"
        );
    }
}

fn assert_leader_target_gap(doc: &Value, target: u64) {
    let leader = doc["nodes"]
        .as_array()
        .expect("node samples")
        .iter()
        .find(|s| s["status"] == "observed")
        .and_then(|s| s["leader"].as_u64())
        .expect("observed leader");
    assert_eq!(
        has_gap(doc, "target_is_reported_leader"),
        leader == target,
        "target_is_reported_leader mismatch for target={target} leader={leader}: {doc}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn relocated_voter_separates_voting_and_founding_metadata_respondents() {
    let temp = tempfile::tempdir().expect("tempdir");
    let manifest = temp.path().join("cluster.json");
    let tls = temp.path().join("tls");
    create_peer_certificates_for_nodes(&tls, 4).expect("peer certificates for 4 nodes");

    let mut peer_listeners: BTreeMap<u64, TcpListener> = (1u64..=4)
        .map(|id| {
            (
                id,
                TcpListener::bind("127.0.0.1:0").expect("reserve peer port"),
            )
        })
        .collect();
    let mut http_listeners: BTreeMap<u64, TcpListener> = (1u64..=4)
        .map(|id| {
            (
                id,
                TcpListener::bind("127.0.0.1:0").expect("reserve HTTP port"),
            )
        })
        .collect();
    let http_addrs: BTreeMap<u64, SocketAddr> = http_listeners
        .iter()
        .map(|(&id, l)| (id, l.local_addr().expect("reserved HTTP address")))
        .collect();
    let http_addr_3 = http_addrs[&3];

    // Node 4 MUST enter only through `join_peers`, never as a founding peer in `peers`.
    let peers: BTreeMap<u64, String> = (1u64..=3)
        .map(|id| {
            (
                id,
                peer_listeners[&id]
                    .local_addr()
                    .expect("founding peer address")
                    .to_string(),
            )
        })
        .collect();
    let join_peers: BTreeMap<u64, String> = BTreeMap::from([(
        4u64,
        peer_listeners[&4]
            .local_addr()
            .expect("join peer address")
            .to_string(),
    )]);
    let config = json!({
        "cluster": "move-evidence-relocated",
        "peers": peers,
        "join_peers": join_peers,
        "tablets": 4,
    });
    std::fs::write(&manifest, config.to_string()).expect("write cluster manifest");

    // Open all 4 nodes before dropping any reserved listener, then start them sequentially
    // (node 1 last so genesis initialization sees live peers) while holding unstarted nodes'
    // peer and HTTP sockets so no sibling can steal a just-released port.
    let mut nodes = BTreeMap::new();
    for id in 1u64..=4 {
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
    for id in [3u64, 2, 4, 1] {
        let http_addr = http_addrs[&id];
        let listen = http_addr.to_string();
        let peer_listener = peer_listeners.remove(&id).expect("peer listener");
        let http_listener = http_listeners.remove(&id).expect("HTTP listener");
        let serving = Arc::clone(&nodes[&id]);
        drop((peer_listener, http_listener));
        let mut task = tokio::spawn(async move { serving.serve(&listen).await });
        wait_for_http_healthy(http_addr, id, &mut task).await;
        tasks.insert(id, task);
    }

    // Verify every reserved HTTP listener is answered by its expected node ID.
    for id in 1u64..=4 {
        let addr = http_addrs[&id];
        let deadline = Instant::now() + WAIT_TIMEOUT;
        loop {
            assert_active_tasks_alive(&mut tasks, "verifying node HTTP identities").await;
            if let Ok((200, body)) =
                http_json_request(addr, "GET", "/api/v1/status/cluster", &[]).await
            {
                let doc: Value = serde_json::from_slice(&body).expect("status JSON");
                assert_eq!(
                    doc["data"]["self"]["node_id"].as_u64(),
                    Some(id),
                    "HTTP address {addr} answered by wrong node_id: {doc}"
                );
                break;
            }
            assert!(
                Instant::now() < deadline,
                "timed out verifying self.node_id={id} on {addr}"
            );
            tokio::time::sleep(POLL_INTERVAL).await;
        }
    }

    // Observer node 3 stays alive across every phase and is both a founding peer and a voter.
    let observer = Arc::clone(nodes[&3].runtime());

    // Phase 0: Wait until all three founding voters [1, 2, 3] and dynamically joined learner [4]
    // converge with no pending expansion, handoff, or removal.
    let (status_gen_before, _) =
        wait_for_cluster_status(http_addr_3, 3, &[1, 2, 3], 4, None, true, &mut tasks).await;
    let (gen_before, before) = observe_evidence(
        &observer,
        2,
        &[1, 2, 3],
        Some(status_gen_before),
        None,
        &mut tasks,
    )
    .await;
    assert_scope_limits(&before, 3, 2);
    assert_no_structural_gaps(&before);
    assert_leader_target_gap(&before, 2);
    assert!(!has_gap(&before, "voters_differ_from_genesis"), "{before}");
    assert!(!has_gap(&before, "incomplete_status_coverage"), "{before}");
    assert!(!has_gap(&before, "target_unobserved"), "{before}");
    assert!(!has_gap(&before, "target_outside_voter_config"), "{before}");
    assert_eq!(
        before["after_stop"]["applied_voters"]
            .as_array()
            .expect("baseline applied_voters")
            .len(),
        1
    );
    assert_group(
        &before["after_stop"]["applied_voters"][0],
        &[1, 2, 3],
        2,
        &[1, 3],
        &[1, 3],
        0,
        "baseline applied_voters before relocation",
    );
    assert_group(
        &before["after_stop"]["founding_metadata"],
        &[1, 2, 3],
        2,
        &[1, 3],
        &[1, 3],
        0,
        "baseline founding_metadata excludes joined learner 4",
    );

    // Phase 1: Perform a real voter relocation 1 -> 4 through HTTP POST
    // /api/v1/cluster/voters/relocate with explicit log-generation preconditions.
    let (relocate_status, relocate_doc) =
        post_relocate_until_settled(http_addr_3, 1, 4, gen_before, &[1, 2, 3], &mut tasks).await;
    assert_eq!(
        relocate_status, 200,
        "real voter relocation 1->4 must succeed: {relocate_doc}"
    );
    assert_eq!(relocate_doc["status"], "success", "{relocate_doc}");
    let data = &relocate_doc["data"];
    assert_eq!(data["old_voter"], 1, "{relocate_doc}");
    assert_eq!(data["new_voter"], 4, "{relocate_doc}");
    assert_eq!(data["config_completed"], true, "{relocate_doc}");
    assert!(
        matches!(
            data["handoff_status"].as_str(),
            Some("completed" | "pending")
        ),
        "unexpected handoff_status: {relocate_doc}"
    );
    assert_eq!(
        data["applied_voter_configs"],
        json!([[2, 3, 4]]),
        "{relocate_doc}"
    );
    assert_eq!(data["members"], json!([2, 3, 4]), "{relocate_doc}");
    assert_eq!(data["learners"], json!([1]), "{relocate_doc}");
    let gen_after = parse_log_id(&data["membership_log_id"]).expect("relocated membership_log_id");
    assert_ne!(gen_after, gen_before, "membership generation must advance");
    assert!(
        gen_after.index > gen_before.index,
        "relocated membership index must exceed baseline: before={gen_before:?} after={gen_after:?}"
    );

    // Converge all 4 nodes on the new membership generation ([2, 3, 4], learner [1], no pending).
    wait_for_cluster_status(
        http_addr_3,
        3,
        &[2, 3, 4],
        1,
        Some(gen_after),
        false,
        &mut tasks,
    )
    .await;
    let (_, relocated_all_up) =
        observe_evidence(&observer, 2, &[2, 3, 4], Some(gen_after), None, &mut tasks).await;
    assert_scope_limits(&relocated_all_up, 3, 2);
    assert_no_structural_gaps(&relocated_all_up);
    assert_leader_target_gap(&relocated_all_up, 2);
    assert!(
        has_gap(&relocated_all_up, "voters_differ_from_genesis"),
        "{relocated_all_up}"
    );
    assert!(
        !has_gap(&relocated_all_up, "incomplete_status_coverage"),
        "{relocated_all_up}"
    );
    assert!(
        !has_gap(&relocated_all_up, "target_unobserved"),
        "{relocated_all_up}"
    );
    assert!(
        !has_gap(&relocated_all_up, "target_outside_voter_config"),
        "{relocated_all_up}"
    );
    assert_eq!(
        relocated_all_up["after_stop"]["applied_voters"]
            .as_array()
            .expect("relocated applied_voters")
            .len(),
        1
    );
    assert_group(
        &relocated_all_up["after_stop"]["applied_voters"][0],
        &[2, 3, 4],
        2,
        &[3, 4],
        &[3, 4],
        0,
        "relocated applied_voters with all 4 nodes up",
    );
    assert_group(
        &relocated_all_up["after_stop"]["founding_metadata"],
        &[1, 2, 3],
        2,
        &[1, 3],
        &[1, 3],
        0,
        "relocated founding_metadata with all 4 nodes up",
    );

    // Phase 2: Stop ONLY node 1 (now a learner). Never stop a second node.
    // Predict stopping node 2 in the report and verify that the two respondent majorities separate.
    let stopped_task = tasks.remove(&1).expect("node 1 task");
    stopped_task.abort();
    assert!(stopped_task
        .await
        .expect_err("node 1 task cancelled")
        .is_cancelled());
    let stopped_node = nodes.remove(&1).expect("node 1");
    let stopped_runtime_weak = Arc::downgrade(stopped_node.runtime());
    stopped_node.close().expect("close node 1");
    drop(stopped_node);
    assert_eq!(
        nodes.keys().copied().collect::<Vec<_>>(),
        vec![2, 3, 4],
        "never stop a second node"
    );

    let (_, separated) = observe_evidence(
        &observer,
        2,
        &[2, 3, 4],
        Some(gen_after),
        Some(1),
        &mut tasks,
    )
    .await;
    assert_scope_limits(&separated, 3, 2);
    assert_no_structural_gaps(&separated);
    assert_leader_target_gap(&separated, 2);
    assert!(
        has_gap(&separated, "voters_differ_from_genesis"),
        "{separated}"
    );
    assert!(
        has_gap(&separated, "incomplete_status_coverage"),
        "{separated}"
    );
    assert!(!has_gap(&separated, "target_unobserved"), "{separated}");
    assert!(
        !has_gap(&separated, "target_outside_voter_config"),
        "{separated}"
    );
    assert_eq!(
        separated["after_stop"]["applied_voters"]
            .as_array()
            .expect("separated applied_voters")
            .len(),
        1
    );
    // Voting majority [2, 3, 4] minus hypothetical target 2 still has respondents [3, 4] (2/2).
    assert_group(
        &separated["after_stop"]["applied_voters"][0],
        &[2, 3, 4],
        2,
        &[3, 4],
        &[3, 4],
        0,
        "voting majority stays satisfied by nodes 3 and 4",
    );
    // Founding metadata set [1, 2, 3] minus hypothetical target 2 has only live respondent [3] (1/2).
    assert_group(
        &separated["after_stop"]["founding_metadata"],
        &[1, 2, 3],
        2,
        &[1, 3],
        &[3],
        1,
        "founding metadata respondents drop below majority to only node 3",
    );

    // Observing the already-stopped learner 1 as target confirms it is outside the voter set and
    // is not double-subtracted from either denominator.
    let (_, learner_target) = observe_evidence(
        &observer,
        1,
        &[2, 3, 4],
        Some(gen_after),
        Some(1),
        &mut tasks,
    )
    .await;
    assert_scope_limits(&learner_target, 3, 1);
    assert!(
        has_gap(&learner_target, "target_outside_voter_config"),
        "{learner_target}"
    );
    assert!(
        has_gap(&learner_target, "target_unobserved"),
        "{learner_target}"
    );
    assert_group(
        &learner_target["after_stop"]["applied_voters"][0],
        &[2, 3, 4],
        2,
        &[2, 3, 4],
        &[2, 3, 4],
        0,
        "stopped learner 1 does not reduce relocated voters",
    );
    assert_group(
        &learner_target["after_stop"]["founding_metadata"],
        &[1, 2, 3],
        2,
        &[2, 3],
        &[2, 3],
        0,
        "stopped learner 1 is counted once in founding metadata",
    );

    // Phase 3: Restart node 1 from its persisted disk (bootstrap = false) and verify both counts
    // and necessary evidence conditions after recovery, still without authorizing a host move.
    let release_deadline = Instant::now() + Duration::from_secs(10);
    while stopped_runtime_weak.strong_count() > 0 {
        assert!(
            Instant::now() < release_deadline,
            "timed out waiting for stopped node 1 runtime and lock release"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let restarted = Arc::new(
        ProductNode::open(
            temp.path().join("node-1"),
            &manifest,
            &tls.join("node-1"),
            1,
            false,
        )
        .expect("reopen node 1 from existing disk"),
    );
    let serving = Arc::clone(&restarted);
    tasks.insert(
        1,
        tokio::spawn(async move { serving.serve("127.0.0.1:0").await }),
    );
    nodes.insert(1, restarted);

    wait_for_cluster_status(
        http_addr_3,
        3,
        &[2, 3, 4],
        1,
        Some(gen_after),
        false,
        &mut tasks,
    )
    .await;
    let (_, recovered) =
        observe_evidence(&observer, 2, &[2, 3, 4], Some(gen_after), None, &mut tasks).await;
    assert_scope_limits(&recovered, 3, 2);
    assert_no_structural_gaps(&recovered);
    assert_leader_target_gap(&recovered, 2);
    assert!(
        has_gap(&recovered, "voters_differ_from_genesis"),
        "{recovered}"
    );
    assert!(
        !has_gap(&recovered, "incomplete_status_coverage"),
        "{recovered}"
    );
    assert!(!has_gap(&recovered, "target_unobserved"), "{recovered}");
    assert!(
        !has_gap(&recovered, "target_outside_voter_config"),
        "{recovered}"
    );
    assert_eq!(
        recovered["after_stop"]["applied_voters"]
            .as_array()
            .expect("recovered applied_voters")
            .len(),
        1
    );
    assert_group(
        &recovered["after_stop"]["applied_voters"][0],
        &[2, 3, 4],
        2,
        &[3, 4],
        &[3, 4],
        0,
        "recovered applied_voters for hypothetical stop of 2",
    );
    assert_group(
        &recovered["after_stop"]["founding_metadata"],
        &[1, 2, 3],
        2,
        &[1, 3],
        &[1, 3],
        0,
        "recovered founding_metadata restores respondents 1 and 3",
    );

    for task in tasks.into_values() {
        task.abort();
        let _ = task.await;
    }
    for node in nodes.into_values() {
        node.close().expect("close storage");
    }
}
