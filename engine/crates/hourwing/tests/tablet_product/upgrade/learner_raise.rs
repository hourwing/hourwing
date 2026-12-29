// SPDX-License-Identifier: Apache-2.0
//! Multi-process regression for cluster-version raise and rollback boundaries when an
//! already-joined non-voting storage learner (node 4) stays on the old build or goes offline.
//!
//! Coverage (non-overlapping with the 3-voter upgrade test and post-raise join refusal test in
//! `upgrade.rs`, stateless gateway tests in `upgrade/gateway.rs`, and 3-voter quota-upgrade
//! tests in `governance/quota_upgrade.rs`):
//! 1. Online old learner & offline old learner (including `T_detect = 8s` announcement expiry):
//!    - Node 4 joins on v1 (`peer=1..=1,cluster=1..=1`) via `joiner` and completes storage
//!      expansion (active Raft learner + primary/secondary tablet holder) before any voter
//!      upgrades.
//!    - Upgrading all three voters (1 -> 2 -> 3) to `NEXT` (`peer=1..=2,cluster=1..=2`) while
//!      learner 4 remains online on v1 holds `cluster_version` at 1 across observable catalog
//!      and `PRESENCE` cycles, keeping the rollback boundary open so an upgraded voter can still
//!      roll back to v1 and serve reads/writes before re-upgrading.
//!    - Stopping learner 4 while all three voters run `NEXT` keeps `cluster_version` at 1 even
//!      after `T_detect = 8s` elapses (`storage_nodes["4"] == false` and
//!      `builds["4"].age_seconds > 8.0`). Writes acknowledged while learner 4 is offline are
//!      caught up when learner 4 returns still on v1, and the cluster still holds at v1.
//!    - Upgrading learner 4 to `NEXT` converges all four nodes to `cluster_version == 2`,
//!      preserves point-by-point read-back of every pre/mixed/offline/post wave across voters and
//!      learner 4, and causes an old v1 process started on learner 4's raised disk to exit
//!      non-zero with the cluster-version disk refusal until restarted on `NEXT`.
//! 2. Offline `NEXT` learner whose announcement expires (`T_detect = 8s`):
//!    - Learner 4 upgrades to `NEXT` while voter 3 is still on v1 (so voters 1 and 2 record
//!      `builds["4"] == 1..=2`), then learner 4 goes offline until `storage_nodes["4"] == false`
//!      and `builds["4"].age_seconds > 8.0`.
//!    - Upgrading the last voter (voter 3) to `NEXT` leaves all three live voters on `NEXT` with
//!      the leader holding an expired `1..=2` announcement for learner 4; the leader must still
//!      refuse to raise `cluster_version` until learner 4 returns and refreshes its `PRESENCE`.
//!
//! Simulation boundary vs real two-release binary pairs:
//! Every process runs the same compiled debug binary with `HOURWING_TEST_VERSIONS` overriding
//! only `peer_protocol()` and `cluster_versions()` ranges (ignored by release builds). These
//! tests verify real multi-process Raft learner membership, `PRESENCE` build tracking, `T_detect`
//! expiry gating, rollback/rejoin boundaries, post-raise disk refusal, and RF=2 data consistency.
//! They do NOT replace real two-release binary pair testing (e.g. `v0.1.0` vs a future `v0.2.0`
//! release binary) for cross-release wire, catalog, and on-disk format compatibility.

use super::*;

const TABLETS: u16 = 16;
const ROUTE_NAME: &str = "learner-raise";
const ROUTE: &str = "/r/learner-raise";
const SERIES_COUNT: usize = 32;
const T_DETECT_SECS: f64 = 8.0;
const DISK_VERSION_REFUSAL: &str =
    "raft-state.json is at cluster version 2, and this build runs cluster versions 1";

fn version_range(max: u64) -> Value {
    json!({"min": 1, "max": max})
}

fn ensure_route(node: &Node, route: &str) {
    let label = format!("register route {route} on node {}", node.id);
    let (status, body) = after_takeover(&label, || push(node, route, &[]));
    assert_eq!(status, 204, "{label}: {}", String::from_utf8_lossy(&body));
}

fn write_wave(
    ingress: &Node,
    route: &str,
    metric: &str,
    series_count: usize,
    offset_secs: i64,
    base_value: u64,
    label: &str,
) {
    let ids: Vec<String> = (0..series_count).map(|id| id.to_string()).collect();
    let timestamp = TIME_MS + offset_secs * 1000;
    let samples: Vec<(&str, &str, i64, f64)> = ids
        .iter()
        .enumerate()
        .map(|(id, id_str)| {
            (
                metric,
                id_str.as_str(),
                timestamp,
                (base_value + id as u64) as f64,
            )
        })
        .collect();
    eventually(label, || {
        let (status, body) = push(ingress, route, &samples).ok()?;
        if status == 503 {
            return None;
        }
        assert_eq!(status, 204, "{label}: {}", String::from_utf8_lossy(&body));
        Some(())
    });
}

fn wave_sum(series_count: usize, base_value: u64) -> String {
    let count = series_count as u64;
    let sum = count * base_value + count * (count - 1) / 2;
    sum.to_string()
}

fn assert_wave_sum(
    ingress: &Node,
    route: &str,
    metric: &str,
    offset_secs: i64,
    expected_sum: &str,
    label: &str,
) {
    let expr = format!("sum({metric})");
    let seconds = TIME_MS / 1000 + offset_secs;
    let reply = after_takeover(label, || query(ingress, route, &expr, seconds));
    assert_eq!(
        query_values(ingress, route, &expr, seconds, reply),
        [expected_sum],
        "{label}"
    );
}

fn assert_export_history(
    ingress: &Node,
    route: &str,
    metric: &str,
    series_count: usize,
    waves: &[(i64, u64)],
    label: &str,
) {
    let path = format!("{route}/api/v1/export?match%5B%5D={metric}");
    let (status, bytes) = after_takeover(label, || ingress.http("GET", &path, &[]));
    assert_eq!(status, 200, "{label}: {}", String::from_utf8_lossy(&bytes));
    let expected_timestamps: Vec<i64> = waves
        .iter()
        .map(|&(offset, _)| TIME_MS + offset * 1000)
        .collect();
    let mut seen = BTreeSet::new();
    for line in String::from_utf8(bytes).unwrap().lines() {
        let row: Value = serde_json::from_str(line).unwrap();
        assert_eq!(row["metric"]["__name__"], metric, "{label}: {row}");
        let id: usize = row["metric"]["id"].as_str().unwrap().parse().unwrap();
        assert!(
            id < series_count && seen.insert(id),
            "{label}: unexpected series id={id}"
        );
        assert_eq!(
            row["timestamps"],
            json!(expected_timestamps),
            "{label}: series {id}"
        );
        let got_values = row["values"].as_array().unwrap();
        assert_eq!(got_values.len(), waves.len(), "{label}: series {id}");
        for (wave_idx, (&(_, base), got)) in waves.iter().zip(got_values.iter()).enumerate() {
            assert_eq!(
                got.as_f64().unwrap(),
                (base + id as u64) as f64,
                "{label}: series {id} wave {wave_idx}"
            );
        }
    }
    assert_eq!(seen.len(), series_count, "{label}: missing series");
}

/// Counts local primary and secondary replicas on `node` along with their summed committed seqs.
fn learner_replica_counts(node: &Node) -> (usize, usize, u64) {
    let status = node.status().unwrap();
    let mut primaries = 0usize;
    let mut secondaries = 0usize;
    let mut committed_sum = 0u64;
    for tablet in status["storage"]["tablets"].as_array().unwrap() {
        let role = tablet["role"].as_str().unwrap().to_ascii_lowercase();
        match role.as_str() {
            "primary" => primaries += 1,
            "secondary" => secondaries += 1,
            _ => continue,
        }
        let committed = tablet["committed"].as_u64().unwrap();
        let durable = tablet["durable"].as_u64().unwrap();
        assert!(durable >= committed, "node {}: {tablet}", node.id);
        committed_sum = committed_sum.saturating_add(committed);
    }
    (primaries, secondaries, committed_sum)
}

fn voter_by_id(nodes: &[Node], id: u64) -> &Node {
    nodes
        .iter()
        .find(|n| n.id == id)
        .unwrap_or_else(|| panic!("missing voter node {id}"))
}

/// Starts three v1 voters, joins node 4 as an already-joined v1 Raft learner via `joiner`, and
/// waits until storage expansion completes so node 4 actively serves primary and secondary tablets.
fn start_four_node_cluster_with_old_learner(
    root: &Path,
    cluster_name: &str,
) -> (Vec<Node>, PathBuf) {
    let (mut nodes, tls, config) = start_storage_cluster(
        root,
        json!({
            "cluster": cluster_name,
            "route_key_shared_k": {(ROUTE_NAME): 32}
        }),
        3,
        TABLETS,
    );
    ready(&nodes);
    assert_eq!(
        eventually("initial 3-voter cluster versions [1, 1, 1]", || {
            applied_versions(&nodes)
        }),
        [1, 1, 1]
    );
    wait_for_dual_coverage(&nodes[0], "initial 3-voter RF=2 coverage");

    let mut learner = joiner(root, &tls, &config, 4);
    start_release_with(&mut learner, &config, None, &["--tablet-bootstrap"]);
    nodes.push(learner);

    let deadline = Instant::now() + Duration::from_secs(90);
    loop {
        let catalog = raft_disk_state(&nodes[0])["catalog"].clone();
        if learners(&nodes[0]) == Some(json!([4]))
            && catalog["expansion"].is_null()
            && catalog["storage_nodes"] == json!({"1": true, "2": true, "3": true, "4": true})
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "node 4 did not complete v1 learner join/expansion: {catalog}"
        );
        thread::sleep(Duration::from_millis(250));
    }

    ready(&nodes);
    wait_for_dual_coverage(&nodes[0], "4-node RF=2 coverage after v1 learner joined");
    assert_eq!(
        eventually("4-node initial cluster versions [1, 1, 1, 1]", || {
            applied_versions(&nodes)
        }),
        [1, 1, 1, 1]
    );

    let learner_status = nodes[3].status().unwrap();
    assert_eq!(
        learner_status["raft"]["build"]["cluster_versions"],
        version_range(1)
    );
    assert_eq!(learner_status["raft"]["members"], json!([1, 2, 3]));
    assert_eq!(learner_status["raft"]["learners"], json!([4]));

    let (primaries, secondaries, _) = learner_replica_counts(&nodes[3]);
    assert!(
        primaries > 0 && secondaries > 0,
        "joined learner 4 must actively serve both primary and secondary tablets (got p={primaries}, s={secondaries})"
    );
    let catalog_tablets = members(&raft_disk_state(&nodes[0]));
    assert!(
        catalog_tablets.iter().any(|&(_, _, p, _)| p == 4)
            && catalog_tablets.iter().any(|&(_, _, _, s)| s == 4),
        "replicated catalog must place both primary and secondary tablets on learner 4: {catalog_tablets:?}"
    );

    (nodes, config)
}

/// Waits until all `live_voters` agree on a Raft leader, stay at cluster version 1, and every
/// voter in `live_voters` has freshly observed `expected_max` build reports within `T_detect`.
fn wait_for_voters_to_observe_builds(
    live_voters: &[Node],
    expected_max: &[(u64, u64)],
    label: &str,
) -> u64 {
    eventually(label, || {
        let states: Vec<Value> = live_voters
            .iter()
            .map(|n| n.status().ok())
            .collect::<Option<_>>()?;
        let leader = states[0]["raft"]["leader"].as_u64()?;
        if !live_voters.iter().any(|n| n.id == leader) {
            return None;
        }
        for (node, state) in live_voters.iter().zip(&states) {
            let raft = &state["raft"];
            let applied = raft["cluster_version"].as_u64()?;
            assert_eq!(
                applied, 1,
                "{label}: premature cluster_version raise to {applied} on node {}",
                node.id
            );
            if raft["leader"].as_u64() != Some(leader) {
                return None;
            }
            let builds = &raft["builds"];
            for &(id, max) in expected_max {
                let entry = &builds[id.to_string()];
                if entry["build"]["cluster_versions"] != version_range(max) {
                    return None;
                }
                if entry["age_seconds"]
                    .as_f64()
                    .is_none_or(|age| age > T_DETECT_SECS)
                {
                    return None;
                }
            }
        }
        Some(leader)
    })
}

/// Proves via observable catalog commits and a live `PRESENCE` refresh cycle (zero fixed sleep)
/// that the cluster stays at version 1 while an online node reports an old build.
fn assert_online_v1_held_across_cycle(
    nodes: &[Node],
    probe_route: &str,
    expected_max: &[(u64, u64)],
    watched_fresh_id: u64,
    label: &str,
) {
    let leader = wait_for_voters_to_observe_builds(&nodes[..3], expected_max, label);
    ensure_route(&nodes[0], probe_route);
    let target_cv = voter_by_id(&nodes[..3], leader).status().unwrap()["raft"]["catalog_version"]
        .as_u64()
        .unwrap();

    eventually(&format!("{label}: catalog applied at v1"), || {
        let states: Vec<Value> = nodes
            .iter()
            .map(|n| n.status().ok())
            .collect::<Option<_>>()?;
        for (node, state) in nodes.iter().zip(&states) {
            assert_eq!(
                state["raft"]["cluster_version"].as_u64(),
                Some(1),
                "{label}: premature raise on node {}",
                node.id
            );
        }
        states
            .iter()
            .all(|s| s["raft"]["catalog_version"].as_u64() >= Some(target_cv))
            .then_some(())
    });

    // Wait for a genuine 1s PRESENCE refresh cycle after the catalog commit so multiple 250ms
    // `plan_tablet_repairs` -> `raise_cluster_version_if_ready` passes have executed.
    let mut max_seen_age = 0.0f64;
    let watched_key = watched_fresh_id.to_string();
    eventually(&format!("{label}: fresh PRESENCE wrap at v1"), || {
        let versions = applied_versions(nodes)?;
        assert_eq!(
            versions,
            vec![1; nodes.len()],
            "{label}: premature raise during live PRESENCE cycle"
        );
        let status = voter_by_id(&nodes[..3], leader).status().ok()?;
        let age = status["raft"]["builds"][&watched_key]["age_seconds"].as_f64()?;
        if max_seen_age >= 0.4 && age < max_seen_age {
            return Some(());
        }
        if age > max_seen_age {
            max_seen_age = age;
        }
        None
    });

    assert_eq!(applied_versions(nodes).unwrap(), vec![1; nodes.len()]);
    assert_eq!(learners(&nodes[0]).unwrap(), json!([4]));
    assert_eq!(raft_disk_state(&nodes[0])["catalog"]["cluster_version"], 1);
}

/// Waits until `storage_nodes["4"]` flips to `false` (proving `T_detect = 8s` elapsed and the
/// leader's planner committed `SetNodeMembership { node_id: 4, healthy: false }`) and every voter
/// in `observed_voter_indices` records learner 4's last build with `age_seconds > 8.0`.
fn wait_for_offline_learner_expired_on_voters(
    live_voters: &[Node],
    observed_voter_indices: &[usize],
    expected_learner_max: u64,
    label: &str,
) -> (u64, f64) {
    eventually(label, || {
        let states: Vec<Value> = live_voters
            .iter()
            .map(|n| n.status().ok())
            .collect::<Option<_>>()?;
        let leader = states[0]["raft"]["leader"].as_u64()?;
        if !live_voters.iter().any(|n| n.id == leader) {
            return None;
        }
        for (node, state) in live_voters.iter().zip(&states) {
            let applied = state["raft"]["cluster_version"].as_u64()?;
            assert_eq!(
                applied, 1,
                "{label}: premature raise to {applied} on node {} while learner 4 offline",
                node.id
            );
            if state["raft"]["leader"].as_u64() != Some(leader) {
                return None;
            }
        }
        let disk = raft_disk_state(voter_by_id(live_voters, leader));
        assert_eq!(
            disk["catalog"]["cluster_version"], 1,
            "{label}: disk cluster_version raised while learner 4 offline"
        );
        if disk["catalog"]["storage_nodes"]["4"] != json!(false) {
            return None;
        }
        let mut min_age = f64::INFINITY;
        for &idx in observed_voter_indices {
            let entry = &states[idx]["raft"]["builds"]["4"];
            if entry["build"]["cluster_versions"] != version_range(expected_learner_max) {
                return None;
            }
            let age = entry["age_seconds"].as_f64()?;
            if age <= T_DETECT_SECS {
                return None;
            }
            min_age = min_age.min(age);
        }
        Some((leader, min_age))
    })
}

/// Proves via observable expiry (`storage_nodes["4"] == false`, `age_seconds > 8.0`), HTTP cluster
/// status, a post-expiry catalog commit, and further post-expiry planner cycles (zero fixed sleep)
/// that three live `NEXT` voters do NOT raise `cluster_version` while learner 4 is offline.
fn assert_offline_v1_held_after_expiry(
    live_voters: &[Node],
    observed_voter_indices: &[usize],
    expected_learner_max: u64,
    probe_route: &str,
    label: &str,
) {
    wait_for_voters_to_observe_builds(
        live_voters,
        &[(1, 2), (2, 2), (3, 2)],
        &format!("{label}: all three live voters report NEXT"),
    );
    let (leader, expired_age) = wait_for_offline_learner_expired_on_voters(
        live_voters,
        observed_voter_indices,
        expected_learner_max,
        &format!("{label}: learner 4 expired past T_detect"),
    );

    // Public cluster status must also expose v1, learner 4 membership, and node 4 unreachable.
    eventually(
        &format!("{label}: /api/v1/status/cluster shows node 4 offline at v1"),
        || {
            let (code, body) = live_voters[0]
                .http("GET", "/api/v1/status/cluster", &[])
                .ok()?;
            if code != 200 {
                return None;
            }
            let view: Value = serde_json::from_slice(&body).ok()?;
            let data = &view["data"];
            assert_eq!(
                data["raft"]["cluster_version"], 1,
                "{label}: /api/v1/status/cluster raised prematurely: {view}"
            );
            let node4 = data["nodes"]
                .as_array()?
                .iter()
                .find(|n| n["node_id"] == 4)?;
            (data["raft"]["learners"] == json!([4])
                && node4["reachable"] == false
                && node4["healthy"] == false)
                .then_some(())
        },
    );

    ensure_route(&live_voters[0], probe_route);
    let target_cv = voter_by_id(live_voters, leader).status().unwrap()["raft"]["catalog_version"]
        .as_u64()
        .unwrap();

    // Advance >= 1.5s past `expired_age` (>= 6 more 250ms `PLAN_INTERVAL` planning passes) while
    // confirming all three live voters stay fresh on `NEXT` and never raise `cluster_version`.
    eventually(
        &format!("{label}: post-expiry catalog commit and planning passes stay at v1"),
        || {
            let states: Vec<Value> = live_voters
                .iter()
                .map(|n| n.status().ok())
                .collect::<Option<_>>()?;
            let leader = states[0]["raft"]["leader"].as_u64()?;
            if !live_voters.iter().any(|n| n.id == leader) {
                return None;
            }
            for (node, state) in live_voters.iter().zip(&states) {
                assert_eq!(
                    state["raft"]["cluster_version"].as_u64(),
                    Some(1),
                    "{label}: premature raise on node {} after expiry",
                    node.id
                );
                if state["raft"]["catalog_version"].as_u64() < Some(target_cv) {
                    return None;
                }
            }
            let leader_idx = live_voters.iter().position(|n| n.id == leader)?;
            let leader_builds = &states[leader_idx]["raft"]["builds"];
            for id in 1..=3 {
                let entry = &leader_builds[id.to_string()];
                if entry["build"]["cluster_versions"] != version_range(2)
                    || entry["age_seconds"]
                        .as_f64()
                        .is_none_or(|age| age > T_DETECT_SECS)
                {
                    return None;
                }
            }
            if observed_voter_indices.contains(&leader_idx) {
                let entry4 = &leader_builds["4"];
                assert_eq!(
                    entry4["build"]["cluster_versions"],
                    version_range(expected_learner_max),
                    "{label}: unexpected learner 4 build on leader {leader}"
                );
                assert!(
                    entry4["age_seconds"]
                        .as_f64()
                        .is_some_and(|age| age > T_DETECT_SECS),
                    "{label}: expected expired learner 4 build on leader {leader}: {entry4}"
                );
            } else {
                let entry4 = &leader_builds["4"];
                assert!(
                    entry4.is_null()
                        || entry4["age_seconds"]
                            .as_f64()
                            .is_some_and(|age| age > T_DETECT_SECS),
                    "{label}: restarted leader {leader} must not hold a fresh build for offline learner 4: {entry4}"
                );
            }
            let progressed = observed_voter_indices.iter().all(|&idx| {
                states[idx]["raft"]["builds"]["4"]["age_seconds"]
                    .as_f64()
                    .is_some_and(|age| age >= expired_age + 1.5)
            });
            progressed.then_some(())
        },
    );

    assert_eq!(applied_versions(live_voters).unwrap(), [1, 1, 1]);
    assert_eq!(learners(&live_voters[0]).unwrap(), json!([4]));
    let disk = raft_disk_state(&live_voters[0]);
    assert_eq!(disk["catalog"]["storage_nodes"]["4"], json!(false));
    assert_eq!(disk["catalog"]["cluster_version"], 1);
}

fn assert_cluster_status_at_version(
    node: &Node,
    expected_cluster_version: u64,
    expected_node_max: &[(u64, u64)],
    label: &str,
) {
    eventually(label, || {
        let (code, body) = node.http("GET", "/api/v1/status/cluster", &[]).ok()?;
        if code != 200 {
            return None;
        }
        let view: Value = serde_json::from_slice(&body).ok()?;
        let data = &view["data"];
        if view["status"] != "success"
            || data["raft"]["cluster_version"] != expected_cluster_version
            || data["raft"]["members"] != json!([1, 2, 3])
            || data["raft"]["learners"] != json!([4])
            || data["raft"]["storage_nodes"] != json!([1, 2, 3, 4])
        {
            return None;
        }
        let entries = data["nodes"].as_array()?;
        let all_match = entries.len() == expected_node_max.len()
            && expected_node_max.iter().all(|&(id, max)| {
                entries.iter().any(|entry| {
                    entry["node_id"] == id
                        && entry["reachable"] == true
                        && entry["healthy"] == true
                        && entry["build"]["cluster_versions"] == version_range(max)
                })
            });
        all_match.then_some(())
    });
}

fn assert_old_build_refused_on_raised_learner_disk_and_recover(nodes: &mut [Node], config: &Path) {
    assert_eq!(
        next_raft_disk_state(&nodes[3])["catalog"]["cluster_version"],
        2,
        "learner 4 live Raft image must show cluster version 2 after raise"
    );
    stop(&mut nodes[3]);
    assert_eq!(
        next_raft_disk_state(&nodes[3])["catalog"]["cluster_version"],
        2,
        "stopped learner 4 disk must retain cluster version 2"
    );
    let Err(rejection) = read_raft_disk_state(&nodes[3].dir.join("disk")) else {
        panic!("the v1 observer accepted learner 4's raised disk");
    };
    assert!(rejection.contains(DISK_VERSION_REFUSAL), "{rejection}");

    let log_path = nodes[3].dir.join("restart.log");
    let prior_len = fs::metadata(&log_path)
        .map(|meta| meta.len() as usize)
        .unwrap_or(0);
    start_release(&mut nodes[3], config, None);
    let exit = nodes[3].child.take().unwrap().wait().unwrap();
    assert!(
        !exit.success(),
        "old v1 build must refuse to open learner 4's raised v2 disk"
    );
    let bytes = fs::read(&log_path).unwrap();
    let appended = String::from_utf8_lossy(&bytes[prior_len.min(bytes.len())..]);
    assert!(
        appended.contains(DISK_VERSION_REFUSAL),
        "expected {DISK_VERSION_REFUSAL:?} in learner 4 restart.log:\n{appended}"
    );
    assert_eq!(applied_versions(&nodes[..3]).unwrap(), [2, 2, 2]);

    start_release(&mut nodes[3], config, Some(NEXT));
    ready(nodes);
    wait_for_next_dual_coverage(
        &nodes[0],
        "4-node coverage after learner 4 restarts on NEXT",
    );
    assert_eq!(
        eventually("4-node cluster versions remain [2, 2, 2, 2]", || {
            applied_versions(nodes)
        }),
        [2, 2, 2, 2]
    );
}

/// Scenario 1: Node 4 joins on v1 as a real storage learner before voters 1–3 upgrade.
/// - While learner 4 stays online on v1, upgrading all three voters 1–3 to `NEXT` holds the
///   cluster at version 1 and keeps rollback open (voter 3 rolls back to v1 cleanly, then
///   re-upgrades to `NEXT`).
/// - While learner 4 is stopped offline past `T_detect = 8s` (`storage_nodes["4"] == false`,
///   `builds["4"].age_seconds > 8.0`), all three `NEXT` voters still hold at version 1 and keep
///   serving writes; returning learner 4 on v1 catches up the missed wave and still holds at v1.
/// - Upgrading learner 4 to `NEXT` converges all four nodes to version 2, preserves every
///   acknowledged wave point-for-point on both voters and learner 4, and blocks an old v1 build
///   from starting on learner 4's raised disk.
#[test]
fn tablet_product_joined_old_learner_blocks_raise_online_and_offline_until_upgraded() {
    let temp = tempfile::tempdir().unwrap();
    let (mut nodes, config) =
        start_four_node_cluster_with_old_learner(temp.path(), "learner-old-raise-boundary");

    let metric = "learner_raise_probe";
    let mut expected_waves: Vec<(i64, u64)> = Vec::new();

    // Wave 1: baseline pre-upgrade writes spanning all 16 tablets (including learner 4's replicas).
    write_wave(
        &nodes[3],
        ROUTE,
        metric,
        SERIES_COUNT,
        0,
        100,
        "wave 1 pre-upgrade write via v1 learner 4",
    );
    expected_waves.push((0, 100));
    assert_wave_sum(
        &nodes[0],
        ROUTE,
        metric,
        0,
        &wave_sum(SERIES_COUNT, 100),
        "wave 1 read via voter 1",
    );
    let (p4, s4, committed4) = learner_replica_counts(&nodes[3]);
    assert!(
        p4 > 0 && s4 > 0 && committed4 > 0,
        "learner 4 must actively commit writes before voters upgrade (p={p4}, s={s4}, committed={committed4})"
    );

    // Upgrade voters 1 -> 2 -> 3 to NEXT while learner 4 stays online on v1.
    for index in 0..3 {
        stop(&mut nodes[index]);
        start_release(&mut nodes[index], &config, Some(NEXT));
        ready(&nodes);
        wait_for_dual_coverage(
            &nodes[0],
            &format!("dual coverage after upgrading voter {}", index + 1),
        );
        assert_eq!(
            applied_versions(&nodes).unwrap(),
            [1, 1, 1, 1],
            "upgrading voter {} must not raise while learner 4 is on v1",
            index + 1
        );
    }

    // All three voters now run NEXT, yet online old learner 4 holds the cluster at v1.
    assert_online_v1_held_across_cycle(
        &nodes,
        "/r/lr-online-hold",
        &[(1, 2), (2, 2), (3, 2), (4, 1)],
        4,
        "online old learner 4 blocks raise after all 3 voters upgraded",
    );
    assert_cluster_status_at_version(
        &nodes[3],
        1,
        &[(1, 2), (2, 2), (3, 2), (4, 1)],
        "public status reports v1 with voters on NEXT and learner 4 on v1",
    );

    // Wave 2: mixed-cluster writes with all 3 voters on NEXT and learner 4 on v1.
    write_wave(
        &nodes[0],
        ROUTE,
        metric,
        SERIES_COUNT,
        1,
        200,
        "wave 2 mixed write (voters NEXT, learner 4 v1)",
    );
    expected_waves.push((1, 200));
    assert_wave_sum(
        &nodes[3],
        ROUTE,
        metric,
        1,
        &wave_sum(SERIES_COUNT, 200),
        "wave 2 read via v1 learner 4",
    );

    // Rollback boundary: even though all three voters already ran NEXT, learner 4 kept the
    // cluster at v1, so rolling voter 3 back to v1 on its existing disk must succeed cleanly.
    stop(&mut nodes[2]);
    start_release(&mut nodes[2], &config, None);
    ready(&nodes);
    wait_for_dual_coverage(&nodes[0], "dual coverage after rolling voter 3 back to v1");
    assert_online_v1_held_across_cycle(
        &nodes,
        "/r/lr-rollback-open",
        &[(1, 2), (2, 2), (3, 1), (4, 1)],
        3,
        "voter 3 rolled back to v1 while cluster remained at v1",
    );

    // Wave 3: write and read while voter 3 is rolled back to v1.
    write_wave(
        &nodes[2],
        ROUTE,
        metric,
        SERIES_COUNT,
        2,
        300,
        "wave 3 write via rolled-back v1 voter 3",
    );
    expected_waves.push((2, 300));
    assert_wave_sum(
        &nodes[3],
        ROUTE,
        metric,
        2,
        &wave_sum(SERIES_COUNT, 300),
        "wave 3 read via v1 learner 4",
    );

    // Re-upgrade voter 3 back to NEXT so all 3 voters run NEXT again before taking learner 4 down.
    stop(&mut nodes[2]);
    start_release(&mut nodes[2], &config, Some(NEXT));
    ready(&nodes);
    wait_for_dual_coverage(
        &nodes[0],
        "dual coverage after re-upgrading voter 3 to NEXT",
    );
    wait_for_voters_to_observe_builds(
        &nodes[..3],
        &[(1, 2), (2, 2), (3, 2), (4, 1)],
        "all voters observe 1..=2 for voters and 1..=1 for learner 4 before stop",
    );

    // Offline old learner + announcement expiry (> 8s T_detect): stop learner 4 while all 3 voters
    // run NEXT and verify the cluster stays at v1 across expiry and post-expiry planning cycles.
    stop(&mut nodes[3]);
    assert_offline_v1_held_after_expiry(
        &nodes[..3],
        &[0, 1, 2],
        1,
        "/r/lr-offline-old-hold",
        "offline old learner 4 blocks raise past T_detect expiry",
    );

    // Wave 4: writes acknowledged while learner 4 is offline must survive and replicate to it on
    // return.
    write_wave(
        &nodes[1],
        ROUTE,
        metric,
        SERIES_COUNT,
        3,
        400,
        "wave 4 write while old learner 4 is offline",
    );
    expected_waves.push((3, 400));
    assert_wave_sum(
        &nodes[0],
        ROUTE,
        metric,
        3,
        &wave_sum(SERIES_COUNT, 400),
        "wave 4 read via voter 1 while learner 4 is offline",
    );
    assert_eq!(applied_versions(&nodes[..3]).unwrap(), [1, 1, 1]);

    // Offline old learner returns still on v1: disk opens cleanly at v1, catches up Wave 4, and
    // still blocks cluster_version raise.
    start_release(&mut nodes[3], &config, None);
    ready(&nodes);
    eventually("storage_nodes[4] returns to true on v1", || {
        (raft_disk_state(&nodes[0])["catalog"]["storage_nodes"]["4"] == json!(true)).then_some(())
    });
    wait_for_dual_coverage(
        &nodes[0],
        "dual coverage after offline v1 learner 4 returned",
    );
    let (p_back, s_back, committed_back) = learner_replica_counts(&nodes[3]);
    assert!(
        p_back + s_back > 0 && committed_back > 0,
        "returned v1 learner 4 must reclaim tablets and catch up missed writes (p={p_back}, s={s_back}, committed={committed_back})"
    );
    assert_online_v1_held_across_cycle(
        &nodes,
        "/r/lr-returned-v1-hold",
        &[(1, 2), (2, 2), (3, 2), (4, 1)],
        4,
        "returned v1 learner 4 still blocks raise",
    );
    assert_export_history(
        &nodes[3],
        ROUTE,
        metric,
        SERIES_COUNT,
        &expected_waves,
        "waves 1..=4 readable via returned v1 learner 4 before raise",
    );

    // Upgrade the final node (learner 4) to NEXT -> cluster raises to version 2 everywhere.
    stop(&mut nodes[3]);
    start_release(&mut nodes[3], &config, Some(NEXT));
    ready(&nodes);
    wait_for_next_dual_coverage(
        &nodes[0],
        "dual coverage after upgrading final node learner 4 to NEXT",
    );
    eventually("cluster version 2 across all four nodes", || {
        (applied_versions(&nodes)? == [2, 2, 2, 2]).then_some(())
    });
    assert_cluster_status_at_version(
        &nodes[0],
        2,
        &[(1, 2), (2, 2), (3, 2), (4, 2)],
        "voter 1 /api/v1/status/cluster reports raised cluster version 2 across all 4 nodes",
    );
    assert_cluster_status_at_version(
        &nodes[3],
        2,
        &[(1, 2), (2, 2), (3, 2), (4, 2)],
        "learner 4 /api/v1/status/cluster reports raised cluster version 2 across all 4 nodes",
    );

    // Wave 5: post-raise writes at cluster version 2 through learner 4.
    write_wave(
        &nodes[3],
        ROUTE,
        metric,
        SERIES_COUNT,
        4,
        500,
        "wave 5 post-raise write via NEXT learner 4",
    );
    expected_waves.push((4, 500));

    assert_export_history(
        &nodes[0],
        ROUTE,
        metric,
        SERIES_COUNT,
        &expected_waves,
        "full waves 1..=5 export parity via voter 1 after raise",
    );
    assert_export_history(
        &nodes[3],
        ROUTE,
        metric,
        SERIES_COUNT,
        &expected_waves,
        "full waves 1..=5 export parity via learner 4 after raise",
    );

    // Post-raise old-build refusal on learner 4's raised disk, then clean recovery on NEXT.
    assert_old_build_refused_on_raised_learner_disk_and_recover(&mut nodes, &config);
    assert_export_history(
        &nodes[3],
        ROUTE,
        metric,
        SERIES_COUNT,
        &expected_waves,
        "full waves 1..=5 intact via learner 4 after refused downgrade and NEXT restart",
    );
    assert_wave_sum(
        &nodes[2],
        ROUTE,
        metric,
        4,
        &wave_sum(SERIES_COUNT, 500),
        "wave 5 sum intact via voter 3 after learner 4 recovery",
    );
}

/// Scenario 2: Learner 4 already announced `NEXT` (`1..=2`) while voter 3 remained on v1, then
/// learner 4 went offline past `T_detect = 8s` before voter 3 upgraded to `NEXT`. Even though the
/// leader's last recorded build for learner 4 supports version 2, the expired announcement must
/// block the raise until learner 4 returns and refreshes its `PRESENCE`.
#[test]
fn tablet_product_expired_next_learner_announcement_blocks_raise_until_return() {
    let temp = tempfile::tempdir().unwrap();
    let (mut nodes, config) =
        start_four_node_cluster_with_old_learner(temp.path(), "learner-expired-next-raise");

    let metric = "learner_expired_next_probe";
    let mut expected_waves: Vec<(i64, u64)> = Vec::new();

    // Wave 1: baseline write on 4-node v1 cluster.
    write_wave(
        &nodes[3],
        ROUTE,
        metric,
        SERIES_COUNT,
        0,
        100,
        "wave 1 baseline write via v1 learner 4",
    );
    expected_waves.push((0, 100));

    // Upgrade voters 1 and 2 to NEXT, leaving voter 3 on v1.
    for index in 0..2 {
        stop(&mut nodes[index]);
        start_release(&mut nodes[index], &config, Some(NEXT));
        ready(&nodes);
        wait_for_dual_coverage(
            &nodes[0],
            &format!("dual coverage after upgrading voter {}", index + 1),
        );
    }

    // Upgrade learner 4 to NEXT while voter 3 is still on v1 so voters 1 and 2 both record
    // `builds["4"] == 1..=2` while cluster_version remains 1.
    stop(&mut nodes[3]);
    start_release(&mut nodes[3], &config, Some(NEXT));
    ready(&nodes);
    wait_for_dual_coverage(
        &nodes[0],
        "dual coverage after upgrading learner 4 to NEXT while voter 3 stays on v1",
    );
    assert_online_v1_held_across_cycle(
        &nodes,
        "/r/lr-exp-v3-hold",
        &[(1, 2), (2, 2), (3, 1), (4, 2)],
        3,
        "online v1 voter 3 holds cluster at v1 after learner 4 announced NEXT",
    );

    // Wave 2: write through NEXT learner 4 before taking it offline.
    write_wave(
        &nodes[3],
        ROUTE,
        metric,
        SERIES_COUNT,
        1,
        200,
        "wave 2 write via NEXT learner 4 before stop",
    );
    expected_waves.push((1, 200));

    // Stop NEXT learner 4 and wait until voters 1 and 2 observe `storage_nodes["4"] == false` and
    // `builds["4"] == 1..=2` with `age_seconds > 8.0`.
    stop(&mut nodes[3]);
    wait_for_offline_learner_expired_on_voters(
        &nodes[..3],
        &[0, 1],
        2,
        "learner 4 NEXT announcement expired on voters 1 and 2 before voter 3 upgrades",
    );

    // Upgrade the final voter (voter 3) to NEXT while learner 4 remains offline with its expired
    // NEXT announcement. Voters 1 and 2 stayed up continuously, so the surviving leader retains
    // learner 4's stale 1..=2 build report (`age_seconds > 8.0`).
    stop(&mut nodes[2]);
    start_release(&mut nodes[2], &config, Some(NEXT));
    ready(&nodes[..3]);

    assert_offline_v1_held_after_expiry(
        &nodes[..3],
        &[0, 1],
        2,
        "/r/lr-exp-offline-next-hold",
        "expired NEXT learner 4 announcement blocks raise even when all 3 voters run NEXT",
    );

    // Wave 3: writes acknowledged on the 3 live NEXT voters while learner 4 is offline.
    write_wave(
        &nodes[2],
        ROUTE,
        metric,
        SERIES_COUNT,
        2,
        300,
        "wave 3 write via upgraded voter 3 while NEXT learner 4 is offline",
    );
    expected_waves.push((2, 300));
    assert_eq!(applied_versions(&nodes[..3]).unwrap(), [1, 1, 1]);

    // Restart learner 4 on NEXT: its fresh PRESENCE satisfies the raise barrier and converges the
    // whole cluster to cluster version 2.
    start_release(&mut nodes[3], &config, Some(NEXT));
    ready(&nodes);
    eventually("storage_nodes[4] returns to true on NEXT", || {
        (next_raft_disk_state(&nodes[0])["catalog"]["storage_nodes"]["4"] == json!(true))
            .then_some(())
    });
    wait_for_next_dual_coverage(
        &nodes[0],
        "dual coverage after offline NEXT learner 4 returns",
    );
    eventually(
        "cluster version 2 across all four nodes after learner 4 refreshes NEXT PRESENCE",
        || (applied_versions(&nodes)? == [2, 2, 2, 2]).then_some(()),
    );
    assert_cluster_status_at_version(
        &nodes[3],
        2,
        &[(1, 2), (2, 2), (3, 2), (4, 2)],
        "learner 4 /api/v1/status/cluster reports raised cluster version 2",
    );

    // Wave 4: post-raise write at cluster version 2 and full point-by-point export parity.
    write_wave(
        &nodes[3],
        ROUTE,
        metric,
        SERIES_COUNT,
        3,
        400,
        "wave 4 post-raise write via returned NEXT learner 4",
    );
    expected_waves.push((3, 400));

    assert_export_history(
        &nodes[0],
        ROUTE,
        metric,
        SERIES_COUNT,
        &expected_waves,
        "waves 1..=4 export parity via voter 1",
    );
    assert_export_history(
        &nodes[3],
        ROUTE,
        metric,
        SERIES_COUNT,
        &expected_waves,
        "waves 1..=4 export parity via learner 4",
    );
    assert_wave_sum(
        &nodes[3],
        ROUTE,
        metric,
        2,
        &wave_sum(SERIES_COUNT, 300),
        "wave 3 written while offline is readable via learner 4 after raise",
    );

    // Post-raise old-build refusal on learner 4's raised disk, then clean recovery on NEXT.
    assert_old_build_refused_on_raised_learner_disk_and_recover(&mut nodes, &config);
    assert_export_history(
        &nodes[3],
        ROUTE,
        metric,
        SERIES_COUNT,
        &expected_waves,
        "waves 1..=4 intact after refused downgrade and NEXT restart",
    );
}
