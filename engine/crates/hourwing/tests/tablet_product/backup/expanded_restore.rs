// SPDX-License-Identifier: Apache-2.0
//! v1.0 integration test (item 221): online 3 -> 4 expansion handoff followed by a single
//! four-node V2 online backup cut, per-node export, missing-4th-export refusal, assembly,
//! independent verification (`online.py verify` + `hourwing backup-inspect`), source stop,
//! fresh-CA isolated restore, per-ingress raw `/api/v1/export` cut-boundary parity, and
//! post-restore continuation writes (`HOURWING-PLAN.md` §2.1, M1-G8).
//!
//! Coverage & scope boundaries:
//! - Extends `v2_backup_succeeds_after_rolling_restart_and_expansion` (which verifies cut and
//!   cleanup after expansion) by verifying full 4-node export, assembly, independent verification,
//!   B2 fresh-CA restore, restored identity/role/watermark parity, and continuation writes.
//! - Uses one real local loopback 3-process cluster expanded online to 4 processes (three founding
//!   Raft voters `[1, 2, 3]` plus one joined non-voting storage learner `[4]`), proving node 4
//!   takes over real primary tablets and catches up before the single V2 cut.
//! - Local single-machine loopback functional regression ONLY: does NOT claim multi-host network,
//!   independent failure domain, or formal M1-G8 gate evidence.

use super::*;

const ROUTE_KEY: &str = "expand:bak";
const ROUTE: &str = "/r/expand:bak";
const METRIC: &str = "expanded_restore_probe";
const TABLET_COUNT: usize = 8;
const CUT_ID: &str = "v2-expanded-4node-cut-1";

type Samples = BTreeMap<(String, i64), f64>;
type PlacementMap = BTreeMap<u64, (u64, u64, u64)>;

fn cluster_status(node: &Node) -> std::io::Result<Value> {
    let (code, body) = node.http("GET", "/api/v1/status/cluster", &[])?;
    if code != 200 {
        return Err(std::io::Error::other(format!(
            "GET /api/v1/status/cluster on node {} returned HTTP {code}: {}",
            node.id,
            String::from_utf8_lossy(&body)
        )));
    }
    let parsed: Value = serde_json::from_slice(&body)
        .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))?;
    if parsed["status"] != "success" {
        return Err(std::io::Error::other(format!(
            "unexpected /api/v1/status/cluster payload on node {}: {parsed}",
            node.id
        )));
    }
    Ok(parsed["data"].clone())
}

fn raft_is_settled(disk: &Value) -> bool {
    let applied = &disk["last_applied_log"];
    let committed = &disk["committed"];
    if applied.is_null() || committed.is_null() || applied != committed {
        return false;
    }
    let Some(log) = disk["log"].as_object() else {
        return false;
    };
    if log.is_empty() {
        return disk["last_purged_log_id"] == *committed;
    }
    log.iter()
        .filter_map(|(k, entry)| k.parse::<u64>().ok().map(|idx| (idx, entry)))
        .max_by_key(|(idx, _)| *idx)
        .is_some_and(|(_, entry)| entry["log_id"] == *committed)
}

fn wait_for_cluster_convergence(
    nodes: &[Node],
    expected_learners: &[u64],
    expected_storage: &[u64],
    check_source_raft_disk: bool,
    label: &str,
) -> (u64, Value) {
    assert_eq!(nodes.len(), expected_storage.len());
    let expected_members = json!([1, 2, 3]);
    let expected_learners_json = json!(expected_learners);
    let expected_storage_json = json!(expected_storage);
    eventually(label, || {
        let statuses: Vec<Value> = nodes
            .iter()
            .map(|n| n.status().ok())
            .collect::<Option<_>>()?;
        let leader = statuses[0]["raft"]["leader"].as_u64()?;
        if !(1..=3).contains(&leader) {
            return None;
        }
        let term = statuses[0]["raft"]["term"].as_u64()?;
        let catalog_version = statuses[0]["raft"]["catalog_version"].as_u64()?;
        let agreed = statuses.iter().all(|s| {
            s["raft"]["leader"] == leader
                && s["raft"]["term"] == term
                && s["raft"]["catalog_version"] == catalog_version
                && s["raft"]["members"] == expected_members
                && s["raft"]["learners"] == expected_learners_json
                && s["raft"]["storage_nodes"] == expected_storage_json
                && s["raft"]["removed_nodes"] == json!([])
                && s["raft"]["draining_nodes"] == json!([])
                && s["raft"]["expansion"].is_null()
                && !s["raft"]["applied"].is_null()
                && s["raft"]["applied"] == s["raft"]["committed"]
                && s["storage"]["poisoned"] == false
        });
        if !agreed {
            return None;
        }
        let leader_idx = usize::try_from(leader.checked_sub(1)?).ok()?;
        let leader_node = nodes.get(leader_idx)?;
        if check_source_raft_disk {
            let disk = raft_disk_state(leader_node);
            if !raft_is_settled(&disk) {
                return None;
            }
            let catalog_clean = disk["catalog"]["expansion"].is_null()
                && disk["catalog"]["tablets"].as_array()?.iter().all(|t| {
                    t["active_migration"].is_null()
                        && t["epoch"] == t["allocated_epoch"]
                        && t["retained_donors"]
                            .as_object()
                            .is_none_or(|donors| donors.is_empty())
                });
            if !catalog_clean {
                return None;
            }
        }
        let view = cluster_status(leader_node).ok()?;
        let raft = &view["raft"];
        if raft["leader"] != leader
            || raft["members"] != expected_members
            || raft["learners"] != expected_learners_json
            || raft["storage_nodes"] != expected_storage_json
            || raft["removed_nodes"] != json!([])
            || raft["draining_nodes"] != json!([])
            || !raft["expansion"].is_null()
        {
            return None;
        }
        let node_entries = view["nodes"].as_array()?;
        let all_nodes_healthy = node_entries.len() == nodes.len()
            && node_entries.iter().all(|n| {
                n["reachable"] == true
                    && n["healthy"] == true
                    && n["draining"] == false
                    && n["poisoned"] == false
            });
        let tablet_entries = view["tablets"].as_array()?;
        let all_tablets_ready = tablet_entries.len() == TABLET_COUNT
            && tablet_entries.iter().all(|t| {
                t["primary_healthy"] == true
                    && t["secondary_healthy"] == true
                    && t["primary_caught_up"] == true
                    && t["secondary_caught_up"] == true
                    && t["primary_lease_valid"] == true
            });
        (all_nodes_healthy && all_tablets_ready).then_some((leader, view))
    })
}

fn tablet_for_series(tablets: &[Value], scope: ScopeId, id: &str) -> u64 {
    let subset = select_shared_macro_subset(scope, 32, 32).unwrap();
    let labels = [
        CanonicalLabel::new("__name__", METRIC).unwrap(),
        CanonicalLabel::new("id", id).unwrap(),
    ];
    let slot = u64::from(
        route_shared_slot(scope, &encode_canonical_label_bytes(&labels), &subset, 128)
            .unwrap()
            .0,
    );
    tablets
        .iter()
        .find(|t| {
            let start = t["slot_start"].as_u64().unwrap();
            let end = t["slot_end"].as_u64().unwrap();
            (start..=end).contains(&slot)
        })
        .and_then(|t| t["tablet_id"].as_u64())
        .unwrap_or_else(|| panic!("no tablet covers slot {slot} in {tablets:?}"))
}

fn pick_series_per_tablet(tablets: &[Value], scope: ScopeId) -> BTreeMap<u64, String> {
    let mut by_tablet = BTreeMap::new();
    for i in 0..10_000u32 {
        let id = format!("s-{i}");
        let tid = tablet_for_series(tablets, scope, &id);
        by_tablet.entry(tid).or_insert(id);
        if by_tablet.len() == tablets.len() {
            break;
        }
    }
    assert_eq!(
        by_tablet.len(),
        TABLET_COUNT,
        "expected one probe series per tablet: {by_tablet:?}"
    );
    by_tablet
}

fn build_wave(
    series_by_tablet: &BTreeMap<u64, String>,
    offset_ms: i64,
    value_base: f64,
) -> Vec<(String, i64, f64)> {
    series_by_tablet
        .iter()
        .map(|(&tid, id)| {
            let ts = TIME_MS + offset_ms + (tid as i64) * 10;
            assert_ne!(
                ts % 1000,
                0,
                "probe timestamp {ts} must carry non-zero sub-second milliseconds"
            );
            (id.clone(), ts, value_base + (tid as f64))
        })
        .collect()
}

fn write_wave_eventually(
    ingress: &Node,
    entries: &[(String, i64, f64)],
    expected: &mut Samples,
    label: &str,
) {
    let batch: Vec<(&str, &str, i64, f64)> = entries
        .iter()
        .map(|(id, ts, val)| (METRIC, id.as_str(), *ts, *val))
        .collect();
    let (code, body) = eventually(label, || match push(ingress, ROUTE, &batch) {
        Ok((503, _)) | Err(_) => None,
        Ok(reply) => Some(reply),
    });
    assert_eq!(code, 204, "{label}: {}", String::from_utf8_lossy(&body));
    for (id, ts, val) in entries {
        assert!(
            expected.insert((id.clone(), *ts), *val).is_none(),
            "duplicate test sample ({id}, {ts})"
        );
    }
}

fn placement_map(status_view: &Value) -> PlacementMap {
    let tablets = status_view["tablets"].as_array().expect("tablets array");
    assert_eq!(tablets.len(), TABLET_COUNT, "{status_view}");
    tablets
        .iter()
        .map(|t| {
            let tid = t["tablet_id"].as_u64().expect("tablet_id");
            let primary = t["primary_node"].as_u64().expect("primary_node");
            let secondary = t["secondary_node"].as_u64().expect("secondary_node");
            let epoch = t["epoch"].as_u64().expect("epoch");
            assert_ne!(primary, secondary, "RF=2 replicas must differ: {t}");
            (tid, (primary, secondary, epoch))
        })
        .collect()
}

fn verify_rf2_watermarks(
    nodes: &[Node],
    expected_min: &BTreeMap<u64, u64>,
    label: &str,
) -> (BTreeMap<u64, u64>, PlacementMap) {
    eventually(label, || {
        let statuses: Vec<Value> = nodes
            .iter()
            .map(|n| n.status().ok())
            .collect::<Option<_>>()?;
        let leader = statuses[0]["raft"]["leader"].as_u64()?;
        let leader_idx = usize::try_from(leader.checked_sub(1)?).ok()?;
        let view = cluster_status(nodes.get(leader_idx)?).ok()?;
        let tablets = view["tablets"].as_array()?;
        if tablets.len() != TABLET_COUNT {
            return None;
        }
        let find_replica = |node_id: u64, tid: u64| -> Option<(String, u64, u64, u64)> {
            let idx = usize::try_from(node_id.checked_sub(1)?).ok()?;
            let row = statuses
                .get(idx)?
                .get("storage")?
                .get("tablets")?
                .as_array()?
                .iter()
                .find(|entry| entry["tablet"].as_u64() == Some(tid))?;
            Some((
                row["role"].as_str()?.to_owned(),
                row["epoch"].as_u64()?,
                row["durable"].as_u64()?,
                row["committed"].as_u64()?,
            ))
        };
        let mut confirmed = BTreeMap::new();
        let mut placements = PlacementMap::new();
        for (&tid, &min_seq) in expected_min {
            let t = tablets
                .iter()
                .find(|entry| entry["tablet_id"].as_u64() == Some(tid))?;
            if t["primary_healthy"] != true
                || t["secondary_healthy"] != true
                || t["primary_caught_up"] != true
                || t["secondary_caught_up"] != true
                || t["primary_lease_valid"] != true
            {
                return None;
            }
            let epoch = t["epoch"].as_u64()?;
            let primary_id = t["primary_node"].as_u64()?;
            let secondary_id = t["secondary_node"].as_u64()?;
            if primary_id == secondary_id {
                return None;
            }
            let (p_role, p_epoch, p_dur, p_com) = find_replica(primary_id, tid)?;
            let (s_role, s_epoch, s_dur, s_com) = find_replica(secondary_id, tid)?;
            if p_role != "Primary"
                || s_role != "Secondary"
                || p_epoch != epoch
                || s_epoch != epoch
                || p_com < min_seq
                || p_dur < p_com
                || s_com != p_com
                || s_dur < s_com
            {
                return None;
            }
            confirmed.insert(tid, p_com);
            placements.insert(tid, (primary_id, secondary_id, epoch));
        }
        Some((confirmed, placements))
    })
}

fn read_raw_export(node: &Node, stage: &str) -> Samples {
    let path = format!("{ROUTE}/api/v1/export?match%5B%5D={METRIC}");
    let (code, body) = eventually(&format!("raw export on node {} ({stage})", node.id), || {
        let reply = node.http("GET", &path, &[]).ok()?;
        (reply.0 != 503).then_some(reply)
    });
    assert_eq!(
        code,
        200,
        "node {} ({stage}): {}",
        node.id,
        String::from_utf8_lossy(&body)
    );
    let mut got = Samples::new();
    let mut seen_series = BTreeSet::new();
    for line in String::from_utf8(body).unwrap().lines() {
        let row: Value = serde_json::from_str(line).unwrap();
        let id = row["metric"]["id"].as_str().unwrap();
        assert_eq!(row["metric"], json!({"__name__": METRIC, "id": id}));
        assert!(
            seen_series.insert(id.to_owned()),
            "duplicate series {id} on node {} ({stage})",
            node.id
        );
        let times = row["timestamps"].as_array().unwrap();
        let values = row["values"].as_array().unwrap();
        assert!(!times.is_empty(), "{row}");
        assert_eq!(times.len(), values.len(), "{row}");
        for (t, v) in times.iter().zip(values) {
            let key = (id.to_owned(), t.as_i64().unwrap());
            assert!(
                got.insert(key, v.as_f64().unwrap()).is_none(),
                "duplicate sample on node {} ({stage}): {row}",
                node.id
            );
        }
    }
    got
}

fn assert_raw_export_parity(node: &Node, expected: &Samples, stage: &str) -> Samples {
    let got = read_raw_export(node, stage);
    assert_eq!(
        &got, expected,
        "raw export parity mismatch on node {} ({stage})",
        node.id
    );
    got
}

fn assert_disk_identities(nodes: &[Node], is_source: bool, expected_node4_peer: SocketAddr) {
    let expected_joins = json!({ "4": expected_node4_peer.to_string() });
    for node in nodes {
        let data_dir = if is_source {
            node.dir.join("disk")
        } else {
            node.dir.clone()
        };
        let identity: Value =
            serde_json::from_slice(&fs::read(data_dir.join("tablet-identity.json")).unwrap())
                .unwrap();
        assert_eq!(identity["format"], 1, "node {}", node.id);
        assert_eq!(identity["node"], node.id, "node {}", node.id);
        let founding_keys: BTreeSet<String> = identity["manifest"]["peers"]
            .as_object()
            .expect("founding peers map")
            .keys()
            .cloned()
            .collect();
        assert_eq!(
            founding_keys,
            BTreeSet::from(["1".to_owned(), "2".to_owned(), "3".to_owned()]),
            "node {} tablet-identity.json must preserve founding voters 1..=3",
            node.id
        );
        let joins: Value =
            serde_json::from_slice(&fs::read(data_dir.join("tablet-joins.json")).unwrap()).unwrap();
        assert_eq!(
            joins, expected_joins,
            "node {} tablet-joins.json mismatch",
            node.id
        );
    }
}

#[test]
fn v2_backup_expanded_four_node_export_verify_and_fresh_ca_restore() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let cut_dir = root.join("v2-cut");
    fs::create_dir(&cut_dir).unwrap();

    // 1. Start three real loopback founding voters (RF=2, 8 tablets), register RouteKey, and seed
    //    Wave 1 across all 8 tablets before expansion.
    let (mut nodes, source_tls, config) = prepare_storage_cluster_named(
        root,
        json!({
            "cluster": "v2-expanded-restore",
            "route_key_shared_k": { ROUTE_KEY: 32 }
        }),
        3,
        TABLET_COUNT as u16,
        |peer| json!(peer),
    );
    let bin = config.with_file_name("hourwing-test-server");
    for node in &mut nodes {
        node.start(&config, true);
    }
    wait_for_ready_ingresses(&nodes);
    let (initial_leader_id, _) = wait_for_cluster_convergence(
        &nodes,
        &[],
        &[1, 2, 3],
        true,
        "initial 3-node founding cluster convergence",
    );
    let initial_leader_idx = (initial_leader_id - 1) as usize;

    eventually("register expand:bak RouteKey", || {
        match push(&nodes[initial_leader_idx], ROUTE, &[]) {
            Ok((204, _)) => Some(()),
            _ => None,
        }
    });
    let (_, baseline_status) = wait_for_cluster_convergence(
        &nodes,
        &[],
        &[1, 2, 3],
        true,
        "3-node convergence after route registration",
    );
    let scope_id = baseline_status["routes"]
        .as_array()
        .expect("routes array")
        .iter()
        .find(|r| r["route_key"].as_str() == Some(ROUTE_KEY))
        .and_then(|r| r["scope_id"].as_u64())
        .map(|id| ScopeId(id as u32))
        .unwrap_or_else(|| panic!("missing route {ROUTE_KEY} in {baseline_status}"));
    let series_by_tablet = pick_series_per_tablet(
        baseline_status["tablets"].as_array().expect("tablets"),
        scope_id,
    );

    let founding_pids: Vec<u64> = nodes
        .iter()
        .map(|n| n.status().unwrap()["storage"]["pid"].as_u64().unwrap())
        .collect();

    let mut pre_cut_expected = Samples::new();
    let wave1 = build_wave(&series_by_tablet, 1_125, 100.25);
    write_wave_eventually(
        &nodes[initial_leader_idx],
        &wave1,
        &mut pre_cut_expected,
        "wave-1 pre-expansion writes across all 8 tablets",
    );
    let min_seq_wave1: BTreeMap<u64, u64> =
        series_by_tablet.keys().map(|&tid| (tid, 1u64)).collect();
    let (pre_expansion_watermarks, pre_expansion_placement) = verify_rf2_watermarks(
        &nodes,
        &min_seq_wave1,
        "pre-expansion RF=2 watermarks across all 8 tablets",
    );
    for (&tid, &(p, s, _)) in &pre_expansion_placement {
        assert!(
            (1..=3).contains(&p) && (1..=3).contains(&s),
            "pre-expansion tablet {tid} must reside on founding nodes 1..=3"
        );
    }
    for node in &nodes {
        assert_raw_export_parity(node, &pre_cut_expected, "source-pre-expansion");
    }

    // 2. Online 3 -> 4 expansion: add storage learner node 4, confirm original three voters kept
    //    their voting roles and PIDs, confirm node 4 is a non-voting learner that took over real
    //    primary tablets and caught up on historical data.
    expand_cluster_to_four(root, &source_tls, &config, &mut nodes);
    assert_eq!(nodes.len(), 4);
    let node4_peer = nodes[3].peer;

    let (expanded_leader_id, expanded_status) = wait_for_cluster_convergence(
        &nodes,
        &[4],
        &[1, 2, 3, 4],
        true,
        "4-node convergence after online 3->4 expansion",
    );
    assert!(
        (1..=3).contains(&expanded_leader_id),
        "Raft leader must remain among founding voters 1..=3, got {expanded_leader_id}"
    );
    assert_eq!(
        nodes[..3]
            .iter()
            .map(|n| n.status().unwrap()["storage"]["pid"].as_u64().unwrap())
            .collect::<Vec<_>>(),
        founding_pids,
        "founding voters must not restart during 3->4 online expansion"
    );
    assert_disk_identities(&nodes, true, node4_peer);

    let (post_expansion_watermarks, post_expansion_placement) = verify_rf2_watermarks(
        &nodes,
        &pre_expansion_watermarks,
        "RF=2 watermarks after 3->4 expansion handoff",
    );
    let node4_primaries: BTreeSet<u64> = post_expansion_placement
        .iter()
        .filter_map(|(&tid, &(p, _, _))| (p == 4).then_some(tid))
        .collect();
    let node4_secondaries: BTreeSet<u64> = post_expansion_placement
        .iter()
        .filter_map(|(&tid, &(_, s, _))| (s == 4).then_some(tid))
        .collect();
    assert_eq!(
        node4_primaries.len(),
        TABLET_COUNT / 4,
        "joined node 4 must take over {} primary tablets: {post_expansion_placement:?}",
        TABLET_COUNT / 4
    );
    assert_eq!(
        node4_secondaries.len(),
        TABLET_COUNT / 4,
        "joined node 4 must hold {} secondary tablets: {post_expansion_placement:?}",
        TABLET_COUNT / 4
    );
    assert!(
        node4_primaries.is_disjoint(&node4_secondaries),
        "node 4 cannot hold both primary and secondary of the same tablet"
    );
    for &tid in &node4_primaries {
        let (old_p, _, old_epoch) = pre_expansion_placement[&tid];
        let (_, new_s, new_epoch) = post_expansion_placement[&tid];
        assert!(
            (1..=3).contains(&old_p) && (1..=3).contains(&new_s) && new_epoch > old_epoch,
            "handed-over primary tablet {tid} must advance epoch from founding node {old_p} -> node 4 (old_epoch={old_epoch}, new_epoch={new_epoch}, new_secondary={new_s})"
        );
        assert!(
            post_expansion_watermarks[&tid] >= pre_expansion_watermarks[&tid]
                && post_expansion_watermarks[&tid] >= 1,
            "handed-over primary tablet {tid} on node 4 must carry full committed history"
        );
    }
    let expanded_disk = raft_disk_state(&nodes[(expanded_leader_id - 1) as usize]);
    for &tid in &node4_primaries {
        let rec = placement(&expanded_disk, tid);
        assert_eq!(rec["primary"], 4, "{rec}");
        assert_eq!(rec["primary_caught_up"], true, "{rec}");
        assert!(
            rec["primary_verified_seq"].as_u64().unwrap() >= rec["committed_seq"].as_u64().unwrap(),
            "{rec}"
        );
    }
    assert_eq!(
        placement_map(&expanded_status),
        post_expansion_placement,
        "status view placement must agree with live RF=2 watermarks"
    );
    for node in &nodes {
        assert_raw_export_parity(node, &pre_cut_expected, "source-after-expansion-wave1");
    }

    // 3. Wave 2 (post-expansion, pre-cut): write acknowledged samples across all 8 tablets via
    //    joined node 4 on the exact same probe series, advancing watermarks on node 4's handed-over
    //    primary tablets and all founding tablets before taking the single V2 cut.
    let wave2 = build_wave(&series_by_tablet, 1_375, 200.50);
    write_wave_eventually(
        &nodes[3],
        &wave2,
        &mut pre_cut_expected,
        "wave-2 post-expansion pre-cut writes via node 4 across all 8 tablets",
    );
    let min_seq_wave2: BTreeMap<u64, u64> = post_expansion_watermarks
        .iter()
        .map(|(&tid, &seq)| (tid, seq + 1))
        .collect();
    let (pre_cut_watermarks, pre_cut_placement) = verify_rf2_watermarks(
        &nodes,
        &min_seq_wave2,
        "pre-cut RF=2 watermarks after wave-2 writes across all 4 nodes",
    );
    assert_eq!(
        pre_cut_placement
            .iter()
            .filter_map(|(&tid, &(p, _, _))| (p == 4).then_some(tid))
            .collect::<BTreeSet<_>>(),
        node4_primaries,
        "node 4 must retain its handed-over primaries through pre-cut writes"
    );
    let (cut_leader_id, _) = wait_for_cluster_convergence(
        &nodes,
        &[4],
        &[1, 2, 3, 4],
        true,
        "settled 4-node cluster before single V2 cut",
    );
    wait_for_dual_coverage(
        &nodes[(cut_leader_id - 1) as usize],
        "4-node RF=2 dual coverage before single V2 cut",
    );
    for node in &nodes {
        assert_raw_export_parity(node, &pre_cut_expected, "source-pre-cut-4node");
    }

    // 4. Take ONE single V2 online backup cut covering all 4 nodes and export all 4 node snapshots
    //    via `ExportedCut::take`.
    let cut = ExportedCut::take(&cut_dir, &nodes, CUT_ID);
    assert_eq!(
        cut.exports.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        vec![1, 2, 3, 4]
    );
    let receipt_bytes = fs::read(&cut.receipt).expect("cut receipt exists");
    let receipt: Value = serde_json::from_slice(&receipt_bytes).unwrap();
    assert_eq!(receipt["format"], "hourwing-online-v2");
    assert_eq!(receipt["cut_id"], CUT_ID);
    assert_eq!(receipt["rf"], 2);
    assert_eq!(receipt["check_passed"], true);
    assert_eq!(receipt["cut_point"]["active_node_ids"], json!([1, 2, 3, 4]));
    let receipt_nodes = receipt["nodes"].as_array().expect("receipt nodes");
    assert_eq!(receipt_nodes.len(), 4, "expected 4 nodes in V2 receipt");

    let src_fp =
        hourwing_cluster::product::inspect_peer_tls_fingerprints(&source_tls.join("node-1"))
            .expect("source CA fingerprint");
    assert_eq!(
        receipt["source_ca_sha256"].as_str(),
        Some(src_fp.ca_sha256.as_str()),
        "receipt source_ca_sha256 must match source cluster CA"
    );
    let mut src_spkis = BTreeMap::new();
    for nid in 1..=4u64 {
        let fp = hourwing_cluster::product::inspect_peer_tls_fingerprints(
            &source_tls.join(format!("node-{nid}")),
        )
        .unwrap();
        assert_eq!(fp.ca_sha256, src_fp.ca_sha256);
        assert_eq!(
            receipt["source_leaf_spki_sha256_by_node"][nid.to_string()].as_str(),
            Some(fp.leaf_spki_sha256.as_str()),
            "receipt leaf SPKI mismatch for node-{nid}"
        );
        src_spkis.insert(nid, fp.leaf_spki_sha256);
    }

    let mut receipt_node_ids = BTreeSet::new();
    for entry in receipt_nodes {
        let nid = entry["node_id"].as_u64().expect("receipt node_id");
        assert!(
            receipt_node_ids.insert(nid),
            "duplicate node-{nid} in receipt"
        );
        assert_eq!(
            entry["cut_point_sha256"], receipt["cut_point_sha256"],
            "node-{nid} cut_point_sha256 mismatch"
        );
        assert_eq!(
            entry["complete_sha256"].as_str().map(str::len),
            Some(64),
            "node-{nid} invalid complete_sha256"
        );
        assert_eq!(
            entry["tablet_table_sha256"].as_str().map(str::len),
            Some(64),
            "node-{nid} invalid tablet_table_sha256"
        );
        assert!(entry["files"].as_u64().unwrap_or(0) > 0, "{entry}");
        assert!(entry["bytes"].as_u64().unwrap_or(0) > 0, "{entry}");
    }
    assert_eq!(receipt_node_ids, BTreeSet::from([1u64, 2, 3, 4]));
    for (nid, export_dir) in &cut.exports {
        assert!(
            export_dir.join("owner.json").is_file()
                && export_dir.join("complete.json").is_file()
                && export_dir.join("payload/tablet-joins.json").is_file(),
            "exported node-{nid} missing required V2 proof or tablet-joins.json"
        );
    }

    // 5. Wave 3 (post-cut): write distinguishable samples on the exact same 8 series (same integer
    //    second as Waves 1 & 2, distinct milliseconds) on the live 4-node source cluster to prove
    //    writes unfroze and to establish a strict post-cut exclusion boundary.
    let mut source_post_cut_expected = pre_cut_expected.clone();
    let wave3 = build_wave(&series_by_tablet, 1_625, 300.75);
    write_wave_eventually(
        &nodes[3],
        &wave3,
        &mut source_post_cut_expected,
        "wave-3 post-cut writes via node 4 across all 8 tablets",
    );
    let min_seq_wave3: BTreeMap<u64, u64> = pre_cut_watermarks
        .iter()
        .map(|(&tid, &seq)| (tid, seq + 1))
        .collect();
    let (post_cut_watermarks, _) = verify_rf2_watermarks(
        &nodes,
        &min_seq_wave3,
        "post-cut RF=2 watermarks on live 4-node source cluster",
    );
    for node in &nodes {
        assert_raw_export_parity(node, &source_post_cut_expected, "source-post-cut-4node");
    }

    // 6. Fail-closed guard: assembling with only the three founding exports (omitting node 4) MUST
    //    fail without publishing a bundle.
    let missing_fourth_bundle = cut_dir.join("rejected-missing-node-4");
    let missing_fourth_out = cut
        .command("assemble")
        .arg("--config")
        .arg(&config)
        .arg("--backup")
        .arg(&missing_fourth_bundle)
        .arg("--hourwing-bin")
        .arg(&bin)
        .arg("--node-dir")
        .arg(format!("1={}", cut.exports[0].1.display()))
        .arg("--node-dir")
        .arg(format!("2={}", cut.exports[1].1.display()))
        .arg("--node-dir")
        .arg(format!("3={}", cut.exports[2].1.display()))
        .output()
        .expect("run assemble without node-4 export");
    assert!(
        !missing_fourth_out.status.success(),
        "assemble must fail closed when node-4 export is missing"
    );
    let missing_fourth_err = String::from_utf8_lossy(&missing_fourth_out.stderr);
    assert!(
        missing_fourth_err.contains("must match receipt active nodes [1, 2, 3, 4] 1-to-1"),
        "unexpected missing-node-4 assemble stderr: {missing_fourth_err}"
    );
    assert!(
        !missing_fourth_bundle.exists(),
        "rejected missing-node-4 assemble must not publish a partial bundle"
    );

    // 7. Assemble all 4 exported snapshots, run independent `online.py verify`, and inspect every
    //    bundled node with read-only `hourwing backup-inspect`.
    let bundle = cut_dir.join("bundle-4node");
    let bundle_sha256 = backup_digest(&mut cut.assemble(&config, &bin, &bundle), "sha256=");
    assert!(
        !bundle.join("data/tls").exists(),
        "V2 bundle must never contain source TLS private keys"
    );
    let verified_sha256 = backup_digest(
        online_command("verify")
            .arg("--backup")
            .arg(&bundle)
            .args(["--sha256", &bundle_sha256, "--hourwing-bin"])
            .arg(&bin),
        "sha256=",
    );
    assert_eq!(verified_sha256, bundle_sha256);

    let mut inspected_primaries = BTreeMap::new();
    let mut inspected_secondaries = BTreeMap::new();
    for node in &nodes {
        let mut inspect = Command::new(&bin);
        inspect
            .args(["backup-inspect", "--node-dir"])
            .arg(bundle.join(format!("data/node-{}", node.id)));
        let report: Value = serde_json::from_str(&checked_output(&mut inspect)).unwrap();
        assert_eq!(report["format"], "hourwing-backup-inspect-v2");
        assert_eq!(report["node_id"], node.id);
        assert_eq!(report["rf"], 2);
        assert_eq!(report["tablets"], TABLET_COUNT as u64);
        let genesis_keys: BTreeSet<String> = report["genesis_peers"]
            .as_object()
            .expect("genesis_peers")
            .keys()
            .cloned()
            .collect();
        assert_eq!(
            genesis_keys,
            BTreeSet::from(["1".to_owned(), "2".to_owned(), "3".to_owned()])
        );
        assert_eq!(report["cut_point"], receipt["cut_point"]);
        assert_eq!(report["cut_point_sha256"], receipt["cut_point_sha256"]);
        assert_eq!(
            report["expected_tablets_sha256"],
            receipt["expected_tablets_sha256"]
        );
        for t in report["actual_tablets"].as_array().expect("actual_tablets") {
            let role = t["role"].as_str().expect("tablet role");
            if role == "primary" || role == "secondary" {
                let tid = t["tablet_id"].as_u64().expect("tablet_id");
                let epoch = t["epoch"].as_u64().expect("epoch");
                let durable = t["durable_seq"].as_u64().expect("durable_seq");
                let committed = t["committed_seq"].as_u64().expect("committed_seq");
                assert_eq!(durable, committed, "node {} tablet {tid}: {t}", node.id);
                assert_eq!(
                    committed, pre_cut_watermarks[&tid],
                    "inspected node {} tablet {tid} must freeze at pre-cut watermark",
                    node.id
                );
                assert!(
                    committed < post_cut_watermarks[&tid],
                    "inspected node {} tablet {tid} leaked post-cut writes",
                    node.id
                );
                let (exp_p, exp_s, exp_epoch) = pre_cut_placement[&tid];
                assert_eq!(epoch, exp_epoch, "node {} tablet {tid} epoch", node.id);
                if role == "primary" {
                    assert_eq!(node.id, exp_p, "unexpected primary for tablet {tid}");
                    assert!(inspected_primaries.insert(tid, node.id).is_none());
                } else {
                    assert_eq!(node.id, exp_s, "unexpected secondary for tablet {tid}");
                    assert!(inspected_secondaries.insert(tid, node.id).is_none());
                }
            }
        }
    }
    assert_eq!(inspected_primaries.len(), TABLET_COUNT);
    assert_eq!(inspected_secondaries.len(), TABLET_COUNT);
    assert_eq!(
        inspected_primaries
            .iter()
            .filter_map(|(&tid, &nid)| (nid == 4).then_some(tid))
            .collect::<BTreeSet<_>>(),
        node4_primaries,
        "backup-inspect must preserve node 4 handed-over primary tablets"
    );
    assert_eq!(
        inspected_secondaries
            .iter()
            .filter_map(|(&tid, &nid)| (nid == 4).then_some(tid))
            .collect::<BTreeSet<_>>(),
        node4_secondaries,
        "backup-inspect must preserve node 4 secondary tablets"
    );

    // 8. Stop all 4 source processes (without deleting original source directories or snapshots),
    //    confirm source-CA restore is refused, issue a fresh independent 4-node CA, and restore
    //    the 4-node topology with `source-stopped` isolation.
    stop_source(&mut nodes);
    for node in &nodes {
        assert!(node.child.is_none());
        assert!(
            node.status().is_err(),
            "stopped source node {} must be unreachable",
            node.id
        );
        assert!(
            node.dir
                .join("disk/backups-v2")
                .join(CUT_ID)
                .join("complete.json")
                .is_file(),
            "original source snapshot on node {} must remain intact",
            node.id
        );
    }

    let rejected_restore = root.join("rejected-source-ca-restore");
    let rejected_restore_out = online_command("restore")
        .arg("--backup")
        .arg(&bundle)
        .args(["--sha256", &bundle_sha256, "--out"])
        .arg(&rejected_restore)
        .args(["--isolation", "source-stopped", "--new-tls-dir"])
        .arg(&source_tls)
        .args(["--hourwing-bin"])
        .arg(&bin)
        .output()
        .expect("run restore with source CA");
    assert!(
        !rejected_restore_out.status.success(),
        "4-node restore must reject reusing source cluster CA"
    );
    assert!(
        !rejected_restore.exists(),
        "rejected source-CA restore must not publish output directory"
    );

    let fresh_ca = root.join("fresh-ca-4node");
    issue_fresh_ca(&fresh_ca, 4);
    let restored_dir = root.join("restored-4node");
    let restore_stdout = checked_output(
        online_command("restore")
            .arg("--backup")
            .arg(&bundle)
            .args(["--sha256", &bundle_sha256, "--out"])
            .arg(&restored_dir)
            .args(["--isolation", "source-stopped", "--new-tls-dir"])
            .arg(&fresh_ca)
            .args(["--hourwing-bin"])
            .arg(&bin),
    );
    assert!(
        restore_stdout.contains("restore OK nodes=4")
            && restore_stdout.contains("isolation=source-stopped")
            && restore_stdout.contains(&format!("cut={CUT_ID}"))
            && restore_stdout.contains(&format!("sha256={bundle_sha256}")),
        "unexpected 4-node restore output: {restore_stdout}"
    );

    let derived_manifest: Value = serde_json::from_slice(
        &fs::read(restored_dir.join("derived-metadata-manifest.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(derived_manifest["founding_peers"], json!([1, 2, 3]));
    assert_eq!(derived_manifest["active_founding_peers"], json!([1, 2, 3]));
    assert_eq!(derived_manifest["published_nodes"], json!([1, 2, 3, 4]));
    assert_eq!(derived_manifest["isolation"], "source-stopped");
    assert_eq!(
        derived_manifest["source_ca_sha256"],
        receipt["source_ca_sha256"]
    );
    assert_ne!(
        derived_manifest["new_ca_sha256"],
        derived_manifest["source_ca_sha256"]
    );

    let restored_tls_fp = hourwing_cluster::product::verify_isolated_restore_tls_dir(
        &restored_dir.join("tls"),
        &[1, 2, 3, 4],
        &src_fp.ca_sha256,
        &src_spkis,
    )
    .expect("restored 4-node TLS directory must pass B2 cryptographic isolation verifier");
    assert_eq!(
        derived_manifest["new_ca_sha256"].as_str(),
        Some(restored_tls_fp.ca_sha256.as_str())
    );
    assert_eq!(
        restored_tls_fp
            .leaf_spki_sha256_by_node
            .keys()
            .copied()
            .collect::<Vec<_>>(),
        vec![1, 2, 3, 4]
    );

    // 9. Boot the restored 4-node cluster under the fresh CA, verify founding voters `[1, 2, 3]`
    //    and joined learner `[4]` identities/roles, cross-CA mTLS rejection, RF=2 watermarks, and
    //    per-ingress raw `/api/v1/export` parity (pre-cut included, post-cut excluded).
    let restored_nodes = start_restored(&nodes, &bin, &restored_dir, &fresh_ca, &[]);
    assert_eq!(restored_nodes.len(), 4);
    wait_for_ready_ingresses(&restored_nodes);
    let (restored_leader_id, _) = wait_for_cluster_convergence(
        &restored_nodes,
        &[4],
        &[1, 2, 3, 4],
        false,
        "restored 4-node fresh-CA convergence",
    );
    assert!(
        (1..=3).contains(&restored_leader_id),
        "restored leader must be a founding voter in 1..=3, got {restored_leader_id}"
    );
    assert_disk_identities(&restored_nodes, false, node4_peer);

    for node in &restored_nodes {
        assert!(
            node.status_as(&source_tls).is_err(),
            "restored node {} must reject source CA peer mTLS",
            node.id
        );
        let st = node
            .status()
            .expect("restored node must serve STATUS under fresh CA");
        assert_eq!(st["storage"]["node"], node.id);
        assert_eq!(
            st["storage"]["directory"].as_str(),
            node.dir.canonicalize().unwrap().to_str(),
            "restored node {} must open its isolated restored directory",
            node.id
        );
        assert_eq!(st["raft"]["members"], json!([1, 2, 3]));
        assert_eq!(st["raft"]["learners"], json!([4]));
        assert_eq!(st["raft"]["storage_nodes"], json!([1, 2, 3, 4]));
    }

    let (restored_watermarks, restored_placement) = verify_rf2_watermarks(
        &restored_nodes,
        &min_seq_wave1,
        "restored 4-node RF=2 watermarks at pre-cut boundary",
    );
    assert_eq!(
        restored_watermarks, pre_cut_watermarks,
        "restored 4-node RF=2 watermarks must match pre-cut boundary exactly"
    );
    for (&tid, &seq) in &restored_watermarks {
        assert!(
            seq < post_cut_watermarks[&tid],
            "restored tablet {tid} watermark {seq} must exclude post-cut wave"
        );
        let (exp_p, exp_s, exp_epoch) = pre_cut_placement[&tid];
        let (got_p, got_s, got_epoch) = restored_placement[&tid];
        assert_eq!(
            (got_p, got_s),
            (exp_p, exp_s),
            "restored tablet {tid} placement must preserve handed-over 4-node ownership"
        );
        assert!(
            got_epoch >= exp_epoch,
            "restored tablet {tid} epoch {got_epoch} regressed below {exp_epoch}"
        );
    }

    for node in &restored_nodes {
        let got = assert_raw_export_parity(node, &pre_cut_expected, "restored-4node-pre-cut-only");
        for (id, ts, _) in &wave3 {
            assert!(
                !got.contains_key(&(id.clone(), *ts)),
                "post-cut sample ({id}, {ts}) leaked into restored node {}",
                node.id
            );
        }
    }

    // 10. Confirm allowed post-restore continuation writes through restored node 4 (covering node
    //     4's handed-over primaries and all founding tablets), verify RF=2 watermarks advance and
    //     all 4 ingresses serve `Wave 1 + Wave 2 + Wave 4` with zero Wave 3 leakage.
    let mut restored_expected = pre_cut_expected.clone();
    let wave4 = build_wave(&series_by_tablet, 3_225, 400.25);
    write_wave_eventually(
        &restored_nodes[3],
        &wave4,
        &mut restored_expected,
        "wave-4 post-restore continuation writes via restored node 4 across all 8 tablets",
    );
    let min_seq_wave4: BTreeMap<u64, u64> = restored_watermarks
        .iter()
        .map(|(&tid, &seq)| (tid, seq + 1))
        .collect();
    let (post_restore_watermarks, _) = verify_rf2_watermarks(
        &restored_nodes,
        &min_seq_wave4,
        "restored 4-node RF=2 watermarks after continuation writes",
    );
    for node in &restored_nodes {
        let got = assert_raw_export_parity(node, &restored_expected, "restored-4node-after-wave4");
        for (id, ts, _) in &wave3 {
            assert!(
                !got.contains_key(&(id.clone(), *ts)),
                "source post-cut sample ({id}, {ts}) appeared on restored node {} after wave-4",
                node.id
            );
        }
    }

    // Original source receipt and per-node snapshots inside the tempdir remain untouched.
    assert_eq!(
        fs::read(&cut.receipt).unwrap(),
        receipt_bytes,
        "original cut.json must remain intact"
    );
    for node in &nodes {
        assert!(
            node.dir
                .join("disk/backups-v2")
                .join(CUT_ID)
                .join("complete.json")
                .is_file(),
            "original source snapshot on node {} must remain untouched",
            node.id
        );
    }

    eprintln!(
        "local 4-process expanded V2 export/verify/fresh-CA restore verified (loopback functional only, not multi-host gate): cut_id={CUT_ID} receipt_sha256={} bundle_sha256={bundle_sha256} node4_primaries={node4_primaries:?} node4_secondaries={node4_secondaries:?} pre_cut_watermarks={pre_cut_watermarks:?} post_cut_watermarks={post_cut_watermarks:?} post_restore_watermarks={post_restore_watermarks:?} restored_leader={restored_leader_id}",
        cut.receipt_sha256
    );
}
