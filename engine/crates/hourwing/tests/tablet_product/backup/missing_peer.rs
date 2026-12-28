// SPDX-License-Identifier: Apache-2.0
//! v1.0 integration test (item 173): online backup V2 fail-closed rejection when a single
//! registered storage follower is stopped in a real three-process RF=2 cluster, contrasted
//! against surviving-majority availability and followed by original-disk rejoin recovery.
//!
//! Scope boundaries (distinct from existing coverage):
//! - Separate from all storage nodes unreachable (`v2_backup_cut_status_and_cleanup_via_gateway`),
//! - Separate from simulated mixed-version / legacy RPC 37 Phase 0 loopback unit tests
//!   (`probe_compat`),
//! - Separate from normal graceful rolling restart
//!   (`v2_backup_succeeds_after_rolling_restart_and_expansion`).
//! - Local three-process loopback functional regression only; makes no multi-host claim.

use super::*;

const ROUTE_KEY: &str = "missing:peer";
const ROUTE: &str = "/r/missing:peer";
const METRIC: &str = "missing_peer_probe";
const TABLET_COUNT: usize = 8;
const MISSING_CUT_ID: &str = "missing-peer-cut-1";
const MISSING_CLI_CUT_ID: &str = "missing-peer-cli-cut-1";
const RECOVERED_CUT_ID: &str = "recovered-three-node-cut-1";

type Samples = BTreeMap<(String, i64), f64>;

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
        let id = format!("p-{i}");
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

fn tablet_storage_watermark(node: &Node, tid: u64) -> Option<(String, u64, u64, u64)> {
    let status = node.status().ok()?;
    let replica = status["storage"]["tablets"]
        .as_array()?
        .iter()
        .find(|r| r["tablet"].as_u64() == Some(tid))?;
    Some((
        replica["role"].as_str()?.to_owned(),
        replica["epoch"].as_u64()?,
        replica["durable"].as_u64()?,
        replica["committed"].as_u64()?,
    ))
}

fn verify_rf2_tablet_watermarks(
    nodes: &[Node],
    tablets: &[Value],
    expected_min: &BTreeMap<u64, u64>,
    label: &str,
) -> BTreeMap<u64, u64> {
    eventually(label, || {
        let mut confirmed = BTreeMap::new();
        for (&tid, &min_seq) in expected_min {
            let t = tablets
                .iter()
                .find(|entry| entry["tablet_id"].as_u64() == Some(tid))?;
            let epoch = t["epoch"].as_u64()?;
            let primary_id = t["primary_node"].as_u64()?;
            let secondary_id = t["secondary_node"].as_u64()?;
            let (p_role, p_epoch, p_dur, p_com) =
                tablet_storage_watermark(&nodes[(primary_id - 1) as usize], tid)?;
            let (s_role, s_epoch, s_dur, s_com) =
                tablet_storage_watermark(&nodes[(secondary_id - 1) as usize], tid)?;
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
        }
        Some(confirmed)
    })
}

fn wait_for_three_node_convergence(nodes: &[Node], label: &str) -> (u64, u64, Value) {
    eventually(label, || {
        let statuses: Vec<Value> = nodes
            .iter()
            .map(|n| n.status().ok())
            .collect::<Option<_>>()?;
        let leader = statuses[0]["raft"]["leader"].as_u64()?;
        let term = statuses[0]["raft"]["term"].as_u64()?;
        let catalog_version = statuses[0]["raft"]["catalog_version"].as_u64()?;
        let agreed = statuses.iter().all(|s| {
            s["raft"]["leader"] == leader
                && s["raft"]["term"] == term
                && s["raft"]["catalog_version"] == catalog_version
                && s["raft"]["members"] == json!([1, 2, 3])
                && s["raft"]["storage_nodes"] == json!([1, 2, 3])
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
        let leader_node = &nodes[(leader - 1) as usize];
        if !raft_is_settled(&raft_disk_state(leader_node)) {
            return None;
        }
        let view = cluster_status(leader_node).ok()?;
        let raft = &view["raft"];
        if raft["leader"] != leader
            || raft["members"] != json!([1, 2, 3])
            || raft["storage_nodes"] != json!([1, 2, 3])
            || raft["removed_nodes"] != json!([])
            || raft["draining_nodes"] != json!([])
            || !raft["expansion"].is_null()
        {
            return None;
        }
        let node_entries = view["nodes"].as_array()?;
        let all_nodes_healthy = node_entries.len() == 3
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
        (all_nodes_healthy && all_tablets_ready).then_some((leader, term, view))
    })
}

fn write_probes_eventually(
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

// Raw export has no lookback or step interpolation and exposes exact stored samples.
fn assert_raw_export_parity(node: &Node, expected: &Samples, stage: &str) {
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
    assert_eq!(
        &got, expected,
        "raw export parity on node {} ({stage})",
        node.id
    );
}

fn assert_no_snapshot_side_effects(nodes: &[Node], cut_ids: &[&str], stage: &str) {
    for node in nodes {
        let v2_root = node.dir.join("disk/backups-v2");
        assert!(
            !v2_root.exists(),
            "node {} must not create backups-v2 directory during {stage}: {}",
            node.id,
            v2_root.display()
        );
        for cut_id in cut_ids {
            let cut_dir = v2_root.join(cut_id);
            assert!(
                !cut_dir.exists(),
                "node {} must not create target snapshot {} during {stage}",
                node.id,
                cut_dir.display()
            );
        }
        let v1_root = node.dir.join("disk/backups");
        assert!(
            !v1_root.exists(),
            "node {} must not touch legacy backups directory during {stage}: {}",
            node.id,
            v1_root.display()
        );
    }
}

fn find_node_entry(status_data: &Value, node_id: u64) -> &Value {
    status_data["nodes"]
        .as_array()
        .expect("status nodes array")
        .iter()
        .find(|entry| entry["node_id"].as_u64() == Some(node_id))
        .unwrap_or_else(|| panic!("missing node-{node_id} in cluster status: {status_data}"))
}

#[test]
fn v2_backup_rejects_single_missing_follower_and_recovers_on_rejoin() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let evidence_dir = root.join("evidence");
    fs::create_dir(&evidence_dir).unwrap();

    // 1. Start a real three-process RF=2 storage cluster and confirm baseline topology,
    //    seeded samples across all 8 tablets, RF=2 watermarks, and settled Raft state.
    let (mut nodes, _tls, config) = prepare_storage_cluster_named(
        root,
        json!({
            "cluster": "v2-missing-peer",
            "route_key_shared_k": { ROUTE_KEY: 32 }
        }),
        3,
        TABLET_COUNT as u16,
        |peer| json!(peer),
    );
    for node in &mut nodes {
        node.start(&config, true);
    }
    wait_for_ready_ingresses(&nodes);

    let (initial_leader_id, _, _) =
        wait_for_three_node_convergence(&nodes, "initial 3-node cluster convergence");
    let initial_leader_idx = (initial_leader_id - 1) as usize;

    eventually("register missing:peer RouteKey", || {
        match push(&nodes[initial_leader_idx], ROUTE, &[]) {
            Ok((204, _)) => Some(()),
            _ => None,
        }
    });

    let (_, _, baseline_status) = wait_for_three_node_convergence(
        &nodes,
        "3-node cluster convergence after route registration",
    );
    let scope_id = baseline_status["routes"]
        .as_array()
        .expect("routes array")
        .iter()
        .find(|r| r["route_key"].as_str() == Some(ROUTE_KEY))
        .and_then(|r| r["scope_id"].as_u64())
        .map(|id| ScopeId(id as u32))
        .unwrap_or_else(|| panic!("missing route {ROUTE_KEY} in {baseline_status}"));

    let baseline_tablets = baseline_status["tablets"]
        .as_array()
        .expect("tablets array");
    let series_by_tablet = pick_series_per_tablet(baseline_tablets, scope_id);
    let mut expected = Samples::new();
    let wave1: Vec<(String, i64, f64)> = series_by_tablet
        .iter()
        .map(|(&tid, id)| (id.clone(), TIME_MS, (100 + tid) as f64))
        .collect();
    write_probes_eventually(
        &nodes[initial_leader_idx],
        &wave1,
        &mut expected,
        "baseline wave-1 probes across all 8 tablets",
    );

    let min_seq_wave1: BTreeMap<u64, u64> =
        series_by_tablet.keys().map(|&tid| (tid, 1u64)).collect();
    let baseline_watermarks = verify_rf2_tablet_watermarks(
        &nodes,
        baseline_tablets,
        &min_seq_wave1,
        "baseline RF=2 replica watermarks across all 8 tablets",
    );
    wait_for_dual_coverage(
        &nodes[initial_leader_idx],
        "baseline RF=2 dual coverage before stopping follower",
    );
    let (leader_id, term_before_stop, pre_stop_status) =
        wait_for_three_node_convergence(&nodes, "settled Raft and 3-node status before stop");
    let leader_idx = (leader_id - 1) as usize;
    let followers: Vec<u64> = (1..=3u64).filter(|&id| id != leader_id).collect();
    assert_eq!(followers.len(), 2);
    let healthy_follower_id = followers[0];
    let stopped_id = followers[1];
    let healthy_idx = (healthy_follower_id - 1) as usize;
    let stopped_idx = (stopped_id - 1) as usize;
    for node in &nodes {
        assert_raw_export_parity(node, &expected, "baseline");
    }
    assert_no_snapshot_side_effects(
        &nodes,
        &[MISSING_CUT_ID, MISSING_CLI_CUT_ID, RECOVERED_CUT_ID],
        "baseline",
    );

    let stopped_original_dir = nodes[stopped_idx].status().unwrap()["storage"]["directory"]
        .as_str()
        .expect("stopped node storage directory")
        .to_owned();
    eprintln!(
        "baseline confirmed: leader={leader_id} term={term_before_stop} healthy_follower={healthy_follower_id} target_stop={stopped_id} scope={} watermarks={baseline_watermarks:?}",
        scope_id.0
    );

    // 2. Stop ONLY the single storage follower (`SIGKILL` + `wait`) and confirm process exit
    //    while keeping Raft majority and current 3-node membership intact.
    let stopped_pid = nodes[stopped_idx].kill();
    assert!(
        nodes[stopped_idx].child.is_none(),
        "stopped follower handle must be cleared after exit"
    );
    assert!(
        nodes[stopped_idx].status().is_err(),
        "stopped follower node-{stopped_id} must be unreachable on peer socket"
    );

    // Confirm Raft majority and membership directly on both surviving nodes before the cut.
    for survivor_idx in [leader_idx, healthy_idx] {
        let st = nodes[survivor_idx].status().unwrap_or_else(|e| {
            panic!(
                "surviving node-{} must answer STATUS while follower node-{stopped_id} is down: {e}",
                nodes[survivor_idx].id
            )
        });
        assert_eq!(st["raft"]["leader"], leader_id);
        assert_eq!(st["raft"]["members"], json!([1, 2, 3]));
        assert_eq!(st["raft"]["storage_nodes"], json!([1, 2, 3]));
        assert_eq!(st["raft"]["removed_nodes"], json!([]));
        assert_eq!(st["raft"]["draining_nodes"], json!([]));
        assert_eq!(st["storage"]["poisoned"], false);
    }

    // 3. Trigger a V2 cut directly against the confirmed current Raft leader (avoiding gateway
    //    retry noise). A transport error, timeout, or unrelated early rejection must fail the test.
    let cut_payload = serde_json::to_vec(&json!({
        "cut_id": MISSING_CUT_ID,
        "wait_ms": 5_000,
    }))
    .unwrap();
    let (cut_code, cut_body) = post_json_backup(
        nodes[leader_idx].external,
        "/api/v1/cluster/backup/v2/cut",
        &cut_payload,
    )
    .expect("direct V2 cut to confirmed Raft leader must return a framed HTTP response, not a transport error or timeout");
    fs::write(evidence_dir.join("missing-peer-http-cut.json"), &cut_body).unwrap();
    let cut_text = String::from_utf8_lossy(&cut_body);
    let cut_json: Value = serde_json::from_slice(&cut_body).unwrap_or_else(|e| {
        panic!("V2 cut rejection must be valid JSON (HTTP {cut_code}): {e}; body={cut_text}")
    });
    eprintln!(
        "missing-peer direct HTTP cut: leader=node-{leader_id} url=http://{}/api/v1/cluster/backup/v2/cut stopped=node-{stopped_id} (pid={stopped_pid}) http_status={cut_code} body={cut_json}",
        nodes[leader_idx].external
    );

    assert_eq!(
        cut_code, 503,
        "missing registered follower must reject V2 cut with HTTP 503: {cut_json}"
    );
    assert_eq!(cut_json["status"], "error", "{cut_json}");
    assert_eq!(cut_json["errorType"], "unavailable", "{cut_json}");
    assert!(
        cut_json["data"].is_null(),
        "rejected V2 cut must not publish an attempt or receipt payload: {cut_json}"
    );
    let error_msg = cut_json["error"]
        .as_str()
        .expect("structured error string in V2 cut rejection");
    assert!(
        !error_msg.contains("Raft leader unavailable"),
        "single missing follower must not be mistaken for leaderless/all-nodes-down failure: {error_msg}"
    );
    assert!(
        !error_msg.contains("too many concurrent admin requests")
            && !error_msg.contains("Raft log is not settled"),
        "early unrelated rejection must not be treated as capability-probe proof: {error_msg}"
    );
    assert!(
        !error_msg.to_ascii_lowercase().contains("timed out"),
        "missing loopback follower must fail explicitly rather than timing out: {error_msg}"
    );
    let expected_probe_prefix = format!("node-{stopped_id} failed V2 capability probe");
    assert!(
        error_msg.contains(&expected_probe_prefix) && error_msg.contains("refusing fallback"),
        "expected explicit Phase 0 V2 capability probe failure naming registered member node-{stopped_id}, got: {error_msg}"
    );

    // Also verify the `online.py cut` CLI entrypoint fails closed with no publishable receipt file.
    let missing_receipt = evidence_dir.join("missing-peer-cli-receipt.json");
    let leader_url = format!("http://{}", nodes[leader_idx].external);
    let cli_out = online_command("cut")
        .args([
            "--url",
            &leader_url,
            "--cut-id",
            MISSING_CLI_CUT_ID,
            "--receipt",
        ])
        .arg(&missing_receipt)
        .output()
        .expect("run online.py cut with missing follower");
    let cli_stdout = String::from_utf8_lossy(&cli_out.stdout);
    let cli_stderr = String::from_utf8_lossy(&cli_out.stderr);
    fs::write(
        evidence_dir.join("missing-peer-cli-cut.log"),
        format!(
            "url={leader_url}\ncut_id={MISSING_CLI_CUT_ID}\nstatus={:?}\nstdout={cli_stdout}\nstderr={cli_stderr}\n",
            cli_out.status.code()
        ),
    )
    .unwrap();
    eprintln!(
        "missing-peer CLI cut: status={:?} stdout={cli_stdout:?} stderr={cli_stderr:?}",
        cli_out.status.code()
    );
    assert!(
        !cli_out.status.success(),
        "online.py cut must exit non-zero while follower node-{stopped_id} is missing"
    );
    assert!(
        cli_stdout.trim().is_empty(),
        "failed online.py cut must not print receipt_sha256: {cli_stdout}"
    );
    assert!(
        cli_stderr.contains("HTTP 503 from /api/v1/cluster/backup/v2/cut"),
        "expected HTTP 503 error from online.py cut, got stderr={cli_stderr}"
    );
    assert!(
        !missing_receipt.exists(),
        "failed online.py cut must not write a receipt file at {}",
        missing_receipt.display()
    );

    // Zero snapshot directories or partial files may be created on ANY of the three nodes.
    assert_no_snapshot_side_effects(
        &nodes,
        &[MISSING_CUT_ID, MISSING_CLI_CUT_ID],
        "missing-follower rejection",
    );

    // 4. Contrast against surviving nodes' availability and status API during the outage.
    for survivor_idx in [leader_idx, healthy_idx] {
        let (h_code, h_body) = nodes[survivor_idx].http("GET", "/-/healthy", &[]).unwrap();
        assert_eq!(h_code, 200, "/-/healthy on node-{}", nodes[survivor_idx].id);
        assert_eq!(h_body, b"OK");
        let (r_code, r_body) = nodes[survivor_idx].http("GET", "/-/ready", &[]).unwrap();
        assert_eq!(r_code, 200, "/-/ready on node-{}", nodes[survivor_idx].id);
        assert_eq!(r_body, b"OK");
    }

    let during_status = cluster_status(&nodes[leader_idx])
        .expect("cluster status on Raft leader during single follower outage");
    fs::write(
        evidence_dir.join("during-outage-cluster-status.json"),
        serde_json::to_vec_pretty(&during_status).unwrap(),
    )
    .unwrap();
    assert_eq!(during_status["raft"]["leader"], leader_id);
    assert_eq!(during_status["raft"]["members"], json!([1, 2, 3]));
    assert_eq!(during_status["raft"]["storage_nodes"], json!([1, 2, 3]));
    assert_eq!(during_status["raft"]["removed_nodes"], json!([]));
    assert_eq!(during_status["raft"]["draining_nodes"], json!([]));
    for live_id in [leader_id, healthy_follower_id] {
        let entry = find_node_entry(&during_status, live_id);
        assert_eq!(entry["reachable"], true, "node-{live_id}: {entry}");
        assert_eq!(entry["healthy"], true, "node-{live_id}: {entry}");
        assert_eq!(entry["poisoned"], false, "node-{live_id}: {entry}");
    }
    let missing_entry = find_node_entry(&during_status, stopped_id);
    assert_eq!(
        missing_entry["reachable"], false,
        "stopped node-{stopped_id} must report reachable=false: {missing_entry}"
    );
    assert_eq!(
        missing_entry["healthy"], false,
        "stopped node-{stopped_id} must report healthy=false: {missing_entry}"
    );

    // Only write during the outage to a tablet whose live placement confirms BOTH replicas are on
    // the two surviving nodes, healthy, caught up, and holding a valid primary lease. Never claim
    // tablets hosted on the missing follower are writable before failover.
    let during_tablets = during_status["tablets"].as_array().expect("during tablets");
    let surviving_tablet = during_tablets
        .iter()
        .find(|t| {
            let p = t["primary_node"].as_u64();
            let s = t["secondary_node"].as_u64();
            p.is_some_and(|id| id != stopped_id)
                && s.is_some_and(|id| id != stopped_id && Some(id) != p)
                && t["primary_healthy"] == true
                && t["secondary_healthy"] == true
                && t["primary_caught_up"] == true
                && t["secondary_caught_up"] == true
                && t["primary_lease_valid"] == true
        })
        .unwrap_or_else(|| {
            panic!("expected at least one writable surviving RF=2 tablet in {during_tablets:?}")
        });
    let surviving_tid = surviving_tablet["tablet_id"].as_u64().unwrap();
    let surviving_series_id = series_by_tablet[&surviving_tid].clone();
    let before_surviving_seq = baseline_watermarks[&surviving_tid];
    let absence_ts = TIME_MS + 2_000;
    let absence_val = 200.5;
    let (write_code, write_body) = push(
        &nodes[healthy_idx],
        ROUTE,
        &[(
            METRIC,
            surviving_series_id.as_str(),
            absence_ts,
            absence_val,
        )],
    )
    .expect(
        "surviving-pair tablet write via healthy follower must succeed without transport error",
    );
    assert_eq!(
        write_code,
        204,
        "confirmed writable surviving tablet {surviving_tid} must accept writes while node-{stopped_id} is stopped: {}",
        String::from_utf8_lossy(&write_body)
    );
    assert!(expected
        .insert((surviving_series_id.clone(), absence_ts), absence_val)
        .is_none());
    let mut surviving_expected_min = BTreeMap::new();
    surviving_expected_min.insert(surviving_tid, before_surviving_seq + 1);
    let during_surviving_wm = verify_rf2_tablet_watermarks(
        &nodes,
        during_tablets,
        &surviving_expected_min,
        "surviving tablet RF=2 watermark advancement during follower outage",
    );
    eprintln!(
        "during-outage write confirmed: ingress=node-{healthy_follower_id} tablet={surviving_tid} series={surviving_series_id} seq={}->{}",
        before_surviving_seq, during_surviving_wm[&surviving_tid]
    );

    // Confirm again that no backup artifacts appeared after the outage-time write.
    assert_no_snapshot_side_effects(
        &nodes,
        &[MISSING_CUT_ID, MISSING_CLI_CUT_ID],
        "post-outage-write",
    );

    // 5. Restart the stopped follower on its original disk (`bootstrap = false`), wait for
    //    membership/config convergence and RF=2 dual coverage, then verify original + outage
    //    data parity, recovered writes across ALL 8 tablets, and a complete 3-node V2 backup.
    nodes[stopped_idx].start(&config, false);
    wait_for_ready_ingresses(&nodes);
    let (recovered_leader_id, recovered_term, _) =
        wait_for_three_node_convergence(&nodes, "3-node convergence after follower rejoin");
    let recovered_leader_idx = (recovered_leader_id - 1) as usize;
    wait_for_dual_coverage(
        &nodes[recovered_leader_idx],
        "RF=2 dual coverage after follower rejoin",
    );
    let (_, _, recovered_status) = wait_for_three_node_convergence(
        &nodes,
        "settled 3-node status after dual coverage convergence",
    );
    fs::write(
        evidence_dir.join("recovered-cluster-status.json"),
        serde_json::to_vec_pretty(&recovered_status).unwrap(),
    )
    .unwrap();

    let restarted_status = nodes[stopped_idx].status().unwrap();
    let restarted_pid = restarted_status["storage"]["pid"].as_u64().unwrap();
    assert_ne!(
        restarted_pid,
        u64::from(stopped_pid),
        "restarted follower must run as a fresh OS process"
    );
    assert_eq!(
        restarted_status["storage"]["directory"].as_str(),
        Some(stopped_original_dir.as_str()),
        "restarted follower must rejoin from its original disk directory"
    );

    // Original data + outage-time surviving-tablet sample must read back identically on all 3 nodes.
    for node in &nodes {
        assert_raw_export_parity(node, &expected, "after-rejoin-before-new-writes");
    }

    // Verify recovered writes across all 8 tablets (confirming the rejoined follower actively
    // hosts RF=2 replicas again and participates in dual-copy writes).
    let recovered_tablets = recovered_status["tablets"]
        .as_array()
        .expect("recovered tablets");
    let rejoined_primary_count = recovered_tablets
        .iter()
        .filter(|t| t["primary_node"].as_u64() == Some(stopped_id))
        .count();
    let rejoined_secondary_count = recovered_tablets
        .iter()
        .filter(|t| t["secondary_node"].as_u64() == Some(stopped_id))
        .count();
    assert!(
        rejoined_primary_count + rejoined_secondary_count > 0,
        "expected rejoined node-{stopped_id} to host RF=2 replicas after convergence (primary={rejoined_primary_count}, secondary={rejoined_secondary_count}): {recovered_tablets:?}"
    );
    let pre_wave2_watermarks = verify_rf2_tablet_watermarks(
        &nodes,
        recovered_tablets,
        &min_seq_wave1,
        "pre-recovery-write RF=2 watermarks across all 8 tablets",
    );

    let wave2: Vec<(String, i64, f64)> = series_by_tablet
        .iter()
        .map(|(&tid, id)| (id.clone(), TIME_MS + 4_000, (300 + tid) as f64))
        .collect();
    write_probes_eventually(
        &nodes[stopped_idx],
        &wave2,
        &mut expected,
        "recovered writes across all 8 tablets via rejoined follower",
    );
    let min_seq_wave2: BTreeMap<u64, u64> = pre_wave2_watermarks
        .iter()
        .map(|(&tid, &seq)| (tid, seq + 1))
        .collect();
    let post_wave2_watermarks = verify_rf2_tablet_watermarks(
        &nodes,
        recovered_tablets,
        &min_seq_wave2,
        "post-recovery-write RF=2 watermarks across all 8 tablets",
    );
    for node in &nodes {
        assert_raw_export_parity(node, &expected, "after-recovered-writes");
    }
    wait_for_dual_coverage(
        &nodes[recovered_leader_idx],
        "RF=2 dual coverage before recovered 3-node V2 backup",
    );
    let _ = wait_for_three_node_convergence(
        &nodes,
        "settled Raft state before recovered 3-node V2 backup",
    );

    // 6. Take a full 3-node V2 online backup cut, export all 3 nodes, assemble, verify,
    //    run `hourwing backup-inspect` on all 3 nodes, and clean up per-node snapshots.
    let recovered_cut_dir = root.join("recovered-cut");
    fs::create_dir(&recovered_cut_dir).unwrap();
    let cut = ExportedCut::take(&recovered_cut_dir, &nodes, RECOVERED_CUT_ID);
    let receipt: Value = serde_json::from_slice(&fs::read(&cut.receipt).unwrap()).unwrap();
    assert_eq!(receipt["format"], "hourwing-online-v2");
    assert_eq!(receipt["cut_id"], RECOVERED_CUT_ID);
    assert_eq!(receipt["rf"], 2);
    assert_eq!(receipt["check_passed"], true);
    assert_eq!(receipt["cut_point"]["active_node_ids"], json!([1, 2, 3]));
    let receipt_nodes = receipt["nodes"].as_array().expect("receipt nodes");
    assert_eq!(
        receipt_nodes.len(),
        3,
        "recovered V2 cut must include all 3 nodes: {receipt}"
    );
    let receipt_node_ids: BTreeSet<u64> = receipt_nodes
        .iter()
        .map(|entry| {
            assert_eq!(
                entry["cut_point_sha256"], receipt["cut_point_sha256"],
                "per-node cut_point_sha256 mismatch: {entry}"
            );
            assert_eq!(
                entry["complete_sha256"].as_str().map(str::len),
                Some(64),
                "invalid complete_sha256: {entry}"
            );
            assert!(entry["files"].as_u64().unwrap_or(0) > 0, "{entry}");
            assert!(entry["bytes"].as_u64().unwrap_or(0) > 0, "{entry}");
            entry["node_id"].as_u64().expect("receipt node_id")
        })
        .collect();
    assert_eq!(receipt_node_ids, BTreeSet::from([1u64, 2, 3]));

    let bin = config.with_file_name("hourwing-test-server");
    let bundle = recovered_cut_dir.join("bundle");
    let bundle_sha256 = backup_digest(&mut cut.assemble(&config, &bin, &bundle), "sha256=");
    let verified_sha256 = backup_digest(
        online_command("verify")
            .arg("--backup")
            .arg(&bundle)
            .args(["--sha256", &bundle_sha256, "--hourwing-bin"])
            .arg(&bin),
        "sha256=",
    );
    assert_eq!(verified_sha256, bundle_sha256);

    for node in &nodes {
        let mut inspect = Command::new(&bin);
        inspect
            .args(["backup-inspect", "--node-dir"])
            .arg(bundle.join(format!("data/node-{}", node.id)));
        let report: Value = serde_json::from_str(&checked_output(&mut inspect)).unwrap();
        assert_eq!(report["format"], "hourwing-backup-inspect-v2");
        assert_eq!(report["node_id"], node.id);
        assert_eq!(report["cut_point"], receipt["cut_point"]);
        assert_eq!(report["cut_point_sha256"], receipt["cut_point_sha256"]);
    }

    checked_output(&mut cut.cleanup(&bin, &bundle, &bundle_sha256));
    for node in &nodes {
        assert!(
            !node
                .dir
                .join("disk/backups-v2")
                .join(RECOVERED_CUT_ID)
                .exists(),
            "recovered V2 snapshot dir must be cleaned up on node-{}",
            node.id
        );
        for rejected_id in [MISSING_CUT_ID, MISSING_CLI_CUT_ID] {
            assert!(
                !node.dir.join("disk/backups-v2").join(rejected_id).exists(),
                "rejected cut {rejected_id} must never appear on node-{}",
                node.id
            );
        }
    }

    // Confirm writes and reads continue normally after the recovered 3-node V2 cut.
    let wave3 = vec![(series_by_tablet[&1].clone(), TIME_MS + 6_000, 401.0)];
    write_probes_eventually(
        &nodes[recovered_leader_idx],
        &wave3,
        &mut expected,
        "post-backup write after recovered 3-node V2 cut",
    );
    for node in &nodes {
        assert_raw_export_parity(node, &expected, "post-recovered-backup");
    }

    eprintln!(
        "recovered 3-node V2 backup verified: leader={recovered_leader_id} term={recovered_term} rejoined=node-{stopped_id} (pid={restarted_pid}, primary_tablets={rejoined_primary_count}, secondary_tablets={rejoined_secondary_count}) receipt_sha256={} bundle_sha256={bundle_sha256} post_wave2_watermarks={post_wave2_watermarks:?} pre_stop_catalog_version={}",
        cut.receipt_sha256, pre_stop_status["raft"]["catalog_version"]
    );
}
