// SPDX-License-Identifier: Apache-2.0
//! v1.0 integration test (item 185): V2 online consistent backup cut completed before any
//! `export-node` runs, followed by a graceful stop and same-disk cold restart of all three
//! source storage processes, then per-node export, assembly, independent verification, and
//! fresh-CA isolated restore using ONLY the original cut receipt and independent digest `R`
//! (`HOURWING-PLAN.md` §2.1, `docs/online-backup.md`).
//!
//! Coverage & scope boundaries:
//! - Distinct from item 173 (`missing_peer.rs`, follower absent before cut) and item 176
//!   (`exemplar_restore.rs`, normal immediate export & exemplar fresh-CA restore).
//! - Covers three real local loopback storage processes (RF=2, 8 tablets) performing a normal
//!   graceful exit (`SIGTERM` via `stop_for_restart`) and cold restart on the same disks with
//!   the same node identities after `online.py cut` reaches `complete` and returns independent
//!   `receipt_sha256` (`R`), BEFORE any `export-node` has been executed.
//! - Issues `online.py cut` exactly ONCE; does not rely on polling in-memory `attempt` after
//!   restart; rejects missing node exports and tampered digests without re-cutting; keeps all
//!   original source disks, receipts, and snapshots intact inside the test's `tempfile` fixture.
//! - Verifies same-series acknowledged points at distinct sub-second millisecond timestamps
//!   across three waves (pre-cut, post-cut before restart, post-restart) via real readiness,
//!   RF=2 primary/secondary watermarks, and raw `/api/v1/export`, proving both post-cut waves
//!   remain source-only while the fresh-CA restored cluster contains ONLY pre-cut data.
//! - Probes PromQL on all three ingresses at first readiness and immediately after the
//!   continuation ACK, before waiting for convergence or replica parity.
//! - Local three-process graceful-stop/cold-restart functional regression ONLY: does NOT claim
//!   crash/power-loss durability (`SIGKILL`/ungraceful power cut), dual-version compatibility,
//!   or multi-host network/storage verification.

use super::*;

const ROUTE_KEY: &str = "restart:bak";
const ROUTE: &str = "/r/restart:bak";
const METRIC: &str = "export_after_restart_probe";
const TABLET_COUNT: usize = 8;
const CUT_ID: &str = "v2-export-after-restart-cut-1";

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

/// Waits until all 3 nodes agree on Raft leader/term/catalog, all 3 nodes are healthy, and all
/// 8 RF=2 tablets have healthy caught-up primary/secondary replicas with valid primary leases.
/// Works identically on both source (`disk/` layout) and restored (`node-<i>/` layout) clusters.
fn wait_for_three_node_convergence(
    nodes: &[Node],
    check_source_raft_disk: bool,
    label: &str,
) -> (u64, Value) {
    assert_eq!(nodes.len(), 3);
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
        let leader_idx = usize::try_from(leader.checked_sub(1)?).ok()?;
        let leader_node = nodes.get(leader_idx)?;
        if check_source_raft_disk && !raft_is_settled(&raft_disk_state(leader_node)) {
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

/// Polls live cluster placement and per-node peer `STATUS` until every tablet in `expected_min`
/// has RF=2 primary/secondary epoch and committed watermark parity (`durable >= committed >= min`).
fn verify_rf2_watermarks(
    nodes: &[Node],
    expected_min: &BTreeMap<u64, u64>,
    label: &str,
) -> BTreeMap<u64, u64> {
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
        }
        Some(confirmed)
    })
}

/// Raw `/api/v1/export` exposes exact stored millisecond samples with no lookback or step
/// interpolation, ensuring any missing point or post-cut leakage fails immediately.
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

// A ready ingress can still fail closed while a primary installs its lease. A successful
// matrix must already include every ACK in this history, with no points from the other side
// of the cut. Never retry a partial, malformed or stale success.
fn check_restore_matrix(node: &Node, stage: &str, expected: &Samples, ready: Instant) -> bool {
    // This raw selector includes all four waves, including both source-only writes.
    let reply = query(node, ROUTE, &format!("{METRIC}[10s]"), TIME_MS / 1000 + 10);
    let label = format!("{stage} +{:?} ingress={}", ready.elapsed(), node.id);
    let (code, body) = reply.unwrap_or_else(|err| panic!("{label}: {err}"));
    let json: Value = serde_json::from_slice(&body).unwrap_or_else(|err| {
        panic!(
            "{label} HTTP {code}: {err}: {}",
            String::from_utf8_lossy(&body)
        )
    });
    if code == 503 {
        assert!(
            json["status"] == "error"
                && json["errorType"] == "unavailable"
                && json["error"].as_str().is_some_and(|s| !s.is_empty())
                && json.get("data").is_none(),
            "{label} unexpected HTTP 503: {json}"
        );
        eprintln!("{label} HTTP 503, no samples served: {json}");
        return false;
    }
    assert_eq!(code, 200, "{label}: {json}");
    assert_eq!(json["status"], "success", "{label}: {json}");
    assert!(json.get("warnings").is_none(), "{label}: {json}");
    assert_eq!(json["data"]["resultType"], "matrix", "{label}: {json}");
    // BTreeMap orders each series by timestamp. Compare the entire array so extra,
    // reordered and duplicate points cannot disappear during decoding.
    let mut remaining = BTreeMap::<&str, Vec<Value>>::new();
    for ((id, ms), value) in expected {
        remaining
            .entry(id)
            .or_default()
            .push(json!([*ms as f64 / 1000.0, value.to_string()]));
    }
    assert_eq!(remaining.len(), TABLET_COUNT, "{label} probe coverage");
    for row in json["data"]["result"].as_array().expect("matrix rows") {
        let id = row["metric"]["id"].as_str().expect("series id");
        assert_eq!(
            row["metric"],
            json!({"__name__": METRIC, "id": id}),
            "{label}"
        );
        assert!(row.get("histograms").is_none(), "{label}: {row}");
        let points = remaining
            .remove(id)
            .unwrap_or_else(|| panic!("{label} duplicate or unexpected series: {row}"));
        assert_eq!(row["values"], Value::Array(points), "{label} series={id}");
    }
    assert!(
        remaining.is_empty(),
        "{label} missing series: {remaining:?}"
    );
    eprintln!("{label} HTTP 200, {} exact points", expected.len());
    true
}

// These snapshots are not atomic. Compare each routed replica with its own peer STATUS,
// including the case where both routed sequences agree but both trail the local commits.
// Signed differences are observations only, never a readiness or read-success predicate.
fn observe_restore_watermarks(
    nodes: &[Node],
    cut: &BTreeMap<u64, u64>,
    stage: &str,
    ready: Instant,
) {
    let mut local = BTreeMap::new();
    for node in nodes {
        let peer = match node.status() {
            Ok(peer) => peer,
            Err(err) => {
                eprintln!("{stage} peer={} STATUS failed: {err}", node.id);
                continue;
            }
        };
        let storage = &peer["storage"];
        eprintln!(
            "{stage} +{:?} peer={} pid={} term={} ingested={}",
            ready.elapsed(),
            storage["node"],
            storage["pid"],
            peer["raft"]["term"],
            storage["metrics"]["samples_ingested"]
        );
        for row in storage["tablets"].as_array().expect("peer tablets") {
            local.insert(
                (
                    storage["node"].as_u64().unwrap(),
                    row["tablet"].as_u64().unwrap(),
                ),
                row.clone(),
            );
        }
    }
    for node in nodes {
        let view = match cluster_status(node) {
            Ok(view) => view,
            Err(err) => {
                eprintln!("{stage} ingress={} cluster status failed: {err}", node.id);
                continue;
            }
        };
        let tablets = view["tablets"].as_array().expect("routed tablets");
        eprintln!(
            "{stage} +{:?} ingress={} leader={} term={} catalog={} tablets={}",
            ready.elapsed(),
            node.id,
            view["raft"]["leader"],
            view["raft"]["term"],
            view["raft"]["catalog_version"],
            tablets.len()
        );
        for t in tablets {
            let tid = t["tablet_id"].as_u64().unwrap();
            for (role, id, seq) in [
                ("Primary", "primary_node", "primary_committed_seq"),
                ("Secondary", "secondary_node", "secondary_committed_seq"),
            ] {
                let label = format!(
                    "{stage} ingress={} tablet={tid} {role} node={} epoch={}",
                    node.id, t[id], t["epoch"]
                );
                let Some(replica) = t[id]
                    .as_u64()
                    .and_then(|id| local.get(&(id, tid)))
                    .filter(|r| r["epoch"] == t["epoch"] && r["role"] == role)
                else {
                    eprintln!("{label} route={} no matching local replica", t[seq]);
                    continue;
                };
                let route = i128::from(t[seq].as_u64().unwrap());
                let committed = i128::from(replica["committed"].as_u64().unwrap());
                let baseline = i128::from(cut[&tid]);
                eprintln!("{label} cut={baseline} durable={} checkpoint={} committed={committed} ({:+}) route={route} ({:+}) lag={:+}",
                    replica["durable"], replica["checkpoint_cut"], committed - baseline, route - baseline, committed - route);
            }
        }
    }
}

fn assert_restore_visibility(
    nodes: &[Node],
    expected: &Samples,
    cut: &BTreeMap<u64, u64>,
    stage: &str,
    ready: Instant,
) {
    // Finish all three independent first attempts before status requests can refresh a
    // route. Keep even a failed reader's peers and watermarks for diagnosis.
    let first: Vec<_> = thread::scope(|scope| {
        let requests: Vec<_> = nodes
            .iter()
            .map(|node| scope.spawn(move || check_restore_matrix(node, stage, expected, ready)))
            .collect();
        requests.into_iter().map(|request| request.join()).collect()
    });
    observe_restore_watermarks(nodes, cut, stage, ready);
    let mut refused = Vec::new();
    for (node, result) in nodes.iter().zip(first) {
        match result {
            Ok(true) => {}
            Ok(false) => refused.push(node),
            Err(err) => std::panic::resume_unwind(err),
        }
    }
    if !refused.is_empty() {
        let label = format!("{stage} after explicit unavailability");
        eventually(&label, || {
            refused.retain(|node| !check_restore_matrix(node, &label, expected, ready));
            refused.is_empty().then_some(())
        });
    }
}

fn flip_hex_digest(digest: &str) -> String {
    assert_eq!(digest.len(), 64, "expected 64-hex digest: {digest}");
    let mut chars = digest.chars();
    let first = chars.next().unwrap();
    let flipped = if first == '0' { '1' } else { '0' };
    let mut out = String::with_capacity(64);
    out.push(flipped);
    out.extend(chars);
    assert_ne!(out, digest);
    out
}

#[test]
fn v2_backup_export_assemble_and_restore_after_source_restart() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let cut_dir = root.join("v2-cut");
    fs::create_dir(&cut_dir).unwrap();

    // 1. Start three real loopback RF=2 storage processes and verify initial readiness,
    //    RouteKey registration, and baseline convergence across all 8 tablets.
    let (mut nodes, source_tls, config) = prepare_storage_cluster_named(
        root,
        json!({
            "cluster": "v2-export-after-restart",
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
    let (initial_leader_id, _) =
        wait_for_three_node_convergence(&nodes, true, "initial 3-node source convergence");
    let initial_leader_idx = (initial_leader_id - 1) as usize;

    eventually("register restart:bak RouteKey", || {
        match push(&nodes[initial_leader_idx], ROUTE, &[]) {
            Ok((204, _)) => Some(()),
            _ => None,
        }
    });
    let (_, baseline_status) = wait_for_three_node_convergence(
        &nodes,
        true,
        "3-node source convergence after route registration",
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

    // Record each source process's original PID, storage directory, and identity file so we can
    // confirm cold restart runs fresh OS processes on the exact same disk and identity.
    let mut original_pids = BTreeMap::new();
    let mut original_dirs = BTreeMap::new();
    let mut original_identities = BTreeMap::new();
    for node in &nodes {
        let st = node.status().unwrap();
        original_pids.insert(node.id, st["storage"]["pid"].as_u64().unwrap());
        original_dirs.insert(
            node.id,
            st["storage"]["directory"].as_str().unwrap().to_owned(),
        );
        original_identities.insert(
            node.id,
            fs::read(node.dir.join("disk/tablet-identity.json")).unwrap(),
        );
    }

    // 2. Wave 1 (pre-cut): write acknowledged samples across all 8 tablets on the probe series,
    //    verify RF=2 primary/secondary watermarks and raw `/api/v1/export` parity on all 3 nodes.
    let mut pre_cut_expected = Samples::new();
    let wave1 = build_wave(&series_by_tablet, 1_125, 100.25);
    write_wave_eventually(
        &nodes[initial_leader_idx],
        &wave1,
        &mut pre_cut_expected,
        "wave-1 pre-cut writes across all 8 tablets",
    );
    let min_seq_wave1: BTreeMap<u64, u64> =
        series_by_tablet.keys().map(|&tid| (tid, 1u64)).collect();
    let pre_cut_watermarks = verify_rf2_watermarks(
        &nodes,
        &min_seq_wave1,
        "RF=2 watermarks after wave-1 pre-cut writes",
    );
    let (cut_leader_id, _) =
        wait_for_three_node_convergence(&nodes, true, "settled 3-node state before single V2 cut");
    let cut_leader_idx = (cut_leader_id - 1) as usize;
    wait_for_dual_coverage(
        &nodes[cut_leader_idx],
        "RF=2 dual coverage before single V2 cut",
    );
    for node in &nodes {
        assert_raw_export_parity(node, &pre_cut_expected, "source-pre-cut");
    }

    // 3. Issue `online.py cut` ONCE to obtain the completed V2 receipt and independent digest R.
    //    Do NOT call `ExportedCut::take` or `export-node` before restarting the source cluster.
    let cut_url = format!("http://{}", nodes[cut_leader_idx].external);
    let receipt_path = cut_dir.join("cut.json");
    let receipt_sha256 = backup_digest(
        online_command("cut")
            .args(["--url", &cut_url, "--cut-id", CUT_ID, "--receipt"])
            .arg(&receipt_path),
        "receipt_sha256=",
    );
    let receipt_bytes_before = fs::read(&receipt_path).expect("original cut.json exists");
    let receipt: Value = serde_json::from_slice(&receipt_bytes_before).unwrap();
    assert_eq!(receipt["format"], "hourwing-online-v2");
    assert_eq!(receipt["cut_id"], CUT_ID);
    assert_eq!(receipt["rf"], 2);
    assert_eq!(receipt["check_passed"], true);
    assert_eq!(receipt["cut_point"]["active_node_ids"], json!([1, 2, 3]));
    let attempt = receipt["attempt"]
        .as_str()
        .expect("attempt in V2 cut receipt")
        .to_owned();
    let receipt_nodes = receipt["nodes"].as_array().expect("receipt nodes");
    assert_eq!(
        receipt_nodes.len(),
        3,
        "expected 3 nodes in V2 receipt: {receipt}"
    );
    let mut expected_complete_sha_by_node = BTreeMap::new();
    for entry in receipt_nodes {
        let nid = entry["node_id"].as_u64().expect("receipt node_id");
        assert_eq!(
            entry["cut_point_sha256"], receipt["cut_point_sha256"],
            "node-{nid} cut_point_sha256 mismatch: {entry}"
        );
        let csha = entry["complete_sha256"]
            .as_str()
            .expect("node complete_sha256")
            .to_owned();
        assert_eq!(csha.len(), 64, "invalid complete_sha256 for node-{nid}");
        assert!(entry["files"].as_u64().unwrap_or(0) > 0, "{entry}");
        assert!(entry["bytes"].as_u64().unwrap_or(0) > 0, "{entry}");
        assert!(
            expected_complete_sha_by_node.insert(nid, csha).is_none(),
            "duplicate node-{nid} in receipt"
        );
    }
    assert_eq!(
        expected_complete_sha_by_node
            .keys()
            .copied()
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([1u64, 2, 3])
    );

    // Record each node's completed snapshot metadata bytes BEFORE restart and confirm no export
    // directory has been created yet.
    let mut pre_restart_owner_bytes = BTreeMap::new();
    let mut pre_restart_complete_bytes = BTreeMap::new();
    for node in &nodes {
        let snap_dir = node.dir.join("disk/backups-v2").join(CUT_ID);
        assert!(
            snap_dir.join("payload").is_dir(),
            "expected completed V2 payload dir on node {} before restart",
            node.id
        );
        pre_restart_owner_bytes.insert(node.id, fs::read(snap_dir.join("owner.json")).unwrap());
        pre_restart_complete_bytes
            .insert(node.id, fs::read(snap_dir.join("complete.json")).unwrap());
        assert!(
            !cut_dir.join(format!("export-{}", node.id)).exists(),
            "export-{} must not exist before source cluster restart",
            node.id
        );
    }

    // 4. Wave 2 (post-cut, before restart): write acknowledged samples on the EXACT SAME 8 series
    //    500 ms after Wave 1 (same integer second, distinct ms) while original processes run.
    let mut source_expected = pre_cut_expected.clone();
    let wave2 = build_wave(&series_by_tablet, 1_625, 200.50);
    write_wave_eventually(
        &nodes[(cut_leader_idx + 1) % 3],
        &wave2,
        &mut source_expected,
        "wave-2 post-cut pre-restart writes across all 8 tablets",
    );
    let min_seq_wave2: BTreeMap<u64, u64> = pre_cut_watermarks
        .iter()
        .map(|(&tid, &seq)| (tid, seq + 1))
        .collect();
    let wave2_watermarks = verify_rf2_watermarks(
        &nodes,
        &min_seq_wave2,
        "RF=2 watermarks after wave-2 post-cut pre-restart writes",
    );
    let (pre_stop_leader_id, _) =
        wait_for_three_node_convergence(&nodes, true, "settled 3-node state before graceful stop");
    wait_for_dual_coverage(
        &nodes[(pre_stop_leader_id - 1) as usize],
        "RF=2 dual coverage before graceful stop of all three source nodes",
    );
    for node in &nodes {
        assert_raw_export_parity(node, &source_expected, "source-post-cut-before-restart");
    }

    // 5. Gracefully stop ALL THREE source processes (`SIGTERM` via `stop_for_restart`, followers
    //    first then leader), verify all three exited cleanly, and cold-restart all three on the
    //    EXACT SAME original disks and identities (`bootstrap = false`).
    let mut stop_order: Vec<usize> = (0..3)
        .filter(|&i| nodes[i].id != pre_stop_leader_id)
        .collect();
    stop_order.push((pre_stop_leader_id - 1) as usize);
    for idx in stop_order {
        stop_for_restart(&mut nodes[idx]);
    }
    for node in &nodes {
        assert!(
            node.child.is_none(),
            "source node {} child handle must be cleared after graceful stop",
            node.id
        );
        assert!(
            node.status().is_err(),
            "stopped source node {} must be unreachable before cold restart",
            node.id
        );
    }

    for node in &mut nodes {
        node.start(&config, false);
    }
    wait_for_ready_ingresses(&nodes);
    let (restarted_leader_id, _) =
        wait_for_three_node_convergence(&nodes, true, "3-node source convergence after restart");
    let restarted_leader_idx = (restarted_leader_id - 1) as usize;
    wait_for_dual_coverage(
        &nodes[restarted_leader_idx],
        "RF=2 dual coverage after full source cluster cold restart",
    );

    // Confirm all three restarted source processes have fresh OS PIDs on the same disks/identities.
    for node in &nodes {
        let st = node.status().unwrap();
        let restarted_pid = st["storage"]["pid"].as_u64().unwrap();
        assert_ne!(
            restarted_pid, original_pids[&node.id],
            "restarted node {} must run as a fresh OS process",
            node.id
        );
        assert_eq!(
            st["storage"]["directory"].as_str(),
            Some(original_dirs[&node.id].as_str()),
            "restarted node {} must reopen its original disk directory",
            node.id
        );
        assert_eq!(
            fs::read(node.dir.join("disk/tablet-identity.json")).unwrap(),
            original_identities[&node.id],
            "restarted node {} must keep its original node identity",
            node.id
        );
    }

    // Confirm in-memory attempt state is gone after restart (we never rely on polling `/status`
    // after restart; export proceeds solely from the saved receipt, independent R, and disk).
    let (status_code, status_body) = nodes[restarted_leader_idx]
        .http(
            "GET",
            &format!("/api/v1/cluster/backup/v2/status?attempt={attempt}"),
            &[],
        )
        .expect("status query after restart returns framed HTTP response");
    assert!(
        status_code == 400 || status_code == 503,
        "restarted leader must not serve stale in-memory attempt (HTTP {status_code}): {}",
        String::from_utf8_lossy(&status_body)
    );
    let status_json: Value = serde_json::from_slice(&status_body).unwrap();
    assert_eq!(status_json["status"], "error", "{status_json}");
    assert!(
        status_json["error"]
            .as_str()
            .is_some_and(|msg| msg.contains("unknown backup V2 attempt")),
        "expected unknown backup V2 attempt after full source restart: {status_json}"
    );

    // Verify source cluster retained all pre-restart writes (Wave 1 + Wave 2) across RF=2
    // watermarks and raw `/api/v1/export` on all 3 nodes.
    let post_restart_pre_wave3_watermarks = verify_rf2_watermarks(
        &nodes,
        &wave2_watermarks,
        "RF=2 watermarks preserved across full source restart",
    );
    for node in &nodes {
        assert_raw_export_parity(node, &source_expected, "source-after-restart-before-wave3");
    }

    // 6. Wave 3 (post-restart): confirm the restarted source cluster accepts subsequent writes on
    //    the exact same 8 series at distinct milliseconds, advances RF=2 watermarks, and serves
    //    all three waves (`Wave 1 + Wave 2 + Wave 3`) on all 3 nodes.
    let wave3 = build_wave(&series_by_tablet, 3_375, 300.75);
    write_wave_eventually(
        &nodes[(restarted_leader_idx + 2) % 3],
        &wave3,
        &mut source_expected,
        "wave-3 post-restart writes across all 8 tablets",
    );
    let min_seq_wave3: BTreeMap<u64, u64> = post_restart_pre_wave3_watermarks
        .iter()
        .map(|(&tid, &seq)| (tid, seq + 1))
        .collect();
    let wave3_watermarks = verify_rf2_watermarks(
        &nodes,
        &min_seq_wave3,
        "RF=2 watermarks after wave-3 post-restart writes",
    );
    wait_for_dual_coverage(
        &nodes[restarted_leader_idx],
        "RF=2 dual coverage after wave-3 post-restart writes",
    );
    for node in &nodes {
        assert_raw_export_parity(node, &source_expected, "source-after-restart-and-wave3");
    }

    // 7. After restart and post-restart writes, verify original receipt and per-node snapshots
    //    remained byte-identical on disk, then run `export-node`, fail-closed missing-piece and
    //    wrong-digest checks, `assemble`, independent `verify` (D), and `hourwing backup-inspect`
    //    WITHOUT issuing a second cut.
    assert_eq!(
        fs::read(&receipt_path).unwrap(),
        receipt_bytes_before,
        "original cut.json must remain untouched"
    );
    for node in &nodes {
        let snap_dir = node.dir.join("disk/backups-v2").join(CUT_ID);
        assert_eq!(
            fs::read(snap_dir.join("owner.json")).unwrap(),
            pre_restart_owner_bytes[&node.id],
            "node {} owner.json changed across source restart",
            node.id
        );
        assert_eq!(
            fs::read(snap_dir.join("complete.json")).unwrap(),
            pre_restart_complete_bytes[&node.id],
            "node {} complete.json changed across source restart",
            node.id
        );
    }

    let bad_receipt_sha = flip_hex_digest(&receipt_sha256);
    let bad_export_dir = cut_dir.join("rejected-export-bad-r");
    let bad_export_out = online_command("export-node")
        .arg("--receipt")
        .arg(&receipt_path)
        .args(["--receipt-sha256", &bad_receipt_sha, "--node", "1"])
        .arg("--snapshot")
        .arg(nodes[0].dir.join("disk/backups-v2").join(CUT_ID))
        .arg("--out")
        .arg(&bad_export_dir)
        .output()
        .expect("run export-node with wrong receipt digest");
    assert!(
        !bad_export_out.status.success(),
        "export-node must reject a tampered --receipt-sha256"
    );
    assert!(
        String::from_utf8_lossy(&bad_export_out.stderr)
            .contains("receipt file differs from --receipt-sha256"),
        "unexpected export-node bad-R stderr: {}",
        String::from_utf8_lossy(&bad_export_out.stderr)
    );
    assert!(
        !bad_export_dir.exists(),
        "rejected export-node must not publish output dir"
    );

    let mut cut = ExportedCut {
        url: cut_url,
        receipt: receipt_path.clone(),
        receipt_sha256: receipt_sha256.clone(),
        exports: Vec::new(),
    };
    for node in &nodes {
        let export_dir = cut_dir.join(format!("export-{}", node.id));
        let export_stdout = checked_output(
            cut.command("export-node")
                .arg("--node")
                .arg(node.id.to_string())
                .arg("--snapshot")
                .arg(node.dir.join("disk/backups-v2").join(CUT_ID))
                .arg("--out")
                .arg(&export_dir),
        );
        assert!(
            export_stdout.contains("export-node OK")
                && export_stdout.contains(&format!("node={}", node.id))
                && export_stdout.contains(&format!("cut={CUT_ID}"))
                && export_stdout.contains(&format!(
                    "complete_sha256={}",
                    expected_complete_sha_by_node[&node.id]
                )),
            "unexpected export-node output for node {}: {export_stdout}",
            node.id
        );
        cut.exports.push((node.id, export_dir));
    }

    // Fail-closed missing-piece guard: assemble must refuse when any active node export is omitted.
    let missing_bundle = cut_dir.join("rejected-bundle-missing-node");
    let missing_out = cut
        .command("assemble")
        .arg("--config")
        .arg(&config)
        .arg("--backup")
        .arg(&missing_bundle)
        .arg("--hourwing-bin")
        .arg(&bin)
        .arg("--node-dir")
        .arg(format!("1={}", cut.exports[0].1.display()))
        .arg("--node-dir")
        .arg(format!("2={}", cut.exports[1].1.display()))
        .output()
        .expect("run assemble missing node-3");
    assert!(
        !missing_out.status.success(),
        "assemble must fail closed when an active node export is missing"
    );
    assert!(
        String::from_utf8_lossy(&missing_out.stderr)
            .contains("must match receipt active nodes [1, 2, 3] 1-to-1"),
        "unexpected missing-node assemble stderr: {}",
        String::from_utf8_lossy(&missing_out.stderr)
    );
    assert!(
        !missing_bundle.exists(),
        "rejected assemble must not publish a partial bundle"
    );

    let bundle = cut_dir.join("bundle");
    let bundle_sha256 = backup_digest(&mut cut.assemble(&config, &bin, &bundle), "sha256=");
    assert!(
        !bundle.join("data/tls").exists(),
        "V2 backup bundle must never contain source TLS private keys"
    );

    let bad_bundle_sha = flip_hex_digest(&bundle_sha256);
    let bad_verify_out = online_command("verify")
        .arg("--backup")
        .arg(&bundle)
        .args(["--sha256", &bad_bundle_sha, "--hourwing-bin"])
        .arg(&bin)
        .output()
        .expect("run verify with wrong bundle digest");
    assert!(
        !bad_verify_out.status.success(),
        "verify must reject a mismatched --sha256 digest"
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

    // Independently inspect every published node in the assembled bundle via `hourwing backup-inspect`
    // and verify cut point K plus exact pre-cut RF=2 tablet watermarks (excluding Wave 2 & Wave 3).
    let mut inspected_primaries = 0usize;
    let mut inspected_secondaries = 0usize;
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
        assert_eq!(
            report["expected_tablets_sha256"],
            receipt["expected_tablets_sha256"]
        );
        for t in report["actual_tablets"].as_array().expect("actual_tablets") {
            let role = t["role"].as_str().expect("tablet role");
            if role == "primary" || role == "secondary" {
                let tid = t["tablet_id"].as_u64().expect("tablet_id");
                let durable = t["durable_seq"].as_u64().expect("durable_seq");
                let committed = t["committed_seq"].as_u64().expect("committed_seq");
                assert_eq!(durable, committed, "node {} tablet {tid}: {t}", node.id);
                assert_eq!(
                    committed, pre_cut_watermarks[&tid],
                    "inspected node {} tablet {tid} must freeze at pre-cut watermark",
                    node.id
                );
                assert!(
                    committed < wave2_watermarks[&tid] && committed < wave3_watermarks[&tid],
                    "inspected node {} tablet {tid} leaked post-cut writes",
                    node.id
                );
                if role == "primary" {
                    inspected_primaries += 1;
                } else {
                    inspected_secondaries += 1;
                }
            }
        }
    }
    assert_eq!(inspected_primaries, TABLET_COUNT);
    assert_eq!(inspected_secondaries, TABLET_COUNT);

    // 8. Stop ALL source processes completely (while preserving all original disks and snapshots
    //    untouched), issue a fresh independent CA, restore with B2 `source-stopped` isolation,
    //    boot the restored 3-process cluster, and verify exact pre-cut boundary parity.
    stop_source(&mut nodes);
    for node in &nodes {
        assert!(
            node.child.is_none(),
            "source node {} must be completely stopped before restore",
            node.id
        );
        assert!(
            node.status().is_err(),
            "stopped source node {} must remain unreachable",
            node.id
        );
        assert!(
            node.dir
                .join("disk/backups-v2")
                .join(CUT_ID)
                .join("complete.json")
                .is_file(),
            "original snapshot on source node {} must not be deleted",
            node.id
        );
    }

    let fresh_ca = root.join("fresh-ca");
    issue_for_nodes(&bin, &fresh_ca, 3);
    let restored_dir = root.join("restored");
    let restore_sha256 = backup_digest(
        online_command("restore")
            .arg("--backup")
            .arg(&bundle)
            .args(["--sha256", &bundle_sha256, "--out"])
            .arg(&restored_dir)
            .args(["--isolation", "source-stopped", "--new-tls-dir"])
            .arg(&fresh_ca)
            .args(["--hourwing-bin"])
            .arg(&bin),
        "sha256=",
    );
    assert_eq!(restore_sha256, bundle_sha256);
    assert_isolated_tls(&source_tls, &restored_dir);

    let restored_nodes = start_restored(&nodes, &bin, &restored_dir, &fresh_ca, &[]);
    wait_for_ready_ingresses(&restored_nodes);
    let ready = Instant::now();
    assert_restore_visibility(
        &restored_nodes,
        &pre_cut_expected,
        &pre_cut_watermarks,
        "first-ready",
        ready,
    );
    let (restored_leader_id, _) = wait_for_three_node_convergence(
        &restored_nodes,
        false,
        "restored 3-node fresh-CA convergence",
    );
    for node in &restored_nodes {
        assert!(
            node.status_as(&source_tls).is_err(),
            "restored node {} must reject source CA peer mTLS",
            node.id
        );
        assert!(
            node.status().is_ok(),
            "restored node {} must serve peer STATUS under fresh CA",
            node.id
        );
    }

    // Restored RF=2 watermarks must equal the pre-cut watermarks (neither Wave 2 nor Wave 3).
    let restored_watermarks = verify_rf2_watermarks(
        &restored_nodes,
        &min_seq_wave1,
        "restored cluster RF=2 watermarks at pre-cut boundary",
    );
    assert_eq!(
        restored_watermarks, pre_cut_watermarks,
        "restored cluster RF=2 watermarks must match pre-cut boundary exactly"
    );
    for (&tid, &seq) in &restored_watermarks {
        assert!(
            seq < wave2_watermarks[&tid] && seq < wave3_watermarks[&tid],
            "restored tablet {tid} watermark {seq} must exclude post-cut batches"
        );
    }

    // Raw `/api/v1/export` readback on ALL 3 restored nodes must match Wave 1 ONLY, with ZERO
    // samples from Wave 2 (post-cut pre-restart) or Wave 3 (post-restart).
    for node in &restored_nodes {
        let got = assert_raw_export_parity(node, &pre_cut_expected, "restored-pre-cut-only");
        for (id, ts, _) in &wave2 {
            assert!(
                !got.contains_key(&(id.clone(), *ts)),
                "post-cut pre-restart sample ({id}, {ts}) leaked into restored node {}",
                node.id
            );
        }
        for (id, ts, _) in &wave3 {
            assert!(
                !got.contains_key(&(id.clone(), *ts)),
                "post-restart sample ({id}, {ts}) leaked into restored node {}",
                node.id
            );
        }
    }

    // Confirm the restored fresh-CA cluster also accepts fresh post-restore writes cleanly while
    // both post-cut source waves remain absent.
    observe_restore_watermarks(&restored_nodes, &pre_cut_watermarks, "before-wave4", ready);
    let mut restored_expected = pre_cut_expected.clone();
    let wave4 = build_wave(&series_by_tablet, 5_525, 400.25);
    write_wave_eventually(
        &restored_nodes[(restored_leader_id - 1) as usize],
        &wave4,
        &mut restored_expected,
        "wave-4 fresh writes on restored cluster across all 8 tablets",
    );
    assert_restore_visibility(
        &restored_nodes,
        &restored_expected,
        &pre_cut_watermarks,
        "wave4-ack",
        ready,
    );
    let min_seq_wave4: BTreeMap<u64, u64> = restored_watermarks
        .iter()
        .map(|(&tid, &seq)| (tid, seq + 1))
        .collect();
    let _ = verify_rf2_watermarks(
        &restored_nodes,
        &min_seq_wave4,
        "restored cluster RF=2 watermarks after wave-4 write",
    );
    for node in &restored_nodes {
        let got = assert_raw_export_parity(node, &restored_expected, "restored-after-wave4");
        for (id, ts, _) in wave2.iter().chain(wave3.iter()) {
            assert!(
                !got.contains_key(&(id.clone(), *ts)),
                "source post-cut sample ({id}, {ts}) appeared on restored node {} after wave-4",
                node.id
            );
        }
    }

    // Sample the same processes again after the normal RF=2 and export checks. Do not poll
    // for a newer route or infer a catch-up time between the two observations.
    observe_restore_watermarks(
        &restored_nodes,
        &pre_cut_watermarks,
        "wave4-verified",
        ready,
    );

    // Confirm all original source artifacts inside the tempfile fixture remained untouched.
    assert_eq!(
        fs::read(&receipt_path).unwrap(),
        receipt_bytes_before,
        "original cut.json must remain intact at test completion"
    );
    for node in &nodes {
        let snap_dir = node.dir.join("disk/backups-v2").join(CUT_ID);
        assert_eq!(
            fs::read(snap_dir.join("owner.json")).unwrap(),
            pre_restart_owner_bytes[&node.id]
        );
        assert_eq!(
            fs::read(snap_dir.join("complete.json")).unwrap(),
            pre_restart_complete_bytes[&node.id]
        );
    }

    eprintln!(
        "local 3-process graceful-restart V2 export/restore verified (not power-loss, dual-version, or multi-host): cut_id={CUT_ID} receipt_sha256={receipt_sha256} bundle_sha256={bundle_sha256} pre_cut_watermarks={pre_cut_watermarks:?} wave2_watermarks={wave2_watermarks:?} wave3_watermarks={wave3_watermarks:?} restored_leader={restored_leader_id}"
    );
}
