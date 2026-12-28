// SPDX-License-Identifier: Apache-2.0
//! Online V2 backup and fresh-CA restore after real Raft voter
//! relocation (`[1, 2, 3] + learner [4] -> [2, 3, 4]`) and formal drain/removal/permanent stop of
//! founding voter node 1.
//!
//! Verifies that online backup V2 and `tools/backup/online.py` strictly distinguish:
//! 1. **Member address directory (`cluster.json`)**: immutable founding `peers` (`{1, 2, 3}`) plus
//!    append-only `join_peers` (`{4}`) kept unmodified (`online.py` retains removed node 1's
//!    address);
//! 2. **Active Raft voting and backup set (`[2, 3, 4]`)**: single V2 receipt, per-node exports,
//!    assembly, `verify`, `backup-inspect`, and restored processes cover ONLY `[2, 3, 4]` without
//!    treating removed node 1 as active or renumbering `[2, 3, 4]` to `[1, 2, 3]`;
//! 3. **Founding metadata majority (`[2, 3]` of `[1, 2, 3]`)**: storage node 4 joins Raft voting
//!    without becoming a founding metadata peer (`cluster_meta.json` lives on `{2, 3}` only), and
//!    metadata reconciliation, offline merge, and post-restore metadata writes succeed through the
//!    two surviving founding peers with node 1 permanently stopped.
//!
//! Scope boundary: local loopback four-process functional regression only; makes no multi-host
//! failure-domain or formal gate claim.

use super::*;

const ROUTE_KEY: &str = "reloc:bak";
const ROUTE: &str = "/r/reloc:bak";
const METRIC: &str = "reloc_restore_probe";
const METRIC_HELP: &str = "pre-remove probe";
const METRIC_POST_REMOVE: &str = "reloc_post_remove";
const METRIC_POST_REMOVE_HELP: &str = "post-remove probe";
const METRIC_POST_CUT: &str = "reloc_post_cut";
const METRIC_POST_CUT_HELP: &str = "source only";
const METRIC_POST_RESTORE: &str = "reloc_post_restore";
const METRIC_POST_RESTORE_HELP: &str = "post-restore probe";
const METRIC_UNIT: &str = "1";
const TABLET_COUNT: usize = 8;
const CUT_ID: &str = "v2-relocated-234-cut-1";

type Samples = BTreeMap<(String, i64), f64>;
type PlacementMap = BTreeMap<u64, (u64, u64, u64)>;

fn find_node(nodes: &[Node], id: u64) -> &Node {
    nodes
        .iter()
        .find(|n| n.id == id)
        .unwrap_or_else(|| panic!("missing node-{id} in active node slice"))
}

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

fn wait_for_topology(
    nodes: &[Node],
    expected_members: &[u64],
    expected_learners: &[u64],
    expected_storage: &[u64],
    expected_removed: &[u64],
    check_source_raft_disk: bool,
    label: &str,
) -> (u64, Value) {
    assert_eq!(nodes.len(), expected_storage.len());
    let members_json = json!(expected_members);
    let learners_json = json!(expected_learners);
    let storage_json = json!(expected_storage);
    let removed_json = json!(expected_removed);
    let applied_cfgs_json = json!([expected_members]);
    let expected_storage_set: BTreeSet<u64> = expected_storage.iter().copied().collect();

    eventually(label, || {
        let statuses: BTreeMap<u64, Value> = nodes
            .iter()
            .map(|n| n.status().ok().map(|st| (n.id, st)))
            .collect::<Option<_>>()?;
        let first = statuses.values().next()?;
        let leader = first["raft"]["leader"].as_u64()?;
        if !expected_members.contains(&leader) {
            return None;
        }
        let term = first["raft"]["term"].as_u64()?;
        let catalog_version = first["raft"]["catalog_version"].as_u64()?;
        let agreed = statuses.values().all(|s| {
            s["raft"]["leader"] == leader
                && s["raft"]["term"] == term
                && s["raft"]["catalog_version"] == catalog_version
                && s["raft"]["members"] == members_json
                && s["raft"]["applied_voter_configs"] == applied_cfgs_json
                && s["raft"]["learners"] == learners_json
                && s["raft"]["storage_nodes"] == storage_json
                && s["raft"]["removed_nodes"] == removed_json
                && s["raft"]["draining_nodes"] == json!([])
                && s["raft"]["pending_removals"] == json!([])
                && s["raft"]["pending_handoff"] == json!(false)
                && s["raft"]["expansion"].is_null()
                && !s["raft"]["applied"].is_null()
                && s["raft"]["applied"] == s["raft"]["committed"]
                && s["storage"]["poisoned"] == false
        });
        if !agreed {
            return None;
        }
        let leader_node = nodes.iter().find(|n| n.id == leader)?;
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
            || raft["members"] != members_json
            || raft["applied_voter_configs"] != applied_cfgs_json
            || raft["learners"] != learners_json
            || raft["storage_nodes"] != storage_json
            || raft["removed_nodes"] != removed_json
            || raft["draining_nodes"] != json!([])
            || raft["pending_removals"] != json!([])
            || raft["pending_handoff"] != json!(false)
            || !raft["expansion"].is_null()
        {
            return None;
        }
        let node_entries = view["nodes"].as_array()?;
        let listed_ids: BTreeSet<u64> = node_entries
            .iter()
            .filter_map(|n| n["node_id"].as_u64())
            .collect();
        let all_nodes_healthy = node_entries.len() == expected_storage.len()
            && listed_ids == expected_storage_set
            && node_entries.iter().all(|n| {
                n["reachable"] == true
                    && n["healthy"] == true
                    && n["draining"] == false
                    && n["poisoned"] == false
            });
        let tablet_entries = view["tablets"].as_array()?;
        let all_tablets_ready = tablet_entries.len() == TABLET_COUNT
            && tablet_entries.iter().all(|t| {
                let p = t["primary_node"].as_u64();
                let s = t["secondary_node"].as_u64();
                p.is_some_and(|id| expected_storage_set.contains(&id))
                    && s.is_some_and(|id| expected_storage_set.contains(&id))
                    && p != s
                    && t["primary_healthy"] == true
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
        let id = format!("r-{i}");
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

fn write_wave_with_metadata(
    ingress: &Node,
    entries: &[(String, i64, f64)],
    metadata: Option<(&str, &str, &str)>,
    expected: &mut Samples,
    label: &str,
) {
    let mut raw = Vec::new();
    for (id, ts, val) in entries {
        encode_series(
            &mut raw,
            &[("__name__", METRIC), ("id", id.as_str())],
            &[Sample {
                timestamp: *ts,
                value: *val,
            }],
        );
    }
    if let Some((family, help, unit)) = metadata {
        encode_metric_metadata(&mut raw, family, help, unit);
    }
    let body = snappy_compress(&raw);
    let path = format!("{ROUTE}/api/v1/write");
    let (code, reply) = eventually(label, || {
        match post_raw_backup(ingress.external, &path, &body) {
            Ok((503, _)) | Err(_) => None,
            Ok(res) => Some(res),
        }
    });
    assert_eq!(code, 204, "{label}: {}", String::from_utf8_lossy(&reply));
    for (id, ts, val) in entries {
        assert!(
            expected.insert((id.clone(), *ts), *val).is_none(),
            "duplicate test sample ({id}, {ts})"
        );
    }
}

fn verify_rf2_watermarks(
    nodes: &[Node],
    expected_min: &BTreeMap<u64, u64>,
    label: &str,
) -> (BTreeMap<u64, u64>, PlacementMap) {
    let allowed_ids: BTreeSet<u64> = nodes.iter().map(|n| n.id).collect();
    eventually(label, || {
        let statuses: BTreeMap<u64, Value> = nodes
            .iter()
            .map(|n| n.status().ok().map(|st| (n.id, st)))
            .collect::<Option<_>>()?;
        let leader = statuses.values().next()?["raft"]["leader"].as_u64()?;
        let leader_node = nodes.iter().find(|n| n.id == leader)?;
        let view = cluster_status(leader_node).ok()?;
        let tablets = view["tablets"].as_array()?;
        if tablets.len() != TABLET_COUNT {
            return None;
        }
        let find_replica = |node_id: u64, tid: u64| -> Option<(String, u64, u64, u64)> {
            let row = statuses
                .get(&node_id)?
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
            if primary_id == secondary_id
                || !allowed_ids.contains(&primary_id)
                || !allowed_ids.contains(&secondary_id)
            {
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

fn assert_raw_export_parity(node: &Node, expected: &Samples, stage: &str) -> Samples {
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
        assert!(!times.is_empty() && times.len() == values.len(), "{row}");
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
        "raw export parity mismatch on node {} ({stage})",
        node.id
    );
    got
}

fn assert_metadata_visible(node: &Node, families: &[(&str, &str, &str)], stage: &str) {
    for &(family, help, unit) in families {
        let path = format!("{ROUTE}/api/v1/metadata?metric={family}");
        eventually(
            &format!("metadata {family} on node {} ({stage})", node.id),
            || {
                let (code, body) = node.http("GET", &path, &[]).ok()?;
                if code != 200 {
                    return None;
                }
                let parsed: Value = serde_json::from_slice(&body).ok()?;
                let entry = parsed["data"][family].get(0)?;
                (entry["type"].as_str() == Some("gauge")
                    && entry["help"].as_str() == Some(help)
                    && entry["unit"].as_str() == Some(unit))
                .then_some(())
            },
        );
    }
}

fn assert_post_cut_metadata_absent(node: &Node) {
    let path = format!("{ROUTE}/api/v1/metadata?metric={METRIC_POST_CUT}");
    let (code, body) = node.http("GET", &path, &[]).expect("metadata request");
    assert_eq!(code, 200);
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({"status": "success", "data": {}}),
        "source post-cut metadata leaked into restored node {}",
        node.id
    );
}

fn assert_relocated_disk_identities(
    nodes: &[Node],
    is_source: bool,
    expected_node4_peer: SocketAddr,
) {
    let expected_joins = json!({ "4": expected_node4_peer.to_string() });
    let expected_founding = BTreeSet::from(["1".to_owned(), "2".to_owned(), "3".to_owned()]);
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
            founding_keys, expected_founding,
            "node {} must preserve founding metadata peers 1..=3",
            node.id
        );
        let joins: Value =
            serde_json::from_slice(&fs::read(data_dir.join("tablet-joins.json")).unwrap()).unwrap();
        assert_eq!(
            joins, expected_joins,
            "node {} tablet-joins.json mismatch",
            node.id
        );
        let has_meta = data_dir.join("cluster_meta.json").is_file();
        assert_eq!(
            has_meta,
            matches!(node.id, 2 | 3),
            "only surviving founding peers {{2, 3}} should store cluster_meta.json (node {})",
            node.id
        );
    }
}

#[test]
fn v2_backup_relocated_voters_remove_founding_node1_and_fresh_ca_restore() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let cut_dir = root.join("v2-cut");
    fs::create_dir(&cut_dir).unwrap();

    // 1. Start founding voters [1, 2, 3], register route, write Wave 1 + initial metadata, then
    //    expand online to add storage learner node 4 (join_peers={"4": addr4}, founding peers stay
    //    {1, 2, 3}).
    let (mut nodes, source_tls, config) = prepare_storage_cluster_named(
        root,
        json!({
            "cluster": "v2-reloc-restore",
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
    let (init_leader, _) = wait_for_topology(
        &nodes,
        &[1, 2, 3],
        &[],
        &[1, 2, 3],
        &[],
        true,
        "initial 3-node founding cluster convergence",
    );
    eventually("register reloc:bak RouteKey", || {
        match push(find_node(&nodes, init_leader), ROUTE, &[]) {
            Ok((204, _)) => Some(()),
            _ => None,
        }
    });
    let (_, baseline_status) = wait_for_topology(
        &nodes,
        &[1, 2, 3],
        &[],
        &[1, 2, 3],
        &[],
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

    let mut pre_cut_expected = Samples::new();
    let wave1 = build_wave(&series_by_tablet, 1_125, 100.25);
    write_wave_with_metadata(
        find_node(&nodes, init_leader),
        &wave1,
        Some((METRIC, METRIC_HELP, METRIC_UNIT)),
        &mut pre_cut_expected,
        "wave-1 pre-expansion writes and initial metadata",
    );
    let min_seq_wave1: BTreeMap<u64, u64> =
        series_by_tablet.keys().map(|&tid| (tid, 1u64)).collect();
    let (wave1_watermarks, _) =
        verify_rf2_watermarks(&nodes, &min_seq_wave1, "wave-1 RF=2 watermarks");

    expand_cluster_to_four(root, &source_tls, &config, &mut nodes);
    assert_eq!(nodes.len(), 4);
    let node4_peer = find_node(&nodes, 4).peer;
    let original_config_bytes = fs::read(&config).expect("read unmodified 4-node manifest.json");
    let original_config: Value = serde_json::from_slice(&original_config_bytes).unwrap();
    assert_eq!(
        original_config["peers"]
            .as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect::<BTreeSet<_>>(),
        BTreeSet::from(["1".to_owned(), "2".to_owned(), "3".to_owned()])
    );
    assert_eq!(
        original_config["join_peers"],
        json!({ "4": node4_peer.to_string() })
    );

    let (pre_reloc_leader, pre_reloc_status) = wait_for_topology(
        &nodes,
        &[1, 2, 3],
        &[4],
        &[1, 2, 3, 4],
        &[],
        true,
        "4-node convergence before voter relocation",
    );
    let pre_reloc_mem_log_id = pre_reloc_status["raft"]["membership_log_id"].clone();
    assert!(
        !pre_reloc_mem_log_id.is_null(),
        "expected raft.membership_log_id before relocation"
    );

    // 2. Relocate Raft voter 1 -> 4 with real CLI generation protection, verify stale-generation
    //    and undrained-remove rejections, then drain, remove, and permanently stop founding node 1.
    let node2_addr = find_node(&nodes, 2).external;
    let (legacy_reloc_code, legacy_reloc_body) = post_json_backup(
        node2_addr,
        "/api/v1/cluster/voters/relocate",
        br#"{"old_voter":1,"new_voter":4}"#,
    )
    .expect("legacy relocate without precondition");
    assert_eq!(
        legacy_reloc_code,
        400,
        "relocate without generation precondition must fail closed: {}",
        String::from_utf8_lossy(&legacy_reloc_body)
    );
    let (active_rm_code, _) = find_node(&nodes, 2)
        .http("POST", "/api/v1/cluster/nodes/1/remove", &[])
        .expect("remove active founding voter 1");
    assert_eq!(
        active_rm_code, 400,
        "removing active voter 1 before relocation must fail closed"
    );

    let url = format!("http://{node2_addr}");
    let reloc_started = Instant::now();
    let reloc_out = Command::new(&bin)
        .args(["relocate-voter", "--from", "1", "--to", "4", "--url", &url])
        .output()
        .expect("run hourwing relocate-voter 1 -> 4");
    assert!(
        reloc_out.status.success(),
        "relocate-voter 1 -> 4 failed: ingress=2 cli_elapsed={:?} preflight_leader={pre_reloc_leader} membership={pre_reloc_mem_log_id} stdout={} stderr={}",
        reloc_started.elapsed(),
        String::from_utf8_lossy(&reloc_out.stdout),
        String::from_utf8_lossy(&reloc_out.stderr)
    );
    let reloc_stderr = String::from_utf8_lossy(&reloc_out.stderr);
    assert!(
        reloc_stderr.contains("--expected-membership-log-id")
            && reloc_stderr.contains("--expected-voters 1,2,3"),
        "relocate-voter must emit generation precondition token: {reloc_stderr}"
    );

    let (_, post_reloc_status) = wait_for_topology(
        &nodes,
        &[2, 3, 4],
        &[1],
        &[1, 2, 3, 4],
        &[],
        true,
        "relocated voter set [2, 3, 4] with learner [1]",
    );
    assert_ne!(
        post_reloc_status["raft"]["membership_log_id"], pre_reloc_mem_log_id,
        "voter relocation must advance raft.membership_log_id"
    );

    let relocate_with_original_token = |new_voter: u64| {
        let payload = serde_json::to_vec(&json!({
            "old_voter": 2,
            "new_voter": new_voter,
            "expected_membership_log_id": pre_reloc_mem_log_id,
            "expected_voters": [1, 2, 3],
        }))
        .unwrap();
        post_json_backup(node2_addr, "/api/v1/cluster/voters/relocate", &payload)
            .expect("relocate with original membership token")
    };
    // 2 -> 1 is invalid even in the original generation because 1 was already a voter.
    let (invalid_code, invalid_body) = relocate_with_original_token(1);
    assert_eq!(
        invalid_code,
        400,
        "invalid voter precondition: {}",
        String::from_utf8_lossy(&invalid_body)
    );
    let invalid: Value = serde_json::from_slice(&invalid_body).unwrap();
    assert_eq!(invalid["errorType"], "bad_data", "{invalid}");
    assert!(
        invalid["error"]
            .as_str()
            .is_some_and(|msg| msg.contains("new_voter 1 is already in expected_voters")),
        "{invalid}"
    );

    // 2 -> 4 was valid before 1 -> 4, but would yield [1, 3, 4]. It cannot be
    // mistaken for an idempotent replay of the completed move to [2, 3, 4].
    let (stale_code, stale_body) = relocate_with_original_token(4);
    assert_eq!(
        stale_code,
        409,
        "stale membership generation precondition must be rejected: {}",
        String::from_utf8_lossy(&stale_body)
    );
    let stale: Value = serde_json::from_slice(&stale_body).unwrap();
    assert_eq!(stale["errorType"], "conflict", "{stale}");
    assert!(
        stale["error"]
            .as_str()
            .is_some_and(|msg| msg.contains("stale voter relocation precondition")),
        "{stale}"
    );
    let (undrained_rm_code, _) = find_node(&nodes, 2)
        .http("POST", "/api/v1/cluster/nodes/1/remove", &[])
        .expect("remove undrained learner 1");
    assert_eq!(
        undrained_rm_code, 400,
        "removing undrained learner 1 must fail closed"
    );

    let drain_out = Command::new(&bin)
        .args([
            "drain",
            "--node",
            "1",
            "--url",
            &url,
            "--wait",
            "--timeout",
            "45",
        ])
        .output()
        .expect("run hourwing drain --node 1");
    assert!(
        drain_out.status.success(),
        "drain node 1 failed: stdout={} stderr={}",
        String::from_utf8_lossy(&drain_out.stdout),
        String::from_utf8_lossy(&drain_out.stderr)
    );
    wait_for_dual_coverage(
        find_node(&nodes, 2),
        "dual coverage and donor cleanup after draining node 1",
    );

    let remove_out = Command::new(&bin)
        .args(["remove", "--node", "1", "--url", &url])
        .output()
        .expect("run hourwing remove --node 1");
    if !remove_out.status.success() {
        for node in &nodes {
            for log_name in ["first.log", "restart.log"] {
                let Ok(text) = fs::read_to_string(node.dir.join(log_name)) else {
                    continue;
                };
                let lines: Vec<&str> = text
                    .lines()
                    .filter(|line| {
                        (line.contains("founding peer metadata")
                            || line.contains("WARN")
                            || line.contains("ERROR"))
                            && !line.contains("Authorization")
                            && !line.contains("Bearer ")
                            && !line.contains("PRIVATE KEY")
                    })
                    .rev()
                    .take(30)
                    .collect();
                if !lines.is_empty() {
                    eprintln!("=== remove-diag node-{} {log_name} ===", node.id);
                    for line in lines.into_iter().rev() {
                        eprintln!("node-{}: {line}", node.id);
                    }
                }
            }
        }
    }
    assert!(
        remove_out.status.success(),
        "remove node 1 failed: stdout={} stderr={}",
        String::from_utf8_lossy(&remove_out.stdout),
        String::from_utf8_lossy(&remove_out.stderr)
    );

    // Permanently stop removed founding node 1; it is never restarted for the rest of the test.
    nodes[0].kill();
    assert!(nodes[0].child.is_none());
    assert!(
        nodes[0].status().is_err(),
        "stopped removed node 1 must be unreachable"
    );

    // 3. On surviving voters [2, 3, 4], write Wave 2 + post-remove metadata via relocated voter 4
    //    (proving metadata quorum survives via founding peers {2, 3} alone), and record exact
    //    pre-cut RF=2 watermarks and placement.
    let (live_leader, _) = wait_for_topology(
        &nodes[1..=3],
        &[2, 3, 4],
        &[],
        &[2, 3, 4],
        &[1],
        true,
        "surviving [2, 3, 4] convergence after removing and stopping node 1",
    );
    assert!(matches!(live_leader, 2..=4));

    let wave2 = build_wave(&series_by_tablet, 1_375, 200.50);
    write_wave_with_metadata(
        find_node(&nodes[1..=3], 4),
        &wave2,
        Some((METRIC_POST_REMOVE, METRIC_POST_REMOVE_HELP, METRIC_UNIT)),
        &mut pre_cut_expected,
        "wave-2 post-removal pre-cut writes and metadata via node 4",
    );
    let min_seq_wave2: BTreeMap<u64, u64> = wave1_watermarks
        .iter()
        .map(|(&tid, &seq)| (tid, seq + 1))
        .collect();
    let (pre_cut_watermarks, pre_cut_placement) = verify_rf2_watermarks(
        &nodes[1..=3],
        &min_seq_wave2,
        "pre-cut RF=2 watermarks on surviving [2, 3, 4]",
    );
    assert!(
        pre_cut_placement
            .values()
            .any(|&(p, s, _)| p == 4 || s == 4),
        "relocated voter node 4 must actively replicate tablets: {pre_cut_placement:?}"
    );
    assert_relocated_disk_identities(&nodes[1..=3], true, node4_peer);
    let expected_pre_cut_meta = [
        (METRIC, METRIC_HELP, METRIC_UNIT),
        (METRIC_POST_REMOVE, METRIC_POST_REMOVE_HELP, METRIC_UNIT),
    ];
    for node in &nodes[1..=3] {
        assert_raw_export_parity(node, &pre_cut_expected, "source-pre-cut-234");
        assert_metadata_visible(node, &expected_pre_cut_meta, "source-pre-cut-234");
    }
    wait_for_topology(
        &nodes[1..=3],
        &[2, 3, 4],
        &[],
        &[2, 3, 4],
        &[1],
        true,
        "settled [2, 3, 4] topology before single V2 cut",
    );

    // 4. Take ONE V2 cut and per-node export covering ONLY surviving [2, 3, 4].
    let cut = ExportedCut::take(&cut_dir, &nodes[1..=3], CUT_ID);
    assert_eq!(
        cut.exports.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        vec![2, 3, 4]
    );
    assert!(
        !nodes[0].dir.join("disk/backups-v2").join(CUT_ID).exists(),
        "removed node 1 must not receive a V2 backup snapshot"
    );

    let receipt_bytes = fs::read(&cut.receipt).expect("read cut.json");
    let receipt: Value = serde_json::from_slice(&receipt_bytes).unwrap();
    assert_eq!(receipt["format"], "hourwing-online-v2");
    assert_eq!(receipt["cut_id"], CUT_ID);
    assert_eq!(receipt["rf"], 2);
    assert_eq!(receipt["check_passed"], true);
    assert!(matches!(receipt["leader_node_id"].as_u64(), Some(2..=4)));
    assert_eq!(receipt["cut_point"]["active_node_ids"], json!([2, 3, 4]));
    let receipt_nodes = receipt["nodes"].as_array().expect("receipt nodes");
    assert_eq!(
        receipt_nodes.len(),
        3,
        "V2 receipt must cover only [2, 3, 4]"
    );

    let src_fp =
        hourwing_cluster::product::inspect_peer_tls_fingerprints(&source_tls.join("node-2"))
            .expect("source CA fingerprint");
    assert_eq!(
        receipt["source_ca_sha256"].as_str(),
        Some(src_fp.ca_sha256.as_str())
    );
    let spki_keys: BTreeSet<String> = receipt["source_leaf_spki_sha256_by_node"]
        .as_object()
        .expect("source_leaf_spki_sha256_by_node")
        .keys()
        .cloned()
        .collect();
    assert_eq!(
        spki_keys,
        BTreeSet::from(["2".to_owned(), "3".to_owned(), "4".to_owned()]),
        "receipt SPKI map must cover strictly active nodes [2, 3, 4]"
    );
    let mut src_spkis = BTreeMap::new();
    for nid in 1..=4u64 {
        let fp = hourwing_cluster::product::inspect_peer_tls_fingerprints(
            &source_tls.join(format!("node-{nid}")),
        )
        .unwrap();
        assert_eq!(fp.ca_sha256, src_fp.ca_sha256);
        if nid != 1 {
            assert_eq!(
                receipt["source_leaf_spki_sha256_by_node"][nid.to_string()].as_str(),
                Some(fp.leaf_spki_sha256.as_str())
            );
        }
        src_spkis.insert(nid, fp.leaf_spki_sha256);
    }

    let mut receipt_node_ids = BTreeSet::new();
    let mut receipt_meta_sha_by_node = BTreeMap::new();
    for entry in receipt_nodes {
        let nid = entry["node_id"].as_u64().expect("receipt node_id");
        assert!(
            matches!(nid, 2..=4) && receipt_node_ids.insert(nid),
            "unexpected or duplicate receipt node-{nid}"
        );
        assert_eq!(entry["cut_point_sha256"], receipt["cut_point_sha256"]);
        assert_eq!(entry["complete_sha256"].as_str().map(str::len), Some(64));
        assert_eq!(
            entry["tablet_table_sha256"].as_str().map(str::len),
            Some(64)
        );
        assert!(entry["files"].as_u64().unwrap_or(0) > 0);
        assert!(entry["bytes"].as_u64().unwrap_or(0) > 0);
        if matches!(nid, 2 | 3) {
            assert_eq!(entry["has_cluster_meta"], true, "founding node-{nid}");
            let meta_sha = entry["cluster_meta_sha256"]
                .as_str()
                .expect("founding node cluster_meta_sha256")
                .to_owned();
            assert_eq!(meta_sha.len(), 64);
            receipt_meta_sha_by_node.insert(nid.to_string(), json!(meta_sha));
        } else {
            assert_eq!(
                entry["has_cluster_meta"], false,
                "relocated voter node-4 is not a founding metadata peer"
            );
            assert!(entry["cluster_meta_sha256"].is_null());
        }
    }
    assert_eq!(receipt_node_ids, BTreeSet::from([2u64, 3, 4]));

    // 5. Write distinct samples and metadata on the live [2, 3, 4] cluster after the cut to prove
    //    writes unfroze immediately and establish a strict post-cut exclusion boundary.
    let mut source_post_cut_expected = pre_cut_expected.clone();
    let wave3 = build_wave(&series_by_tablet, 1_625, 300.75);
    write_wave_with_metadata(
        find_node(&nodes[1..=3], 4),
        &wave3,
        Some((METRIC_POST_CUT, METRIC_POST_CUT_HELP, METRIC_UNIT)),
        &mut source_post_cut_expected,
        "wave-3 post-cut writes on live [2, 3, 4]",
    );
    let min_seq_wave3: BTreeMap<u64, u64> = pre_cut_watermarks
        .iter()
        .map(|(&tid, &seq)| (tid, seq + 1))
        .collect();
    let (post_cut_watermarks, _) = verify_rf2_watermarks(
        &nodes[1..=3],
        &min_seq_wave3,
        "post-cut RF=2 watermarks on live [2, 3, 4]",
    );
    for node in &nodes[1..=3] {
        assert_raw_export_parity(node, &source_post_cut_expected, "source-post-cut-234");
        assert_metadata_visible(
            node,
            &[(METRIC_POST_CUT, METRIC_POST_CUT_HELP, METRIC_UNIT)],
            "source-post-cut-234",
        );
    }

    // 6. Fail-closed guards: never treat removed node 1 as active and never renumber [2, 3, 4]
    //    into [1, 2, 3].
    let bad_export_1 = cut_dir.join("rejected-export-1");
    let bad_export_out = cut
        .command("export-node")
        .args(["--node", "1", "--snapshot"])
        .arg(nodes[0].dir.join("disk/backups-v2").join(CUT_ID))
        .arg("--out")
        .arg(&bad_export_1)
        .output()
        .expect("export-node for removed node 1");
    assert!(
        !bad_export_out.status.success()
            && String::from_utf8_lossy(&bad_export_out.stderr)
                .contains("node 1 is not in receipt active nodes")
            && !bad_export_1.exists(),
        "export-node for removed node 1 must fail closed: stderr={}",
        String::from_utf8_lossy(&bad_export_out.stderr)
    );

    let renumbered_bundle = cut_dir.join("rejected-renumbered-123");
    let renumbered_out = cut
        .command("assemble")
        .arg("--config")
        .arg(&config)
        .arg("--backup")
        .arg(&renumbered_bundle)
        .arg("--hourwing-bin")
        .arg(&bin)
        .arg("--node-dir")
        .arg(format!("1={}", cut.exports[0].1.display()))
        .arg("--node-dir")
        .arg(format!("2={}", cut.exports[1].1.display()))
        .arg("--node-dir")
        .arg(format!("3={}", cut.exports[2].1.display()))
        .output()
        .expect("assemble renumbered [1, 2, 3]");
    assert!(
        !renumbered_out.status.success()
            && String::from_utf8_lossy(&renumbered_out.stderr)
                .contains("must match receipt active nodes [2, 3, 4] 1-to-1")
            && !renumbered_bundle.exists(),
        "renumbering [2, 3, 4] as [1, 2, 3] must fail closed: stderr={}",
        String::from_utf8_lossy(&renumbered_out.stderr)
    );

    // 7. Assemble using unmodified original manifest.json, run independent verify, and check every
    //    bundled node with read-only `hourwing backup-inspect`.
    assert_eq!(
        fs::read(&config).unwrap(),
        original_config_bytes,
        "original manifest.json must stay unmodified"
    );
    let bundle = cut_dir.join("bundle-234");
    let bundle_sha256 = backup_digest(&mut cut.assemble(&config, &bin, &bundle), "sha256=");
    assert_eq!(
        fs::read(bundle.join("data/cluster.json")).unwrap(),
        original_config_bytes,
        "bundle cluster.json must retain original peers {{1,2,3}} and join_peers {{4}}"
    );
    assert!(!bundle.join("data/tls").exists());
    assert!(!bundle.join("data/node-1").exists());
    assert!(!bundle.join("data/proofs/node-1.json").exists());

    let verified_sha256 = backup_digest(
        online_command("verify")
            .arg("--backup")
            .arg(&bundle)
            .args(["--sha256", &bundle_sha256, "--hourwing-bin"])
            .arg(&bin),
        "sha256=",
    );
    assert_eq!(verified_sha256, bundle_sha256);

    let plan_for = |node: &str| {
        let mut cmd = online_command("restore-plan");
        cmd.arg("--backup")
            .arg(&bundle)
            .args(["--sha256", &bundle_sha256, "--hourwing-bin"])
            .arg(&bin)
            .args(["--node", node]);
        cmd
    };
    let plan: Value = serde_json::from_str(&checked_output(&mut plan_for("4"))).unwrap();
    assert_eq!(plan["sha256"], bundle_sha256);
    assert_eq!(plan["founding_node_ids"], json!([1, 2, 3]));
    assert_eq!(plan["active_node_ids"], json!([2, 3, 4]));
    assert_eq!(plan["removed_node_ids"], json!([1]));
    assert_eq!(plan["selected_node_ids"], json!([4]));
    let rejected = plan_for("1").output().expect("plan for removed node 1");
    assert_eq!(rejected.status.code(), Some(1));
    assert!(rejected.stdout.is_empty());
    assert!(String::from_utf8_lossy(&rejected.stderr).contains("--node must be an active node"));
    eprintln!(
        "restore-plan active={} removed={} selected={} rejected_node=1",
        plan["active_node_ids"], plan["removed_node_ids"], plan["selected_node_ids"]
    );

    let mut inspected_primaries = BTreeMap::new();
    let mut inspected_secondaries = BTreeMap::new();
    for &nid in &[2u64, 3, 4] {
        let mut inspect = Command::new(&bin);
        inspect
            .args(["backup-inspect", "--node-dir"])
            .arg(bundle.join(format!("data/node-{nid}")));
        let report: Value = serde_json::from_str(&checked_output(&mut inspect)).unwrap();
        assert_eq!(report["format"], "hourwing-backup-inspect-v2");
        assert_eq!(report["node_id"], nid);
        assert_eq!(report["rf"], 2);
        assert_eq!(report["tablets"], TABLET_COUNT as u64);
        assert_eq!(
            report["genesis_peers"]
                .as_object()
                .expect("genesis_peers")
                .keys()
                .cloned()
                .collect::<BTreeSet<_>>(),
            BTreeSet::from(["1".to_owned(), "2".to_owned(), "3".to_owned()]),
            "backup-inspect on node-{nid} must keep founding genesis_peers {{1, 2, 3}}"
        );
        assert_eq!(report["cut_point"], receipt["cut_point"]);
        assert_eq!(report["cut_point_sha256"], receipt["cut_point_sha256"]);
        assert_eq!(
            report["expected_tablets_sha256"],
            receipt["expected_tablets_sha256"]
        );
        assert_eq!(
            report["has_cluster_meta"],
            matches!(nid, 2 | 3),
            "backup-inspect cluster_meta presence mismatch on node-{nid}"
        );
        for t in report["actual_tablets"].as_array().expect("actual_tablets") {
            let role = t["role"].as_str().expect("tablet role");
            if role == "primary" || role == "secondary" {
                let tid = t["tablet_id"].as_u64().expect("tablet_id");
                let epoch = t["epoch"].as_u64().expect("epoch");
                let durable = t["durable_seq"].as_u64().expect("durable_seq");
                let committed = t["committed_seq"].as_u64().expect("committed_seq");
                assert_eq!(durable, committed, "node-{nid} tablet {tid}: {t}");
                assert_eq!(committed, pre_cut_watermarks[&tid]);
                assert!(committed < post_cut_watermarks[&tid]);
                let (exp_p, exp_s, exp_epoch) = pre_cut_placement[&tid];
                assert_eq!(epoch, exp_epoch);
                if role == "primary" {
                    assert_eq!(nid, exp_p);
                    assert!(inspected_primaries.insert(tid, nid).is_none());
                } else {
                    assert_eq!(nid, exp_s);
                    assert!(inspected_secondaries.insert(tid, nid).is_none());
                }
            }
        }
    }
    assert_eq!(inspected_primaries.len(), TABLET_COUNT);
    assert_eq!(inspected_secondaries.len(), TABLET_COUNT);

    // 8. Stop remaining source processes [2, 3, 4], confirm source-CA and removed-node-1 restores
    //    fail closed, issue a fresh CA, and restore ONLY active nodes [2, 3, 4].
    stop_source(&mut nodes[1..=3]);
    for node in &nodes {
        assert!(node.child.is_none());
        assert!(node.status().is_err());
    }

    let fresh_ca = root.join("fresh-ca-reloc");
    issue_fresh_ca(&fresh_ca, 4);

    let bad_ca_out_dir = root.join("rejected-source-ca-restore");
    let bad_ca_out = online_command("restore")
        .arg("--backup")
        .arg(&bundle)
        .args(["--sha256", &bundle_sha256, "--out"])
        .arg(&bad_ca_out_dir)
        .args(["--isolation", "source-stopped", "--new-tls-dir"])
        .arg(&source_tls)
        .arg("--hourwing-bin")
        .arg(&bin)
        .output()
        .expect("restore with source CA");
    assert!(
        !bad_ca_out.status.success()
            && String::from_utf8_lossy(&bad_ca_out.stderr)
                .contains("reuses source cluster CA fingerprint")
            && !bad_ca_out_dir.exists(),
        "source CA must be rejected: {}",
        String::from_utf8_lossy(&bad_ca_out.stderr)
    );

    let bad_node1_dir = root.join("rejected-removed-node1-restore");
    let bad_node1_out = online_command("restore")
        .arg("--backup")
        .arg(&bundle)
        .args(["--sha256", &bundle_sha256, "--node", "1", "--out"])
        .arg(&bad_node1_dir)
        .args(["--isolation", "source-stopped", "--new-tls-dir"])
        .arg(&fresh_ca)
        .arg("--hourwing-bin")
        .arg(&bin)
        .output()
        .expect("restore removed node 1");
    assert!(
        !bad_node1_out.status.success()
            && String::from_utf8_lossy(&bad_node1_out.stderr)
                .contains("--node 1 is not an active node in this backup (active=[2, 3, 4])")
            && !bad_node1_dir.exists(),
        "restoring removed node 1 must fail closed: stderr={}",
        String::from_utf8_lossy(&bad_node1_out.stderr)
    );

    let restored_dir = root.join("restored-234");
    let restore_stdout = checked_output(
        online_command("restore")
            .arg("--backup")
            .arg(&bundle)
            .args(["--sha256", &bundle_sha256, "--out"])
            .arg(&restored_dir)
            .args(["--isolation", "source-stopped", "--new-tls-dir"])
            .arg(&fresh_ca)
            .arg("--hourwing-bin")
            .arg(&bin),
    );
    assert!(
        restore_stdout.contains("restore OK nodes=3")
            && restore_stdout.contains("isolation=source-stopped")
            && restore_stdout.contains(&format!("cut={CUT_ID}"))
            && restore_stdout.contains(&format!("sha256={bundle_sha256}")),
        "unexpected restore stdout: {restore_stdout}"
    );
    assert_eq!(
        fs::read(restored_dir.join("cluster.json")).unwrap(),
        original_config_bytes,
        "restored cluster.json must preserve original config with removed node 1 address"
    );
    assert!(!restored_dir.join("node-1").exists());
    assert!(!restored_dir.join("tls/node-1").exists());
    assert!(restored_dir.join("node-2/cluster_meta.json").is_file());
    assert!(restored_dir.join("node-3/cluster_meta.json").is_file());
    assert!(!restored_dir.join("node-4/cluster_meta.json").exists());

    let derived_manifest: Value = serde_json::from_slice(
        &fs::read(restored_dir.join("derived-metadata-manifest.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(derived_manifest["founding_peers"], json!([1, 2, 3]));
    assert_eq!(derived_manifest["active_founding_peers"], json!([2, 3]));
    assert_eq!(derived_manifest["published_nodes"], json!([2, 3, 4]));
    assert_eq!(derived_manifest["has_merged_cluster_meta"], json!(true));
    assert_eq!(
        derived_manifest["source_cluster_meta_sha256_by_node"],
        json!(receipt_meta_sha_by_node)
    );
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
        &[2, 3, 4],
        &src_fp.ca_sha256,
        &src_spkis,
    )
    .expect("restored [2, 3, 4] TLS must pass B2 cryptographic isolation verifier");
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
        vec![2, 3, 4]
    );

    // 9. Boot ONLY the three restored surviving processes [2, 3, 4] under the fresh CA (node 1 is
    //    never started), verify membership, cross-CA rejection, exact pre-cut watermarks/samples,
    //    post-cut exclusion, and restored founding-majority metadata.
    let restored_nodes = start_restored(&nodes[1..=3], &bin, &restored_dir, &fresh_ca, &[]);
    assert_eq!(
        restored_nodes.iter().map(|n| n.id).collect::<Vec<_>>(),
        vec![2, 3, 4]
    );
    wait_for_ready_ingresses(&restored_nodes);
    let (restored_leader, _) = wait_for_topology(
        &restored_nodes,
        &[2, 3, 4],
        &[],
        &[2, 3, 4],
        &[1],
        false,
        "restored [2, 3, 4] fresh-CA convergence without node 1",
    );
    assert!(matches!(restored_leader, 2..=4));
    assert_relocated_disk_identities(&restored_nodes, false, node4_peer);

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
            node.dir.canonicalize().unwrap().to_str()
        );
        assert_eq!(st["raft"]["members"], json!([2, 3, 4]));
        assert_eq!(st["raft"]["learners"], json!([]));
        assert_eq!(st["raft"]["storage_nodes"], json!([2, 3, 4]));
        assert_eq!(st["raft"]["removed_nodes"], json!([1]));
    }

    let (restored_watermarks, restored_placement) = verify_rf2_watermarks(
        &restored_nodes,
        &min_seq_wave1,
        "restored [2, 3, 4] RF=2 watermarks at pre-cut boundary",
    );
    assert_eq!(restored_watermarks, pre_cut_watermarks);
    for (&tid, &seq) in &restored_watermarks {
        assert!(seq < post_cut_watermarks[&tid]);
        let (exp_p, exp_s, exp_epoch) = pre_cut_placement[&tid];
        let (got_p, got_s, got_epoch) = restored_placement[&tid];
        assert_eq!((got_p, got_s), (exp_p, exp_s));
        assert!(got_epoch >= exp_epoch);
    }

    for node in &restored_nodes {
        let got = assert_raw_export_parity(node, &pre_cut_expected, "restored-234-pre-cut-only");
        for (id, ts, _) in &wave3 {
            assert!(
                !got.contains_key(&(id.clone(), *ts)),
                "post-cut sample ({id}, {ts}) leaked into restored node {}",
                node.id
            );
        }
        assert_metadata_visible(node, &expected_pre_cut_meta, "restored-234-pre-cut");
        assert_post_cut_metadata_absent(node);
    }

    // 10. Confirm post-restore continuation writes (samples + new metadata) through restored voter
    //     node 4, advancing watermarks on all 8 tablets with zero Wave 3 leakage and node 1 still
    //     permanently stopped.
    let mut restored_expected = pre_cut_expected.clone();
    let wave4 = build_wave(&series_by_tablet, 3_225, 400.25);
    write_wave_with_metadata(
        find_node(&restored_nodes, 4),
        &wave4,
        Some((METRIC_POST_RESTORE, METRIC_POST_RESTORE_HELP, METRIC_UNIT)),
        &mut restored_expected,
        "wave-4 post-restore continuation writes and metadata via restored node 4",
    );
    let min_seq_wave4: BTreeMap<u64, u64> = restored_watermarks
        .iter()
        .map(|(&tid, &seq)| (tid, seq + 1))
        .collect();
    verify_rf2_watermarks(
        &restored_nodes,
        &min_seq_wave4,
        "restored [2, 3, 4] RF=2 watermarks after continuation writes",
    );

    let expected_post_restore_meta = [
        (METRIC, METRIC_HELP, METRIC_UNIT),
        (METRIC_POST_REMOVE, METRIC_POST_REMOVE_HELP, METRIC_UNIT),
        (METRIC_POST_RESTORE, METRIC_POST_RESTORE_HELP, METRIC_UNIT),
    ];
    for node in &restored_nodes {
        let got = assert_raw_export_parity(node, &restored_expected, "restored-234-after-wave4");
        for (id, ts, _) in &wave3 {
            assert!(
                !got.contains_key(&(id.clone(), *ts)),
                "source post-cut sample ({id}, {ts}) appeared on restored node {} after wave-4",
                node.id
            );
        }
        assert_metadata_visible(
            node,
            &expected_post_restore_meta,
            "restored-234-after-wave4",
        );
        assert_post_cut_metadata_absent(node);
    }
    assert!(
        nodes[0].child.is_none() && nodes[0].status().is_err(),
        "removed founding node 1 must never be restarted"
    );
}
