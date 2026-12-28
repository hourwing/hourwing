// SPDX-License-Identifier: Apache-2.0
//! v1.0 integration test (item 191): generation-scoped cleanup isolation when a V2 online
//! consistent backup `cut_id` is legally reused after the first generation has been verified
//! and cleaned up (`HOURWING-PLAN.md` §2.1, `docs/online-backup.md`).
//!
//! Coverage & scope boundaries:
//! - Distinct from B3 duplicate-`cut_id` collision while generation A's directory still exists
//!   (`v2_backup_b1_r1_metadata_b3_and_legacy_v1_rejection`) and from offline inventory checks.
//! - Uses one real three-process RF=2 loopback cluster inside this test's `tempfile::tempdir()`.
//! - Generation A completes the full V2 pipeline (`cut -> export-node -> assemble -> verify ->
//!   backup-inspect -> cleanup`) and confirms all three nodes removed `backups-v2/<cut_id>`,
//!   retaining A's independent receipt, `receipt_sha256` (`R_A`), bundle, and digest (`D_A`).
//! - After confirming new acknowledged writes (Wave 2) across all 8 RF=2 tablets, Generation B
//!   legally reuses the exact same `cut_id` into its own output directory, obtaining independent
//!   receipt, `R_B`, fresh `attempt`, fresh per-node `nonce`s, and strictly higher freeze
//!   generations.
//! - Retries Generation A's cleanup verbatim using A's unmodified original parameters (both the
//!   `online.py cleanup` CLI and the documented `POST /api/v1/cluster/backup/v2/cleanup` HTTP
//!   endpoint), proving that:
//!   1. The stale job fails closed and never reports having cleaned Generation B.
//!   2. The rejection is distinguished from a generic offline/transport 503 failure by verifying
//!      all three nodes are online/healthy and each node explicitly returns `refusing cleanup of
//!      .../backups-v2/<cut_id>: owner mismatch`.
//!   3. All three nodes' Generation B directories (`owner.json`, `complete.json`, `payload/`, and
//!      directory inode on Unix) remain byte-for-byte intact and `.trash` stays empty.
//!   4. Generation B still completes `export-node -> assemble -> verify -> backup-inspect ->
//!      cleanup` against its own receipt and digest (`R_B`, `D_B`), while Generation A's bundle
//!      remains valid and source data plus acknowledged writes (Waves 1–3) remain intact.
//! - Item 266 reuses both generations to reject an A receipt on B's live snapshot, an A export
//!   in B's assembly, and an A receipt with B's verified bundle before the CLI sends cleanup.
//! - Local three-process loopback functional regression only; does NOT copy a long restore flow
//!   and makes no multi-host claim.

use super::*;

#[path = "cleanup_generation/cross_generation.rs"]
mod cross_generation;

const ROUTE_KEY: &str = "cleanup:gen";
const ROUTE: &str = "/r/cleanup:gen";
const METRIC: &str = "cleanup_gen_probe";
const TABLET_COUNT: usize = 8;
const SHARED_CUT_ID: &str = "v2-reused-cut-gen-191";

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

fn wait_for_three_node_convergence(nodes: &[Node], label: &str) -> (u64, Value) {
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
        let id = format!("g-{i}");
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
        "raw export parity mismatch on node {} ({stage})",
        node.id
    );
}

fn assert_all_nodes_online_healthy(nodes: &[Node], stage: &str) {
    for node in nodes {
        let (h_code, h_body) = node
            .http("GET", "/-/healthy", &[])
            .unwrap_or_else(|e| panic!("node {} /-/healthy failed ({stage}): {e}", node.id));
        assert_eq!(h_code, 200, "node {} /-/healthy ({stage})", node.id);
        assert_eq!(h_body, b"OK", "node {} /-/healthy body ({stage})", node.id);
        let (r_code, r_body) = node
            .http("GET", "/-/ready", &[])
            .unwrap_or_else(|e| panic!("node {} /-/ready failed ({stage}): {e}", node.id));
        assert_eq!(r_code, 200, "node {} /-/ready ({stage})", node.id);
        assert_eq!(r_body, b"OK", "node {} /-/ready body ({stage})", node.id);
    }
    let st = nodes[0]
        .status()
        .unwrap_or_else(|e| panic!("node 1 STATUS failed ({stage}): {e}"));
    let leader_id = st["raft"]["leader"]
        .as_u64()
        .unwrap_or_else(|| panic!("missing leader in node 1 STATUS ({stage}): {st}"));
    let leader_idx = usize::try_from(leader_id - 1).unwrap();
    let view = cluster_status(&nodes[leader_idx])
        .unwrap_or_else(|e| panic!("cluster_status failed ({stage}): {e}"));
    let entries = view["nodes"].as_array().expect("cluster status nodes");
    assert_eq!(entries.len(), 3, "cluster status nodes ({stage}): {view}");
    for entry in entries {
        assert_eq!(
            entry["reachable"], true,
            "node unreachable ({stage}): {entry}"
        );
        assert_eq!(entry["healthy"], true, "node unhealthy ({stage}): {entry}");
        assert_eq!(entry["poisoned"], false, "node poisoned ({stage}): {entry}");
    }
}

fn assert_trash_empty(node: &Node, stage: &str) {
    let trash = node.dir.join("disk/backups-v2/.trash");
    if trash.exists() {
        let leftover: Vec<_> = fs::read_dir(&trash)
            .unwrap_or_else(|e| panic!("read_dir {}: {e}", trash.display()))
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert!(
            leftover.is_empty(),
            "node {} must not leave entries in backups-v2/.trash ({stage}): {leftover:?}",
            node.id
        );
    }
}

#[cfg(unix)]
fn path_inode(path: &Path) -> u64 {
    use std::os::unix::fs::MetadataExt;
    fs::symlink_metadata(path).unwrap().ino()
}

#[cfg(not(unix))]
fn path_inode(_path: &Path) -> u64 {
    0
}

fn snapshot_tree_bytes(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    fn walk(base: &Path, current: &Path, out: &mut BTreeMap<PathBuf, Vec<u8>>) {
        let mut entries: Vec<_> = fs::read_dir(current)
            .unwrap_or_else(|e| panic!("read_dir {}: {e}", current.display()))
            .map(|res| res.expect("dir entry"))
            .collect();
        entries.sort_by_key(|e| e.file_name());
        for entry in entries {
            let path = entry.path();
            let meta = fs::symlink_metadata(&path)
                .unwrap_or_else(|e| panic!("symlink_metadata {}: {e}", path.display()));
            assert!(
                !meta.file_type().is_symlink(),
                "unexpected symlink inside snapshot payload: {}",
                path.display()
            );
            if meta.file_type().is_dir() {
                walk(base, &path, out);
            } else {
                assert!(
                    meta.file_type().is_file(),
                    "unexpected non-regular file inside snapshot payload: {}",
                    path.display()
                );
                let rel = path.strip_prefix(base).unwrap().to_path_buf();
                let bytes =
                    fs::read(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
                assert!(
                    out.insert(rel, bytes).is_none(),
                    "duplicate payload entry {}",
                    path.display()
                );
            }
        }
    }
    let meta = fs::symlink_metadata(root)
        .unwrap_or_else(|e| panic!("symlink_metadata {}: {e}", root.display()));
    assert!(
        !meta.file_type().is_symlink() && meta.file_type().is_dir(),
        "expected real payload directory at {}",
        root.display()
    );
    let mut out = BTreeMap::new();
    walk(root, root, &mut out);
    assert!(
        !out.is_empty(),
        "expected non-empty snapshot payload under {}",
        root.display()
    );
    out
}

struct NodeSnapshotState {
    dir_inode: u64,
    owner_bytes: Vec<u8>,
    complete_bytes: Vec<u8>,
    payload_files: BTreeMap<PathBuf, Vec<u8>>,
}

fn capture_node_snapshot_state(node: &Node, cut_id: &str) -> NodeSnapshotState {
    let snap_dir = node.dir.join("disk/backups-v2").join(cut_id);
    let snap_meta = fs::symlink_metadata(&snap_dir).unwrap_or_else(|e| {
        panic!(
            "missing snapshot dir {} on node {}: {e}",
            snap_dir.display(),
            node.id
        )
    });
    assert!(
        !snap_meta.file_type().is_symlink() && snap_meta.file_type().is_dir(),
        "snapshot dir {} on node {} must be a real directory",
        snap_dir.display(),
        node.id
    );
    let owner_bytes = fs::read(snap_dir.join("owner.json"))
        .unwrap_or_else(|e| panic!("read owner.json on node {}: {e}", node.id));
    let complete_bytes = fs::read(snap_dir.join("complete.json"))
        .unwrap_or_else(|e| panic!("read complete.json on node {}: {e}", node.id));
    let payload_files = snapshot_tree_bytes(&snap_dir.join("payload"));
    NodeSnapshotState {
        dir_inode: path_inode(&snap_dir),
        owner_bytes,
        complete_bytes,
        payload_files,
    }
}

fn assert_node_snapshot_unchanged(
    node_id: u64,
    before: &NodeSnapshotState,
    after: &NodeSnapshotState,
    stage: &str,
) {
    assert_eq!(
        after.dir_inode, before.dir_inode,
        "node {node_id} snapshot directory inode changed during {stage}"
    );
    assert_eq!(
        after.owner_bytes, before.owner_bytes,
        "node {node_id} owner.json changed during {stage}"
    );
    assert_eq!(
        after.complete_bytes, before.complete_bytes,
        "node {node_id} complete.json changed during {stage}"
    );
    assert_eq!(
        after.payload_files.len(),
        before.payload_files.len(),
        "node {node_id} payload file count changed during {stage}"
    );
    for (rel, expected_bytes) in &before.payload_files {
        let actual_bytes = after.payload_files.get(rel).unwrap_or_else(|| {
            panic!(
                "node {node_id} missing payload file {} after {stage}",
                rel.display()
            )
        });
        assert_eq!(
            actual_bytes,
            expected_bytes,
            "node {node_id} payload file {} altered during {stage}",
            rel.display()
        );
    }
}

struct ReceiptSummary {
    raw_bytes: Vec<u8>,
    json: Value,
    attempt: String,
    cut_point_sha256: String,
    nonces: BTreeMap<u64, String>,
    generations: BTreeMap<u64, u64>,
    complete_sha256: BTreeMap<u64, String>,
}

fn load_receipt_summary(path: &Path, expected_cut_id: &str) -> ReceiptSummary {
    let raw_bytes =
        fs::read(path).unwrap_or_else(|e| panic!("read receipt {}: {e}", path.display()));
    let json: Value = serde_json::from_slice(&raw_bytes)
        .unwrap_or_else(|e| panic!("parse receipt {}: {e}", path.display()));
    assert_eq!(json["format"], "hourwing-online-v2", "{json}");
    assert_eq!(json["cut_id"], expected_cut_id, "{json}");
    assert_eq!(json["rf"], 2, "{json}");
    assert_eq!(json["check_passed"], true, "{json}");
    assert_eq!(json["cut_point"]["active_node_ids"], json!([1, 2, 3]));
    let attempt = json["attempt"]
        .as_str()
        .expect("receipt attempt")
        .to_owned();
    assert!(
        attempt.len() >= 16 && attempt.len() <= 64,
        "invalid receipt attempt: {attempt}"
    );
    let cut_point_sha256 = json["cut_point_sha256"]
        .as_str()
        .expect("receipt cut_point_sha256")
        .to_owned();
    assert_eq!(cut_point_sha256.len(), 64, "{cut_point_sha256}");

    let nodes = json["nodes"].as_array().expect("receipt nodes");
    assert_eq!(nodes.len(), 3, "{json}");
    let mut nonces = BTreeMap::new();
    let mut generations = BTreeMap::new();
    let mut complete_sha256 = BTreeMap::new();
    for entry in nodes {
        let nid = entry["node_id"].as_u64().expect("receipt node_id");
        assert_eq!(entry["cut_point_sha256"], json["cut_point_sha256"]);
        assert_eq!(entry["owner"]["node_id"].as_u64(), Some(nid));
        let nonce = entry["owner"]["nonce"]
            .as_str()
            .expect("owner nonce")
            .to_owned();
        assert!(
            nonce.len() >= 16 && nonce.len() <= 64,
            "invalid owner nonce for node-{nid}: {nonce}"
        );
        let generation = entry["generation"].as_u64().expect("node generation");
        assert!(
            generation >= 1,
            "invalid generation for node-{nid}: {generation}"
        );
        let csha = entry["complete_sha256"]
            .as_str()
            .expect("node complete_sha256")
            .to_owned();
        assert_eq!(csha.len(), 64, "invalid complete_sha256 for node-{nid}");
        assert!(entry["files"].as_u64().unwrap_or(0) > 0, "{entry}");
        assert!(entry["bytes"].as_u64().unwrap_or(0) > 0, "{entry}");
        assert!(nonces.insert(nid, nonce).is_none());
        assert!(generations.insert(nid, generation).is_none());
        assert!(complete_sha256.insert(nid, csha).is_none());
    }
    assert_eq!(
        nonces.keys().copied().collect::<BTreeSet<_>>(),
        BTreeSet::from([1u64, 2, 3])
    );
    ReceiptSummary {
        raw_bytes,
        json,
        attempt,
        cut_point_sha256,
        nonces,
        generations,
        complete_sha256,
    }
}

fn assert_owner_matches_receipt(
    owner_bytes: &[u8],
    cut_id: &str,
    attempt: &str,
    node_id: u64,
    nonce: &str,
    label: &str,
) {
    let owner: Value = serde_json::from_slice(owner_bytes)
        .unwrap_or_else(|e| panic!("parse owner.json ({label}) on node {node_id}: {e}"));
    assert_eq!(owner["format"], "hourwing-online-v2-owner", "{label}");
    assert_eq!(owner["cut_id"], cut_id, "{label}");
    assert_eq!(owner["attempt"], attempt, "{label}");
    assert_eq!(owner["node_id"], node_id, "{label}");
    assert_eq!(owner["nonce"], nonce, "{label}");
}

fn inspect_bundle_watermarks(
    bin: &Path,
    bundle: &Path,
    nodes: &[Node],
    receipt: &Value,
    expected_watermarks: &BTreeMap<u64, u64>,
    label: &str,
) {
    let mut inspected_primaries = 0usize;
    let mut inspected_secondaries = 0usize;
    for node in nodes {
        let mut inspect = Command::new(bin);
        inspect
            .args(["backup-inspect", "--node-dir"])
            .arg(bundle.join(format!("data/node-{}", node.id)));
        let report: Value = serde_json::from_str(&checked_output(&mut inspect)).unwrap();
        assert_eq!(
            report["format"], "hourwing-backup-inspect-v2",
            "{label} node {}",
            node.id
        );
        assert_eq!(report["node_id"], node.id, "{label}");
        assert_eq!(report["cut_point"], receipt["cut_point"], "{label}");
        assert_eq!(
            report["cut_point_sha256"], receipt["cut_point_sha256"],
            "{label}"
        );
        assert_eq!(
            report["expected_tablets_sha256"], receipt["expected_tablets_sha256"],
            "{label}"
        );
        for t in report["actual_tablets"].as_array().expect("actual_tablets") {
            let role = t["role"].as_str().expect("tablet role");
            if role == "primary" || role == "secondary" {
                let tid = t["tablet_id"].as_u64().expect("tablet_id");
                let durable = t["durable_seq"].as_u64().expect("durable_seq");
                let committed = t["committed_seq"].as_u64().expect("committed_seq");
                assert_eq!(
                    durable, committed,
                    "{label} node {} tablet {tid}: {t}",
                    node.id
                );
                assert_eq!(
                    committed, expected_watermarks[&tid],
                    "{label} node {} tablet {tid} watermark mismatch",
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
    assert_eq!(inspected_primaries, TABLET_COUNT, "{label}");
    assert_eq!(inspected_secondaries, TABLET_COUNT, "{label}");
}

#[test]
fn v2_backup_stale_cleanup_retry_preserves_reused_cut_id_generation() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let gen_a_dir = root.join("gen-a");
    let gen_b_dir = root.join("gen-b");
    let evidence_dir = root.join("evidence");
    fs::create_dir(&gen_a_dir).unwrap();
    fs::create_dir(&gen_b_dir).unwrap();
    fs::create_dir(&evidence_dir).unwrap();

    // 1. Start a real three-process RF=2 loopback cluster, register the route key, and confirm
    //    Wave 1 writes across all 8 tablets with RF=2 watermarks and raw export parity.
    let (mut nodes, _tls, config) = prepare_storage_cluster_named(
        root,
        json!({
            "cluster": "v2-cleanup-generation",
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
        wait_for_three_node_convergence(&nodes, "initial 3-node source convergence");
    let initial_leader_idx = (initial_leader_id - 1) as usize;

    eventually("register cleanup:gen RouteKey", || {
        match push(&nodes[initial_leader_idx], ROUTE, &[]) {
            Ok((204, _)) => Some(()),
            _ => None,
        }
    });
    let (_, baseline_status) = wait_for_three_node_convergence(
        &nodes,
        "3-node convergence after cleanup:gen route registration",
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
    let wave1 = build_wave(&series_by_tablet, 1_125, 100.25);
    write_wave_eventually(
        &nodes[initial_leader_idx],
        &wave1,
        &mut expected,
        "wave-1 pre-generation-A writes across all 8 tablets",
    );
    let min_seq_wave1: BTreeMap<u64, u64> =
        series_by_tablet.keys().map(|&tid| (tid, 1u64)).collect();
    let wave1_watermarks = verify_rf2_watermarks(
        &nodes,
        &min_seq_wave1,
        "RF=2 watermarks after wave-1 writes",
    );
    let (pre_a_leader_id, _) =
        wait_for_three_node_convergence(&nodes, "settled 3-node state before generation A");
    wait_for_dual_coverage(
        &nodes[(pre_a_leader_id - 1) as usize],
        "RF=2 dual coverage before generation A",
    );
    for node in &nodes {
        assert_raw_export_parity(node, &expected, "before-gen-a");
    }

    // 2. Generation A: run the full normal V2 workflow (`cut -> export-node -> assemble -> verify
    //    -> backup-inspect -> cleanup`) for `SHARED_CUT_ID`, keeping A's independent receipt,
    //    R_A, bundle, and D_A in `gen-a/`, and confirm all 3 nodes removed `backups-v2/<cut_id>`.
    let cut_a = ExportedCut::take(&gen_a_dir, &nodes, SHARED_CUT_ID);
    let summary_a = load_receipt_summary(&cut_a.receipt, SHARED_CUT_ID);
    for node in &nodes {
        let snap_dir = node.dir.join("disk/backups-v2").join(SHARED_CUT_ID);
        let owner_bytes = fs::read(snap_dir.join("owner.json")).unwrap();
        assert_owner_matches_receipt(
            &owner_bytes,
            SHARED_CUT_ID,
            &summary_a.attempt,
            node.id,
            &summary_a.nonces[&node.id],
            "gen-a-before-cleanup",
        );
        assert!(
            snap_dir.join("complete.json").is_file(),
            "node {} missing generation A complete.json before cleanup",
            node.id
        );
    }

    let bundle_a = gen_a_dir.join("bundle");
    let bundle_a_sha256 = backup_digest(&mut cut_a.assemble(&config, &bin, &bundle_a), "sha256=");
    assert!(
        !bundle_a.join("data/tls").exists(),
        "generation A V2 bundle must never contain source TLS private keys"
    );
    let verified_a_sha256 = backup_digest(
        online_command("verify")
            .arg("--backup")
            .arg(&bundle_a)
            .args(["--sha256", &bundle_a_sha256, "--hourwing-bin"])
            .arg(&bin),
        "sha256=",
    );
    assert_eq!(verified_a_sha256, bundle_a_sha256);
    let plan: Value = serde_json::from_str(&checked_output(
        online_command("restore-plan")
            .arg("--backup")
            .arg(&bundle_a)
            .args(["--sha256", &bundle_a_sha256, "--hourwing-bin"])
            .arg(&bin),
    ))
    .unwrap();
    assert_eq!(plan["sha256"], bundle_a_sha256);
    assert_eq!(plan["founding_node_ids"], json!([1, 2, 3]));
    assert_eq!(plan["active_node_ids"], json!([1, 2, 3]));
    assert_eq!(plan["selected_node_ids"], json!([1, 2, 3]));
    assert_eq!(plan["removed_node_ids"], json!([]));
    let payload = &plan["payload_bytes_by_node"];
    assert_eq!(payload.as_object().unwrap().len(), 3);
    let mut total_bytes = 0u64;
    for entry in summary_a.json["nodes"].as_array().unwrap() {
        let id = entry["node_id"].as_u64().unwrap();
        assert_eq!(payload[id.to_string()], entry["bytes"]);
        total_bytes += entry["bytes"].as_u64().unwrap();
    }
    assert_eq!(plan["selected_payload_bytes"], total_bytes);
    eprintln!(
        "restore-plan active={} payload_bytes_by_node={payload} selected_payload_bytes={total_bytes}",
        plan["active_node_ids"]
    );
    inspect_bundle_watermarks(
        &bin,
        &bundle_a,
        &nodes,
        &summary_a.json,
        &wave1_watermarks,
        "gen-a-bundle",
    );

    let cleanup_a_stdout = checked_output(&mut cut_a.cleanup(&bin, &bundle_a, &bundle_a_sha256));
    assert!(
        cleanup_a_stdout.contains("cleanup OK")
            && cleanup_a_stdout.contains(&format!("cut={SHARED_CUT_ID}"))
            && cleanup_a_stdout.contains(&format!("attempt={}", summary_a.attempt))
            && cleanup_a_stdout.contains("nodes=3"),
        "unexpected generation A cleanup output: {cleanup_a_stdout}"
    );
    for node in &nodes {
        let snap_dir = node.dir.join("disk/backups-v2").join(SHARED_CUT_ID);
        assert!(
            !snap_dir.exists(),
            "generation A snapshot dir {} must be absent on node {} after normal cleanup",
            snap_dir.display(),
            node.id
        );
        assert_trash_empty(node, "after-gen-a-cleanup");
    }

    // 3. Confirm a fresh batch of acknowledged writes (Wave 2) across all 8 tablets after
    //    generation A cleanup, proving RF=2 watermarks strictly advance on every tablet.
    let wave2 = build_wave(&series_by_tablet, 2_375, 200.50);
    write_wave_eventually(
        &nodes[(pre_a_leader_id as usize) % 3],
        &wave2,
        &mut expected,
        "wave-2 writes after generation A cleanup across all 8 tablets",
    );
    let min_seq_wave2: BTreeMap<u64, u64> = wave1_watermarks
        .iter()
        .map(|(&tid, &seq)| (tid, seq + 1))
        .collect();
    let wave2_watermarks = verify_rf2_watermarks(
        &nodes,
        &min_seq_wave2,
        "RF=2 watermarks after wave-2 writes",
    );
    for (&tid, &seq) in &wave2_watermarks {
        assert!(
            seq > wave1_watermarks[&tid],
            "tablet {tid} watermark must strictly advance between generation A and B"
        );
    }
    let (pre_b_leader_id, _) =
        wait_for_three_node_convergence(&nodes, "settled 3-node state before generation B");
    wait_for_dual_coverage(
        &nodes[(pre_b_leader_id - 1) as usize],
        "RF=2 dual coverage before generation B",
    );
    for node in &nodes {
        assert_raw_export_parity(node, &expected, "before-gen-b");
        assert!(
            !node
                .dir
                .join("disk/backups-v2")
                .join(SHARED_CUT_ID)
                .exists(),
            "node {} must still have no snapshot dir before generation B cut",
            node.id
        );
    }

    // 4. Generation B: legally reuse the exact same `SHARED_CUT_ID` into `gen-b/` via the real
    //    product `online.py cut` entrypoint, obtaining independent receipt + R_B. Keep B's live
    //    per-node snapshots unexported until AFTER retrying A's cleanup so we prove B remains
    //    fully intact and exportable from disk.
    let gen_b_url = format!("http://{}", nodes[0].external);
    let receipt_b_path = gen_b_dir.join("cut.json");
    let receipt_b_sha256 = backup_digest(
        online_command("cut")
            .args(["--url", &gen_b_url, "--cut-id", SHARED_CUT_ID, "--receipt"])
            .arg(&receipt_b_path),
        "receipt_sha256=",
    );
    let summary_b = load_receipt_summary(&receipt_b_path, SHARED_CUT_ID);

    assert_ne!(
        receipt_b_sha256, cut_a.receipt_sha256,
        "generation B must have an independent receipt_sha256 distinct from generation A"
    );
    assert_ne!(
        summary_b.attempt, summary_a.attempt,
        "generation B must allocate a fresh attempt token"
    );
    assert_ne!(
        summary_b.cut_point_sha256, summary_a.cut_point_sha256,
        "generation B cut_point_sha256 must differ from generation A"
    );
    for nid in 1..=3u64 {
        assert_ne!(
            summary_b.nonces[&nid], summary_a.nonces[&nid],
            "node-{nid} must receive a fresh owner nonce in generation B"
        );
        assert!(
            summary_b.generations[&nid] > summary_a.generations[&nid],
            "node-{nid} freeze generation must strictly increase: A={} B={}",
            summary_a.generations[&nid],
            summary_b.generations[&nid]
        );
        assert_ne!(
            summary_b.complete_sha256[&nid], summary_a.complete_sha256[&nid],
            "node-{nid} complete_sha256 must differ between generation A and B"
        );
    }

    let mut b_snapshots_before_retry = BTreeMap::new();
    for node in &nodes {
        let state = capture_node_snapshot_state(node, SHARED_CUT_ID);
        assert_owner_matches_receipt(
            &state.owner_bytes,
            SHARED_CUT_ID,
            &summary_b.attempt,
            node.id,
            &summary_b.nonces[&node.id],
            "gen-b-before-stale-retry",
        );
        assert_trash_empty(node, "gen-b-before-stale-retry");
        b_snapshots_before_retry.insert(node.id, state);
    }

    // 5. Retry Generation A's cleanup using A's exact original parameters (no directory edits,
    //    no receipt or request field mutation) while all three nodes are online and holding B's
    //    same-named snapshots.
    assert_all_nodes_online_healthy(&nodes, "before-stale-cleanup-retry");

    // 5a. CLI retry via `online.py cleanup` with A's original receipt, R_A, bundle A, and D_A.
    let cli_retry_out = cut_a
        .cleanup(&bin, &bundle_a, &bundle_a_sha256)
        .output()
        .expect("run stale generation A online.py cleanup retry");
    let cli_retry_stdout = String::from_utf8_lossy(&cli_retry_out.stdout);
    let cli_retry_stderr = String::from_utf8_lossy(&cli_retry_out.stderr);
    fs::write(
        evidence_dir.join("stale-cleanup-a-cli.log"),
        format!(
            "url={}\ncut_id={SHARED_CUT_ID}\nattempt_a={}\nattempt_b={}\nstatus={:?}\nstdout={cli_retry_stdout}\nstderr={cli_retry_stderr}\n",
            cut_a.url,
            summary_a.attempt,
            summary_b.attempt,
            cli_retry_out.status.code()
        ),
    )
    .unwrap();
    assert!(
        !cli_retry_out.status.success(),
        "stale generation A cleanup CLI retry must fail closed when generation B owns {SHARED_CUT_ID}: stdout={cli_retry_stdout} stderr={cli_retry_stderr}"
    );
    assert!(
        cli_retry_stdout.trim().is_empty() && !cli_retry_stdout.contains("cleanup OK"),
        "stale generation A cleanup must never report cleaning generation B: stdout={cli_retry_stdout}"
    );
    assert!(
        cli_retry_stderr.contains("HTTP 503 from /api/v1/cluster/backup/v2/cleanup"),
        "expected cluster HTTP 503 rejection from stale cleanup CLI retry (not local error or transport disconnect), got stderr={cli_retry_stderr}"
    );
    assert!(
        !cli_retry_stderr.contains("cannot reach")
            && !cli_retry_stderr.contains("timed out")
            && !cli_retry_stderr.contains("differs from"),
        "stale cleanup CLI retry must not be a transport/offline or local digest error: stderr={cli_retry_stderr}"
    );

    for node in &nodes {
        let after_cli = capture_node_snapshot_state(node, SHARED_CUT_ID);
        assert_node_snapshot_unchanged(
            node.id,
            &b_snapshots_before_retry[&node.id],
            &after_cli,
            "after-stale-cli-cleanup-retry",
        );
        assert_trash_empty(node, "after-stale-cli-cleanup-retry");
    }

    // 5b. Verify the structured server response for A's exact verbatim cleanup request on
    //     `POST /api/v1/cluster/backup/v2/cleanup` to distinguish a real per-node generation
    //     owner mismatch from a generic offline/unreachable 503 failure.
    let owners_a: Vec<Value> = summary_a.json["nodes"]
        .as_array()
        .expect("receipt A nodes")
        .iter()
        .map(|entry| entry["owner"].clone())
        .collect();
    let cleanup_a_http_payload = serde_json::to_vec(&json!({
        "cut_id": summary_a.json["cut_id"],
        "attempt": summary_a.json["attempt"],
        "nodes": owners_a,
    }))
    .unwrap();
    let (retry_http_code, retry_http_body) = post_json_backup(
        nodes[0].external,
        "/api/v1/cluster/backup/v2/cleanup",
        &cleanup_a_http_payload,
    )
    .expect("stale generation A HTTP cleanup retry must return a framed HTTP response");
    fs::write(
        evidence_dir.join("stale-cleanup-a-http.json"),
        &retry_http_body,
    )
    .unwrap();
    let retry_http_text = String::from_utf8_lossy(&retry_http_body);
    let retry_http_json: Value = serde_json::from_slice(&retry_http_body).unwrap_or_else(|e| {
        panic!(
            "stale cleanup HTTP rejection must be valid JSON (HTTP {retry_http_code}): {e}; body={retry_http_text}"
        )
    });
    assert_eq!(
        retry_http_code, 503,
        "stale generation A cleanup must be rejected with HTTP 503: {retry_http_json}"
    );
    assert_eq!(retry_http_json["status"], "error", "{retry_http_json}");
    assert_eq!(
        retry_http_json["errorType"], "unavailable",
        "{retry_http_json}"
    );
    assert!(
        retry_http_json["data"].is_null(),
        "rejected stale cleanup must not return a cleaned nodes payload: {retry_http_json}"
    );
    let retry_error_msg = retry_http_json["error"]
        .as_str()
        .expect("structured error message in stale cleanup rejection");
    let failed_json_str = retry_error_msg
        .strip_prefix("backup V2 cleanup failed on 3 node(s): ")
        .unwrap_or_else(|| {
            panic!("expected per-node 3-node cleanup failure payload, got: {retry_error_msg}")
        });
    let failed_nodes: Vec<Value> = serde_json::from_str(failed_json_str).unwrap_or_else(|e| {
        panic!("parse per-node cleanup failure array: {e}; raw={failed_json_str}")
    });
    assert_eq!(
        failed_nodes.len(),
        3,
        "all 3 nodes must explicitly reject stale generation A cleanup: {failed_nodes:?}"
    );
    let expected_rel_snap = format!("backups-v2/{SHARED_CUT_ID}");
    let mut rejected_node_ids = BTreeSet::new();
    for entry in &failed_nodes {
        let nid = entry["node_id"].as_u64().expect("failed entry node_id");
        let node_err = entry["error"].as_str().expect("failed entry error");
        assert!(
            rejected_node_ids.insert(nid),
            "duplicate failed node_id {nid} in stale cleanup rejection: {failed_nodes:?}"
        );
        assert!(
            node_err.contains("refusing cleanup of")
                && node_err.contains(&expected_rel_snap)
                && node_err.contains(": owner mismatch"),
            "node-{nid} stale cleanup rejection must report explicit owner mismatch for {expected_rel_snap}, got: {node_err}"
        );
        let lower = node_err.to_ascii_lowercase();
        assert!(
            !lower.contains("unreachable")
                && !lower.contains("connection refused")
                && !lower.contains("timed out")
                && !lower.contains("broken pipe")
                && !lower.contains("unexpected eof")
                && !lower.contains("raft leader unavailable")
                && !lower.contains("not found"),
            "node-{nid} rejection must not be an offline/transport error: {node_err}"
        );
    }
    assert_eq!(
        rejected_node_ids,
        BTreeSet::from([1u64, 2, 3]),
        "every active node must reject stale generation A cleanup"
    );

    assert_all_nodes_online_healthy(&nodes, "after-stale-cleanup-retry");
    for node in &nodes {
        let after_http = capture_node_snapshot_state(node, SHARED_CUT_ID);
        assert_node_snapshot_unchanged(
            node.id,
            &b_snapshots_before_retry[&node.id],
            &after_http,
            "after-stale-http-cleanup-retry",
        );
        assert_trash_empty(node, "after-stale-http-cleanup-retry");
    }
    assert_eq!(
        fs::read(&cut_a.receipt).unwrap(),
        summary_a.raw_bytes,
        "generation A receipt must remain unmodified"
    );
    assert_eq!(
        fs::read(&receipt_b_path).unwrap(),
        summary_b.raw_bytes,
        "generation B receipt must remain unmodified"
    );

    // Each cross-generation refusal must preserve B as it was before even the stale A retries.
    let assert_b_intact = |stage: &str| {
        for node in &nodes {
            assert_node_snapshot_unchanged(
                node.id,
                &b_snapshots_before_retry[&node.id],
                &capture_node_snapshot_state(node, SHARED_CUT_ID),
                stage,
            );
            assert_trash_empty(node, stage);
        }
        assert_eq!(
            fs::read(&cut_a.receipt).unwrap(),
            summary_a.raw_bytes,
            "{stage}"
        );
        assert_eq!(
            fs::read(&receipt_b_path).unwrap(),
            summary_b.raw_bytes,
            "{stage}"
        );
    };

    // 6. Export all three Generation B snapshots from disk using B's own receipt & R_B, assemble
    //    into `gen-b/bundle`, verify both B (D_B) and A (D_A), run `hourwing backup-inspect` on B
    //    proving Wave 1 + Wave 2 watermarks, and complete B's normal cleanup.
    let mut cut_b = ExportedCut {
        url: gen_b_url,
        receipt: receipt_b_path.clone(),
        receipt_sha256: receipt_b_sha256.clone(),
        exports: Vec::new(),
    };
    let mixed_node_id = nodes.last().unwrap().id;
    for node in &nodes {
        let export_dir = gen_b_dir.join(format!("export-{}", node.id));
        let export = |cut: &ExportedCut| {
            let mut cmd = cut.command("export-node");
            cmd.arg("--node")
                .arg(node.id.to_string())
                .arg("--snapshot")
                .arg(node.dir.join("disk/backups-v2").join(SHARED_CUT_ID))
                .arg("--out")
                .arg(&export_dir);
            cmd
        };
        if node.id == mixed_node_id {
            // Only the receipt and its matching R change between these two invocations.
            cross_generation::reject_wrong_owner(&mut export(&cut_a), node.id, &export_dir);
            assert_b_intact("export B with A receipt");
        }
        let export_stdout = checked_output(&mut export(&cut_b));
        assert!(
            export_stdout.contains("export-node OK")
                && export_stdout.contains(&format!("node={}", node.id))
                && export_stdout.contains(&format!("cut={SHARED_CUT_ID}"))
                && export_stdout.contains(&format!(
                    "complete_sha256={}",
                    summary_b.complete_sha256[&node.id]
                )),
            "unexpected generation B export-node output for node {}: {export_stdout}",
            node.id
        );
        cut_b.exports.push((node.id, export_dir));
    }

    let bundle_b = gen_b_dir.join("bundle");
    let mixed = cross_generation::with_one_old_export(&cut_b, &cut_a, mixed_node_id);
    cross_generation::reject_wrong_owner(
        &mut mixed.assemble(&config, &bin, &bundle_b),
        mixed_node_id,
        &bundle_b,
    );
    assert_b_intact("assemble B with one A export");
    let bundle_b_sha256 = backup_digest(&mut cut_b.assemble(&config, &bin, &bundle_b), "sha256=");
    assert_ne!(
        bundle_b_sha256, bundle_a_sha256,
        "generation B bundle digest D_B must differ from generation A digest D_A"
    );
    assert!(
        !bundle_b.join("data/tls").exists(),
        "generation B V2 bundle must never contain source TLS private keys"
    );

    // Keep D_B correct for the bundle and compare its embedded B receipt with A's original.
    assert_eq!(
        fs::read(bundle_b.join("data/cut-receipt.json")).unwrap(),
        summary_b.raw_bytes
    );
    cross_generation::reject_cleanup(
        &cut_a.cleanup(&bin, &bundle_b, &bundle_b_sha256),
        &evidence_dir,
    );
    assert_b_intact("cleanup B bundle with A receipt");

    let verified_b_sha256 = backup_digest(
        online_command("verify")
            .arg("--backup")
            .arg(&bundle_b)
            .args(["--sha256", &bundle_b_sha256, "--hourwing-bin"])
            .arg(&bin),
        "sha256=",
    );
    assert_eq!(verified_b_sha256, bundle_b_sha256);

    let re_verified_a_sha256 = backup_digest(
        online_command("verify")
            .arg("--backup")
            .arg(&bundle_a)
            .args(["--sha256", &bundle_a_sha256, "--hourwing-bin"])
            .arg(&bin),
        "sha256=",
    );
    assert_eq!(re_verified_a_sha256, bundle_a_sha256);

    inspect_bundle_watermarks(
        &bin,
        &bundle_b,
        &nodes,
        &summary_b.json,
        &wave2_watermarks,
        "gen-b-bundle",
    );

    let cleanup_b_stdout = cross_generation::cleanup_with_request(
        &cut_b.cleanup(&bin, &bundle_b, &bundle_b_sha256),
        &cut_b.url,
        &evidence_dir,
    );
    assert!(
        cleanup_b_stdout.contains("cleanup OK")
            && cleanup_b_stdout.contains(&format!("cut={SHARED_CUT_ID}"))
            && cleanup_b_stdout.contains(&format!("attempt={}", summary_b.attempt))
            && cleanup_b_stdout.contains("nodes=3"),
        "unexpected generation B cleanup output: {cleanup_b_stdout}"
    );
    for node in &nodes {
        let snap_dir = node.dir.join("disk/backups-v2").join(SHARED_CUT_ID);
        assert!(
            !snap_dir.exists(),
            "generation B snapshot dir {} must be removed on node {} after B's own cleanup",
            snap_dir.display(),
            node.id
        );
        assert_trash_empty(node, "after-gen-b-cleanup");
    }

    // 7. Confirm source cluster health, full Wave 1 + Wave 2 readback parity, and continued
    //    acknowledged writes (Wave 3) across all 8 RF=2 tablets without running a restore flow.
    let (post_b_leader_id, _) =
        wait_for_three_node_convergence(&nodes, "3-node convergence after generation B cleanup");
    wait_for_dual_coverage(
        &nodes[(post_b_leader_id - 1) as usize],
        "RF=2 dual coverage after generation B cleanup",
    );
    for node in &nodes {
        assert_raw_export_parity(node, &expected, "after-gen-b-cleanup");
    }

    let wave3 = build_wave(&series_by_tablet, 4_625, 300.75);
    write_wave_eventually(
        &nodes[((post_b_leader_id as usize) + 1) % 3],
        &wave3,
        &mut expected,
        "wave-3 writes after generation B cleanup across all 8 tablets",
    );
    let min_seq_wave3: BTreeMap<u64, u64> = wave2_watermarks
        .iter()
        .map(|(&tid, &seq)| (tid, seq + 1))
        .collect();
    let wave3_watermarks = verify_rf2_watermarks(
        &nodes,
        &min_seq_wave3,
        "RF=2 watermarks after wave-3 writes",
    );
    for node in &nodes {
        assert_raw_export_parity(node, &expected, "after-wave3");
    }
    assert_eq!(fs::read(&cut_a.receipt).unwrap(), summary_a.raw_bytes);
    assert_eq!(fs::read(&receipt_b_path).unwrap(), summary_b.raw_bytes);

    eprintln!(
        "v2 stale cleanup retry generation isolation verified (local 3-process loopback, no restore flow): cut_id={SHARED_CUT_ID} attempt_a={} attempt_b={} r_a={} r_b={} d_a={bundle_a_sha256} d_b={bundle_b_sha256} wave1={wave1_watermarks:?} wave2={wave2_watermarks:?} wave3={wave3_watermarks:?}",
        summary_a.attempt, summary_b.attempt, cut_a.receipt_sha256, receipt_b_sha256
    );
}
